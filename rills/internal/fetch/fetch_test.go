package fetch

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/bucket"
	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/s3fake"
)

var ctx = context.Background()

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	must(t, err)
	return string(b)
}

// TestMain runs the tests where they cannot find this machine's credentials.
func TestMain(m *testing.M) {
	home, err := os.MkdirTemp("", "fetch-test-")
	if err != nil {
		panic(err)
	}
	empty := filepath.Join(home, "empty")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		panic(err)
	}
	for k, v := range map[string]string{"HOME": home, "AWS_SHARED_CREDENTIALS_FILE": empty, "AWS_CONFIG_FILE": empty,
		"GOOGLE_APPLICATION_CREDENTIALS": "", "CLOUDSDK_CONFIG": home} {
		os.Setenv(k, v)
	}
	code := m.Run()
	os.RemoveAll(home)
	os.Exit(code)
}

// entry is one of an archive. A regular one with a link is a hard link.
type entry struct {
	name, body string
	mode       fs.FileMode
	link       string
}

func zipOf(t *testing.T, entries ...entry) []byte {
	t.Helper()
	var b bytes.Buffer
	z := zip.NewWriter(&b)
	for _, e := range entries {
		h := &zip.FileHeader{Name: e.name, Method: zip.Deflate}
		h.SetMode(e.mode)
		w, err := z.CreateHeader(h)
		must(t, err)
		if !e.mode.IsDir() {
			_, err = w.Write([]byte(e.body + e.link))
			must(t, err)
		}
	}
	must(t, z.Close())
	return b.Bytes()
}

func tarMode(m fs.FileMode) int64 {
	n := int64(m.Perm())
	for bit, v := range map[fs.FileMode]int64{fs.ModeSetuid: 0o4000, fs.ModeSetgid: 0o2000, fs.ModeSticky: 0o1000} {
		if m&bit != 0 {
			n |= v
		}
	}
	return n
}

func tarOf(t *testing.T, entries ...entry) []byte {
	t.Helper()
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	w := tar.NewWriter(gz)
	for _, e := range entries {
		h := &tar.Header{Name: e.name, Mode: tarMode(e.mode), Linkname: e.link, Size: int64(len(e.body)), Typeflag: tar.TypeReg}
		switch {
		case e.mode.IsDir():
			h.Typeflag = tar.TypeDir
		case e.mode.Type() == fs.ModeSymlink:
			h.Typeflag = tar.TypeSymlink
		case e.mode.Type() == fs.ModeNamedPipe:
			h.Typeflag = tar.TypeFifo
		case e.link != "":
			h.Typeflag = tar.TypeLink
		}
		must(t, w.WriteHeader(h))
		_, err := w.Write([]byte(e.body))
		must(t, err)
	}
	must(t, w.Close())
	must(t, gz.Close())
	return b.Bytes()
}

// fetch fetches url into a new work folder, the only thing in its folder.
func fetch(t *testing.T, url string) (work string, err error) {
	t.Helper()
	u, err := bucket.Parse(url)
	must(t, err)
	work = filepath.Join(t.TempDir(), "work")
	return work, Package(ctx, u, "eu-west-1", "runnel-test", t.TempDir(), work)
}

func TestPackage(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	files := []entry{
		{name: "main.py", body: "main", mode: 0o644},
		{name: "lib/", mode: fs.ModeDir | 0o755},
		{name: "lib/util.py", body: "util", mode: 0o644},
		{name: "run.sh", body: "run", mode: 0o755},
	}
	dotted := []entry{{name: "./", mode: fs.ModeDir | 0o755}}
	for _, e := range files {
		e.name = "./" + e.name
		dotted = append(dotted, e)
	}
	// git archive begins with a header that is no file.
	var git bytes.Buffer
	gz := gzip.NewWriter(&git)
	w := tar.NewWriter(gz)
	must(t, w.WriteHeader(&tar.Header{Typeflag: tar.TypeXGlobalHeader, PAXRecords: map[string]string{"comment": "0123"}}))
	for _, e := range files[2:] {
		must(t, w.WriteHeader(&tar.Header{Name: e.name, Mode: int64(e.mode.Perm()), Size: int64(len(e.body)), Typeflag: tar.TypeReg}))
		_, err := w.Write([]byte(e.body))
		must(t, err)
	}
	must(t, w.WriteHeader(&tar.Header{Name: "main.py", Mode: 0o644, Size: 4, Typeflag: tar.TypeReg}))
	_, err := w.Write([]byte("main"))
	must(t, err)
	must(t, w.Close())
	must(t, gz.Close())

	objects := map[string]string{
		"b/p.zip":         string(zipOf(t, files...)),
		"b/p.tar.gz":      string(tarOf(t, files...)),
		"b/dotted.tar.gz": string(tarOf(t, dotted...)),
		"b/git.tar.gz":    git.String(),
		"b/p/main.py":     "main",
		"b/p/lib/util.py": "util",
	}
	gcsfake.New(t, objects)
	s3fake.New(t, objects)
	for _, url := range []string{"gs://b/p.zip", "gs://b/p.tar.gz", "gs://b/dotted.tar.gz", "gs://b/git.tar.gz", "gs://b/p/", "s3://b/p.zip"} {
		work, err := fetch(t, url)
		if err != nil {
			t.Errorf("%s: %v", url, err)
			continue
		}
		for name, want := range map[string]string{"main.py": "main", "lib/util.py": "util"} {
			if b, err := os.ReadFile(filepath.Join(work, name)); err != nil || string(b) != want {
				t.Errorf("%s: %s holds %q, %v", url, name, b, err)
			}
		}
		if strings.HasSuffix(url, "/") {
			continue
		}
		for name, want := range map[string]bool{"run.sh": true, "main.py": false} {
			if fi, err := os.Stat(filepath.Join(work, name)); err != nil || fi.Mode()&0o100 != 0 != want {
				t.Errorf("%s: %s: %v, %v", url, name, fi, err)
			}
		}
	}
}

func TestFetchRefusesEscape(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/p/main.py": "main"})
	outside := func(what, work string) {
		t.Helper()
		in, err := os.ReadDir(filepath.Dir(work))
		must(t, err)
		if len(in) > 1 || len(in) == 1 && in[0].Name() != "work" {
			t.Errorf("%s: beside the work folder: %v", what, in)
		}
		if _, err := os.Lstat("/out.py"); err == nil {
			t.Errorf("%s: /out.py was made", what)
		}
	}
	main := entry{name: "main.py", body: "main", mode: 0o644}
	for _, bad := range []entry{
		{name: "../out.py", body: "x", mode: 0o644},
		{name: "/out.py", body: "x", mode: 0o644},
		{name: "a/../../out.py", body: "x", mode: 0o644},
		{name: "../out/", mode: fs.ModeDir | 0o755},
		{name: "sym.py", mode: fs.ModeSymlink | 0o777, link: "../out.py"},
		{name: "hard.py", mode: 0o644, link: "../out.py"},
		{name: "pipe.py", mode: fs.ModeNamedPipe | 0o644},
	} {
		archives := map[string][]byte{"p.tar.gz": tarOf(t, main, bad)}
		if bad.name != "hard.py" { // a zip has no hard links
			archives["p.zip"] = zipOf(t, main, bad)
		}
		for key, data := range archives {
			g.Put("b", key, data, "")
			work, err := fetch(t, "gs://b/"+key)
			if err == nil || !strings.Contains(err.Error(), "gs://b/"+key) || !strings.Contains(err.Error(), bad.name) {
				t.Errorf("%s with %s: %v", key, bad.name, err)
			}
			outside(key+" with "+bad.name, work)
		}
	}
	g.Put("b", "p/../out.py", []byte("x"), "")
	work, err := fetch(t, "gs://b/p/")
	if err == nil || !strings.Contains(err.Error(), "p/../out.py") {
		t.Errorf("prefix: %v", err)
	}
	outside("prefix", work)
}

func TestFetchErrors(t *testing.T) {
	main := entry{name: "main.py", body: strings.Repeat("main ", 1000), mode: 0o644}
	z, tgz := zipOf(t, main), tarOf(t, main)
	gcsfake.New(t, map[string]string{
		"b/x":            "x",
		"b/bad.zip":      "no archive",
		"b/bad.tar.gz":   "no archive",
		"b/cut.zip":      string(z[:len(z)/2]),
		"b/cut.tar.gz":   string(tgz[:len(tgz)/2]),
		"b/crc.tar.gz":   string(tgz[:len(tgz)-4]),
		"b/empty.tar.gz": "",
	})
	for url, want := range map[string]string{
		"gs://b/none.zip":     "no such object",
		"gs://b/none.tar.gz":  "no such object",
		"gs://b/p/":           "gs://b/p/: no objects",
		"gs://b/bad.zip":      "",
		"gs://b/bad.tar.gz":   "",
		"gs://b/cut.zip":      "",
		"gs://b/cut.tar.gz":   "",
		"gs://b/crc.tar.gz":   "",
		"gs://b/empty.tar.gz": "",
	} {
		if _, err := fetch(t, url); err == nil || !strings.Contains(err.Error(), url) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", url, err, want)
		}
	}
}

// Without a credential nothing is asked, least of all the machine's identity.
func TestFetchWithoutCredential(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/p/main.py": "main"})
	for _, name := range []string{"STORAGE_EMULATOR_HOST", "GCE_METADATA_HOST", "GOOGLE_APPLICATION_CREDENTIALS"} {
		t.Setenv(name, "")
	}
	if _, err := fetch(t, "gs://b/p/"); err == nil || !strings.Contains(err.Error(), "give the node a gcp credential") {
		t.Error(err)
	}
	if g.Requests("list")+g.Requests("read") != 0 {
		t.Error("the bucket was asked")
	}
}

func TestUnpackLimits(t *testing.T) {
	a := entry{name: "a", body: "12345", mode: 0o644}
	b := entry{name: "b", body: "67890", mode: 0o644}
	for name, data := range map[string][]byte{"p.zip": zipOf(t, a, b), "p.tar.gz": tarOf(t, a, b)} {
		p := filepath.Join(t.TempDir(), name)
		must(t, os.WriteFile(p, data, 0o600))
		for _, c := range []struct {
			limits
			want string
		}{
			{limits{2, 10}, ""},
			{limits{1, 10}, "more than 1 entries"},
			{limits{2, 9}, "\"b\": the archive unpacks to more than 9 bytes"},
		} {
			f, err := os.Open(p)
			must(t, err)
			err = unpack(ctx, f, name, filepath.Join(t.TempDir(), "work"), c.limits)
			f.Close()
			if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
				t.Errorf("%s, %+v: %v, want %q", name, c.limits, err, c.want)
			}
		}
	}
}

func setLimits(t *testing.T, l limits) {
	before := packageLimits
	t.Cleanup(func() { packageLimits = before })
	packageLimits = l
}

// A prefix is measured by its listing, before anything is read.
func TestFetchPrefixLimits(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/p/a": "12345", "b/p/b": "67890", "b/p/c": "1"})
	for _, c := range []struct {
		limits
		want string
	}{
		{limits{3, 11}, ""},
		{limits{2, 11}, "gs://b/p/: more than 2 objects"},
		{limits{3, 10}, "gs://b/p/: its objects have more than 10 bytes"},
	} {
		setLimits(t, c.limits)
		before := g.Requests("read")
		_, err := fetch(t, "gs://b/p/")
		if c.want == "" && err != nil || c.want != "" && (err == nil || err.Error() != c.want || g.Requests("read") != before) {
			t.Errorf("%+v: %v after %d reads, want %q", c.limits, err, g.Requests("read")-before, c.want)
		}
	}
}

func TestFetchArchiveTooLarge(t *testing.T) {
	data := zipOf(t, entry{name: "main.py", body: "main", mode: 0o644})
	gcsfake.New(t, map[string]string{"b/p.zip": string(data)})
	setLimits(t, limits{10, int64(len(data))})
	if _, err := fetch(t, "gs://b/p.zip"); err != nil {
		t.Error(err)
	}
	setLimits(t, limits{10, int64(len(data)) - 1})
	_, err := fetch(t, "gs://b/p.zip")
	if want := fmt.Sprintf("gs://b/p.zip: the archive is larger than %d bytes", len(data)-1); err == nil || err.Error() != want {
		t.Errorf("%v, want %q", err, want)
	}
}

// endless is a bucket whose object has no end.
type endless struct{ bucket.Store }

func (endless) Get(ctx context.Context, key string, f *os.File) error {
	for ctx.Err() == nil {
		if _, err := f.Write(make([]byte, 1000)); err != nil {
			return err
		}
		time.Sleep(time.Millisecond)
	}
	return ctx.Err()
}

func TestDownloadIsCutOff(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	must(t, err)
	defer f.Close()
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := download(c, endless{}, "k", f, 5000); err == nil || err.Error() != "the archive is larger than 5000 bytes" || c.Err() != nil {
		t.Error(err)
	}
}

// The size in a zip's header is not to be believed.
func TestZipLiesAboutSize(t *testing.T) {
	content := bytes.Repeat([]byte("x"), 1<<20)
	var packed bytes.Buffer
	fw, err := flate.NewWriter(&packed, flate.BestCompression)
	must(t, err)
	_, err = fw.Write(content)
	must(t, err)
	must(t, fw.Close())
	const most = 1000
	for _, claimed := range []uint64{5, 1 << 20, 1 << 30} {
		var b bytes.Buffer
		z := zip.NewWriter(&b)
		w, err := z.CreateRaw(&zip.FileHeader{Name: "a", Method: zip.Deflate, CRC32: crc32.ChecksumIEEE(content),
			CompressedSize64: uint64(packed.Len()), UncompressedSize64: claimed})
		must(t, err)
		_, err = w.Write(packed.Bytes())
		must(t, err)
		must(t, z.Close())
		work, err := unpackBytes(t, "p.zip", b.Bytes(), limits{10, most})
		// archive/zip itself ends a file that is longer than its header says.
		if err == nil || claimed > most && !strings.Contains(err.Error(), "more than 1000 bytes") {
			t.Errorf("claims %d: %v", claimed, err)
		}
		if fi, err := os.Stat(filepath.Join(work, "a")); err == nil && fi.Size() > most+1 {
			t.Errorf("claims %d: %d bytes were written", claimed, fi.Size())
		}
	}
}

func unpackBytes(t *testing.T, name string, data []byte, max limits) (work string, err error) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "archive")
	must(t, os.WriteFile(p, data, 0o600))
	f, err := os.Open(p)
	must(t, err)
	defer f.Close()
	work = filepath.Join(t.TempDir(), "work")
	return work, unpack(ctx, f, name, work, max)
}

func TestUnpackModesAndConflicts(t *testing.T) {
	folder := entry{name: "a/", mode: fs.ModeDir | 0o755}
	for name, of := range map[string]func(*testing.T, ...entry) []byte{"p.zip": zipOf, "p.tar.gz": tarOf} {
		// The last entry of a name counts, its mode too.
		work, err := unpackBytes(t, name, of(t,
			entry{name: "a", body: "old", mode: 0o755}, entry{name: "a", body: "new", mode: 0o644},
			entry{name: "b", body: "old", mode: 0o644}, entry{name: "b", body: "new", mode: 0o755},
			entry{name: "c", body: "new", mode: 0o755 | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky}), packageLimits)
		must(t, err)
		for file, want := range map[string]fs.FileMode{"a": 0o644, "b": 0o755, "c": 0o755} {
			fi, err := os.Stat(filepath.Join(work, file))
			must(t, err)
			if got := read(t, filepath.Join(work, file)); fi.Mode() != want || got != "new" {
				t.Errorf("%s: %s is %v, want %v, and holds %q", name, file, fi.Mode(), want, got)
			}
		}
		for _, bad := range [][]entry{
			{{name: "a", mode: 0o644}, {name: "a/b", mode: 0o644}},
			{{name: "a", mode: 0o644}, folder},
			{folder, {name: "a", mode: 0o644}},
		} {
			if _, err := unpackBytes(t, name, of(t, bad...), packageLimits); err == nil || !strings.Contains(err.Error(), bad[1].name) {
				t.Errorf("%s: %s after %s: %v", name, bad[1].name, bad[0].name, err)
			}
		}
	}
}
