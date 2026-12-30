package mirror

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/bucket"
	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/s3fake"
)

var ctx = context.Background()

// hooked is a Store whose Put first calls put with the key, and returns its
// error; del does the same for Delete and get for Get. after is called when
// a Put is done, and got when a Get is, with its file.
type hooked struct {
	bucket.Store
	put, del, get func(key string) error
	after         func(key string)
	got           func(f *os.File)
	puts, dels    []string // the keys given to Put and Delete
}

func (h *hooked) Get(ctx context.Context, key string, f *os.File) error {
	if h.get != nil {
		if err := h.get(key); err != nil {
			return err
		}
	}
	err := h.Store.Get(ctx, key, f)
	if h.got != nil {
		h.got(f)
	}
	return err
}

func (h *hooked) Put(ctx context.Context, key string, r io.ReaderAt, size int64, check func() error) error {
	h.puts = append(h.puts, key)
	if h.put != nil {
		if err := h.put(key); err != nil {
			return err
		}
	}
	err := h.Store.Put(ctx, key, r, size, check)
	if h.after != nil {
		h.after(key)
	}
	return err
}

func (h *hooked) Delete(ctx context.Context, key string) error {
	h.dels = append(h.dels, key)
	if h.del != nil {
		if err := h.del(key); err != nil {
			return err
		}
	}
	return h.Store.Delete(ctx, key)
}

type fixture struct {
	*Mirror
	dir  string // a folder of its own temporary folder
	at   bucket.URL
	hook *hooked
	log  *logged
	gcs  *gcsfake.Server
	aws  *s3fake.Fake
	now  *time.Time // the mirror's clock
}

// Pass is the mirror's, a minute after the last one.
func (f fixture) Pass(ctx context.Context, final bool) error {
	*f.now = f.now.Add(time.Minute)
	return f.Mirror.Pass(ctx, final)
}

// FinalPass is the mirror's, a second after the last pass.
func (f fixture) FinalPass(ctx context.Context, succeeded bool) error {
	*f.now = f.now.Add(time.Second)
	return f.Mirror.FinalPass(ctx, succeeded)
}

// shield keeps the clients from this machine's credentials.
func shield(t *testing.T) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	for _, k := range []string{"AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"} {
		p := filepath.Join(home, k)
		must(t, os.WriteFile(p, nil, 0o600))
		t.Setenv(k, p)
	}
}

type logged struct {
	mu    sync.Mutex
	lines []string
}

func (l *logged) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

// each runs f over gs://b/ckpt/ and s3://b/ckpt/, with objects in b.
func each(t *testing.T, objects map[string]string, f func(t *testing.T, f fixture)) {
	for _, url := range []string{"gs://b/ckpt/", "s3://b/ckpt/"} {
		t.Run(url[:2], func(t *testing.T) { f(t, setup(t, url, objects)) })
	}
}

func setup(t *testing.T, url string, objects map[string]string) fixture {
	t.Helper()
	in := map[string]string{"b/elsewhere": "x"}
	for k, v := range objects {
		in["b/"+k] = v
	}
	aws, gcs := s3fake.New(t, in), gcsfake.New(t, in)
	// shield names a metadata server, with which the env's emulator is not used.
	t.Cleanup(gcsx.AllowTestEmulator())
	shield(t)
	at, err := bucket.Parse(url)
	must(t, err)
	s, err := bucket.Open(ctx, at, "eu-west-1", "runnel-test")
	must(t, err)
	t.Cleanup(func() { s.Close() })
	dir := filepath.Join(t.TempDir(), "ckpt")
	must(t, os.Mkdir(dir, 0o755))
	h, l := &hooked{Store: s}, &logged{}
	now := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	m := New(dir, h, at, l.logf, WithClock(func() time.Time { return now }))
	return fixture{m, dir, at, h, l, gcs, aws, &now}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var clock = time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)

// write puts a new file at the name, as a rename does, with a later
// modification time than any before.
func write(t *testing.T, dir, name, content string) {
	t.Helper()
	p := filepath.Join(dir, name)
	must(t, os.MkdirAll(filepath.Dir(p), 0o755))
	next := dir + ".next" // beside the folder, where no look finds it
	clock = clock.Add(time.Second)
	must(t, os.WriteFile(next, []byte(content), 0o644))
	must(t, os.Chtimes(next, clock, clock))
	must(t, os.Rename(next, p))
}

// overwrite changes a file in place.
func overwrite(t *testing.T, dir, name, content string) {
	t.Helper()
	p := filepath.Join(dir, name)
	must(t, os.WriteFile(p, []byte(content), 0o644))
	clock = clock.Add(time.Second)
	must(t, os.Chtimes(p, clock, clock))
}

func remove(t *testing.T, dir, name string) {
	t.Helper()
	must(t, os.Remove(filepath.Join(dir, name)))
}

// put writes straight into the bucket.
func put(t *testing.T, f fixture, name, content string) {
	t.Helper()
	must(t, f.hook.Store.Put(ctx, f.at.Key+name, strings.NewReader(content), int64(len(content)), func() error { return nil }))
}

// get reads straight from the bucket.
func get(t *testing.T, f fixture, name string) (string, bool) {
	t.Helper()
	objects, err := f.hook.Store.List(ctx, f.at.Key)
	must(t, err)
	if !slices.ContainsFunc(objects, func(o bucket.Object) bool { return o.Key == f.at.Key+name }) {
		return "", false
	}
	file, err := os.Create(filepath.Join(t.TempDir(), "got"))
	must(t, err)
	defer file.Close()
	must(t, f.hook.Store.Get(ctx, f.at.Key+name, file))
	b, err := os.ReadFile(file.Name())
	must(t, err)
	return string(b), true
}

func has(t *testing.T, f fixture, name, want string) {
	t.Helper()
	if got, ok := get(t, f, name); !ok || got != want {
		t.Fatalf("%s: %q, %v; want %q", name, got, ok, want)
	}
}

func hasNot(t *testing.T, f fixture, name string) {
	t.Helper()
	if got, ok := get(t, f, name); ok {
		t.Fatalf("%s is there: %q", name, got)
	}
}

// files compares all regular files under dir with want.
func files(t *testing.T, dir string, want map[string]string) {
	t.Helper()
	n := 0
	must(t, filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		n++
		rel, _ := filepath.Rel(dir, p)
		b, err := os.ReadFile(p)
		if w, ok := want[filepath.ToSlash(rel)]; !ok || w != string(b) {
			t.Errorf("%s: %q, want %q", rel, b, w)
		}
		return err
	}))
	if n != len(want) {
		t.Errorf("%d files, want %d", n, len(want))
	}
}

func TestMirrorSkips(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		for _, name := range []string{"a.pt", "sub/b.pt", ".hidden", "c.pt.tmp", ".git/x", "d.tmp/y"} {
			write(t, f.dir, name, name)
		}
		write(t, filepath.Dir(f.dir), "outside/secret", "secret")
		must(t, os.Symlink("a.pt", filepath.Join(f.dir, "latest")))
		must(t, os.Symlink("../outside", filepath.Join(f.dir, "out")))
		must(t, f.Pass(ctx, false))
		must(t, f.Pass(ctx, true))
		if want := []string{"ckpt/a.pt", "ckpt/sub/b.pt"}; !slices.Equal(f.hook.puts, want) {
			t.Errorf("put %q, want %q", f.hook.puts, want)
		}
		if len(f.log.lines) != 2 { // one for each link
			t.Errorf("logged %q", f.log.lines)
		}
	})
}

// A file that a link takes the place of after the pass looked is not
// followed.
func TestMirrorLinkRace(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, filepath.Dir(f.dir), "secret", "secret")
		write(t, f.dir, "a.pt", "a")
		write(t, f.dir, "b.pt", "b")
		f.hook.put = func(key string) error {
			if key == "ckpt/a.pt" {
				remove(t, f.dir, "b.pt")
				must(t, os.Symlink("../secret", filepath.Join(f.dir, "b.pt")))
			}
			return nil
		}
		_ = f.FinalPass(ctx, true)
		has(t, f, "a.pt", "a")
		hasNot(t, f, "b.pt")
	})
}

func TestRestore(t *testing.T) {
	each(t, map[string]string{"ckpt/": "", "ckpt/a.pt": "a", "ckpt/sub/b.pt": "b", "other/c": "c"}, func(t *testing.T, f fixture) {
		if err := f.Pass(ctx, false); err == nil {
			t.Error("a pass before the restore")
		}
		must(t, f.Restore(ctx))
		files(t, f.dir, map[string]string{"a.pt": "a", "sub/b.pt": "b"})
		must(t, f.Pass(ctx, false))
		if len(f.hook.puts) != 0 {
			t.Errorf("put %q", f.hook.puts)
		}
	})
}

// What the mirror skips it does not delete either.
func TestRestoreSkippedNames(t *testing.T) {
	each(t, map[string]string{"ckpt/.meta": "m", "ckpt/x.tmp": "x", "ckpt/a.pt": "a"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		files(t, f.dir, map[string]string{".meta": "m", "x.tmp": "x", "a.pt": "a"})
		for _, name := range []string{".meta", "x.tmp", "a.pt"} {
			remove(t, f.dir, name)
		}
		write(t, f.dir, "b.pt", "b")
		must(t, f.Pass(ctx, false))
		must(t, f.Pass(ctx, true))
		has(t, f, ".meta", "m")
		has(t, f, "x.tmp", "x")
		hasNot(t, f, "a.pt")
	})
}

func TestRestoreRefusesEscape(t *testing.T) {
	for _, bad := range []string{"ckpt/../out", "ckpt//etc/out", "ckpt/a/../../out", "ckpt/./out", "ckpt/.", "ckpt/.."} {
		t.Run(strings.ReplaceAll(bad, "/", "|"), func(t *testing.T) {
			each(t, map[string]string{"ckpt/a.pt": "a", bad: "out"}, func(t *testing.T, f fixture) {
				if err := f.Restore(ctx); err == nil || !strings.Contains(err.Error(), "not a plain path") {
					t.Errorf("%v", err)
				}
				files(t, filepath.Dir(f.dir), map[string]string{})
				if err := f.Pass(ctx, true); err == nil {
					t.Error("a pass after a failed restore")
				}
			})
		})
	}
}

// A link that is in the folder already leads no object out of it.
func TestRestoreThroughLink(t *testing.T) {
	each(t, map[string]string{"ckpt/out/x": "x"}, func(t *testing.T, f fixture) {
		must(t, os.Mkdir(filepath.Join(filepath.Dir(f.dir), "outside"), 0o755))
		must(t, os.Symlink("../outside", filepath.Join(f.dir, "out")))
		if _, err := Fetch(ctx, f.hook, f.at, f.dir); err == nil {
			t.Error("no error")
		}
		files(t, filepath.Dir(f.dir), map[string]string{})
	})
}

func TestRestoreMissingBucket(t *testing.T) {
	for _, url := range []string{"gs://nope/ckpt/", "s3://nope/ckpt/"} {
		f := setup(t, url, nil)
		if err := f.Restore(ctx); err == nil || !strings.Contains(err.Error(), url) {
			t.Errorf("%v", err)
		}
	}
}

// A prefix without its slash would take the objects of its neighbours.
func TestNotAPrefix(t *testing.T) {
	f := setup(t, "gs://b/ckpt", map[string]string{"ckpt2/a": "a"})
	if err := f.Restore(ctx); err == nil || !strings.Contains(err.Error(), "gs://b/ckpt: ") {
		t.Errorf("%v", err)
	}
	files(t, f.dir, map[string]string{})
}

// A pass that is stopped deletes nothing and ends in an error.
func TestPassCancelled(t *testing.T) {
	each(t, map[string]string{"ckpt/old.pt": "old"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "old.pt")
		write(t, f.dir, "a.pt", "a")
		write(t, f.dir, "b.pt", "b")
		must(t, f.Pass(ctx, false))
		stopped, cancel := context.WithCancel(ctx)
		f.hook.put = func(string) error { cancel(); return nil }
		if err := f.Pass(stopped, false); !errors.Is(err, context.Canceled) {
			t.Errorf("%v", err)
		}
		if len(f.hook.puts) != 1 {
			t.Errorf("put %q after the stop", f.hook.puts[1:])
		}
		hasNot(t, f, "a.pt")
		has(t, f, "old.pt", "old")
		// Nor does one that is stopped before it begins, whatever it would
		// find.
		f.hook.put = nil
		must(t, os.RemoveAll(f.dir))
		if err := f.Pass(stopped, true); !errors.Is(err, context.Canceled) {
			t.Errorf("%v", err)
		}
		has(t, f, "old.pt", "old")
	})
}

// A name that a bucket cannot hold would share an object with another.
func TestNotUTF8(t *testing.T) {
	f := setup(t, "gs://b/ckpt/", map[string]string{"ckpt/4.pt": "4", "ckpt/5.pt": "5"})
	must(t, f.Restore(ctx))
	remove(t, f.dir, "4.pt")
	must(t, f.Pass(ctx, false))
	if err := os.WriteFile(filepath.Join(f.dir, "a\xff"), nil, 0o644); err != nil {
		t.Skip("the file system refuses such a name")
	}
	if err := f.Pass(ctx, true); err == nil || !strings.Contains(err.Error(), "not valid UTF-8") || len(f.hook.puts) != 0 {
		t.Errorf("%v, put %q", err, f.hook.puts)
	}
	has(t, f, "4.pt", "4") // it holds deletes too
}

func TestFetch(t *testing.T) {
	f := setup(t, "s3://b/ckpt/", map[string]string{"ckpt/": "", "ckpt/a": "a", "ckpt/s/b": "b"})
	dir := filepath.Join(t.TempDir(), "made", "here")
	if n, err := Fetch(ctx, f.hook, f.at, dir); n != 2 || err != nil {
		t.Errorf("%d files, %v", n, err)
	}
	files(t, dir, map[string]string{"a": "a", "s/b": "b"})
}
