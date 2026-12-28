package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pkg/sftp"
)

func TestList(t *testing.T) {
	s := newServer(t, serverOpts{})
	when := time.Date(2026, 12, 1, 10, 30, 0, 0, time.UTC)
	for _, f := range []string{"in/b.csv", "in/a.csv", "in/c d.txt", "in/sub/z.csv", "in/sub/deep/y.csv", "in/sub.csv", "other.csv"} {
		s.put(t, f, f)
		must(t, os.Chtimes(filepath.Join(s.dir, f), when, when))
	}
	// A file that is still written is no file yet.
	s.put(t, "in/.a.csv.runnel-tmp-0123456789abcdef", "half")
	in := filepath.Join(s.dir, "in")
	must(t, os.Symlink("a.csv", filepath.Join(in, "link.csv")))
	must(t, os.Symlink("nowhere", filepath.Join(in, "broken.csv")))
	must(t, os.Symlink("..", filepath.Join(in, "circle")))

	paths := func(out string) []string {
		var got []string
		for _, l := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
			_, rest, _ := strings.Cut(l, `{"path":"`)
			p, _, _ := strings.Cut(rest, `"`)
			got = append(got, p)
		}
		return got
	}
	for cfg, want := range map[string][]string{
		`"path":"in"`:                                    {"in/a.csv", "in/b.csv", "in/c d.txt", "in/link.csv", "in/sub.csv"},
		`"path":"in/","glob":"[ab]*.csv"`:                {"in/a.csv", "in/b.csv"},
		`"path":"./in","recursive":true,"glob":"*.csv"`:  {"in/a.csv", "in/b.csv", "in/link.csv", "in/sub.csv", "in/sub/deep/y.csv", "in/sub/z.csv"},
		`"path":"."`:                                     {"other.csv"},
		`"path":"` + in + `/sub"`:                        {in + "/sub/z.csv"},
		`"path":"in","glob":"*.none","afterRead":"none"`: {""},
	} {
		code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"list",`+cfg+`}`, "not read")
		if got := paths(out); code != 0 || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: exit %d %q, want %q: %s", cfg, code, got, want, log)
		}
	}
	_, out, _ := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"list","path":"in","glob":"a.csv"}`, "")
	if want := `{"path":"in/a.csv","name":"a.csv","size":8,"lastModified":"2026-12-01T10:30:00Z"}` + "\n"; out != want {
		t.Errorf("row %q, want %q", out, want)
	}
	code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"list","path":"nope"}`, "")
	wantFail(t, code, out, log, "listing nope: no such file or directory")
}

func TestReadFromConfig(t *testing.T) {
	s := newServer(t, serverOpts{})
	big := make([]byte, 3<<20+17)
	_, _ = rand.Read(big)
	s.put(t, "b", "no line end")
	s.put(t, "in/a", "1\n2\n")
	s.put(t, "big", string(big))
	s.put(t, "empty", "")
	code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"read","paths":["b","in/a","empty","big","b"]}`, "not read")
	if want := "no line end1\n2\n" + string(big) + "no line end"; code != 0 || out != want {
		t.Errorf("exit %d, %d bytes, want %d: %s", code, len(out), len(want), log)
	}
	if s.get(t, "b") != "no line end" {
		t.Error("the file is gone")
	}
	for p, want := range map[string]string{"nope": "nope: no such file", "in": "in is a directory"} {
		code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"read","paths":["in/a","`+p+`"]}`, "")
		wantFail(t, code, out, log, want)
	}
}

func TestReadFromRows(t *testing.T) {
	s := newServer(t, serverOpts{})
	s.put(t, "in/a", "A\n")
	s.put(t, "with space", "B\n")
	s.put(t, "c", "C\n")
	cfg := `{` + s.conn() + `"mode":"read"}`
	code, out, log := exec(t, s.withPassword(t), cfg, `{"path":"in/a","size":2}`+"\nwith space\r\n"+` {"path":"c"}`)
	if code != 0 || out != "A\nB\nC\n" {
		t.Errorf("exit %d %q: %s", code, out, log)
	}
	if code, out, log := exec(t, s.withPassword(t), cfg, ""); code != 0 || out != "" {
		t.Errorf("no rows: exit %d %q: %s", code, out, log)
	}
	long := strings.Repeat("x", 5000)
	for row, want := range map[string]string{
		`{"path":"../etc/passwd"}`: "line 2: the path has a .. segment",
		"in/../../x":               "line 2: the path has a ..",
		`{"path":"a\u0000"}`:       "line 2: the path has a NUL",
		`{"path":""}`:              "line 2: the path is empty",
		"":                         "line 2: the path is empty",
		`{"file":"c"}`:             "line 2: the row has no field path",
		`{"path":7}`:               "line 2: the row is not a JSON object with",
		`{"path":`:                 "line 2: the row is not",
		"nope":                     "line 2: nope: no such file",
		long:                       "line 2: ",
		long + "/..":               "line 2: the path has a ..",
	} {
		code, out, log := exec(t, s.withPassword(t), cfg, "c\n"+row+"\nc\n")
		wantFail(t, code, out, log, want)
		if len(log) > 1000 {
			t.Errorf("a log of %d bytes", len(log))
		}
	}
}

// A file is passed on before the next row arrives.
func TestReadDoesNotWaitForRows(t *testing.T) {
	s := newServer(t, serverOpts{})
	s.put(t, "a", "A\n")
	r := start(t, testOptions(t, s.withPassword(t), `{`+s.conn()+`"mode":"read","afterRead":"delete"}`))
	_, err := io.WriteString(r.in, "a\n")
	must(t, err)
	eventually(t, "the content", func() bool { return r.out.String() == "A\n" })
	if s.get(t, "a") == "<none>" {
		t.Error("deleted before the end of the input")
	}
	r.stop() // while the input is silent
	if code := r.wait(t); code != 0 {
		t.Errorf("exit %d: %s", code, r.log.String())
	}
	if s.get(t, "a") != "A\n" {
		t.Error("a stopped node deleted a file")
	}
}

func TestAfterRead(t *testing.T) {
	s := newServer(t, serverOpts{})
	fill := func() {
		s.put(t, "in/a", "A\n")
		s.put(t, "in/b", "B\n")
	}
	fill()
	code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"read","afterRead":"delete","paths":["in/a","in/b","./in/a"]}`, "")
	if code != 0 || out != "A\nB\nA\n" || s.get(t, "in/a") != "<none>" || s.get(t, "in/b") != "<none>" {
		t.Errorf("delete: exit %d %q: %s", code, out, log)
	}
	wantLog(t, log, "deleted 2 of 2 files")
	code, out, log = exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"read","afterRead":"delete","paths":["in/a"]}`, "")
	wantFail(t, code, out, log, "an earlier try of this node")

	fill()
	move := `{` + s.conn() + `"mode":"read","afterRead":"move","moveTo":"done"}`
	rows := "{\"path\":\"in/a\"}\nin/b\n"
	code, out, log = exec(t, s.withPassword(t), move, rows)
	wantFail(t, code, out, log, "moveTo: the directory done does not exist on the server", "createDirs: true")
	must(t, os.Mkdir(filepath.Join(s.dir, "done"), 0o755))
	if code, out, log = exec(t, s.withPassword(t), move, rows); code != 0 || out != "A\nB\n" ||
		s.get(t, "in/a") != "<none>" || s.get(t, "done/a") != "A\n" || s.get(t, "done/b") != "B\n" {
		t.Errorf("move: exit %d %q: %s", code, out, log)
	}
	// A move never replaces a file, nor puts two files in one place.
	fill()
	code, out, log = exec(t, s.withPassword(t), move, rows)
	wantFail(t, code, out, log, "done/a is there already")
	s.put(t, "x/n", "1")
	s.put(t, "y/n", "2")
	code, out, log = exec(t, s.withPassword(t), move, "x/n\ny/n\n")
	wantFail(t, code, out, log, "another file read before moves to done/n too")
	if s.get(t, "x/n") != "1" || s.get(t, "in/a") != "A\n" {
		t.Error("a failed node moved a file")
	}
}

// A wrong moveTo fails the node before a file or an input row is read.
func TestMoveToIsCheckedFirst(t *testing.T) {
	s := newServer(t, serverOpts{})
	s.put(t, "a", "A\n")
	s.put(t, "file", "F")
	cfg := func(rest string) string {
		return `{` + s.conn() + `"mode":"read","afterRead":"move",` + rest + `}`
	}
	for rest, want := range map[string]string{
		`"moveTo":"no/dir"`:                   "moveTo: the directory no/dir does not exist on the server: make it, or set createDirs: true",
		`"moveTo":"file"`:                     "moveTo: file exists on the server and is not a directory",
		`"moveTo":"file","createDirs":true`:   "moveTo: file exists on the server and is not a directory",
		`"moveTo":"file/x","createDirs":true`: "moveTo",
	} {
		// The input stays silent: the node must not wait for a row.
		r := start(t, testOptions(t, s.withPassword(t), cfg(rest)))
		if code := r.wait(t); code != 1 || r.out.String() != "" {
			t.Errorf("%s: exit %d %q", rest, code, r.out.String())
		}
		wantLog(t, r.log.String(), want)
		// Nor write the content of files the config names.
		code, out, log := exec(t, s.withPassword(t), cfg(rest+`,"paths":["a"]`), "")
		wantFail(t, code, out, log, want)
		if out != "" || s.get(t, "a") != "A\n" {
			t.Errorf("%s: wrote %q", rest, out)
		}
	}
	// The second time the directory is there.
	for _, name := range []string{"a", "b"} {
		s.put(t, name, name)
		code, out, log := exec(t, s.withPassword(t), cfg(`"moveTo":"no/dir","createDirs":true`), name)
		if code != 0 || out != name || s.get(t, "no/dir/"+name) != name || s.get(t, name) != "<none>" {
			t.Errorf("createDirs: exit %d %q: %s", code, out, log)
		}
	}
}

// Nothing is deleted when a later file fails, when a file changed since it
// was read, or when the content could not be written.
func TestAfterReadOnlyAtTheEnd(t *testing.T) {
	s := newServer(t, serverOpts{})
	s.put(t, "a", "A\n")
	cfg := `{` + s.conn() + `"mode":"read","afterRead":"delete"}`
	code, out, log := exec(t, s.withPassword(t), cfg, "a\nnope\n")
	wantFail(t, code, out, log, "line 2: nope")

	r := start(t, testOptions(t, s.withPassword(t), cfg))
	_, err := io.WriteString(r.in, "a\n")
	must(t, err)
	eventually(t, "the content", func() bool { return r.out.String() == "A\n" })
	s.put(t, "a", "A\nmore\n")
	must(t, r.in.Close())
	if code := r.wait(t); code != 1 {
		t.Errorf("exit %d", code)
	}
	wantLog(t, r.log.String(), "a changed while it was read")

	var e bytes.Buffer
	code = run(context.Background(), testOptions(t, s.withPassword(t), cfg), strings.NewReader("a\n"), brokenWriter{}, &e)
	wantFail(t, code, "", e.String(), "writing: broken")
	if s.get(t, "a") != "A\nmore\n" {
		t.Error("the file is gone")
	}
}

// Once a file is deleted, its content is only in the node's output: a later
// failure to delete must not throw that away.
func TestDeleteFailures(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may delete anything")
	}
	s := newServer(t, serverOpts{})
	s.put(t, "free", "F")
	s.put(t, "held/h", "H")
	held := filepath.Join(s.dir, "held")
	must(t, os.Chmod(held, 0o555))
	defer os.Chmod(held, 0o755)
	cfg := `{` + s.conn() + `"mode":"read","afterRead":"delete"}`
	code, out, log := exec(t, s.withPassword(t), cfg, "held/h\nfree\n")
	wantFail(t, code, out, log, "held/h was read but not deleted: permission denied")
	if s.get(t, "free") != "F" {
		t.Error("the node failed and deleted a file")
	}
	code, out, log = exec(t, s.withPassword(t), cfg, "free\nheld/h\n")
	if code != 0 || out != "FH" || s.get(t, "free") != "<none>" {
		t.Errorf("exit %d %q", code, out)
	}
	wantLog(t, log, "WARNING: held/h was read but not deleted", "deleted 1 of 2")
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, errors.New("broken") }

func TestReadConnectionLost(t *testing.T) {
	s := newServer(t, serverOpts{})
	r := start(t, testOptions(t, s.withPassword(t), `{`+s.conn()+`"mode":"read"}`))
	eventually(t, "login", func() bool { return s.logins.Load() == 1 })
	s.drop()
	if code := r.wait(t); code != 1 { // though no row has come
		t.Errorf("exit %d", code)
	}
}

func TestWrite(t *testing.T) {
	s := newServer(t, serverOpts{})
	big := make([]byte, 2*chunkSize+12345)
	_, _ = rand.Read(big)
	long := strings.Repeat("n", 250)
	for name, c := range map[string]struct{ cfg, path, in string }{
		"new":       {`"path":"out"`, "out", "1\n2\n"},
		"replaced":  {`"path":"./out"`, "out", "3\n"},
		"empty":     {`"path":"empty"`, "empty", ""},
		"big":       {`"path":"big"`, "big", string(big)},
		"absolute":  {`"path":"` + s.dir + `/abs"`, "abs", "x"},
		"long name": {`"path":"` + long + `"`, long, "x"},
		"made dirs": {`"path":"p/q/r.csv","createDirs":true`, "p/q/r.csv", "x"},
	} {
		code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"write",`+c.cfg+`}`, c.in)
		if code != 0 || out != "" || s.get(t, c.path) != c.in {
			t.Errorf("%s: exit %d %q: %s", name, code, out, log)
		}
	}
	if f := s.temps(t); len(f) > 0 {
		t.Errorf("temporary files stay: %q", f)
	}

	code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"write","path":"secret","fileMode":"0600"}`, "x")
	st, err := os.Stat(filepath.Join(s.dir, "secret"))
	if err != nil || code != 0 || st.Mode().Perm() != 0o600 {
		t.Errorf("fileMode: exit %d %q %v: %s", code, out, st, log)
	}
	for p, want := range map[string]string{"none/x": "the directory none does not exist (createDirs makes it)", "p": "it is a directory"} {
		code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"write","path":"`+p+`"}`, "x")
		wantFail(t, code, out, log, want)
	}
}

// uploading starts an upload over an earlier file and returns once a part of
// the new content is on the server.
func uploading(t *testing.T, s *server) *slow {
	t.Helper()
	s.put(t, "out", "earlier")
	r := start(t, testOptions(t, s.withPassword(t), `{`+s.conn()+`"mode":"write","path":"out"}`))
	_, err := r.in.Write(make([]byte, chunkSize+100))
	must(t, err)
	eventually(t, "a part on the server", func() bool {
		f := s.temps(t)
		if len(f) != 1 {
			return false
		}
		st, err := os.Stat(f[0])
		return err == nil && st.Size() == chunkSize
	})
	if name := filepath.Base(s.temps(t)[0]); !tempRE.MatchString(name) || !strings.HasPrefix(name, ".out.") {
		t.Errorf("temporary name %q", name)
	}
	if got := s.get(t, "out"); got != "earlier" {
		t.Errorf("a reader sees %d bytes of a half file", len(got))
	}
	return r
}

func TestWriteIsWholeOrNothing(t *testing.T) {
	s := newServer(t, serverOpts{})
	r := uploading(t, s)
	must(t, r.in.Close())
	if code := r.wait(t); code != 0 || len(s.get(t, "out")) != chunkSize+100 || len(s.temps(t)) != 0 {
		t.Errorf("exit %d, %q: %s", code, s.temps(t), r.log.String())
	}

	r = uploading(t, s)
	r.in.CloseWithError(errors.New("input broke"))
	if code := r.wait(t); code != 1 || s.get(t, "out") != "earlier" || len(s.temps(t)) != 0 {
		t.Errorf("exit %d, %q", code, s.temps(t))
	}
	wantLog(t, r.log.String(), "input broke")
}

func TestStopDuringUpload(t *testing.T) {
	s := newServer(t, serverOpts{})
	r := uploading(t, s)
	r.stop()
	if code := r.wait(t); code != 0 || s.get(t, "out") != "earlier" || len(s.temps(t)) != 0 {
		t.Errorf("exit %d, %q", code, s.temps(t))
	}
	wantLog(t, r.log.String(), "stopped before the end of the input: out not written")
}

func TestWriteConnectionLost(t *testing.T) {
	s := newServer(t, serverOpts{})
	r := uploading(t, s)
	s.drop()
	if code := r.wait(t); code != 1 || s.get(t, "out") != "earlier" {
		t.Errorf("exit %d", code)
	}
	wantLog(t, r.log.String(), "connection to the server was lost", "may stay on the server", ".out.runnel-tmp-")
}

func TestWriteRenameFails(t *testing.T) {
	s := newServer(t, serverOpts{})
	r := uploading(t, s)
	// A directory that is not empty takes the target's place meanwhile.
	must(t, os.Remove(filepath.Join(s.dir, "out")))
	s.put(t, "out/x", "1")
	must(t, r.in.Close())
	if code := r.wait(t); code != 1 || len(s.temps(t)) != 0 {
		t.Errorf("exit %d, %q", code, s.temps(t))
	}
	wantLog(t, r.log.String(), "renaming the temporary file")
}

// A server without the extension: the earlier file is removed first.
func TestWriteWithoutPosixRename(t *testing.T) {
	must(t, sftp.SetSFTPExtensions("hardlink@openssh.com"))
	defer func() {
		must(t, sftp.SetSFTPExtensions("hardlink@openssh.com", posixRename))
	}()
	s := newServer(t, serverOpts{})
	for _, content := range []string{"1", "2"} {
		code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+`"mode":"write","path":"out"}`, content)
		if code != 0 || s.get(t, "out") != content || len(s.temps(t)) != 0 {
			t.Errorf("exit %d %q: %s", code, out, log)
		}
	}
}
