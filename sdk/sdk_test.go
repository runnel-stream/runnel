package sdk

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer is a bytes.Buffer safe for one writer and one reader.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// waitFor polls cond for up to five seconds.
func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// upper runs a worker over in that writes every record upper-cased, until
// EOF, and closes done.
func upper(w *Worker, done chan<- struct{}) {
	defer close(done)
	for {
		rec, ok := w.Next()
		if !ok {
			return
		}
		_, _ = w.Write(append(bytes.ToUpper(rec), '\n'))
	}
}

// readyLine is the first line NewWorker writes on ctl.
const readyLine = `{"runnel":"ready"}` + "\n"

// TestNewWorkerAnnouncesReady: NewWorker writes the ready message before it
// returns, before any record is read; a Worker whose ready message cannot
// be written reports the error and returns no record.
func TestNewWorkerAnnouncesReady(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	ctl := &syncBuffer{}
	NewWorker(pr, &syncBuffer{}, ctl)
	if got := ctl.String(); got != readyLine {
		t.Fatalf("control output after NewWorker %q, want %q", got, readyLine)
	}
	w := NewWorker(strings.NewReader("a\n"), &syncBuffer{}, failingWriter{})
	if _, ok := w.Next(); ok {
		t.Fatal("a record after the ready message failed")
	}
	if w.Err() == nil {
		t.Fatal("no error after the ready message failed")
	}
}

// failingWriter fails every write.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestWorkerAcknowledgesWhenDrained(t *testing.T) {
	pr, pw := io.Pipe()
	out, ctl := &syncBuffer{}, &syncBuffer{}
	w := NewWorker(pr, out, ctl)
	done := make(chan struct{})
	go upper(w, done)
	time.Sleep(20 * time.Millisecond) // the worker waits for its first record
	if got := ctl.String(); got != readyLine {
		t.Fatalf("control output before the first record: %q", got)
	}
	if _, err := pw.Write([]byte("ab\ncd\nef\n")); err != nil {
		t.Fatal(err)
	}
	want := readyLine + `{"runnel":"batch","in":{"lines":3},"out":{"bytes":9}}` + "\n"
	waitFor(t, func() bool { return ctl.String() != readyLine }, "the acknowledgement")
	time.Sleep(20 * time.Millisecond) // a pause: nothing more is written
	if got := ctl.String(); got != want {
		t.Fatalf("control output %q, want %q", got, want)
	}
	if got := out.String(); got != "AB\nCD\nEF\n" {
		t.Fatalf("output %q: not flushed before the acknowledgement", got)
	}
	_ = pw.Close()
	<-done
	if got := ctl.String(); got != want {
		t.Fatalf("control output at EOF %q, want only %q", got, want)
	}
	if err := w.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerCountsAreCumulative(t *testing.T) {
	pr, pw := io.Pipe()
	out, ctl := &syncBuffer{}, &syncBuffer{}
	w := NewWorker(pr, out, ctl)
	done := make(chan struct{})
	go upper(w, done)
	lines := func() []string { return strings.Split(strings.TrimSuffix(ctl.String(), "\n"), "\n") }
	_, _ = pw.Write([]byte("a\nbb\n"))
	waitFor(t, func() bool { return strings.Count(ctl.String(), "\n") == 2 }, "the first acknowledgement")
	_, _ = pw.Write([]byte("ccc\n"))
	waitFor(t, func() bool { return strings.Count(ctl.String(), "\n") == 3 }, "the second acknowledgement")
	_ = pw.Close()
	<-done
	want := []string{
		`{"runnel":"ready"}`,
		`{"runnel":"batch","in":{"lines":2},"out":{"bytes":5}}`,
		`{"runnel":"batch","in":{"lines":3},"out":{"bytes":9}}`,
	}
	if got := lines(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("acknowledgements %q, want %q", got, want)
	}
}

func TestNoAcknowledgementAtEOFWithoutRecords(t *testing.T) {
	out, ctl := &syncBuffer{}, &syncBuffer{}
	w := NewWorker(strings.NewReader(""), out, ctl)
	if rec, ok := w.Next(); ok {
		t.Fatalf("a record %q from empty input", rec)
	}
	if got := ctl.String(); got != readyLine {
		t.Fatalf("control output %q, want only the ready message", got)
	}

	// A final record without its LF is returned, and acknowledged at EOF.
	ctl = &syncBuffer{}
	w = NewWorker(strings.NewReader("x\ny"), out, ctl)
	var recs []string
	for {
		rec, ok := w.Next()
		if !ok {
			break
		}
		recs = append(recs, string(rec))
	}
	if strings.Join(recs, "|") != "x|y" {
		t.Fatalf("records %q", recs)
	}
	// Before the unterminated "y" (no LF buffered: reading on could block)
	// and at EOF; a further Next adds none.
	if _, ok := w.Next(); ok {
		t.Fatal("a record after EOF")
	}
	if got, want := ctl.String(), readyLine+`{"runnel":"batch","in":{"lines":1},"out":{"bytes":0}}`+"\n"+
		`{"runnel":"batch","in":{"lines":2},"out":{"bytes":0}}`+"\n"; got != want {
		t.Fatalf("control output %q, want %q", got, want)
	}
}

func TestCheckpointRouteLogMetric(t *testing.T) {
	var ctl bytes.Buffer
	type state struct {
		Offset int `json:"offset"`
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(Checkpoint(&ctl, Count{Lines: 3}, Count{Bytes: 120}, state{Offset: 7}))
	check(Checkpoint(&ctl, Count{}, Count{Lines: 2}, nil))
	check(Route(&ctl, "error", Count{Lines: 1}))
	check(Route(&ctl, "eu", Count{Bytes: 4096}))
	check(Log(&ctl, "warn", "slow \"model\"", map[string]any{"ms": 1500, "batch": "b1"}))
	check(Log(&ctl, "info", "hello", nil))
	check(Metric(&ctl, "rows", 120, "counter"))
	check(Metric(&ctl, "latency", 0.25, "gauge"))
	want := strings.Join([]string{
		`{"runnel":"checkpoint","in":{"lines":3},"out":{"bytes":120},"state":{"offset":7}}`,
		`{"runnel":"checkpoint","in":{"bytes":0},"out":{"lines":2}}`,
		`{"runnel":"route","port":"error","lines":1}`,
		`{"runnel":"route","port":"eu","bytes":4096}`,
		`{"runnel":"log","level":"warn","msg":"slow \"model\"","batch":"b1","ms":1500}`,
		`{"runnel":"log","level":"info","msg":"hello"}`,
		`{"runnel":"metric","name":"rows","value":120,"kind":"counter"}`,
		`{"runnel":"metric","name":"latency","value":0.25,"kind":"gauge"}`,
	}, "\n") + "\n"
	if got := ctl.String(); got != want {
		t.Fatalf("control lines:\n%s\nwant:\n%s", got, want)
	}

	// LoadState reads the file named by the environment.
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	var st state
	for _, v := range []string{"", filepath.Join(dir, "missing.json")} {
		t.Setenv(EnvStateFile, v)
		found, err := LoadState(&st)
		if found || err != nil {
			t.Fatalf("%q: found %v, err %v", v, found, err)
		}
	}
	check(os.WriteFile(path, nil, 0o600))
	t.Setenv(EnvStateFile, path)
	if found, err := LoadState(&st); found || err != nil {
		t.Fatalf("empty file: found %v, err %v", found, err)
	}
	check(os.WriteFile(path, []byte(`{"offset":42}`), 0o600))
	found, err := LoadState(&st)
	if !found || err != nil || st.Offset != 42 {
		t.Fatalf("found %v, err %v, state %+v", found, err, st)
	}
	check(os.WriteFile(path, []byte(`{"offset":`), 0o600))
	if _, err := LoadState(&st); err == nil {
		t.Fatal("no error for a malformed state file")
	}
	os.Unsetenv(EnvStateFile)
	if found, err := LoadState(&st); found || err != nil {
		t.Fatalf("unset: found %v, err %v", found, err)
	}
}

func TestRouteZeroCount(t *testing.T) {
	var ctl bytes.Buffer
	if err := Route(&ctl, "a", Count{}); err != ErrZeroRoute {
		t.Fatalf("err %v, want ErrZeroRoute", err)
	}
	if ctl.Len() != 0 {
		t.Fatalf("sent %q", ctl.String())
	}
}
