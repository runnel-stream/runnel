package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"
	"time"
)

// fast are the flags of the tests: no load time, no time per record.
var fast = []string{"-load", "0", "-per-record", "0"}

type vecLine struct {
	ID     json.RawMessage `json:"id"`
	Vector []float32       `json:"vector"`
}

func parseVectors(t *testing.T, out string) []vecLine {
	t.Helper()
	var got []vecLine
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		var v vecLine
		if err := json.Unmarshal(sc.Bytes(), &v); err != nil {
			t.Fatalf("output line %q: %v", sc.Text(), err)
		}
		got = append(got, v)
	}
	return got
}

func TestRecordsInVectorsOut(t *testing.T) {
	in := `{"id":1,"text":"the quick brown fox"}` + "\n" +
		`{"id":"b","text":""}` + "\n" +
		`{"id":3,"text":"the quick brown fox","extra":true}` + "\n"
	var out, ctl bytes.Buffer
	if code := run(append(fast, "-dim", "8"), strings.NewReader(in), &out, &ctl); code != 0 {
		t.Fatalf("exit %d: %s", code, ctl.String())
	}
	got := parseVectors(t, out.String())
	if len(got) != 3 {
		t.Fatalf("%d output lines, want 3:\n%s", len(got), out.String())
	}
	for i, id := range []string{`1`, `"b"`, `3`} {
		if string(got[i].ID) != id {
			t.Errorf("line %d: id %s, want %s", i, got[i].ID, id)
		}
		if len(got[i].Vector) != 8 {
			t.Errorf("line %d: %d dimensions, want 8", i, len(got[i].Vector))
		}
		var norm float64
		for _, x := range got[i].Vector {
			norm += float64(x) * float64(x)
		}
		if math.Abs(norm-1) > 1e-5 {
			t.Errorf("line %d: squared norm %v, want 1", i, norm)
		}
	}
	// Same text, same vector; another text, another vector.
	if fmt.Sprint(got[0].Vector) != fmt.Sprint(got[2].Vector) {
		t.Errorf("same text, different vectors: %v, %v", got[0].Vector, got[2].Vector)
	}
	if fmt.Sprint(got[0].Vector) == fmt.Sprint(got[1].Vector) {
		t.Errorf("different texts, same vector %v", got[0].Vector)
	}
	// One metric per record, then one acknowledgement of all three, with
	// the output's exact length.
	want := `{"runnel":"ready"}` + "\n" + strings.Repeat(`{"runnel":"metric","name":"model_calls","value":1,"kind":"counter"}`+"\n", 3) +
		fmt.Sprintf(`{"runnel":"batch","in":{"lines":3},"out":{"bytes":%d}}`+"\n", out.Len())
	if ctl.String() != want {
		t.Fatalf("control output:\n%s\nwant:\n%s", ctl.String(), want)
	}
}

// TestVectorIsFixed pins the vector of one text, so that a change of the
// derivation (which would change every committed output) is seen, and a
// few numbers of a 64-dimensional vector as float32 constants, compared
// exactly: the vector must be the same on every platform.
func TestVectorIsFixed(t *testing.T) {
	got := fmt.Sprint(embed("hello", 4))
	const want = "[0.5819758 0.5429427 -0.48553386 -0.36162722]"
	if got != want {
		t.Fatalf("embed(hello, 4) = %s, want %s", got, want)
	}
	v := embed("the quick brown fox", 64)
	for i, want := range map[int]float32{0: -0.055136316, 1: -0.05846484, 17: -0.18879205, 42: -0.18730235, 63: -0.18909848} {
		if v[i] != want {
			t.Errorf("embed(the quick brown fox, 64)[%d] = %v (%#x), want %v", i, v[i], math.Float32bits(v[i]), want)
		}
	}
}

// TestFailedMetricWriteFails: when the metric line cannot be written the
// worker exits non-zero, rather than 0 with output neither flushed nor
// acknowledged.
func TestFailedMetricWriteFails(t *testing.T) {
	in := `{"id":0,"text":"a"}` + "\n"
	var out bytes.Buffer
	if code := run(fast, strings.NewReader(in), &out, failingWriter{}); code == 0 {
		t.Fatal("exit 0 after a failed metric write")
	}
}

// failingWriter fails every write.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

// TestAcknowledgesEachBatch feeds two batches through a pipe, as the shim
// does: the worker acknowledges the first when its input runs dry, with
// counts since the start, and the second likewise.
func TestAcknowledgesEachBatch(t *testing.T) {
	pr, pw := io.Pipe()
	ctlR, ctlW := io.Pipe()
	var out bytes.Buffer
	done := make(chan int)
	go func() {
		done <- run(fast, pr, &out, ctlW)
		_ = ctlW.Close()
	}()
	// The control lines are read on their own goroutine, so that a
	// missing acknowledgement fails the test after a deadline instead of
	// hanging the suite.
	lines := make(chan string)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(ctlR)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	t.Cleanup(func() {
		_ = ctlR.Close()
		for range lines {
		}
	})
	nextAck := func() string {
		t.Helper()
		deadline := time.After(10 * time.Second)
		for {
			select {
			case l, ok := <-lines:
				if !ok {
					t.Fatal("control output ended before an acknowledgement")
				}
				if strings.Contains(l, `"runnel":"batch"`) {
					return l
				}
			case <-deadline:
				t.Fatal("no acknowledgement within 10 s")
			}
		}
	}
	if _, err := io.WriteString(pw, `{"id":0,"text":"a"}`+"\n"+`{"id":1,"text":"b"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	if got := nextAck(); !strings.HasPrefix(got, `{"runnel":"batch","in":{"lines":2},"out":{"bytes":`) {
		t.Fatalf("first acknowledgement %s", got)
	}
	if _, err := io.WriteString(pw, `{"id":2,"text":"c"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	second := nextAck()
	_ = pw.Close()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d", code)
	}
	if want := fmt.Sprintf(`{"runnel":"batch","in":{"lines":3},"out":{"bytes":%d}}`, out.Len()); second != want {
		t.Fatalf("second acknowledgement %s, want %s", second, want)
	}
	if n := len(parseVectors(t, out.String())); n != 3 {
		t.Fatalf("%d vectors, want 3", n)
	}
}

func TestMalformedRecordFails(t *testing.T) {
	for name, bad := range map[string]string{
		"not JSON":   `{"id":1,"text":`,
		"no id":      `{"text":"x"}`,
		"null id":    `{"id":null,"text":"x"}`,
		"no text":    `{"id":2}`,
		"text a num": `{"id":2,"text":7}`,
	} {
		t.Run(name, func(t *testing.T) {
			in := `{"id":0,"text":"fine"}` + "\n" + bad + "\n" + `{"id":9,"text":"never"}` + "\n"
			var out, ctl bytes.Buffer
			if code := run(fast, strings.NewReader(in), &out, &ctl); code == 0 {
				t.Fatal("exit 0 on a malformed record")
			}
			if want := "at byte 23 of this process's input"; !strings.Contains(ctl.String(), want) {
				t.Fatalf("message %q does not say %q", ctl.String(), want)
			}
			if strings.Contains(out.String(), `"id":9`) {
				t.Fatal("a record after the malformed one was processed")
			}
		})
	}
}

func TestLoadAndPerRecordTimes(t *testing.T) {
	in := strings.Repeat(`{"id":0,"text":"t"}`+"\n", 3)
	var out, ctl bytes.Buffer
	began := time.Now()
	if code := run([]string{"-load", "50ms", "-per-record", "20ms"}, strings.NewReader(in), &out, &ctl); code != 0 {
		t.Fatalf("exit %d: %s", code, ctl.String())
	}
	if took := time.Since(began); took < 110*time.Millisecond {
		t.Fatalf("took %v, want at least 50ms + 3 × 20ms", took)
	}
}

func TestGen(t *testing.T) {
	var out, ctl bytes.Buffer
	if code := run([]string{"-gen", "50", "-text-bytes", "300"}, strings.NewReader(""), &out, &ctl); code != 0 {
		t.Fatalf("exit %d: %s", code, ctl.String())
	}
	if ctl.Len() != 0 {
		t.Fatalf("-gen wrote to stderr: %q", ctl.String())
	}
	var again bytes.Buffer
	_ = run([]string{"-gen", "50", "-text-bytes", "300"}, strings.NewReader(""), &again, io.Discard)
	if again.String() != out.String() {
		t.Fatal("-gen is not deterministic")
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 50 {
		t.Fatalf("%d lines, want 50", len(lines))
	}
	texts := map[string]bool{}
	for i, l := range lines {
		var r struct {
			ID   *int    `json:"id"`
			Text *string `json:"text"`
		}
		if err := json.Unmarshal([]byte(l), &r); err != nil || r.ID == nil || r.Text == nil {
			t.Fatalf("line %d %q: %v", i, l, err)
		}
		if *r.ID != i {
			t.Fatalf("line %d has id %d", i, *r.ID)
		}
		if n := len(*r.Text); n < 280 || n > 320 {
			t.Fatalf("line %d: text of %d bytes, want about 300", i, n)
		}
		texts[*r.Text] = true
	}
	if len(texts) != 50 {
		t.Fatalf("%d distinct texts of 50", len(texts))
	}
	// The generated records are valid input.
	var vecs, ctl2 bytes.Buffer
	if code := run(fast, &out, &vecs, &ctl2); code != 0 {
		t.Fatalf("exit %d on -gen output: %s", code, ctl2.String())
	}
	if n := len(parseVectors(t, vecs.String())); n != 50 {
		t.Fatalf("%d vectors, want 50", n)
	}
}
