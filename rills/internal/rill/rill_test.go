package rill

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadConfigMissingFileIsEmpty(t *testing.T) {
	var c struct{ A int }
	if err := ReadConfig(filepath.Join(t.TempDir(), "none.json"), &c); err != nil {
		t.Fatalf("missing config: %v", err)
	}
}

func TestReadConfigUnknownField(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	os.WriteFile(p, []byte(`{"a":1,"b":2}`), 0o600)
	var c struct {
		A int `json:"a"`
	}
	err := ReadConfig(p, &c)
	if err == nil || !strings.Contains(err.Error(), `"b"`) {
		t.Fatalf("want unknown field b refused, got %v", err)
	}
}

func TestRouterCoalescesRuns(t *testing.T) {
	var out, ctl bytes.Buffer
	r := NewRouter(&out, &ctl)
	for _, p := range []string{"a", "a", "b", "a"} {
		if err := r.Write(p, []byte(p+"\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	if out.String() != "a\na\nb\na\n" {
		t.Fatalf("stdout %q", out.String())
	}
	want := `{"runnel":"route","port":"a","lines":2}
{"runnel":"route","port":"b","lines":1}
{"runnel":"route","port":"a","lines":1}
`
	if ctl.String() != want {
		t.Fatalf("control\n%s\nwant\n%s", ctl.String(), want)
	}
}

func TestLinesFlushesBeforeBlockingRead(t *testing.T) {
	pr, pw := io.Pipe()
	var got []string
	flushes := make(chan int, 10)
	done := make(chan error, 1)
	go func() {
		done <- Lines(context.Background(), pr, func() error {
			flushes <- len(got)
			return nil
		}, func(line []byte) error {
			got = append(got, string(line))
			return nil
		})
	}()
	<-flushes // before the first read
	pw.Write([]byte("a\nb\n"))
	if n := <-flushes; n != 2 {
		t.Fatalf("flush after %d lines, want 2", n)
	}
	pw.Write([]byte("c"))
	pw.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "") != "a\nb\nc\n" {
		t.Fatalf("lines %q", got)
	}
}

func TestLinesStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	n := 0
	err := Lines(ctx, strings.NewReader("1\n2\n3\n"), func() error { return nil }, func([]byte) error {
		n++
		cancel()
		return nil
	})
	if err != nil || n != 1 {
		t.Fatalf("err %v, %d lines", err, n)
	}
}

func TestMarshalKeepsHTML(t *testing.T) {
	b, err := Marshal(map[string]string{"a": "<b>&"})
	if err != nil || string(b) != `{"a":"<b>&"}` {
		t.Fatalf("%s %v", b, err)
	}
}
