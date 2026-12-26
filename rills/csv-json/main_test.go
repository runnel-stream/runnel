package main

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

func runCSV(t *testing.T, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), strings.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestHeader(t *testing.T) {
	in := "\ufeffid,name,note\n1,Ann,\"multi\nline, with comma\"\n2,Bob,\n"
	code, out, errb := runCSV(t, `{}`, in)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	want := `{"id":"1","name":"Ann","note":"multi\nline, with comma"}` + "\n" + `{"id":"2","name":"Bob","note":""}` + "\n"
	if out != want {
		t.Fatalf("stdout %q", out)
	}
}

func TestNoHeaderArrays(t *testing.T) {
	code, out, errb := runCSV(t, `{"header":false,"delimiter":";"}`, "a;b\nc;d\n")
	if code != 0 || out != "[\"a\",\"b\"]\n[\"c\",\"d\"]\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
}

func TestColumns(t *testing.T) {
	// columns names the fields; with header true the file's header is
	// skipped.
	code, out, errb := runCSV(t, `{"columns":["x","y"],"delimiter":"\t"}`, "A\tB\n1\t2\n")
	if code != 0 || out != "{\"x\":\"1\",\"y\":\"2\"}\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
	code, out, errb = runCSV(t, `{"columns":["x","y"],"header":false}`, "1,2\n")
	if code != 0 || out != "{\"x\":\"1\",\"y\":\"2\"}\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
}

func TestWrongFieldCountFails(t *testing.T) {
	code, out, errb := runCSV(t, `{}`, "a,b\n1,2\n1,2,3\n")
	if code != 1 || out != "{\"a\":\"1\",\"b\":\"2\"}\n" || !strings.Contains(errb, "line 3") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"two-char delimiter": `{"delimiter":",,"}`,
		"quote delimiter":    `{"delimiter":"\""}`,
		"newline delimiter":  `{"delimiter":"\n"}`,
		"duplicate columns":  `{"columns":["a","a"]}`,
		"unknown key":        `{"delimeter":","}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runCSV(t, cfg, "a\n"); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
	if code, _, errb := runCSV(t, `{}`, "a,a\n1,2\n"); code != 1 || !strings.Contains(errb, "duplicate") {
		t.Fatalf("duplicate header: exit %d: %s", code, errb)
	}
}

func TestPassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	cfg := rilltest.Config(t, `{}`)
	pr, pw := io.Pipe()
	var out, errb rilltest.Buffer
	exit := make(chan int, 1)
	go func() { exit <- run(context.Background(), cfg, pr, &out, &errb) }()
	pw.Write([]byte("a\n1\n"))
	deadline := time.Now().Add(5 * time.Second)
	for out.String() != "{\"a\":\"1\"}\n" {
		if time.Now().After(deadline) {
			t.Fatalf("row held back: %q %q", out.String(), errb.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	pw.Close()
	if code := <-exit; code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
}
