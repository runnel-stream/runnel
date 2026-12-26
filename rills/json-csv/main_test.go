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

func TestColumnsFromFirstRow(t *testing.T) {
	in := `{"b":"x,y","a":1.50,"c":null,"d":true,"e":{"k":[1, 2]}}` + "\n" +
		`{"a":2,"z":"dropped","b":"say \"hi\""}` + "\n"
	code, out, errb := runCSV(t, `{}`, in)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	want := "b,a,c,d,e\n\"x,y\",1.50,,true,\"{\"\"k\"\":[1,2]}\"\n\"say \"\"hi\"\"\",2,,,\n"
	if out != want {
		t.Fatalf("stdout\n%s\nwant\n%s", out, want)
	}
	if !strings.Contains(errb, "z") {
		t.Fatalf("dropped field not logged: %q", errb)
	}
}

func TestColumnsAndNoHeader(t *testing.T) {
	code, out, errb := runCSV(t, `{"columns":["a","b"],"header":false,"delimiter":";"}`, `{"b":2,"a":1}`+"\n")
	if code != 0 || out != "1;2\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
}

func TestNotObjectFails(t *testing.T) {
	code, _, errb := runCSV(t, `{}`, "{\"a\":1}\n[1,2]\n")
	if code != 1 || !strings.Contains(errb, "line 2") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestEmptyInputNoHeader(t *testing.T) {
	code, out, _ := runCSV(t, `{}`, "")
	if code != 0 || out != "" {
		t.Fatalf("exit %d, stdout %q", code, out)
	}
	code, out, _ = runCSV(t, `{"columns":["a"]}`, "")
	if code != 0 || out != "a\n" {
		t.Fatalf("columns given: exit %d, stdout %q", code, out)
	}
}

func TestBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"two-char delimiter": `{"delimiter":"ab"}`,
		"duplicate columns":  `{"columns":["a","a"]}`,
		"unknown key":        `{"column":["a"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runCSV(t, cfg, ""); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}

func TestPassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	cfg := rilltest.Config(t, `{}`)
	pr, pw := io.Pipe()
	var out, errb rilltest.Buffer
	exit := make(chan int, 1)
	go func() { exit <- run(context.Background(), cfg, pr, &out, &errb) }()
	pw.Write([]byte("{\"a\":1}\n"))
	deadline := time.Now().Add(5 * time.Second)
	for out.String() != "a\n1\n" {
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
