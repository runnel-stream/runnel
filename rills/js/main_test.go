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

func runJS(t *testing.T, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), strings.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestTransformRow(t *testing.T) {
	cfg := `{"code":"function transform(row) {\n if (row.skip) return null;\n if (row.many) return [{n: 1}, {n: 2}];\n if (typeof row === 'string') return row.toUpperCase();\n row.double = row.n * 2;\n return row;\n}"}`
	in := "{\"n\":2}\n{\"skip\":true}\n{\"many\":true}\nhello\n{\"n\":3}"
	code, out, errb := runJS(t, cfg, in)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	want := "{\"n\":2,\"double\":4}\n{\"n\":1}\n{\"n\":2}\nHELLO\n{\"n\":3,\"double\":6}\n"
	if out != want {
		t.Fatalf("stdout %q\nwant   %q", out, want)
	}
}

func TestProcessLines(t *testing.T) {
	cfg := `{"code":"var total = 0;\nfunction process(lines) {\n var out = [];\n for (var i = 0; i < lines.length; i++) { total++; out.push(total + ':' + lines[i]); }\n return out;\n}"}`
	code, out, errb := runJS(t, cfg, "a\nb\nc\n")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if out != "1:a\n2:b\n3:c\n" {
		t.Fatalf("stdout %q", out)
	}
}

func TestThrowFailsWithLineNumber(t *testing.T) {
	cfg := `{"code":"function transform(row) { if (row.n == 2) throw new Error('bad row'); return row; }"}`
	code, out, errb := runJS(t, cfg, "{\"n\":1}\n{\"n\":2}\n")
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
	if out != "{\"n\":1}\n" {
		t.Fatalf("stdout %q", out)
	}
	if !strings.Contains(errb, "line 2") || !strings.Contains(errb, "bad row") {
		t.Fatalf("stderr %q", errb)
	}
}

func TestBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"no code":      `{}`,
		"syntax":       `{"code":"function transform(row) {"}`,
		"no function":  `{"code":"var x = 1;"}`,
		"both":         `{"code":"function transform(r){return r} function process(l){return l}"}`,
		"not function": `{"code":"var transform = 3;"}`,
		"bad timeout":  `{"code":"function transform(r){return r}","timeoutMs":-1}`,
		"unknown key":  `{"code":"function transform(r){return r}","cod":""}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runJS(t, cfg, ""); code != 1 {
				t.Fatalf("exit %d, want 1: %s", code, errb)
			}
		})
	}
}

func TestTimeout(t *testing.T) {
	cfg := `{"code":"function transform(r){ while(true){} }","timeoutMs":50}`
	start := time.Now()
	code, _, errb := runJS(t, cfg, "1\n")
	if code != 1 || !strings.Contains(errb, "timed out") {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("too slow")
	}
}

func TestTopLevelLoopTimesOut(t *testing.T) {
	code, _, errb := runJS(t, `{"code":"while(true){} function transform(r){return r}","timeoutMs":50}`, "")
	if code != 1 || !strings.Contains(errb, "timed out") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestPassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	for _, fn := range []string{
		"function transform(r){return r}",
		"function process(l){return l}",
	} {
		cfg := rilltest.Config(t, `{"code":"`+fn+`"}`)
		pr, pw := io.Pipe()
		var out, errb rilltest.Buffer
		exit := make(chan int, 1)
		go func() { exit <- run(context.Background(), cfg, pr, &out, &errb) }()
		pw.Write([]byte("{\"n\":1}\n"))
		deadline := time.Now().Add(5 * time.Second)
		for out.String() != "{\"n\":1}\n" {
			if time.Now().After(deadline) {
				t.Fatalf("%s: row held back: %q %q", fn, out.String(), errb.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
		pw.Close()
		if code := <-exit; code != 0 {
			t.Fatalf("exit %d: %s", code, errb.String())
		}
	}
}

func TestStopInterrupts(t *testing.T) {
	cfg := rilltest.Config(t, `{"code":"function transform(r){ while(true){} }","timeoutMs":60000}`)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var out, errb bytes.Buffer
	exit := make(chan int, 1)
	go func() { exit <- run(ctx, cfg, strings.NewReader("1\n"), &out, &errb) }()
	select {
	case code := <-exit:
		if code != 0 {
			t.Fatalf("exit %d: %s", code, errb.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop did not interrupt")
	}
}
