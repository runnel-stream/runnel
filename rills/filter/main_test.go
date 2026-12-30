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

func runFilter(t *testing.T, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), strings.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestFilter(t *testing.T) {
	big := `{"keep":true,"text":"` + strings.Repeat("x", 1<<20) + `"}` + "\n"
	for name, c := range map[string]struct{ cfg, in, want, log string }{
		// Spaces, field order, escapes and large numbers stay as they were.
		"unchanged": {`{"where":"row.n > 10"}`,
			"{ \"n\" : 20.0,  \"b\":\"\\u00e9<&>\", \"a\":12345678901234567890 }\n{\"n\":1}\n{\"n\":1e2}\r\n",
			"{ \"n\" : 20.0,  \"b\":\"\\u00e9<&>\", \"a\":12345678901234567890 }\n{\"n\":1e2}\r\n",
			"filter: read 3 rows, kept 2, dropped 1\n"},
		"not JSON": {`{"where":"typeof row === 'string' && row === line && line.startsWith('a')"}`,
			"apple\npear\n\n{\"a\":1}\navocado\n", "apple\navocado\n", "filter: read 5 rows, kept 2, dropped 3\n"},
		"line is the text":      {`{"where":"line.includes('9007199254740993')"}`, "{\"id\":9007199254740993}\n{\"id\":9007199254740992}\n", "{\"id\":9007199254740993}\n", "filter: read 2 rows, kept 1, dropped 1\n"},
		"values taken as true":  {`{"where":"row.v"}`, "{\"v\":\"x\"}\n{\"v\":\"\"}\n{\"v\":0}\n{\"v\":2}\n{}\n{\"v\":[]}\n", "{\"v\":\"x\"}\n{\"v\":2}\n{\"v\":[]}\n", "filter: read 6 rows, kept 3, dropped 3\n"},
		"a comment at the end":  {`{"where":"row > 1 // more than one"}`, "1\n2\n", "2\n", "filter: read 2 rows, kept 1, dropped 1\n"},
		"last line without LF":  {`{"where":"true"}`, "1\n2", "1\n2\n", "filter: read 2 rows, kept 2, dropped 0\n"},
		"none kept":             {`{"where":"false"}`, "1\n2\n", "", "filter: read 2 rows, kept 0, dropped 2\n"},
		"a large line":          {`{"where":"row.keep"}`, big + "{}\n" + big, big + big, "filter: read 3 rows, kept 2, dropped 1\n"},
		"empty input":           {`{"where":"row.a.b"}`, "", "", "filter: read 0 rows, kept 0, dropped 0\n"},
		"the longest timeoutMs": {`{"where":"true","timeoutMs":600000}`, "1\n", "1\n", "filter: read 1 rows, kept 1, dropped 0\n"},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runFilter(t, c.cfg, c.in)
			if code != 0 || out != c.want || errb != c.log {
				t.Fatalf("exit %d, stderr %q, want %q, stdout\n%.300s\nwant\n%.300s", code, errb, c.log, out, c.want)
			}
		})
	}
}

func TestFilterThrowsFailsNamingLine(t *testing.T) {
	code, out, errb := runFilter(t, `{"where":"row.user.id > 1"}`, "{\"user\":{\"id\":2}}\n{\"user\":{\"id\":1}}\n{}\n{\"user\":{\"id\":3}}\n")
	if code != 1 || out != "{\"user\":{\"id\":2}}\n" {
		t.Fatalf("exit %d, stdout %q", code, out)
	}
	if !strings.Contains(errb, `filter: line 3: where "row.user.id > 1": TypeError`) || strings.Contains(errb, "rows") {
		t.Fatalf("stderr %q", errb)
	}
}

func TestFilterStrictMode(t *testing.T) {
	code, _, errb := runFilter(t, `{"where":"seen = true"}`, "1\n")
	if code != 1 || !strings.Contains(errb, "line 1") || !strings.Contains(errb, "ReferenceError") {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
}

func TestFilterBadConfig(t *testing.T) {
	for name, c := range map[string]struct{ cfg, msg string }{
		"no where":         {`{}`, "where is required"},
		"empty where":      {`{"where":""}`, "where is required"},
		"where no text":    {`{"where":true}`, "where"},
		"syntax":           {`{"where":"row.("}`, `where "row.("`},
		"a statement":      {`{"where":"return true"}`, `where "return true"`},
		"timeout below 0":  {`{"where":"true","timeoutMs":-1}`, "timeoutMs is -1"},
		"timeout too long": {`{"where":"true","timeoutMs":600001}`, "timeoutMs is 600001"},
		"unknown key":      {`{"where":"true","filter":"true"}`, `"filter"`},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runFilter(t, c.cfg, "1\n")
			if code != 1 || out != "" || !strings.Contains(errb, c.msg) {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
			}
		})
	}
}

func TestFilterTimeout(t *testing.T) {
	start := time.Now()
	code, out, errb := runFilter(t, `{"where":"row === 1 || (function(){while(true){}})()","timeoutMs":50}`, "1\n2\n")
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("took %v", el)
	}
	if code != 1 || out != "1\n" || !strings.Contains(errb, "line 2") || !strings.Contains(errb, "timed out after 50ms") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestFilterStopInterruptsExpression(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	cfg := rilltest.Config(t, `{"where":"(function(){while(true){}})()","timeoutMs":60000}`)
	var out, errb rilltest.Buffer
	exit := make(chan int, 1)
	go func() { exit <- run(ctx, cfg, strings.NewReader("1\n"), &out, &errb) }()
	select {
	case code := <-exit:
		if code != 0 {
			t.Fatalf("stopped filter exit %d: %s", code, errb.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop did not interrupt the expression")
	}
}

func TestFilterPassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	cfg := rilltest.Config(t, `{"where":"row.a"}`)
	pr, pw := io.Pipe()
	var out, errb rilltest.Buffer
	exit := make(chan int, 1)
	go func() { exit <- run(context.Background(), cfg, pr, &out, &errb) }()
	pw.Write([]byte("{\"a\":1}\n"))
	deadline := time.Now().Add(5 * time.Second)
	for out.String() != "{\"a\":1}\n" {
		if time.Now().After(deadline) {
			t.Fatalf("row held back: %q", out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	pw.Close()
	if code := <-exit; code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
}
