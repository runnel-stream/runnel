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

func runDedupe(t *testing.T, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), strings.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestDedupe(t *testing.T) {
	big := `{"id":1,"text":"` + strings.Repeat("x", 1<<20) + `"}` + "\n"
	for name, c := range map[string]struct{ cfg, in, want, log string }{
		"whole line": {`{}`, "b\na\nb\n{\"a\":1}\n{\"a\": 1}\na\n\n\n", "b\na\n{\"a\":1}\n{\"a\": 1}\n\n", "dedupe: read 8 rows, wrote 5, dropped 3\n"},
		// Spaces, field order, escapes and large numbers stay as they were.
		"unchanged": {`{"keys":["id"]}`,
			"{ \"b\":\"\\u00e9<&>\",  \"id\" : 1, \"a\":12345678901234567890 }\r\n{\"id\":1}\n{\"id\":2.50}\n",
			"{ \"b\":\"\\u00e9<&>\",  \"id\" : 1, \"a\":12345678901234567890 }\r\n{\"id\":2.50}\n",
			"dedupe: read 3 rows, wrote 2, dropped 1\n"},
		"two keys, deep": {`{"keys":["user.id","tags.0"]}`,
			`{"user":{"id":7},"tags":["a","b"]}` + "\n" + `{"user":{"id":7},"tags":["b"]}` + "\n" + `{"user":{"id":7,"x":1},"tags":["a"]}` + "\n",
			`{"user":{"id":7},"tags":["a","b"]}` + "\n" + `{"user":{"id":7},"tags":["b"]}` + "\n",
			"dedupe: read 3 rows, wrote 2, dropped 1\n"},
		"as written": {`{"keys":["v"]}`,
			"{\"v\":1}\n{\"v\":1.0}\n{\"v\":\"1\"}\n{\"v\":9007199254740993}\n{\"v\":9007199254740992}\n{\"v\":\"\u00e9\"}\n{\"v\":\"\\u00e9\"}\n{\"v\":{\"a\":1,\"b\":2}}\n{\"v\":{\"b\":2,\"a\":1}}\n",
			"{\"v\":1}\n{\"v\":1.0}\n{\"v\":\"1\"}\n{\"v\":9007199254740993}\n{\"v\":9007199254740992}\n{\"v\":\"\u00e9\"}\n{\"v\":\"\\u00e9\"}\n{\"v\":{\"a\":1,\"b\":2}}\n{\"v\":{\"b\":2,\"a\":1}}\n",
			"dedupe: read 9 rows, wrote 9, dropped 0\n"},
		"spaces between tokens": {`{"keys":["v"]}`, "{\"v\":{\"a\":[1,2]}}\n{\"v\": { \"a\": [1, 2] } }\n", "{\"v\":{\"a\":[1,2]}}\n", "dedupe: read 2 rows, wrote 1, dropped 1\n"},
		"missing is null":       {`{"keys":["a.b"]}`, "{\"a\":{\"b\":null}}\n{}\n{\"a\":3}\n[1]\n5\nnull\n{\"a\":{\"b\":\"null\"}}\n", "{\"a\":{\"b\":null}}\n{\"a\":{\"b\":\"null\"}}\n", "dedupe: read 7 rows, wrote 2, dropped 5\n"},
		"values do not run together": {`{"keys":["a","b"]}`, "{\"a\":1,\"b\":12}\n{\"a\":11,\"b\":2}\n{\"a\":\"x\"}\n{\"b\":\"x\"}\n",
			"{\"a\":1,\"b\":12}\n{\"a\":11,\"b\":2}\n{\"a\":\"x\"}\n{\"b\":\"x\"}\n", "dedupe: read 4 rows, wrote 4, dropped 0\n"},
		"last line without LF": {`{}`, "1\n2\n1", "1\n2\n", "dedupe: read 3 rows, wrote 2, dropped 1\n"},
		"a large line":         {`{"keys":["text"]}`, big + big + "{}\n", big + "{}\n", "dedupe: read 3 rows, wrote 2, dropped 1\n"},
		"empty input":          {`{"keys":["a"]}`, "", "", "dedupe: read 0 rows, wrote 0, dropped 0\n"},
		"as many as maxKeys":   {`{"maxKeys":2}`, "1\n2\n1\n2\n", "1\n2\n", "dedupe: read 4 rows, wrote 2, dropped 2\n"},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runDedupe(t, c.cfg, c.in)
			if code != 0 || out != c.want || errb != c.log {
				t.Fatalf("exit %d, stderr %q, want %q, stdout\n%.300s\nwant\n%.300s", code, errb, c.log, out, c.want)
			}
		})
	}
}

func TestDedupeMaxKeysFails(t *testing.T) {
	code, out, errb := runDedupe(t, `{"keys":["id"],"maxKeys":2}`, "{\"id\":1}\n{\"id\":2}\n{\"id\":1}\n{\"id\":3}\n{\"id\":4}\n")
	if code != 1 || out != "{\"id\":1}\n{\"id\":2}\n" {
		t.Fatalf("exit %d, stdout %q", code, out)
	}
	if !strings.Contains(errb, "line 4: more than 2 distinct keys, the config's maxKeys") || strings.Contains(errb, "rows") {
		t.Fatalf("stderr %q", errb)
	}
}

func TestDedupeNotJSONFails(t *testing.T) {
	for name, line := range map[string]string{"text": "not json", "empty": "", "two values": `{"a":2} {"a":3}`, "cut short": `{"a":`} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runDedupe(t, `{"keys":["a"]}`, "{\"a\":1}\n"+line+"\n")
			if code != 1 || out != "{\"a\":1}\n" || !strings.Contains(errb, "line 2: not JSON") {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
			}
		})
	}
}

func TestDedupeBadConfig(t *testing.T) {
	for name, c := range map[string]struct{ cfg, msg string }{
		"no paths":         {`{"keys":[]}`, "keys is empty"},
		"empty path":       {`{"keys":["a",""]}`, "keys[1]: the path is empty"},
		"bad path":         {`{"keys":["x..y"]}`, `keys[0]: path "x..y" has an empty step`},
		"path twice":       {`{"keys":["a","a"]}`, `"a" is given twice`},
		"path no text":     {`{"keys":[1]}`, "keys"},
		"keys no list":     {`{"keys":"a"}`, "keys"},
		"maxKeys 0":        {`{"maxKeys":0}`, "maxKeys is 0, want 1 to 100000000"},
		"maxKeys below 0":  {`{"maxKeys":-1}`, "maxKeys is -1"},
		"maxKeys too many": {`{"maxKeys":100000001}`, "maxKeys is 100000001"},
		"maxKeys no int":   {`{"maxKeys":1.5}`, "maxKeys"},
		"unknown key":      {`{"key":["a"]}`, `"key"`},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runDedupe(t, c.cfg, "1\n")
			if code != 1 || out != "" || !strings.Contains(errb, c.msg) {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
			}
		})
	}
}

func TestDedupePassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	cfg := rilltest.Config(t, `{"keys":["a"]}`)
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
