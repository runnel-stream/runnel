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

func runSplit(t *testing.T, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), strings.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestSplit(t *testing.T) {
	for name, c := range map[string]struct{ cfg, in, want string }{
		"path": {`{"path":"items"}`,
			`{"items":[{"id":1,"big":12345678901234567890},{"id":2}],"next":null}` + "\n" + `{"items":[]}` + "\n" + `{"items":["a",3,null,[1]]}`,
			`{"id":1,"big":12345678901234567890}` + "\n" + `{"id":2}` + "\n" + `"a"` + "\n3\nnull\n[1]\n"},
		"the value itself": {`{}`, "[{\"a\":1},\n {\"a\":2}]\n[]", "{\"a\":1}\n{\"a\":2}\n"},
		// One answer of an API, written over many lines.
		"over many lines": {`{"path":"data.rows"}`, "{\n  \"data\": {\n    \"rows\": [\n      {\"b\": 1, \"a\": \"x y\"},\n      {\"b\": 2}\n    ]\n  }\n}\n",
			"{\"b\":1,\"a\":\"x y\"}\n{\"b\":2}\n"},
		"index in the path": {`{"path":"pages.1"}`, `{"pages":[[1],[2,3]]}`, "2\n3\n"},
		"with": {`{"path":"lines","with":{"order_id":"id","city":"customer.city","gone":"nope"}}`,
			`{"id":7,"customer":{"city":"Kyiv"},"lines":[{"sku":"a","qty":2},{}]}`,
			`{"sku":"a","qty":2,"order_id":7,"city":"Kyiv","gone":null}` + "\n" + `{"order_id":7,"city":"Kyiv","gone":null}` + "\n"},
		"missing skip": {`{"path":"items","missing":"skip"}`, `{"items":[1]}` + "\n" + `{}` + "\n" + `{"items":null}` + "\n" + `{"items":[2]}`, "1\n2\n"},
		"html kept":    {`{}`, `["<a>&"]`, "\"<a>&\"\n"},
		"no input":     {`{"path":"x"}`, "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runSplit(t, c.cfg, c.in)
			if code != 0 || out != c.want {
				t.Fatalf("exit %d, stderr %q, stdout\n%s\nwant\n%s", code, errb, out, c.want)
			}
		})
	}
}

func TestSplitFails(t *testing.T) {
	for name, c := range map[string]struct{ cfg, in, out, msg string }{
		"not there":       {`{"path":"items"}`, `{"items":[1]}` + "\n" + `{"other":[2]}`, "1\n", "value 2: items is not there or null"},
		"null":            {`{"path":"items"}`, `{"items":null}`, "", "value 1: items is not there or null"},
		"not an array":    {`{"path":"items"}`, `{"items":{"a":1}}`, "", "value 1: items is not an array"},
		"skip, not array": {`{"path":"items","missing":"skip"}`, `{"items":"x"}`, "", "is not an array"},
		"value no array":  {`{}`, `{"a":1}`, "", "value 1: the value is not an array"},
		"not JSON":        {`{}`, "[1]\nnot json\n", "1\n", "value 2: not JSON"},
		"cut short":       {`{}`, `[1,`, "", "value 1: not JSON"},
		"with, no object": {`{"path":"l","with":{"id":"id"}}`, `{"id":1,"l":[{"a":1},2]}`, "{\"a\":1,\"id\":1}\n", "element 1 of l is not an object"},
		"with, clash":     {`{"path":"l","with":{"id":"id"}}`, `{"id":1,"l":[{"id":9}]}`, "", `has a field "id" already`},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runSplit(t, c.cfg, c.in)
			if code != 1 || out != c.out || !strings.Contains(errb, c.msg) {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
			}
		})
	}
}

func TestSplitBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"bad path":       `{"path":"x..y"}`,
		"path no text":   `{"path":1}`,
		"missing":        `{"missing":"null"}`,
		"with path":      `{"with":{"a":""}}`,
		"with no text":   `{"with":{"a":1}}`,
		"with twice":     `{"with":{"a":"x","a":"y"}}`,
		"with no object": `{"with":["a"]}`,
		"unknown key":    `{"paths":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runSplit(t, cfg, ""); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}

func TestSplitPassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	cfg := rilltest.Config(t, `{"path":"items"}`)
	pr, pw := io.Pipe()
	var out, errb rilltest.Buffer
	exit := make(chan int, 1)
	go func() { exit <- run(context.Background(), cfg, pr, &out, &errb) }()
	pw.Write([]byte("{\"items\":[1,2]}\n"))
	deadline := time.Now().Add(5 * time.Second)
	for out.String() != "1\n2\n" {
		if time.Now().After(deadline) {
			t.Fatalf("rows held back: %q", out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	pw.Close()
	if code := <-exit; code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
}
