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

func runMap(t *testing.T, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), strings.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestMap(t *testing.T) {
	cfg := `{"fields":{"id":"user.id","city":"user.address.city","first":"tags.0","big":"n","missing":"user.nope","all":"user.address"}}`
	in := `{"user":{"id":7,"address":{"city":"Kyiv","zip":"01001"}},"tags":["a","b"],"n":12345678901234567890}` + "\n" +
		`{"user":{"id":"x"}}`
	code, out, errb := runMap(t, cfg, in)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	// Fields in config order; numbers exactly as written; missing is null.
	want := `{"id":7,"city":"Kyiv","first":"a","big":12345678901234567890,"missing":null,"all":{"city":"Kyiv","zip":"01001"}}` + "\n" +
		`{"id":"x","city":null,"first":null,"big":null,"missing":null,"all":null}` + "\n"
	if out != want {
		t.Fatalf("stdout\n%s\nwant\n%s", out, want)
	}
}

func TestMapNotJSONFails(t *testing.T) {
	code, out, errb := runMap(t, `{"fields":{"a":"a"}}`, "{\"a\":1}\nnot json\n")
	if code != 1 || out != "{\"a\":1}\n" || !strings.Contains(errb, "line 2") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestMapBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"no fields":   `{}`,
		"empty":       `{"fields":{}}`,
		"empty path":  `{"fields":{"a":""}}`,
		"bad path":    `{"fields":{"a":"x..y"}}`,
		"not string":  `{"fields":{"a":1}}`,
		"duplicate":   `{"fields":{"a":"x","a":"y"}}`,
		"unknown key": `{"fields":{"a":"x"},"field":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runMap(t, cfg, ""); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}

func TestMapPassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	cfg := rilltest.Config(t, `{"fields":{"a":"a"}}`)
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
