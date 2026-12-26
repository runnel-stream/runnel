package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/rilltest"
)

func runRead(t *testing.T, cfg string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), &out, &errb)
	return code, out.String(), errb.String()
}

func TestReadObjects(t *testing.T) {
	gcsfake.New(t, map[string]string{
		"b/in/2.ndjson": "{\"n\":2}\n", "b/in/1.ndjson": "{\"n\":1}\n", "b/in/": "",
		"b/in/sub/3.ndjson": "{\"n\":3}\n", "b/other": "x", "b/with space": "sp\n",
	})
	for name, tc := range map[string]struct{ cfg, want string }{
		"object":  {`{"bucket":"b","object":"in/1.ndjson"}`, "{\"n\":1}\n"},
		"objects": {`{"bucket":"b","objects":["in/2.ndjson","in/1.ndjson","with space"]}`, "{\"n\":2}\n{\"n\":1}\nsp\n"},
		"prefix":  {`{"bucket":"b","prefix":"in/"}`, "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n"},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runRead(t, tc.cfg)
			if code != 0 || out != tc.want {
				t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
			}
		})
	}
}

func TestMissingObjectFails(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/a": "a\n"})
	code, out, errb := runRead(t, `{"bucket":"b","objects":["a","nope"]}`)
	if code != 1 || out != "a\n" || !strings.Contains(errb, "gs://b/nope") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestEmptyPrefixWarns(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/a": "a\n"})
	code, out, errb := runRead(t, `{"bucket":"b","prefix":"none/"}`)
	if code != 0 || out != "" || !strings.Contains(errb, "no objects") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestBadConfig(t *testing.T) {
	gcsfake.New(t, nil)
	for name, cfg := range map[string]string{
		"no bucket":    `{"object":"a"}`,
		"nothing":      `{"bucket":"b"}`,
		"two":          `{"bucket":"b","object":"a","prefix":"p"}`,
		"empty object": `{"bucket":"b","objects":[""]}`,
		"unknown key":  `{"bucket":"b","object":"a","obj":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runRead(t, cfg); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}
