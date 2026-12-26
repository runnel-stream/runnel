package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func writeConfig(t *testing.T, s string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestInline(t *testing.T) {
	for _, tc := range []struct{ cfg, want string }{
		{`{"value":{"a": 1, "b":[1, 2]},"repeat":3}`, "{\"a\":1,\"b\":[1,2]}\n{\"a\":1,\"b\":[1,2]}\n{\"a\":1,\"b\":[1,2]}\n"},
		{`{"value":"hello"}`, "hello\n"},
		{`{"value":"a\nb\n","repeat":2}`, "a\nb\na\nb\n"},
		{`{"value":42,"repeat":0}`, ""},
	} {
		var out, errb bytes.Buffer
		if code := run(writeConfig(t, tc.cfg), &out, &errb); code != 0 {
			t.Fatalf("%s: exit %d: %s", tc.cfg, code, errb.String())
		}
		if out.String() != tc.want {
			t.Errorf("%s: stdout %q, want %q", tc.cfg, out.String(), tc.want)
		}
	}
}

func TestInlineBadConfig(t *testing.T) {
	for _, cfg := range []string{`{}`, `{"value":1,"repeat":-1}`} {
		var out, errb bytes.Buffer
		if code := run(writeConfig(t, cfg), &out, &errb); code != 1 {
			t.Errorf("%s: exit %d, want 1", cfg, code)
		}
	}
}
