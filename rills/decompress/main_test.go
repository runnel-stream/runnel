package main

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const text = "line one\nline two\n"

func gz(t *testing.T, s string) []byte {
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	w.Write([]byte(s))
	w.Close()
	return b.Bytes()
}

func zl(t *testing.T, s string) []byte {
	var b bytes.Buffer
	w := zlib.NewWriter(&b)
	w.Write([]byte(s))
	w.Close()
	return b.Bytes()
}

func zp(t *testing.T, files ...string) []byte {
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	for i := 0; i < len(files); i += 2 {
		f, err := w.Create(files[i])
		if err != nil {
			t.Fatal(err)
		}
		f.Write([]byte(files[i+1]))
	}
	w.Close()
	return b.Bytes()
}

func runD(t *testing.T, cfg string, in []byte) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), bytes.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestAutodetect(t *testing.T) {
	two := append(gz(t, "a\n"), gz(t, "b\n")...)
	for name, tc := range map[string]struct {
		in   []byte
		want string
	}{
		"gzip":             {gz(t, text), text},
		"gzip multistream": {two, "a\nb\n"},
		"zlib":             {zl(t, text), text},
		"zip first file":   {zp(t, "dir/", "", "first.txt", text, "second.txt", "no"), text},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runD(t, `{}`, tc.in)
			if code != 0 || out != tc.want {
				t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
			}
		})
	}
}

func TestFormatForced(t *testing.T) {
	code, out, errb := runD(t, `{"format":"gzip"}`, gz(t, text))
	if code != 0 || out != text {
		t.Fatalf("exit %d, stdout %q: %s", code, out, errb)
	}
	code, _, errb = runD(t, `{"format":"zlib"}`, gz(t, text))
	if code != 1 {
		t.Fatalf("gzip read as zlib: exit %d: %s", code, errb)
	}
}

func TestUnknownInputFails(t *testing.T) {
	code, out, errb := runD(t, `{}`, []byte("plain text\n"))
	if code != 1 || out != "" || !strings.Contains(errb, "not gzip, zlib or zip") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	code, _, _ = runD(t, `{}`, nil)
	if code != 1 {
		t.Fatalf("empty input: exit %d", code)
	}
}

func TestTruncatedFails(t *testing.T) {
	b := gz(t, strings.Repeat("x", 10000))
	code, _, _ := runD(t, `{}`, b[:len(b)-10])
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
}

func TestEmptyZipFails(t *testing.T) {
	code, _, errb := runD(t, `{}`, zp(t, "dir/", ""))
	if code != 1 || !strings.Contains(errb, "no file") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestBadConfig(t *testing.T) {
	if code, _, _ := runD(t, `{"format":"bzip2"}`, gz(t, text)); code != 1 {
		t.Fatalf("exit %d", code)
	}
}
