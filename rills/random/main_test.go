package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, s string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRandomLinesCount(t *testing.T) {
	var out, errb bytes.Buffer
	code := run(context.Background(), writeConfig(t, `{"mode":"lines","count":5}`), &out, &errb)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 5 || !strings.HasSuffix(out.String(), "\n") {
		t.Fatalf("got %d lines: %q", len(lines), out.String())
	}
	if lines[0] == lines[1] {
		t.Fatalf("lines are not random: %q", lines)
	}
}

func TestRandomBytesCount(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), writeConfig(t, `{"mode":"bytes","count":100000}`), &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if out.Len() != 100000 {
		t.Fatalf("got %d bytes", out.Len())
	}
}

func TestRandomRate(t *testing.T) {
	var out, errb bytes.Buffer
	start := time.Now()
	if code := run(context.Background(), writeConfig(t, `{"mode":"lines","count":6,"rate":"20/s"}`), &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if el := time.Since(start); el < 200*time.Millisecond {
		t.Fatalf("6 lines at 20/s took %v, want at least 250ms", el)
	}
}

func TestRandomUntilStopped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var out, errb bytes.Buffer
	if code := run(ctx, writeConfig(t, `{"mode":"lines","rate":"1000/s"}`), &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if out.Len() == 0 {
		t.Fatal("wrote nothing before stop")
	}
}

func TestRandomBadConfig(t *testing.T) {
	for _, cfg := range []string{`{}`, `{"mode":"words"}`, `{"mode":"lines","count":-1}`, `{"mode":"lines","rate":"fast"}`, `{"mode":"lines","rate":"0/s"}`} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), writeConfig(t, cfg), &out, &errb); code != 1 {
			t.Errorf("%s: exit %d, want 1", cfg, code)
		}
	}
}
