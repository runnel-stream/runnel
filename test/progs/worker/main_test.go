package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	calls := filepath.Join(t.TempDir(), "calls")
	var out, ctl bytes.Buffer
	if code := run([]string{"-calls", calls}, strings.NewReader("ab\ncd\n"), &out, &ctl); code != 0 {
		t.Fatalf("exit %d: %s", code, ctl.String())
	}
	if out.String() != "AB\nCD\n" {
		t.Fatalf("output %q", out.String())
	}
	if got, _ := os.ReadFile(calls); string(got) != "ab\ncd\n" {
		t.Fatalf("calls %q", got)
	}
	if want := `{"runnel":"ready"}` + "\n" + `{"runnel":"batch","in":{"lines":2},"out":{"bytes":6}}` + "\n"; ctl.String() != want {
		t.Fatalf("control %q, want %q", ctl.String(), want)
	}
}

func TestFailLine(t *testing.T) {
	calls := filepath.Join(t.TempDir(), "calls")
	var out, ctl bytes.Buffer
	if code := run([]string{"-calls", calls, "-fail-line", "cd"}, strings.NewReader("ab\ncd\nef\n"), &out, &ctl); code != 3 {
		t.Fatalf("exit %d, want 3", code)
	}
	if got, _ := os.ReadFile(calls); string(got) != "ab\n" {
		t.Fatalf("calls %q", got)
	}
}

// TestNoReadyAndFailBeforeReady: -no-ready acknowledges as the SDK does,
// without the ready message; -fail-before-ready exits with its code before
// reading anything or saying ready.
func TestNoReadyAndFailBeforeReady(t *testing.T) {
	calls := filepath.Join(t.TempDir(), "calls")
	var out, ctl bytes.Buffer
	if code := run([]string{"-calls", calls, "-no-ready"}, strings.NewReader("ab\ncd\n"), &out, &ctl); code != 0 {
		t.Fatalf("exit %d: %s", code, ctl.String())
	}
	if out.String() != "AB\nCD\n" {
		t.Fatalf("output %q", out.String())
	}
	if want := `{"runnel":"batch","in":{"lines":2},"out":{"bytes":6}}` + "\n"; ctl.String() != want {
		t.Fatalf("control %q, want %q", ctl.String(), want)
	}
	out.Reset()
	ctl.Reset()
	if code := run([]string{"-calls", calls, "-fail-before-ready", "7"}, strings.NewReader("x\n"), &out, &ctl); code != 7 {
		t.Fatalf("exit %d, want 7", code)
	}
	if strings.Contains(ctl.String(), `"ready"`) || out.Len() != 0 {
		t.Fatalf("control %q, output %q", ctl.String(), out.String())
	}
}
