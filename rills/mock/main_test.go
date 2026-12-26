package main

import (
	"bytes"
	"context"
	"encoding/json"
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

func lines(s string) []string { return strings.Split(strings.TrimSuffix(s, "\n"), "\n") }

func TestMockRowsThenGenerate(t *testing.T) {
	cfg := writeConfig(t, `{"rows":[{"id":"a"},"plain"],"generate":{"count":3,"fields":{"id":"seq","name":"string","n":"int","x":"float","ok":"bool","at":"time"}}}`)
	var out, errb bytes.Buffer
	if code := run(context.Background(), cfg, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	got := lines(out.String())
	if len(got) != 5 || got[0] != `{"id":"a"}` || got[1] != "plain" {
		t.Fatalf("stdout %q", out.String())
	}
	for i, l := range got[2:] {
		var row map[string]any
		if err := json.Unmarshal([]byte(l), &row); err != nil {
			t.Fatalf("row %q: %v", l, err)
		}
		if row["id"] != float64(i+1) {
			t.Errorf("row %d id %v", i, row["id"])
		}
		for _, f := range []string{"name", "n", "x", "ok", "at"} {
			if _, ok := row[f]; !ok {
				t.Errorf("row %q lacks %s", l, f)
			}
		}
	}
	// Generated rows are the same on every attempt, so a replay writes the
	// same output again.
	var again bytes.Buffer
	run(context.Background(), cfg, &again, &errb)
	if again.String() != out.String() {
		t.Fatalf("second run differs:\n%s\n%s", out.String(), again.String())
	}
}

func TestMockFailAfter(t *testing.T) {
	cfg := writeConfig(t, `{"generate":{"count":10,"fields":{"id":"seq"}},"failAfter":2,"exitCode":7}`)
	var out, errb bytes.Buffer
	if code := run(context.Background(), cfg, &out, &errb); code != 7 {
		t.Fatalf("exit %d, want 7", code)
	}
	if out.String() != "{\"id\":1}\n{\"id\":2}\n" {
		t.Fatalf("stdout %q", out.String())
	}
}

func TestMockFailAfterDefaultExitCode(t *testing.T) {
	cfg := writeConfig(t, `{"rows":[1,2,3],"failAfter":1}`)
	var out, errb bytes.Buffer
	if code := run(context.Background(), cfg, &out, &errb); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if out.String() != "1\n" {
		t.Fatalf("stdout %q", out.String())
	}
}

func TestMockExitCodeAtEnd(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), writeConfig(t, `{"rows":[1,2],"exitCode":3}`), &out, &errb); code != 3 {
		t.Fatalf("exit %d, want 3", code)
	}
	if out.String() != "1\n2\n" {
		t.Fatalf("stdout %q", out.String())
	}
}

func TestMockDelay(t *testing.T) {
	var out, errb bytes.Buffer
	start := time.Now()
	run(context.Background(), writeConfig(t, `{"rows":[1,2,3],"delayMs":50}`), &out, &errb)
	if el := time.Since(start); el < 100*time.Millisecond {
		t.Fatalf("took %v", el)
	}
}

func TestMockBadConfig(t *testing.T) {
	for _, cfg := range []string{
		`{"generate":{"count":1,"fields":{"a":"color"}}}`,
		`{"generate":{"count":-1,"fields":{}}}`,
		`{"failAfter":-1}`,
		`{"delayMs":-5}`,
		`{"exitCode":300}`,
	} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), writeConfig(t, cfg), &out, &errb); code != 1 {
			t.Errorf("%s: exit %d, want 1", cfg, code)
		}
	}
}
