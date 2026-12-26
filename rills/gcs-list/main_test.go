package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/rilltest"
)

func runList(t *testing.T, cfg string) (int, []map[string]any, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), rilltest.Config(t, cfg), &out, &errb)
	var rows []map[string]any
	for _, l := range strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("row %q: %v", l, err)
		}
		rows = append(rows, m)
	}
	return code, rows, errb.String()
}

func TestListPagesAndPrefix(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/in/a": "1", "b/in/b": "22", "b/in/c": "333", "b/in/d/e": "4", "b/out/x": "5"})
	code, rows, errb := runList(t, `{"bucket":"b","prefix":"in/"}`)
	if code != 0 || len(rows) != 4 {
		t.Fatalf("exit %d, rows %v: %s", code, rows, errb)
	}
	r := rows[2]
	if r["bucket"] != "b" || r["name"] != "in/c" || r["size"] != float64(3) || r["url"] != "gs://b/in/c" || r["updated"] == nil {
		t.Fatalf("row %v", r)
	}
}

func TestListDelimiter(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/in/a": "1", "b/in/d/e": "4", "b/in/f/g": "4"})
	code, rows, errb := runList(t, `{"bucket":"b","prefix":"in/","delimiter":"/"}`)
	if code != 0 || len(rows) != 3 {
		t.Fatalf("exit %d, rows %v: %s", code, rows, errb)
	}
	if rows[0]["name"] != "in/a" || rows[1]["prefix"] != "in/d/" || rows[2]["prefix"] != "in/f/" {
		t.Fatalf("rows %v", rows)
	}
}

func TestListMissingBucketFails(t *testing.T) {
	gcsfake.New(t, nil)
	if code, _, errb := runList(t, `{"bucket":"nope"}`); code != 1 || !strings.Contains(errb, "nope") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestBadConfig(t *testing.T) {
	gcsfake.New(t, nil)
	for name, cfg := range map[string]string{
		"no bucket":   `{}`,
		"unknown key": `{"bucket":"b","prefx":"a"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runList(t, cfg); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}
