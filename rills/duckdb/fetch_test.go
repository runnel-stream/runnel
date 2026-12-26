//go:build cgo

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
)

func libraryVersion(t *testing.T) string {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var v string
	if err := db.QueryRow("SELECT library_version FROM pragma_version()").Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func gz(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// An extension for another platform is fetched from the repository's path
// for this DuckDB version and that platform, unpacked where INSTALL would
// put it, and not loaded.
func TestFetchExtensionsOtherPlatform(t *testing.T) {
	v := libraryVersion(t)
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		_, _ = w.Write(gz(t, []byte("extension bytes")))
	}))
	defer srv.Close()
	dir := t.TempDir()
	if err := fetchExtensions(context.Background(), srv.Client(), srv.URL, dir, "testos_testarch"); err != nil {
		t.Fatal(err)
	}
	want := "/" + v + "/testos_testarch/httpfs.duckdb_extension.gz"
	if len(paths) != 1 || paths[0] != want {
		t.Fatalf("requests %v, want [%s]", paths, want)
	}
	p := filepath.Join(dir, v, "testos_testarch", "httpfs.duckdb_extension")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "extension bytes" {
		t.Fatalf("file holds %q", b)
	}
	st, _ := os.Stat(p)
	if st.Mode().Perm() != 0o644 {
		t.Fatalf("mode %v, want 0644", st.Mode().Perm())
	}
	ents, _ := os.ReadDir(filepath.Dir(p))
	if len(ents) != 1 {
		t.Fatalf("directory holds %d entries, want only the extension", len(ents))
	}
}

func TestFetchExtensionsFailures(t *testing.T) {
	cases := map[string]struct {
		handler  http.HandlerFunc
		platform string
		want     string
	}{
		"not found": {func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }, "linux_amd64", "404"},
		"not gzip":  {func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("<html>")) }, "linux_amd64", "not gzip"},
		"empty":     {func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(gz(t, nil)) }, "linux_amd64", "empty file"},
		"platform":  {func(w http.ResponseWriter, r *http.Request) { t.Error("requested") }, "../x", "not a DuckDB platform name"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(c.handler)
			defer srv.Close()
			dir := t.TempDir()
			err := fetchExtensions(context.Background(), srv.Client(), srv.URL, dir, c.platform)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %v, want one holding %q", err, c.want)
			}
			var files int
			_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, _ error) error {
				if d != nil && !d.IsDir() {
					files++
				}
				return nil
			})
			if files != 0 {
				t.Fatalf("%d files left after a failure", files)
			}
		})
	}
}
