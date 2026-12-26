package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"runnel.stream/runnel/internal/pipeline"
)

// The basics runnel install installs.
var basics = []string{"router", "devnull", "random", "inline", "mock"}

func rillDirs(t *testing.T) []string {
	t.Helper()
	m, err := filepath.Glob("../*/descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	var dirs []string
	for _, f := range m {
		dirs = append(dirs, filepath.Dir(f))
	}
	return dirs
}

func TestDescriptorsValid(t *testing.T) {
	dirs := rillDirs(t)
	seen := map[string]bool{}
	for _, dir := range dirs {
		seen[filepath.Base(dir)] = true
		t.Run(filepath.Base(dir), func(t *testing.T) {
			label, err := Label(dir)
			if err != nil {
				t.Fatal(err)
			}
			if strings.ContainsAny(label, "\n") {
				t.Errorf("label is not compact")
			}
			d, err := pipeline.ParseDescriptor(label)
			if err != nil {
				t.Fatal(err)
			}
			if d.Name != filepath.Base(dir) {
				t.Errorf("name %q, want the directory name %q", d.Name, filepath.Base(dir))
			}
			if d.Docs == "" || d.Title == "" || d.Description == "" {
				t.Errorf("title, description and docs must be present")
			}
			if d.Category == "" {
				t.Errorf("category not set")
			}
			if len(d.ConfigSchema) > 0 && !json.Valid(d.ConfigSchema) {
				t.Errorf("configSchema is not JSON")
			}
		})
	}
	for _, b := range basics {
		if !seen[b] {
			t.Errorf("basic rill %s has no descriptor", b)
		}
	}
}

func TestLabelRefuses(t *testing.T) {
	for name, desc := range map[string]string{
		"not semver":   `{"name":"x","version":"latest","category":"source","title":"t","description":"d","docs":"x"}`,
		"build meta":   `{"name":"x","version":"1.0.0+abc","category":"source","title":"t","description":"d","docs":"x"}`,
		"no docs":      `{"name":"x","version":"1.0.0","category":"source","title":"t","description":"d"}`,
		"bad category": `{"name":"x","version":"1.0.0","category":"thing","title":"t","description":"d","docs":"x"}`,
		"wrong name":   `{"name":"y","version":"1.0.0","category":"source","title":"t","description":"d","docs":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "x")
			os.Mkdir(dir, 0o755)
			os.WriteFile(filepath.Join(dir, "descriptor.json"), []byte(desc), 0o600)
			if _, err := Label(dir); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}
