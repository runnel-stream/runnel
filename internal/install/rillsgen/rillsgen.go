// Package rillsgen renders internal/install/rills.json, the starter rills
// `runnel install` knows, from the descriptors under rills/: each
// rills/<dir>/descriptor.json gives a name (the directory's when it has
// none) and the version `make rills` tags its image with. No image is
// built or read. Run `go generate ./internal/install` after changing a
// descriptor; a test of package install fails while the file is stale.
package rillsgen

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"runnel.stream/runnel/internal/rills"
)

// Out is the generated file, relative to the repository root.
const Out = "internal/install/rills.json"

// Render returns the contents of Out for the repository at root: a JSON
// object of rill name to version, keys sorted, ending in a newline.
func Render(root string) ([]byte, error) {
	paths, err := filepath.Glob(filepath.Join(root, "rills", "*", "descriptor.json"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no rills/*/descriptor.json under %s", root)
	}
	sort.Strings(paths)
	out := map[string]string{}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var d struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		}
		if err := json.Unmarshal(raw, &d); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		if d.Name == "" {
			d.Name = filepath.Base(filepath.Dir(p))
		}
		if _, ok := rills.ParseVersion(d.Version); !ok {
			return nil, fmt.Errorf("%s: version %q is not semver", p, d.Version)
		}
		if _, dup := out[d.Name]; dup {
			return nil, fmt.Errorf("%s: rill %s named twice", p, d.Name)
		}
		out[d.Name] = d.Version
	}
	b, err := json.MarshalIndent(out, "", "  ") // map keys sorted
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

// Root is the repository root: dir or the nearest parent holding go.mod.
func Root(dir string) (string, error) {
	for d := dir; ; {
		if _, err := os.Stat(filepath.Join(d, "go.mod")); err == nil {
			return d, nil
		}
		parent := filepath.Dir(d)
		if parent == d {
			return "", fmt.Errorf("no go.mod above %s", dir)
		}
		d = parent
	}
}

// Stale reports whether Out under root differs from fresh.
func Stale(root string, fresh []byte) (bool, error) {
	cur, err := os.ReadFile(filepath.Join(root, Out))
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return !bytes.Equal(cur, fresh), nil
}
