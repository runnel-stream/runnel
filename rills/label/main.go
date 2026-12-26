// Command label prints a rill's descriptor as the value of its image label
// stream.runnel.descriptor: the file <dir>/descriptor.json, checked and
// made compact.
//
//	go run ./rills/label rills/router
//	go run ./rills/label -version rills/router
//
// make rills passes its output to docker build --label; with -version it
// prints only the descriptor's version, the image tag.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/rills"
)

func main() {
	version := flag.Bool("version", false, "print only the descriptor's version")
	flag.Usage = func() { fmt.Fprintln(os.Stderr, "usage: label [-version] <rill directory>") }
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	label, err := Label(flag.Arg(0))
	if err != nil {
		fmt.Fprintf(os.Stderr, "label: %v\n", err)
		os.Exit(1)
	}
	if *version {
		d, _ := pipeline.ParseDescriptor(label) // Label parsed it already
		fmt.Println(d.Version)
		return
	}
	fmt.Println(label)
}

// Label reads dir/descriptor.json and returns it compact, once it parses as
// a descriptor (pipeline.ParseDescriptor), its name is the directory's
// name, its version is a semver release or pre-release without build
// metadata (the image tag make rills gives it), and it has a title, a
// description and docs.
func Label(dir string) (string, error) {
	path := filepath.Join(dir, "descriptor.json")
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	label := buf.String()
	d, err := pipeline.ParseDescriptor(label)
	if err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	if want := filepath.Base(filepath.Clean(dir)); d.Name != want {
		return "", fmt.Errorf("%s: name %q is not the directory's name %q", path, d.Name, want)
	}
	if v, ok := rills.ParseVersion(d.Version); !ok || v.Raw != d.Version {
		return "", fmt.Errorf("%s: version %q is not semver MAJOR.MINOR.PATCH[-PRE] without build metadata", path, d.Version)
	}
	var missing []error
	for _, f := range []struct{ name, value string }{
		{"title", d.Title}, {"description", d.Description}, {"docs", d.Docs},
	} {
		if f.value == "" {
			missing = append(missing, fmt.Errorf("%s: %s is empty", path, f.name))
		}
	}
	if err := errors.Join(missing...); err != nil {
		return "", err
	}
	return label, nil
}
