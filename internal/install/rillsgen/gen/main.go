// Command gen writes internal/install/rills.json from rills/*/descriptor.json
// (package rillsgen). It runs from anywhere in the repository; `go generate
// ./internal/install` runs it.
package main

import (
	"fmt"
	"os"
	"path/filepath"

	"runnel.stream/runnel/internal/install/rillsgen"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "rillsgen:", err)
		os.Exit(1)
	}
}

func run() error {
	wd, err := os.Getwd()
	if err != nil {
		return err
	}
	root, err := rillsgen.Root(wd)
	if err != nil {
		return err
	}
	b, err := rillsgen.Render(root)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, rillsgen.Out), b, 0o644)
}
