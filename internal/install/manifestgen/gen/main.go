// Command gen writes the manifests `runnel install` embeds
// (internal/install/manifests) from deploy/, or with -check fails when they
// are stale. Run from the repository root: `make install-manifests`.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"runnel.stream/runnel/internal/install/manifestgen"
)

func main() {
	check := flag.Bool("check", false, "fail when the files differ from a fresh render, write nothing")
	flag.Parse()
	if err := run(*check); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

func run(check bool) error {
	root, err := os.Getwd()
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		return fmt.Errorf("run from the repository root: %w", err)
	}
	files, err := manifestgen.Render(root)
	if err != nil {
		return err
	}
	if check {
		stale, err := manifestgen.Stale(root, files)
		if err != nil {
			return err
		}
		if len(stale) > 0 {
			return fmt.Errorf("%s under %s are stale: run `make install-manifests`", strings.Join(stale, ", "), manifestgen.OutDir)
		}
		return nil
	}
	dir := filepath.Join(root, manifestgen.OutDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range manifestgen.Files {
		if err := os.WriteFile(filepath.Join(dir, name), files[name], 0o644); err != nil {
			return err
		}
	}
	return nil
}
