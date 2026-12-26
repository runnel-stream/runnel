package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"sigs.k8s.io/yaml"
)

// installPathRE is what packages-install-path may be. dbt renders the value
// as a template: these characters make none, so dbt reads the same path.
var installPathRE = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)

// packagesDir is the folder into which dbt deps installs the project's
// packages, with links resolved. dbt has no option that sets it, so it is
// read as dbt does, from dbt_project.yml.
func packagesDir(project string) (string, error) {
	const key = "packages-install-path"
	b, err := os.ReadFile(filepath.Join(project, "dbt_project.yml"))
	if err != nil {
		return "", errors.New("dbt_project.yml cannot be read")
	}
	// Not a struct: its keys would match in any case.
	var c map[string]any
	if err := yaml.Unmarshal(b, &c); err != nil {
		return "", fmt.Errorf("dbt_project.yml: %s", oneLine(err.Error()))
	}
	path := "dbt_packages"
	if v := c[key]; v != nil {
		path, _ = v.(string)
	}
	if !installPathRE.MatchString(path) || filepath.IsAbs(path) || filepath.Clean(path) == "." ||
		slices.Contains(strings.Split(path, "/"), "..") {
		return "", errors.New("dbt_project.yml: " + key + " must be a plain path in the project: letters, digits and . _ - / only, no .. and no template")
	}
	// The temporary folder's own path may have links.
	if project, err = filepath.EvalSymlinks(project); err != nil {
		return "", err
	}
	return filepath.Join(project, path), nil
}

// checkPackages checks what dbt deps left in top, where no link was before.
// The packages must be in dir. A link outside dir is refused, and so is one in
// it that leads out of top or to nothing. dbt itself makes a link in dir for a
// package that is a folder of the project or, next to it, of the same
// repository: those stay.
func checkPackages(dir, top string) error {
	// dbt makes the folder even when there are no packages.
	if fi, err := os.Lstat(dir); err != nil || !fi.IsDir() {
		return errors.New("dbt deps did not install the packages where packages-install-path in dbt_project.yml says")
	}
	top, err := filepath.EvalSymlinks(top)
	if err != nil {
		return err
	}
	return filepath.WalkDir(top, func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink == 0 {
			return err
		}
		rel, err := filepath.Rel(dir, name)
		if err != nil {
			return err
		}
		if !filepath.IsLocal(rel) {
			if rel, err = filepath.Rel(top, name); err != nil {
				return err
			}
			return fmt.Errorf("dbt deps left a link outside the folder of the packages: %q", rel)
		}
		if to, err := filepath.EvalSymlinks(name); err == nil {
			if at, err := filepath.Rel(top, to); err == nil && filepath.IsLocal(at) {
				return nil
			}
		}
		pkg, link, within := strings.Cut(rel, string(filepath.Separator))
		if !within {
			return fmt.Errorf("the package %q is a link that leads out of the project, or to nothing", pkg)
		}
		return fmt.Errorf("the package %q has a link that leads out of the project, or to nothing: %q", pkg, link)
	})
}
