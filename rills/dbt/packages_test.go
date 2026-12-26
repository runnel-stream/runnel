package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A link that dbt deps leaves in a package must stay within the project.
func TestDepsLinks(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "sentinel-target")
	write(t, outside, "secret", 0o600)
	const leads = "leads out of the project, or to nothing"
	for name, c := range map[string]struct{ yml, link, at, want string }{
		"absolute":   {"", outside, "dbt_packages/evil/seeds/users.csv", `the package "evil" has a link that ` + leads + `: "seeds/users.csv"`},
		"relative":   {"", "../../../../../../../../../../../../../../etc", "dbt_packages/evil/etc", `the package "evil" has a link that ` + leads + `: "etc"`},
		"itself":     {"", outside, "dbt_packages/evil", `the package "evil" is a link that ` + leads},
		"to nothing": {"", "none", "dbt_packages/evil/x", `the package "evil" has a link that ` + leads + `: "x"`},
		"other path": {"packages-install-path: vendor/dbt", outside, "vendor/dbt/evil/x", `the package "evil" has a link that ` + leads + `: "x"`},
		"within":     {"", "../../models", "dbt_packages/good/models", ""},
		"local":      {"", "../models", "dbt_packages/good", ""},
		"outside":    {"", "models", "elsewhere", `left a link outside the folder of the packages: "elsewhere"`},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			f.write(t, "deps", `rmdir "$project/dbt_packages"; mkdir -p "$project/dbt_packages" "$(dirname "$project/`+c.at+`")"; ln -s '`+c.link+`' "$project/`+c.at+`"`)
			project := localProject(t, map[string]string{"models/a.sql": "select 1", "dbt_project.yml": "name: shop\n" + c.yml + "\n"})
			r := run(t, t.Context(), object{"deps": true}, local(project))
			if c.want == "" {
				if r.code != 0 || len(f.calls(t)) != 2 {
					t.Errorf("exit %d: %s", r.code, r.stderr)
				}
				return
			}
			if r.code != 1 || len(f.calls(t)) != 1 || !strings.Contains(r.stderr, c.want+"\n") || strings.Contains(r.stderr, "sentinel-target") {
				t.Errorf("exit %d: %s", r.code, r.stderr)
			}
		})
	}
}

func TestPackagesDir(t *testing.T) {
	project := t.TempDir()
	const key = "packages-install-path: "
	for yml, want := range map[string]string{
		"name: shop":                        "dbt_packages",
		key + "a/b-c_d.e":                   "a/b-c_d.e",
		key + "null":                        "dbt_packages",
		"Packages-Install-Path: x":          "dbt_packages", // dbt refuses the key
		key + "a\nPackages-Install-Path: b": "a",
		key + "../shared":                   "",
		key + "a/../b":                      "",
		key + "/tmp/x":                      "",
		key + ".":                           "",
		key + "./":                          "",
		key + `""`:                          "",
		key + "~/x":                         "",
		key + "12":                          "",
		key + `"a\n"`:                       "",
		key + `"{{ 'x' }}"`:                 "",
		key + `"{% if 1 %}x{% endif %}"`:    "",
		key + `"{##}/tmp/x"`:                "",
		key + `"{##}../{##}../x"`:           "",
		key + "[x":                          "",
	} {
		write(t, filepath.Join(project, "dbt_project.yml"), yml, 0o644)
		got, err := packagesDir(project)
		if want == "" {
			if err == nil {
				t.Errorf("%s: %s", yml, got)
			}
			continue
		}
		real, rerr := filepath.EvalSymlinks(project)
		must(t, rerr)
		if err != nil || got != filepath.Join(real, want) {
			t.Errorf("%s: %s, %v", yml, got, err)
		}
	}
	must(t, os.Remove(filepath.Join(project, "dbt_project.yml")))
	if _, err := packagesDir(project); err == nil {
		t.Error("no error without the file")
	}
}

// When dbt installs elsewhere than expected, the node fails, also when the
// project came with the expected folder.
func TestDepsElsewhere(t *testing.T) {
	f := newFake(t)
	f.write(t, "nodir", "")
	f.write(t, "deps", `mkdir "$project/elsewhere"`)
	project := localProject(t, map[string]string{"packages.yml": "x", "dbt_packages/old/dbt_project.yml": "name: old"})
	r := run(t, t.Context(), object{}, local(project))
	if r.code != 1 || len(f.calls(t)) != 1 || !strings.Contains(r.stderr, "dbt deps did not install the packages where") {
		t.Errorf("exit %d: %s", r.code, r.stderr)
	}
}

// A package may be a folder next to the project, in the same repository.
func TestLinkBesideProject(t *testing.T) {
	top := t.TempDir()
	write(t, filepath.Join(top, "shared/dbt_project.yml"), "name: shared", 0o644)
	dir := filepath.Join(top, "dbt/dbt_packages")
	must(t, os.MkdirAll(dir, 0o755))
	dir, err := filepath.EvalSymlinks(dir)
	must(t, err)
	must(t, os.Symlink(filepath.Join(top, "shared"), filepath.Join(dir, "shared")))
	must(t, checkPackages(dir, top))
	if err := checkPackages(dir, filepath.Join(top, "dbt")); err == nil {
		t.Error("the link leads out of dbt")
	}
}
