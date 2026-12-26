package main

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rilltest"
)

// The specs are those of rills/python/runner_test.go.
func TestPackageSpecs(t *testing.T) {
	good := []string{"requests", "requests==2.32.3", "pandas>=2,<3", "Flask[async]~=3.0", "zope.interface!=5.0"}
	if err := checkPackages(good); err != nil {
		t.Error(err)
	}
	for _, spec := range []string{
		"-e .",
		"./local",
		"/abs/path",
		"foo; os_name == 'nt'",
		"foo bar",
		"",
		"foo==1.0 --pre",
		"requests\n",
		strings.Repeat("a", 201),
	} {
		quoted, err := rill.Marshal(spec)
		if err != nil {
			t.Fatal(err)
		}
		want := "config: packages[1] " + string(quoted) + " is not a package name with optional extras and version specifiers" +
			" (such as pandas>=2,<3); URLs, paths, markers and pip options are not allowed"
		if err := checkPackages([]string{"requests", spec}); err == nil || err.Error() != want {
			t.Errorf("%q: %v", spec, err)
		}
	}
	// These may hold a password, so they are not shown.
	for _, spec := range []string{
		"--index-url=http://evil.example/simple",
		"https://evil.example/x.whl",
		"foo @ https://evil.example/foo.zip",
		"foo @ https://u:TOKEN@h/x.whl",
		"git+ssh://TOKEN@h/x",
		"TOKEN@h",
	} {
		const want = "config: packages[1]: a package given as a URL or with credentials is refused; name a PyPI package"
		if err := checkPackages([]string{"requests", spec}); err == nil || err.Error() != want {
			t.Errorf("%q: %v", spec, err)
		}
	}
	if err := checkPackages([]string{strings.Repeat("a", 200)}); err != nil {
		t.Error(err)
	}
	many := slices.Repeat([]string{"requests"}, 101)
	if err := checkPackages(many[:100]); err != nil {
		t.Error(err)
	}
	if err := checkPackages(many); err == nil || err.Error() != "config: packages lists 101, at most 100" {
		t.Error(err)
	}
	if _, err := readConfig(rilltest.Config(t, `{"code":"x","packages":["-e ."]}`)); err == nil || !strings.Contains(err.Error(), "packages[0]") {
		t.Errorf("readConfig: %v", err)
	}
}

func TestCredentialEnvMatchesPython(t *testing.T) {
	b, err := os.ReadFile("../python/runner.py")
	if err != nil {
		t.Fatal(err)
	}
	block := regexp.MustCompile(`(?s)CREDENTIAL_ENV = frozenset\(\((.*?)\)\)`).FindSubmatch(b)
	if block == nil {
		t.Fatal("runner.py has no CREDENTIAL_ENV block")
	}
	var names []string
	for _, m := range regexp.MustCompile(`"([A-Z_]+)"`).FindAllSubmatch(block[1], -1) {
		names = append(names, string(m[1]))
	}
	if len(names) == 0 || !slices.Equal(credentialEnv, names) {
		t.Errorf("credentialEnv is %q, runner.py has %q", credentialEnv, names)
	}
}
