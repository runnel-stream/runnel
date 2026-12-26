package main

import (
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

func descriptor(t *testing.T, path string) *pipeline.Descriptor {
	t.Helper()
	d, err := pipeline.ParseDescriptor(read(t, path))
	must(t, err)
	return d
}

func TestDescriptor(t *testing.T) {
	d, python := descriptor(t, "descriptor.json"), descriptor(t, "../python/descriptor.json")
	if d.Version != "0.1.0" || d.Category != python.Category || !d.Network || d.Input == nil {
		t.Errorf("version %q, category %q, network %v, input %v", d.Version, d.Category, d.Network, d.Input)
	}
	if !reflect.DeepEqual(d.Needs, python.Needs) {
		t.Errorf("needs %+v\nwant python's %+v", d.Needs, python.Needs)
	}
	for _, s := range []string{"set -euo pipefail", "set -eu", "not for secrets", "Nothing is installed",
		"/runnel/credentials/example-api/token", "/runnel/tokens/gcp", "/runnel/tokens/aws",
		"`aws` and `gcloud`", "optional: true", "`atomic`", "86 to 93", "whoever writes it can see them"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t, "descriptor.json")
	for _, c := range []string{
		`{}`, `{"script": ""}`, `{"script": "x", "shell": "zsh"}`, `{"script": "x", "args": [1]}`,
		`{"script": "x", "env": {"A": 1}}`, `{"script": "x", "timeoutMs": -1}`, `{"script": "x", "code": "y"}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// Every tool the docs promise is a package the image installs.
func TestDocsNameTheImagesTools(t *testing.T) {
	b, err := os.ReadFile("../Dockerfile")
	must(t, err)
	_, target, ok := strings.Cut(string(b), " AS shell\n")
	if !ok {
		t.Fatal("no shell target")
	}
	target, _, _ = strings.Cut(target, "\nFROM ")
	docs := descriptor(t, "descriptor.json").Docs
	for _, pkg := range []string{"bash", "coreutils", "curl", "jq", "gawk", "sed", "grep", "gzip",
		"tar", "unzip", "ca-certificates", "openssh-client", "git"} {
		if !regexp.MustCompile(`[ \t]` + pkg + `[ \n]`).MatchString(target) {
			t.Errorf("the image does not install %s", pkg)
		}
		if !strings.Contains(docs, "`"+pkg+"`") {
			t.Errorf("the docs do not name %s", pkg)
		}
	}
}

// The scripts of the docs parse, and the jq filter does what they say.
func TestDocsExamples(t *testing.T) {
	examples := regexp.MustCompile("(?s)```sh\n(.*?)```").FindAllStringSubmatch(descriptor(t, "descriptor.json").Docs, -1)
	if len(examples) < 3 {
		t.Fatalf("%d examples", len(examples))
	}
	for _, e := range examples {
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(e[1])
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%s: %v: %s", e[1], err, out)
		}
	}
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is not installed: the filter example is not run")
	}
	code, out, errb := run(t, map[string]any{"script": examples[0][1]}, "{\"id\":1,\"amount\":5}\n{\"id\":2,\"amount\":5000}\n")
	if code != 0 || out != "{\"id\":2,\"amount\":5000}\n" {
		t.Errorf("exit %d, stdout %q: %s", code, out, errb)
	}
}
