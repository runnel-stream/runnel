package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rill"
)

const (
	maxPackages = 100
	maxSpec     = 200 // characters
)

// credentialEnv says where the node's credentials are served. pip runs
// without it, so that a package's build script does not find them in its
// environment. Defence in depth, not isolation: the token files stay
// readable, and an installed package runs with the credentials once the
// program imports it. The same list is in rills/python/runner.py.
var credentialEnv = []string{
	"AWS_CONTAINER_CREDENTIALS_FULL_URI",
	"AWS_CONTAINER_AUTHORIZATION_TOKEN",
	"GCE_METADATA_HOST",
	"GCE_METADATA_IP",
	"GCE_METADATA_ROOT",
	"RUNNEL_BROKER_ADDR",
	"RUNNEL_CREDENTIALS",
}

// A package is a name with optional extras and version specifiers, as in
// rills/python/runner.py: nothing else may reach pip.
const (
	namePattern = `[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?`
	specPattern = `(?:===|==|!=|~=|<=|>=|<|>)\s*[A-Za-z0-9.*+!_-]+`
)

var packagePattern = regexp.MustCompile(`\A` + namePattern +
	`(?:\[` + namePattern + `(?:\s*,\s*` + namePattern + `)*\])?` +
	`(?:\s*` + specPattern + `(?:\s*,\s*` + specPattern + `)*)?\z`)

func checkPackages(specs []string) error {
	if len(specs) > maxPackages {
		return fmt.Errorf("config: packages lists %d, at most %d", len(specs), maxPackages)
	}
	for i, s := range specs {
		if utf8.RuneCountInString(s) <= maxSpec && packagePattern.MatchString(s) {
			continue
		}
		if strings.Contains(s, "://") || strings.Contains(s, "@") {
			// It may hold a password: it is not shown.
			return fmt.Errorf("config: packages[%d]: a package given as a URL or with credentials is refused; name a PyPI package", i)
		}
		quoted, err := rill.Marshal(s)
		if err != nil {
			return err
		}
		return fmt.Errorf("config: packages[%d] %s is not a package name with optional extras and version specifiers"+
			" (such as pandas>=2,<3); URLs, paths, markers and pip options are not allowed", i, quoted)
	}
	return nil
}

// install makes a venv in dir that also sees the image's packages, installs
// packages into it and returns its interpreter. The constraints file keeps
// pip from replacing the image's torch. The venv gets no pip of its own:
// the image's Python has no ensurepip, and the venv sees the image's pip.
func (r runner) install(ctx context.Context, packages []string, dir string) (python string, err error) {
	// Not in the folder of the program: python -m looks there first.
	r.logf("making a venv")
	if err := r.tool(ctx, filepath.Dir(dir), r.python, "-m", "venv", "--without-pip", "--system-site-packages", dir); err != nil {
		return "", fmt.Errorf("making the venv failed (%w)", err)
	}
	python = filepath.Join(dir, "bin", "python")
	r.logf("pip install: packages: %d", len(packages))
	args := []string{"-m", "pip", "install", "--no-input", "--disable-pip-version-check", "--constraint", r.constraints, "--"}
	if err := r.tool(ctx, filepath.Dir(dir), python, append(args, packages...)...); err != nil {
		return "", fmt.Errorf("pip install failed (%w)", err)
	}
	return python, nil
}

// tool runs a program without the node's credentials. What it writes goes to
// stderr: stdout is the node's output.
func (r runner) tool(ctx context.Context, dir, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool {
		k, _, _ := strings.Cut(kv, "=")
		return slices.Contains(credentialEnv, k)
	})
	cmd.Stdout, cmd.Stderr = r.stderr, r.stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return fmt.Errorf("exit %d", exitCode(exit.ProcessState))
	}
	return err
}
