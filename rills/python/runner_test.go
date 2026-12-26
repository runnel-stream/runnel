package python

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rilltest"
)

func python(t *testing.T) string {
	t.Helper()
	p, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed: the python rill's runner is not tested")
	}
	return p
}

// runRunner runs runner.py with the config cfg on stdin in and returns its
// exit code, stdout and stderr.
func runRunner(t *testing.T, cfg, in string) (int, string, string) {
	t.Helper()
	py := python(t)
	cmd := exec.Command(py, "runner.py", rilltest.Config(t, cfg))
	cmd.Stdin = strings.NewReader(in)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	// No network: pip must find what it installs locally.
	cmd.Env = append(cmd.Environ(), "TMPDIR="+t.TempDir(), "PIP_NO_INDEX=1")
	err := cmd.Run()
	var ee *exec.ExitError
	switch {
	case err == nil:
		return 0, out.String(), errb.String()
	case errors.As(err, &ee):
		return ee.ExitCode(), out.String(), errb.String()
	default:
		t.Fatal(err)
		return 0, "", ""
	}
}

func TestCodeOnStdinStdout(t *testing.T) {
	cfg := `{"code":"import sys\nfor line in sys.stdin:\n    sys.stdout.write(line.upper())\n"}`
	code, out, errb := runRunner(t, cfg, "a\nb\n")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if out != "A\nB\n" {
		t.Fatalf("stdout %q", out)
	}
}

func TestExitCodePassedOn(t *testing.T) {
	code, _, _ := runRunner(t, `{"code":"import sys\nsys.exit(3)\n"}`, "")
	if code != 3 {
		t.Fatalf("exit %d, want 3", code)
	}
}

func TestPackagesInstalledIntoVenv(t *testing.T) {
	// pip is in every new venv, so installing it needs no network; the
	// code then runs with the venv's interpreter.
	cfg := `{"code":"import sys\nprint(sys.prefix)\n","packages":["pip"]}`
	code, out, errb := runRunner(t, cfg, "")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if !strings.Contains(out, "runnel-venv") {
		t.Fatalf("code did not run in the venv: stdout %q, stderr %s", out, errb)
	}
	if strings.Contains(out, "Requirement") {
		t.Fatalf("pip wrote to stdout: %q", out)
	}
}

// The node's credential variables are kept from pip, and so from packages'
// build scripts; every other variable reaches it, and the code gets all.
func TestPipWithoutCredentialVariables(t *testing.T) {
	py := python(t)
	secret := []string{
		"AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN",
		"GCE_METADATA_HOST", "GCE_METADATA_IP", "GCE_METADATA_ROOT",
		"RUNNEL_BROKER_ADDR", "RUNNEL_CREDENTIALS",
	}
	kept := []string{"HTTPS_PROXY", "PIP_INDEX_URL", "AWS_DEFAULT_REGION"}

	// The runner uses a venv that is already there: this one's interpreter
	// records pip's environment and runs anything else for real.
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "runnel-venv", "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	pipEnv := filepath.Join(tmp, "pip.env")
	stub := "#!/bin/sh\nif [ \"$1 $2\" = \"-m pip\" ]; then env > '" + pipEnv + "'; exit 0; fi\nexec '" + py + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "python"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(py, "runner.py", rilltest.Config(t,
		`{"code":"import os\nfor k, v in os.environ.items():\n    print(k + '=' + v)\n","packages":["requests"]}`))
	cmd.Env = append(cmd.Environ(), "TMPDIR="+tmp)
	for _, k := range slices.Concat(secret, kept) {
		cmd.Env = append(cmd.Env, k+"=value-of-"+k)
	}
	var errb bytes.Buffer
	cmd.Stderr = &errb
	script, err := cmd.Output()
	if err != nil {
		t.Fatalf("%v: %s", err, errb.String())
	}
	pip, err := os.ReadFile(pipEnv)
	if err != nil {
		t.Fatal(err)
	}
	has := func(env []byte, k string) bool {
		return slices.Contains(strings.Split(string(env), "\n"), k+"=value-of-"+k)
	}
	for _, k := range secret {
		if has(pip, k) {
			t.Errorf("pip has %s", k)
		}
		if !has(script, k) {
			t.Errorf("the code lacks %s", k)
		}
	}
	for _, k := range kept {
		if !has(pip, k) || !has(script, k) {
			t.Errorf("%s: pip %v, code %v; want both", k, has(pip, k), has(script, k))
		}
	}
}

func TestBadPackagesRefused(t *testing.T) {
	for _, spec := range []string{
		"--index-url=http://evil.example/simple",
		"-e .",
		"https://evil.example/x.whl",
		"./local",
		"/abs/path",
		"foo @ https://evil.example/foo.zip",
		"foo; os_name == 'nt'",
		"foo bar",
		"",
		"foo==1.0 --pre",
		"requests\n",
	} {
		t.Run(spec, func(t *testing.T) {
			cfg := `{"code":"print(1)","packages":[` + quote(spec) + `]}`
			code, out, errb := runRunner(t, cfg, "")
			if code != 1 {
				t.Fatalf("exit %d, want 1: %s", code, errb)
			}
			if out != "" || !strings.Contains(errb, "packages[0]") {
				t.Fatalf("stdout %q, stderr %q", out, errb)
			}
		})
	}
}

// A refused package that may hold a password is not shown.
func TestRefusedPackageHidesCredentials(t *testing.T) {
	for _, spec := range []string{"foo @ https://u:TOKEN@h/x.whl", "--index-url=https://h/TOKEN", "TOKEN@h"} {
		code, _, errb := runRunner(t, `{"code":"print(1)","packages":["requests",`+quote(spec)+`]}`, "")
		const want = "python: config: packages[1]: a package given as a URL or with credentials is refused; name a PyPI package\n"
		if code != 1 || errb != want {
			t.Errorf("%q: exit %d: %q", spec, code, errb)
		}
	}
	for _, bad := range []string{`{"u":"https://u:TOKEN@h/x"}`, `["TOKEN"]`, `12345`, `null`} {
		code, _, errb := runRunner(t, `{"code":"print(1)","packages":["requests",`+bad+`]}`, "")
		if code != 1 || errb != "python: config: packages[1] is not a string\n" {
			t.Errorf("%s: exit %d: %q", bad, code, errb)
		}
	}
	if _, _, errb := runRunner(t, `{"code":"print(1)","packages":["foo bar"]}`, ""); !strings.Contains(errb, `packages[0] "foo bar" is not`) {
		t.Errorf("%q", errb)
	}
}

func TestGoodPackageSpecsAccepted(t *testing.T) {
	// Accepted specs reach pip, which finds nothing without an index: the
	// error is pip's, not the runner's refusal.
	specs := []string{"requests", "requests==2.32.3", "pandas>=2,<3", "Flask[async]~=3.0", "zope.interface!=5.0"}
	q := make([]string, len(specs))
	for i, s := range specs {
		q[i] = quote(s)
	}
	code, _, errb := runRunner(t, `{"code":"print(1)","packages":[`+strings.Join(q, ",")+`]}`, "")
	if code == 0 || strings.Contains(errb, "packages[") || !strings.Contains(errb, "pip install failed") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"no code":      `{}`,
		"code number":  `{"code":1}`,
		"unknown key":  `{"code":"print(1)","pacakges":[]}`,
		"packages str": `{"code":"print(1)","packages":"requests"}`,
		"not json":     `{`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runRunner(t, cfg, ""); code != 1 {
				t.Fatalf("exit %d, want 1: %s", code, errb)
			}
		})
	}
}

func quote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"', '\\':
			b.WriteByte('\\')
		case '\n':
			b.WriteString(`\n`)
			continue
		}
		b.WriteRune(r)
	}
	b.WriteByte('"')
	return b.String()
}
