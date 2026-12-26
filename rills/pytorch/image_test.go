package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// makeRills runs make with stand-ins for docker and the label tool, and
// returns the arguments of each image build.
func makeRills(t *testing.T, args ...string) []string {
	t.Helper()
	mk, err := exec.LookPath("make")
	if err != nil {
		t.Skip("make is not installed: the image recipes are not tested")
	}
	dir := t.TempDir()
	log := filepath.Join(dir, "docker.log")
	for name, s := range map[string]string{
		"docker":     "#!/bin/sh\necho \"$*\" >> \"$DOCKER_LOG\"\n",
		"rill-label": "#!/bin/sh\necho 0.0.0\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(s), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	label := filepath.Join(dir, "rill-label")
	// -o: the label tool is never made, however old it is.
	cmd := exec.Command(mk, append([]string{"-C", "../..", "-o", label, "RILL_LABEL=" + label}, args...)...)
	// Without what a make that runs this test passes on.
	cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool {
		k, _, _ := strings.Cut(kv, "=")
		return slices.Contains([]string{"MAKEFLAGS", "MFLAGS", "MAKEOVERRIDES", "MAKELEVEL", "RILLS", "RILL_PLATFORMS"}, k)
	})
	cmd.Env = append(cmd.Env, "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "DOCKER_LOG="+log)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("make %q: %v\n%s", args, err, out)
	}
	var builds []string
	for line := range strings.Lines(readFile(t, log)) {
		if strings.HasPrefix(line, "build ") || strings.HasPrefix(line, "buildx build ") {
			builds = append(builds, strings.TrimSpace(line)+" ")
		}
	}
	return builds
}

// The image is gigabytes large: it is built only when asked for by name.
func TestImageOnlyByName(t *testing.T) {
	for _, target := range []string{"rills", "rills-push"} {
		builds := makeRills(t, target)
		if len(builds) < 23 {
			t.Errorf("make %s: %d builds, want at least 23", target, len(builds))
		}
		for _, b := range builds {
			if strings.Contains(b, "--target pytorch ") {
				t.Errorf("make %s builds pytorch: %s", target, b)
			}
		}
		builds = makeRills(t, target, "RILLS=pytorch")
		if len(builds) != 1 || !strings.Contains(builds[0], "--target pytorch ") || !strings.Contains(builds[0], "--platform linux/amd64 ") {
			t.Errorf("make %s RILLS=pytorch: %q", target, builds)
		}
	}
	if b := makeRills(t, "rills", "RILLS=js"); len(b) != 1 || strings.Contains(b[0], "--platform") {
		t.Errorf("make rills RILLS=js: %q", b)
	}
	if b := makeRills(t, "rills-push", "RILLS=js"); len(b) != 1 || !strings.Contains(b[0], "--platform linux/amd64,linux/arm64 ") {
		t.Errorf("make rills-push RILLS=js: %q", b)
	}
	for line := range strings.Lines(readFile(t, "../../Makefile")) {
		if strings.HasPrefix(line, "KIND_RILLS") && strings.Contains(line, "pytorch") {
			t.Errorf("a kind list holds pytorch: %s", line)
		}
	}
}

// The docs name the versions of the image's FROM line, and the image puts
// the constraints where the runner reads them.
func TestImageVersions(t *testing.T) {
	dockerfile := readFile(t, "../Dockerfile")
	from := regexp.MustCompile(`(?m)^FROM pytorch/pytorch:([0-9.]+)-cuda([0-9.]+)-cudnn[0-9]+-runtime AS pytorch$`).FindStringSubmatch(dockerfile)
	if from == nil {
		t.Fatal("rills/Dockerfile has no pytorch stage")
	}
	for name, docs := range map[string]string{
		"descriptor.json":     descriptor(t).Docs,
		"docs/guide/rills.md": readFile(t, "../../docs/guide/rills.md"),
	} {
		docs = strings.Join(strings.Fields(docs), " ")
		for _, m := range regexp.MustCompile(`\b(PyTorch|CUDA) ([0-9]+\.[0-9.]*[0-9])`).FindAllStringSubmatch(docs, -1) {
			if want := map[string]string{"PyTorch": from[1], "CUDA": from[2]}[m[1]]; m[2] != want {
				t.Errorf("%s says %s, the image has %s", name, m[0], want)
			}
		}
		for _, s := range []string{"PyTorch " + from[1], "CUDA " + from[2]} {
			if !strings.Contains(docs, s) {
				t.Errorf("%s does not say %q", name, s)
			}
		}
	}
	for _, s := range []string{"> " + constraintsFile + " ", "./rills/pytorch"} {
		if !strings.Contains(dockerfile, s) {
			t.Errorf("rills/Dockerfile has no %q", s)
		}
	}
}

// constraints.py pins what is installed, and fails without torch.
func TestConstraints(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed: constraints.py is not tested")
	}
	run := func(installed map[string]string) (string, error) {
		site := t.TempDir()
		for name, version := range installed {
			dir := filepath.Join(site, name+"-"+version+".dist-info")
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			meta := "Metadata-Version: 2.1\nName: " + name + "\nVersion: " + version + "\n"
			if err := os.WriteFile(filepath.Join(dir, "METADATA"), []byte(meta), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		// -S: without the packages of this machine.
		cmd := exec.Command(python, "-S", "constraints.py")
		cmd.Env = append(os.Environ(), "PYTHONPATH="+site)
		out, err := cmd.Output()
		return string(out), err
	}
	out, err := run(map[string]string{"torch": "9.8.7+cu126", "torchvision": "0.9.8", "numpy": "1.0"})
	if err != nil || out != "torch==9.8.7+cu126\ntorchvision==0.9.8\n" {
		t.Errorf("%q, %v", out, err)
	}
	if out, err := run(map[string]string{"torchvision": "0.9.8"}); err == nil || out != "" {
		t.Errorf("without torch: %q, %v", out, err)
	}
}
