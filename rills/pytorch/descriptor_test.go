package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/rills/internal/rilltest"
)

func descriptor(t *testing.T) *pipeline.Descriptor {
	t.Helper()
	d, err := pipeline.ParseDescriptor(readFile(t, "descriptor.json"))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestDescriptor(t *testing.T) {
	d := descriptor(t)
	if d.Version != "0.1.0" || d.Category != pipeline.CategoryTransform || d.Recovery != "atomic" ||
		!d.Network || !d.SharedMemory || d.Input == nil {
		t.Errorf("version %q, category %q, recovery %q, network %v, sharedMemory %v, input %v",
			d.Version, d.Category, d.Recovery, d.Network, d.SharedMemory, d.Input)
	}
	want := []pipeline.Need{
		{Kind: "gcp", Name: "GCS read and write", Optional: true,
			Scopes: []string{"https://www.googleapis.com/auth/devstorage.read_write"}},
		{Kind: "aws", Name: "S3 read and write", Optional: true, Permissions: &pipeline.AWSPermissions{
			Actions:   []string{"s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:DeleteObject", "s3:AbortMultipartUpload"},
			Resources: []string{"*"}}},
	}
	if !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v\nwant  %+v", d.Needs, want)
	}
}

// What the docs must tell, each a trap otherwise.
func TestDocsSay(t *testing.T) {
	docs := strings.Join(strings.Fields(descriptor(t).Docs), " ")
	for _, s := range []string{
		"RUNNEL_CHECKPOINT_DIR", ".tmp", "os.replace", "AWS_REGION", "AWS_DEFAULT_REGION", "ephemeral-storage", "nvidia.com/gpu", "nodeClass", "{{$.job}}",
		"The script can read the node's own credentials (environment, token files): whoever writes it can see them. So can the packages it installs, when they are installed and when they are imported: install only packages you trust.",
		"Rows a lost attempt wrote to stdout are discarded",
		"Two Runs at once on one prefix are not supported",
		"one file per checkpoint",
		"Upgrade Runnel before you install this rill",
	} {
		if !strings.Contains(docs, s) {
			t.Errorf("the docs do not say %q", s)
		}
	}
}

// The docs give the times of the runner.
func TestDocsTimes(t *testing.T) {
	for name, docs := range map[string]string{
		"descriptor.json":     descriptor(t).Docs,
		"docs/guide/rills.md": readFile(t, "../../docs/guide/rills.md"),
	} {
		docs = strings.Join(strings.Fields(docs), " ")
		for _, s := range []string{
			fmt.Sprintf("the program gets SIGTERM and has %.0f seconds", childWait.Seconds()),
			fmt.Sprintf("has %.0f seconds, or", mirrorWait.Seconds()),
			fmt.Sprintf("Without a `checkpoint` the program has %.0f seconds", plainWait.Seconds()),
		} {
			if !strings.Contains(docs, s) {
				t.Errorf("%s does not say %q", name, s)
			}
		}
	}
}

type property struct {
	Default    any                 `json:"default"`
	Properties map[string]property `json:"properties"`
}

func schema(t *testing.T) (raw []byte, s property) {
	t.Helper()
	raw = descriptor(t).ConfigSchema
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	return raw, s
}

// The schema has exactly the fields that the runner reads.
func TestSchemaFields(t *testing.T) {
	_, s := schema(t)
	for name, c := range map[string]struct {
		schema map[string]property
		of     reflect.Type
	}{
		"config":     {s.Properties, reflect.TypeFor[config]()},
		"checkpoint": {s.Properties["checkpoint"].Properties, reflect.TypeFor[checkpoint]()},
	} {
		var got, want []string
		for k := range c.schema {
			got = append(got, k)
		}
		for i := range c.of.NumField() {
			want = append(want, c.of.Field(i).Tag.Get("json"))
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s: the schema has %q, the runner reads %q", name, got, want)
		}
	}
}

// A default of the schema is the runner's own.
func TestSchemaDefaults(t *testing.T) {
	_, s := schema(t)
	c, err := readConfig(rilltest.Config(t, `{"package":"gs://b/p/","checkpoint":{"url":"gs://b/c/"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := s.Properties["entry"].Default; got != c.Entry {
		t.Errorf("entry: the schema's default is %v, the runner's %q", got, c.Entry)
	}
	if got := s.Properties["checkpoint"].Properties["syncSeconds"].Default; got != float64(*c.Checkpoint.SyncSeconds) {
		t.Errorf("syncSeconds: the schema's default is %v, the runner's %d", got, *c.Checkpoint.SyncSeconds)
	}
	for k, p := range s.Properties {
		if p.Default != nil && k != "entry" {
			t.Errorf("%s has a default that this test does not know", k)
		}
	}
}

// The schema takes what the runner takes, and refuses only what it refuses.
// What a schema cannot say, or not while a parameter may stand for the
// value, is left to the runner.
func TestSchemaMatchesRunner(t *testing.T) {
	raw, _ := schema(t)
	const both, runner, none = "both", "runner only", "neither"
	for cfg, takes := range map[string]string{
		`{"code":"print(1)"}`: both,
		`{"code":"x","args":["--epochs","10"],"packages":["einops>=0.8","Flask[async]~=3.0"],"region":"eu-west-1"}`: both,
		`{"code":"x","checkpoint":{"url":"gs://b/c/"}}`:                                                             both,
		`{"code":"x","checkpoint":{"url":"s3://b/c/d/","syncSeconds":10}}`:                                          both,
		`{"package":"gs://b/p.zip","entry":"src/train.py"}`:                                                         both,
		`{"package":"s3://b/p.tar.gz","entry":"main.py"}`:                                                           both,
		`{"package":"gs://b/src/"}`:                                                                                 both,

		`{"code":"x","epochs":1}`:                                          none,
		`{"code":"x","args":"a"}`:                                          none,
		`{"code":"x","packages":["-e ."]}`:                                 none,
		`{"code":"x","packages":["a @ https://h/a.whl"]}`:                  none,
		`{"code":"x","checkpoint":{}}`:                                     none,
		`{"code":"x","checkpoint":{"url":"gs://b/c/","every":1}}`:          none,
		`{"code":"x","checkpoint":{"url":"gs://b/c/","syncSeconds":9}}`:    none,
		`{"code":"x","checkpoint":{"url":"gs://b/c/","syncSeconds":10.5}}`: none,
		`{}`:                                          "schema only",
		`{"code":"x","package":"gs://b/p/"}`:          "schema only",
		`{"code":"x","entry":"a.py"}`:                 "schema only",
		`{"package":"gs://b/p.tar"}`:                  "schema only",
		`{"code":"x","checkpoint":{"url":"gs://b"}}`:  "schema only",
		`{"code":"x","checkpoint":{"url":"s3://b/"}}`: "schema only",
	} {
		errs, err := params.ValidateConfig(raw, []byte(cfg))
		if err != nil {
			t.Fatalf("%s: %v", cfg, err)
		}
		_, runErr := readConfig(rilltest.Config(t, cfg))
		got := none
		switch {
		case len(errs) == 0 && runErr == nil:
			got = both
		case len(errs) == 0:
			got = "schema only"
		case runErr == nil:
			got = runner
		}
		if got != takes {
			t.Errorf("%s: taken by %s, want %s (schema: %v; runner: %v)", cfg, got, takes, errs, runErr)
		}
	}
}

// example is the Pipeline of the docs, and its program.
func example(t *testing.T, docs string) (pipeline, code string) {
	t.Helper()
	_, rest, ok := strings.Cut(docs, "```yaml\napiVersion: runnel.stream/v1alpha1\nkind: Pipeline\nmetadata: {name: train}\n")
	pipeline, _, end := strings.Cut(rest, "```")
	if !ok || !end {
		t.Fatal("no Pipeline named train")
	}
	_, rest, ok = strings.Cut(pipeline, "        code: |\n")
	if !ok {
		t.Fatal("the Pipeline has no code")
	}
	for line := range strings.Lines(rest) {
		in, ok := strings.CutPrefix(line, "          ")
		if !ok && strings.TrimSpace(line) != "" {
			break
		}
		if !ok {
			in = "\n"
		}
		code += in
	}
	return pipeline, code
}

// torchStandIn is just enough of torch for the program of the docs.
const torchStandIn = `
import pickle, time
class Any:
    def __call__(self, *a, **k): return self
    def __getattr__(self, name):
        if name.startswith("__"): raise AttributeError(name)
        return self
    def __sub__(self, other): return self
    def item(self): return 0.0
    def state_dict(self): return {"a": 1}
    def load_state_dict(self, s): assert s == {"a": 1}
class cuda:
    is_available = staticmethod(lambda: False)
class nn:
    Linear = Any()
class optim:
    Adam = Any()
def randn(*a, **k):
    time.sleep(0.001)
    return Any()
def save(o, path):
    with open(path, "wb") as f: pickle.dump(o, f)
def load(path, map_location=None, weights_only=False):
    with open(path, "rb") as f: return pickle.load(f)
`

// The program of the docs saves when it is stopped, goes on from there and
// keeps its last three checkpoints. The guide shows the same Pipeline.
func TestDocsProgram(t *testing.T) {
	yaml, code := example(t, descriptor(t).Docs)
	if guide, _ := example(t, readFile(t, "../../docs/guide/rills.md")); guide != yaml {
		t.Error("the Pipeline in docs/guide/rills.md is not that of the descriptor's docs")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed: the program of the docs is not run")
	}
	dir, ckpt := t.TempDir(), t.TempDir()
	for name, s := range map[string]string{"main.py": code, "torch.py": torchStandIn} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	saved := func() []string {
		files, err := os.ReadDir(ckpt)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, f := range files {
			names = append(names, f.Name())
		}
		return names
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := func() (cmd *exec.Cmd, stdout *bytes.Buffer, stderr *rilltest.Buffer) {
		cmd = exec.CommandContext(ctx, python, "-u", filepath.Join(dir, "main.py"))
		cmd.Env = append(os.Environ(), "RUNNEL_CHECKPOINT_DIR="+ckpt, "PYTHONDONTWRITEBYTECODE=1")
		stdout, stderr = &bytes.Buffer{}, &rilltest.Buffer{}
		cmd.Stdout, cmd.Stderr = stdout, stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, stdout, stderr
	}

	cmd, stdout, stderr := start()
	for !strings.Contains(stderr.String(), "step 100:") && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	_, step, ok := strings.Cut(strings.TrimSpace(stderr.String()), "stopped at step ")
	if !ok || cmd.ProcessState.ExitCode() != 0 || stdout.Len() != 0 {
		t.Fatalf("stopped: exit %d, stdout %q, stderr:\n%s", cmd.ProcessState.ExitCode(), stdout, stderr.String())
	}
	if names := saved(); !strings.HasSuffix(names[len(names)-1], step+".pt") {
		t.Errorf("stopped at step %s with the checkpoints %q", step, names)
	}

	cmd, stdout, stderr = start()
	if err := cmd.Wait(); err != nil || stdout.String() != "{\"step\": 1000}\n" {
		t.Errorf("resumed: %v, stdout %q, stderr:\n%s", err, stdout, stderr.String())
	}
	if !strings.HasPrefix(stderr.String(), "starting at step "+step+" on cpu\n") {
		t.Errorf("not resumed at step %s:\n%s", step, stderr.String())
	}
	if names, want := saved(), []string{"step-00000800.pt", "step-00000900.pt", "step-00001000.pt"}; !slices.Equal(names, want) {
		t.Errorf("checkpoints %q, want %q", names, want)
	}
}
