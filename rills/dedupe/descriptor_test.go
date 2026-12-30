package main

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

func descriptor(t *testing.T) *pipeline.Descriptor {
	t.Helper()
	b, err := os.ReadFile("descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(string(b))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDescriptor(t *testing.T) {
	d := descriptor(t)
	if d.Version != "0.1.0" || d.Category != "transform" || d.Network || d.Input == nil || d.Recovery != "" || d.Parallel != nil {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q, parallel %v", d.Version, d.Category, d.Network, d.Input, d.Recovery, d.Parallel)
	}
	for _, s := range []string{"one Run only", "a new Run starts with no keys", "do not make it parallel", "`1` and `1.0` are different", "counts as `null`", "50 bytes", "500 MB", "10000000", "fails the node"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t)
	for _, c := range []string{
		`{"keys":[]}`, `{"keys":[""]}`, `{"keys":"id"}`, `{"keys":[1]}`, `{"maxKeys":0}`,
		`{"maxKeys":100000001}`, `{"maxKeys":1.5}`, `{"key":["id"]}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The first config of the docs is valid and does what they say.
func TestDocsExample(t *testing.T) {
	d := descriptor(t)
	ex := regexp.MustCompile("(?s)```json\n(.*?)```").FindStringSubmatch(d.Docs)
	if ex == nil {
		t.Fatal("no example")
	}
	if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(ex[1])); err != nil || len(errs) != 0 {
		t.Fatalf("%v %v", err, errs)
	}
	rows := regexp.MustCompile("(?s)turns\n\n```\n(.*?)```").FindStringSubmatch(d.Docs)
	if rows == nil {
		t.Fatal("no rows")
	}
	lines := strings.SplitAfter(rows[1], "\n")
	if code, out, errb := runDedupe(t, ex[1], rows[1]); code != 0 || out != lines[0]+lines[1] {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

// The nodes of the docs are valid behind a source.
func TestDocsNodes(t *testing.T) {
	d := descriptor(t)
	blocks := strings.Split(d.Docs, "```yaml\n")[1:]
	if len(blocks) != 1 {
		t.Fatalf("%d nodes in the docs, want 1", len(blocks))
	}
	text, _, _ := strings.Cut(blocks[0], "```")
	var nodes []v1.Node
	if err := yaml.UnmarshalStrict([]byte(text), &nodes); err != nil || len(nodes) != 1 {
		t.Fatalf("%d nodes: %v", len(nodes), err)
	}
	n := nodes[0]
	if want := d.Name + "@" + d.Version; n.Rill != want {
		t.Errorf("the docs name %s, want %s", n.Rill, want)
	}
	if errs, err := params.ValidateConfig(d.ConfigSchema, n.Config.Raw); err != nil || len(errs) != 0 {
		t.Errorf("%v %v", err, errs)
	}
	src := v1.Node{ID: "src", Image: "src", Command: []string{"src"}, Recovery: v1.RecoveryReplay, Outputs: []v1.Output{{Name: "output"}}}
	spec := v1.PipelineSpec{Nodes: []v1.Node{src, n}, Edges: []v1.Edge{{From: "src", To: n.ID}}}
	images := map[string]*pipeline.ImageInfo{
		"src": {Pinned: "src@sha256:0", Entrypoint: []string{"/src"}},
		n.ID:  {Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: d},
	}
	if _, err := pipeline.Resolve(spec, images); err != nil {
		t.Error(err)
	}
}
