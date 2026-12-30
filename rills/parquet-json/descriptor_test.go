package main

import (
	"fmt"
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
	if d.Version != "0.1.0" || d.Category != "transform" || d.Network || d.Recovery != "" || d.Parallel != nil {
		t.Errorf("version %q, category %q, network %v, recovery %q, parallel %v", d.Version, d.Category, d.Network, d.Recovery, d.Parallel)
	}
	if d.Input == nil || d.Input.MediaType != "application/vnd.apache.parquet" || len(d.Outputs) != 1 || d.Outputs[0].MediaType != "application/x-ndjson" {
		t.Errorf("input %v, outputs %v", d.Input, d.Outputs)
	}
	// The limits of the docs are those of the code.
	for _, s := range []string{
		fmt.Sprintf("| a file's footer | %d MiB |", maxFooterBytes>>20),
		fmt.Sprintf("| a page, compressed or not | %d MiB |", maxPageBytes>>20),
		fmt.Sprintf("| the pages held at once | %d GiB |", maxOpenBytes>>30),
		fmt.Sprintf("| one row, as JSON | %d MiB |", maxRowBytes>>20),
		fmt.Sprintf("| nested columns | %d levels |", maxSchemaDepth),
		fmt.Sprintf("DECIMAL of more than %d digits", maxPrecision),
	} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t)
	for _, c := range []string{`{"columns":[]}`, `{"columns":[""]}`, `{"columns":["a","a"]}`, `{"columns":"a"}`, `{"column":["a"]}`} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
	if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(`{}`)); err != nil || len(errs) != 0 {
		t.Errorf("no config: %v %v", err, errs)
	}
}

// The first config of the docs is valid and gives the rows they show.
func TestDocsExample(t *testing.T) {
	d := descriptor(t)
	ex := regexp.MustCompile("(?s)```json\n(.*?)```").FindStringSubmatch(d.Docs)
	rows := regexp.MustCompile("(?s)rows like\n\n```\n(.*?)```").FindStringSubmatch(d.Docs)
	if ex == nil || rows == nil {
		t.Fatal("no example")
	}
	if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(ex[1])); err != nil || len(errs) != 0 {
		t.Fatalf("%v %v", err, errs)
	}
	type row struct {
		ID   int64   `parquet:"id"`
		Name *string `parquet:"name,optional"`
		Note string  `parquet:"note"`
	}
	b := write(t, []row{{1, ptr("Ann"), "x"}, {2, nil, "y"}})
	if code, out, errb := runJSON(t, ex[1], b); code != 0 || out != rows[1] {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

// The node of the docs is valid between a bucket's reader and a transform.
func TestDocsNode(t *testing.T) {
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
