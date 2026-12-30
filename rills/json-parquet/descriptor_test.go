package main

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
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
	if d.Input == nil || d.Input.MediaType != "application/x-ndjson" || len(d.Outputs) != 1 || d.Outputs[0].MediaType != "application/vnd.apache.parquet" {
		t.Errorf("input %v, outputs %v", d.Input, d.Outputs)
	}
	// The limits of the docs are those of the code.
	for _, s := range []string{
		fmt.Sprintf("default %d, at most %d", defaultRowGroupRows, maxRowGroupRows),
		fmt.Sprintf("after %d MiB of input", rowGroupBytes>>20),
		fmt.Sprintf("take\n%d MiB together", maxBoundsBytes>>20),
		fmt.Sprintf("may have %d MiB", maxValueBytes>>20),
		fmt.Sprintf("at most %d row\ngroups", parquet.MaxRowGroups),
		"do not make it parallel",
		"no nested types",
	} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
	if d.Version != version {
		t.Errorf("the files say version %s, the descriptor %s", version, d.Version)
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t)
	for _, c := range []string{
		`{}`, `{"columns":[]}`, `{"columns":[{}]}`, `{"columns":[{"name":"a"}]}`, `{"columns":[{"name":"","type":"bool"}]}`,
		`{"columns":[{"name":"a","type":"text"}]}`, `{"columns":["a"]}`, `{"columns":[{"name":"a","type":"bool","nullable":true}]}`,
		`{"columns":[{"name":"a","type":"decimal","precision":39,"scale":0}]}`,
		`{"columns":[{"name":"a","type":"bool"}],"compression":"lz4"}`,
		`{"columns":[{"name":"a","type":"bool"}],"rowGroupRows":0}`,
		`{"columns":[{"name":"a","type":"bool"}],"unknownFields":"drop"}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
	// Every type of the schema is one of the code.
	if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(`{"columns":[`+allColumns+`]}`)); err != nil || len(errs) != 0 {
		t.Errorf("all types: %v %v", err, errs)
	}
}

// The first config of the docs is valid and takes the rows they show.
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
	code, b, errb := runParquet(t, ex[1], rows[1])
	if code != 0 {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
	want := `{"id":1,"name":"Ann","price":12.5,"at":"2026-12-30T12:00:00Z"}` + "\n" + `{"id":2,"name":null,"price":0.99,"at":null}` + "\n"
	if got := readBack(t, b); got != want {
		t.Errorf("got %s", got)
	}
}

// The node of the docs is valid behind a source.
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
