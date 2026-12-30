package main

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

func descriptor(t *testing.T, name string) *pipeline.Descriptor {
	t.Helper()
	b, err := os.ReadFile("../" + name + "/descriptor.json")
	must(t, err)
	d, err := pipeline.ParseDescriptor(string(b))
	must(t, err)
	return d
}

func TestDescriptor(t *testing.T) {
	d := descriptor(t, "clickhouse")
	if d.Version != "0.1.0" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	if want := []pipeline.Need{{Kind: "static", Name: "ClickHouse password", Optional: true}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v", d.Needs)
	}
	docs := strings.Join(strings.Fields(d.Docs), " ")
	for _, s := range []string{"needs the key `hosts`**", "starts once the input has ended", "A redirect fails the node", "**A plain `MergeTree` table does not**",
		"non_replicated_deduplication_window = 1000", "numbers from 25.8 on", "never passed on as a row", "system.query_log", "It writes no output", "**A key that is not a column fails the node**"} {
		if !strings.Contains(docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
	for name := range settingModes {
		if !strings.Contains(docs, "`"+name) {
			t.Errorf("docs do not mention the setting %s", name)
		}
	}
	// The schema has every field of the config, and no other.
	var schema struct{ Properties map[string]any }
	must(t, json.Unmarshal(d.ConfigSchema, &schema))
	c := reflect.TypeFor[config]()
	n := 0
	for i := range c.NumField() {
		if name := c.Field(i).Tag.Get("json"); name != "" {
			n++
			if schema.Properties[name] == nil {
				t.Errorf("the schema has no %s", name)
			}
		}
	}
	if len(schema.Properties) != n {
		t.Errorf("the schema has %d fields, the config %d", len(schema.Properties), n)
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t, "clickhouse")
	const base = `"mode":"query","host":"h"`
	for _, c := range []string{
		`{` + base + `,"params":{"a":null,"b":[1]},"settings":{"a":1}}`, `{` + base + `,"host":"::1","table":"a-b.c","columns":["n.a"]}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", c, err, errs)
		}
	}
	for _, c := range []string{
		`{}`, `{"mode":"query"}`, `{"host":"h"}`, `{"mode":"lookup","host":"h"}`, `{"mode":"query","host":"https://h"}`, `{` + base + `,"password":"p"}`,
		`{` + base + `,"credential":"../a"}`, `{` + base + `,"tls":"off"}`, `{` + base + `,"port":0}`, `{` + base + `,"sql":""}`, `{` + base + `,"params":[1]}`,
		`{` + base + `,"params":{"a":{}}}`, `{` + base + `,"table":"a;b"}`, `{` + base + `,"table":"a.b.c"}`, `{` + base + `,"columns":["a b"]}`,
		`{` + base + `,"settings":{"a":[]}}`, `{` + base + `,"batchRows":1000001}`, `{` + base + `,"batchBytes":67108865}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The Pipelines of the docs are valid, and have a node of each mode.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t, "clickhouse")
	modes := map[string]bool{}
	for _, block := range strings.Split(d.Docs, "```yaml\n")[1:] {
		text, _, _ := strings.Cut(block, "```")
		var p v1.Pipeline
		must(t, yaml.UnmarshalStrict([]byte(text), &p))
		images := map[string]*pipeline.ImageInfo{}
		for _, n := range p.Spec.Nodes {
			name, version, _ := strings.Cut(n.Rill, "@")
			nd := descriptor(t, name)
			if nd.Version != version {
				t.Errorf("%s: the docs name version %s of %s, which is at %s", p.Name, version, name, nd.Version)
			}
			if errs, err := params.ValidateConfig(nd.ConfigSchema, n.Config.Raw); err != nil || len(errs) != 0 {
				t.Errorf("%s: %s: %v %v", p.Name, n.ID, err, errs)
			}
			if name == "clickhouse" {
				var cfg config
				must(t, json.Unmarshal(n.Config.Raw, &cfg))
				must(t, cfg.check())
				if string(n.Credentials["static"]) != cfg.Credential {
					t.Errorf("%s: credential %q", p.Name, cfg.Credential)
				}
				modes[cfg.Mode] = true
			}
			images[n.ID] = &pipeline.ImageInfo{Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: nd}
		}
		if _, err := pipeline.Resolve(p.Spec, images); err != nil {
			t.Errorf("%s: %v", p.Name, err)
		}
	}
	if len(modes) != 2 {
		t.Errorf("examples of the modes %v", modes)
	}
}
