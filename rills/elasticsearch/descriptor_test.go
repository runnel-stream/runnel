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
	d := descriptor(t, "elasticsearch")
	if d.Version != "0.1.1" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	if want := []pipeline.Need{{Kind: "static", Name: "Elasticsearch login or API key", Optional: true}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v", d.Needs)
	}
	for _, s := range []string{"needs the key `hosts`**", "**Set `idField`.**", "writes the documents a second time", "at most 64 MiB", "at most 16 MiB",
		"starts once the input has ended", "A redirect fails the node", "is atomic", "does not work for either mode",
		"the key `allowPlaintext`", "late first copy", "is arbitrary", "in seconds", "With `limit` a search is not sent again", "raise `scrollKeepAliveMinutes`"} {
		if !strings.Contains(strings.ReplaceAll(strings.ReplaceAll(d.Docs, "\n", " "), "is `atomic`", "is atomic"), s) {
			t.Errorf("docs do not mention %q", s)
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
	d := descriptor(t, "elasticsearch")
	const base = `"mode":"bulk","url":"https://h:9200","index":"i"`
	if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(`{`+base+`,"refresh":false}`)); err != nil || len(errs) != 0 {
		t.Errorf("%v %v", err, errs)
	}
	for _, c := range []string{
		`{}`, `{"mode":"bulk","index":"i"}`, `{"mode":"copy","url":"https://h","index":"i"}`, `{"mode":"bulk","url":"h:9200","index":"i"}`,
		`{"mode":"bulk","url":"https://h","index":"_all"}`, `{"mode":"bulk","url":"https://h","index":"a/b"}`,
		`{` + base + `,"password":"p"}`, `{` + base + `,"credential":"../a"}`, `{` + base + `,"op":"upsert"}`, `{` + base + `,"refresh":true}`,
		`{` + base + `,"query":"a"}`, `{` + base + `,"sort":"a"}`, `{` + base + `,"source":[""]}`, `{` + base + `,"pageSize":10001}`, `{` + base + `,"batchBytes":33554433}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The Pipelines of the docs are valid, one or more for each mode.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t, "elasticsearch")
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
			if name == "elasticsearch" {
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
