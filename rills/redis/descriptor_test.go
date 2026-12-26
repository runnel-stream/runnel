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

func descriptor(t *testing.T) *pipeline.Descriptor {
	t.Helper()
	b, err := os.ReadFile("descriptor.json")
	must(t, err)
	d, err := pipeline.ParseDescriptor(string(b))
	must(t, err)
	return d
}

func TestDescriptor(t *testing.T) {
	d := descriptor(t)
	if d.Version != "0.1.0" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	if want := []pipeline.Need{{Kind: "static", Name: "Redis login or certificates", Optional: true}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v", d.Needs)
	}
	for _, s := range []string{"no Redis\nCluster and no Sentinel", "A login needs the key `hosts`", "can read the\nvalues", "Delivery is at most once",
		"started again publishes all rows again", "started again pushes all rows again", "Items are gone from the list once they are taken",
		"If a later node fails, or the Run is stopped, the items are lost", "is written out before the next is taken", "stays in the list",
		"`allowPlaintext` with the text `true`", "it has only the code", "about 64 KiB at a time", "a batch is written all or none"} {
		if !strings.Contains(d.Docs, s) {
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
	// The modes are a pattern, since an enum of seven weighs more than
	// internal/params allows a starter rill.
	mode, _ := schema.Properties["mode"].(map[string]any)
	if want := "^(" + strings.Join(modes, "|") + ")$"; mode["pattern"] != want {
		t.Errorf("the mode's pattern is %v, want %s", mode["pattern"], want)
	}
	// A form may write every default into the config: each mode takes them.
	defaults := map[string]any{}
	for name, p := range schema.Properties {
		if v, ok := p.(map[string]any)["default"]; ok {
			defaults[name] = v
		}
	}
	for mode, more := range map[string]map[string]any{
		modeScan: {"match": "*"}, modeGet: {"key": "k"}, modeSet: {"key": "k"}, modeDelete: {"key": "k"},
		modePublish: {"channel": "c"}, modePush: {"key": "k"}, modePop: {"key": "k", "maxItems": 1},
	} {
		defaults["mode"], defaults["host"] = mode, "h:1"
		all, err := json.Marshal(defaults)
		must(t, err)
		var cfg config
		must(t, json.Unmarshal(all, &cfg))
		m, err := json.Marshal(more)
		must(t, err)
		must(t, json.Unmarshal(m, &cfg))
		if err := cfg.check(); err != nil {
			t.Errorf("mode %s with all defaults: %v", mode, err)
		}
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t)
	for _, c := range []string{
		`{}`, `{"mode":"get"}`, `{"host":"h:1"}`, `{"mode":"flush","host":"h:1"}`, `{"mode":"get","host":""}`,
		`{"mode":"get","host":"h:1","password":"p"}`, `{"mode":"get","host":"h:1","insecureSkipVerify":true}`,
		`{"mode":"scan","host":"h:1","match":""}`, `{"mode":"scan","host":"h:1","type":"json"}`, `{"mode":"scan","host":"h:1","maxKeys":1000001}`,
		`{"mode":"pop","host":"h:1","maxItems":1000001}`, `{"mode":"set","host":"h:1","ttlSeconds":-1}`, `{"mode":"push","host":"h:1","side":"top"}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The Pipelines of the docs are valid, one or more for each mode.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t)
	others := map[string]*pipeline.Descriptor{}
	shown := map[string]bool{}
	for _, block := range strings.Split(d.Docs, "```yaml\n")[1:] {
		text, _, _ := strings.Cut(block, "```")
		var p v1.Pipeline
		must(t, yaml.UnmarshalStrict([]byte(text), &p))
		images := map[string]*pipeline.ImageInfo{}
		for _, n := range p.Spec.Nodes {
			name, version, _ := strings.Cut(n.Rill, "@")
			nd := d
			if name != "redis" {
				if others[name] == nil {
					b, err := os.ReadFile("../" + name + "/descriptor.json")
					must(t, err)
					others[name], err = pipeline.ParseDescriptor(string(b))
					must(t, err)
				}
				nd = others[name]
			}
			if nd.Version != version {
				t.Errorf("%s: the docs name version %s of %s, which is at %s", p.Name, version, name, nd.Version)
			}
			raw := []byte(`{}`)
			if n.Config != nil {
				raw = n.Config.Raw
			}
			if errs, err := params.ValidateConfig(nd.ConfigSchema, raw); err != nil || len(errs) != 0 {
				t.Errorf("%s: %s: %v %v", p.Name, n.ID, err, errs)
			}
			if name == "redis" {
				var cfg config
				must(t, json.Unmarshal(raw, &cfg))
				must(t, cfg.check())
				if string(n.Credentials["static"]) != cfg.Credential {
					t.Errorf("%s: credential %q", p.Name, cfg.Credential)
				}
				shown[cfg.Mode] = true
			}
			images[n.ID] = &pipeline.ImageInfo{Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: nd}
		}
		if _, err := pipeline.Resolve(p.Spec, images); err != nil {
			t.Errorf("%s: %v", p.Name, err)
		}
	}
	if len(shown) != len(modes) {
		t.Errorf("examples of the modes %v", shown)
	}
}
