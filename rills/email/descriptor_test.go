package main

import (
	"encoding/json"
	"os"
	"reflect"
	"regexp"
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
	d := descriptor(t, "email")
	if d.Version != "0.1.0" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	if want := []pipeline.Need{{Kind: "static", Name: "SMTP login", Optional: true}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v", d.Needs)
	}
	for _, s := range []string{"does not promise exactly-once", "An email may be sent more than once", "needs the key `hosts`**", "same `Message-ID`",
		"to all its recipients or to nobody", "more than 10 MiB", "32 MiB for all", "the first 100 rows"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
	// The schema has every field of the config, and no other.
	var schema struct{ Properties map[string]any }
	must(t, json.Unmarshal(d.ConfigSchema, &schema))
	c := reflect.TypeFor[config]()
	for i := range c.NumField() {
		if name := c.Field(i).Tag.Get("json"); schema.Properties[name] == nil {
			t.Errorf("the schema has no %s", name)
		}
	}
	if len(schema.Properties) != c.NumField() {
		t.Errorf("the schema has %d fields, the config %d", len(schema.Properties), c.NumField())
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t, "email")
	const base = `"host":"h","from":"a@b","subject":"s"`
	for _, c := range []string{
		`{}`, `{"host":"h","from":"a@b"}`, `{` + base + `,"to":"a@b"}`, `{` + base + `,"to":[""]}`, `{` + base + `,"security":"ssl"}`, `{` + base + `,"port":0}`,
		`{` + base + `,"mode":"all"}`, `{` + base + `,"password":"p"}`, `{` + base + `,"maxMessages":0}`, `{` + base + `,"credential":"../a"}`,
		`{` + base + `,"attachRows":{"format":"xlsx"}}`, `{` + base + `,"attachRows":{"name":"x"}}`, `{` + base + `,"timeoutMs":600001}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The examples of the docs are valid, and the Pipeline's node has the
// credential its config names.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t, "email")
	check := func(raw []byte) config {
		t.Helper()
		if errs, err := params.ValidateConfig(d.ConfigSchema, raw); err != nil || len(errs) != 0 {
			t.Errorf("%v %v", err, errs)
		}
		var cfg config
		must(t, json.Unmarshal(raw, &cfg))
		_, err := newEmails(cfg)
		must(t, err)
		return cfg
	}
	ex := regexp.MustCompile("(?s)```json\n(.*?)```").FindStringSubmatch(d.Docs)
	if ex == nil {
		t.Fatal("no example of a config")
	}
	check([]byte(ex[1]))
	_, text, ok := strings.Cut(d.Docs, "```yaml\n")
	if !ok {
		t.Fatal("no example of a Pipeline")
	}
	text, _, _ = strings.Cut(text, "```")
	var p v1.Pipeline
	must(t, yaml.UnmarshalStrict([]byte(text), &p))
	images := map[string]*pipeline.ImageInfo{}
	for _, n := range p.Spec.Nodes {
		name, version, _ := strings.Cut(n.Rill, "@")
		nd := descriptor(t, name)
		if nd.Version != version {
			t.Errorf("the docs name version %s of %s, which is at %s", version, name, nd.Version)
		}
		if errs, err := params.ValidateConfig(nd.ConfigSchema, n.Config.Raw); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", n.ID, err, errs)
		}
		if name == "email" {
			if cfg := check(n.Config.Raw); string(n.Credentials["static"]) != cfg.Credential {
				t.Errorf("credential %q", cfg.Credential)
			}
		}
		images[n.ID] = &pipeline.ImageInfo{Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: nd}
	}
	_, err := pipeline.Resolve(p.Spec, images)
	must(t, err)
}
