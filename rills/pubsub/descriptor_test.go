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
	d := descriptor(t, "pubsub")
	if d.Version != "0.1.0" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	if want := []pipeline.Need{{Kind: "gcp", Scopes: []string{"https://www.googleapis.com/auth/pubsub"}}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v", d.Needs)
	}
	docs := strings.Join(strings.Fields(d.Docs), " ")
	for _, s := range []string{"**Delivery is at least once**", "at most 100000", "extends their deadline to 2 minutes, every 40 seconds", "each waits up to 5 seconds",
		"are lost to the Run**", "up to 1000 messages or 10 MB", "sends all rows again**", "for up to a minute", "It writes no output"} {
		if !strings.Contains(docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
	// The times and counts of the docs are those of the program.
	if l := defaultLimits; l.lease.Minutes() != 2 || l.renew.Seconds() != 40 || l.pull.Seconds() != 5 || l.retry.Minutes() != 1 ||
		mostMessages != 100000 || defaultEmptyPulls != 3 || pullMessages != 1000 || maxAnswer != 64<<20 {
		t.Error("the docs tell other limits")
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
			if !strings.Contains(docs, "| `"+name+"` |") {
				t.Errorf("no table of the docs has %s", name)
			}
		}
	}
	if len(schema.Properties) != n {
		t.Errorf("the schema has %d fields, the config %d", len(schema.Properties), n)
	}
}

func TestSchema(t *testing.T) {
	d := descriptor(t, "pubsub")
	for _, c := range []string{
		"{" + pullBase + `,"format":"json","maxMessages":100000,"maxSeconds":60,"emptyPulls":1,"region":"northamerica-northeast1"}`,
		"{" + pubBase + `,"dataField":"a.b","dataFormat":"base64","attributes":{"x":"y"},"orderingKeyField":"k","timeoutMs":1}`,
		`{"mode":"pull","subscription":"projects/example.com:my-project/subscriptions/a.b_c~d+e%f"}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", c, err, errs)
		}
		var cfg config
		must(t, json.Unmarshal([]byte(c), &cfg))
		must(t, cfg.check())
	}
	for _, c := range []string{
		`{}`, `{"mode":"push"}`, "{" + pullBase + `,"endpoint":"x"}`, "{" + pullBase + `,"region":"a.b"}`, "{" + pullBase + `,"maxMessages":100001}`,
		"{" + pullBase + `,"format":"xml"}`, "{" + pullBase + `,"emptyPulls":-1}`, `{"mode":"pull","subscription":"a?b"}`, "{" + pubBase + `,"attributes":{"x":1}}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The Pipelines of the docs are valid, and have a node of each mode.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t, "pubsub")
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
			if name == "pubsub" {
				var cfg config
				must(t, json.Unmarshal(n.Config.Raw, &cfg))
				must(t, cfg.check())
				if n.Credentials["gcp"] == "" {
					t.Errorf("%s: %s has no gcp credential", p.Name, n.ID)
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
