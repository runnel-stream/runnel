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
	d := descriptor(t, "sqs")
	if d.Version != "0.1.0" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	if len(d.Needs) != 1 || d.Needs[0].Kind != "aws" || d.Needs[0].Optional {
		t.Errorf("needs %+v", d.Needs)
	}
	docs := strings.Join(strings.Fields(d.Docs), " ")
	for _, s := range []string{"delivery is at least once", "**The rows of a deleted message can be lost.**", "when this node is done, not when the Pipeline is",
		"at most one batch, up to 10 messages, of each message group per Run", "sends all rows again", "in the last 5 minutes", "1,048,576 bytes",
		"does not find them", "until 10 minutes after `maxSeconds`", "It writes no output"} {
		if !strings.Contains(docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
	for _, a := range []string{"ReceiveMessage", "DeleteMessage", "ChangeMessageVisibility", "SendMessage", "GetQueueUrl"} {
		if !strings.Contains(docs, "`sqs:"+a+"`") {
			t.Errorf("docs do not mention sqs:%s", a)
		}
	}
	// The schema has every field of the config, and no other, with the
	// config's defaults and limits.
	var schema struct {
		Properties map[string]struct{ Default, Maximum any }
	}
	must(t, json.Unmarshal(d.ConfigSchema, &schema))
	c := reflect.TypeFor[config]()
	n := 0
	for i := range c.NumField() {
		if name := c.Field(i).Tag.Get("json"); name != "" {
			n++
			if _, ok := schema.Properties[name]; !ok {
				t.Errorf("the schema has no %s", name)
			}
		}
	}
	if len(schema.Properties) != n {
		t.Errorf("the schema has %d fields, the config %d", len(schema.Properties), n)
	}
	for name, want := range map[string][2]float64{
		"maxMessages": {defaultMessages, maxMessages}, "maxSeconds": {defaultSeconds, maxSeconds}, "emptyPolls": {defaultEmptyPolls, maxEmptyPolls},
		"delaySeconds": {0, maxDelaySeconds},
	} {
		if p := schema.Properties[name]; p.Default != want[0] || p.Maximum != want[1] {
			t.Errorf("%s: default %v, maximum %v, want %v", name, p.Default, p.Maximum, want)
		}
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t, "sqs")
	const base = `"queueUrl":"` + stdURL + `"`
	for _, c := range []string{`{"mode":"receive",` + base + `}`, `{"mode":"send",` + base + `,"attributes":{"a":"b.c"},"delaySeconds":900}`} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", c, err, errs)
		}
	}
	for _, c := range []string{
		`{}`, `{` + base + `}`, `{"mode":"peek",` + base + `}`, `{"mode":"send","queue":""}`, `{"mode":"send","queue":"q","accountId":"1"}`,
		`{"mode":"send",` + base + `,"endpoint":"https://h"}`, `{"mode":"receive",` + base + `,"maxMessages":100001}`, `{"mode":"receive",` + base + `,"delete":false}`,
		`{"mode":"receive",` + base + `,"format":"xml"}`, `{"mode":"send",` + base + `,"attributes":{"a":1}}`, `{"mode":"send",` + base + `,"delaySeconds":901}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The Pipelines of the docs are valid, and have a node of each mode.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t, "sqs")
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
			if name == "sqs" {
				var cfg config
				must(t, json.Unmarshal(n.Config.Raw, &cfg))
				must(t, cfg.check())
				if string(n.Credentials["aws"]) == "" {
					t.Errorf("%s: no aws credential", p.Name)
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

// The row of the docs is one this rill writes.
func TestDocsRow(t *testing.T) {
	_, block, _ := strings.Cut(descriptor(t, "sqs").Docs, "```json\n")
	text, _, _ := strings.Cut(block, "\n```")
	var row message
	dec := json.NewDecoder(strings.NewReader(text))
	dec.DisallowUnknownFields()
	must(t, dec.Decode(&row))
	if row.MessageID == "" || row.SentAt == "" || row.ReceiveCount != 1 || row.Body == nil || row.Attributes == nil {
		t.Errorf("%+v", row)
	}
}
