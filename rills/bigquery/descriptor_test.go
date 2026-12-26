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
	if d.Version != "0.1.1" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	if want := []pipeline.Need{{Kind: "gcp", Scopes: []string{"https://www.googleapis.com/auth/bigquery"}}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v: the credential is required", d.Needs)
	}
	for _, s := range []string{"Without `maximumBytesBilled` a query can scan, and bill, any amount", "does not load its rows twice, if `location`", "that is new work", "runs its query again", "staging table",
		"There is no mode that streams rows", "BigQuery Job User"} {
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
	d := descriptor(t)
	for _, c := range []string{
		`{}`, `{"mode":"query","query":"x"}`, `{"project":"my-project"}`, `{"project":"My Project","mode":"query"}`,
		`{"project":"my-project","mode":"stream"}`, `{"project":"my-project","mode":"query","maximumBytesBilled":0}`,
		`{"project":"my-project","mode":"query","key":"x"}`, `{"project":"my-project","mode":"load","dataset":"p.d"}`,
		`{"project":"my-project","mode":"load","writeDisposition":"WRITE_APPEND"}`, `{"project":"my-project","mode":"load","schema":[{"name":"a"}]}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The types of a column are a pattern, since an enum of so many makes the
// schema too heavy to check a large config against. It takes what the enum
// did, and only types the rill knows.
func TestSchemaColumnTypes(t *testing.T) {
	d := descriptor(t)
	takes := func(typ string) bool {
		t.Helper()
		b, err := json.Marshal(map[string]any{"project": "my-project", "mode": "load", "dataset": "d", "table": "t",
			"createDisposition": "ifNeeded", "schema": []any{map[string]any{"name": "a", "type": typ}}})
		must(t, err)
		errs, err := params.ValidateConfig(d.ConfigSchema, b)
		must(t, err)
		return len(errs) == 0
	}
	for _, typ := range []string{"STRING", "BYTES", "INT64", "FLOAT64", "BOOL", "NUMERIC", "BIGNUMERIC", "DATE", "TIME",
		"DATETIME", "TIMESTAMP", "JSON", "GEOGRAPHY"} {
		if _, ok := columnTypes[typ]; !ok || !takes(typ) {
			t.Errorf("%s: known to the rill: %v, taken by the schema: %v", typ, ok, takes(typ))
		}
	}
	for _, typ := range []string{"", "RECORD", "STRUCT", "INTERVAL", "int64", "STRINGS", "XDATE", "DATE\n", "DATE|TIME", "ARRAY<DATE>"} {
		if takes(typ) {
			t.Errorf("the schema takes %q", typ)
		}
	}
}

// The examples of the docs are valid.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t)
	valid := func(raw []byte) {
		t.Helper()
		if errs, err := params.ValidateConfig(d.ConfigSchema, raw); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", raw, err, errs)
		}
		var cfg config
		must(t, json.Unmarshal(raw, &cfg))
		must(t, cfg.check())
	}
	_, text, _ := strings.Cut(d.Docs, "```yaml\n")
	text, _, _ = strings.Cut(text, "```")
	var p v1.Pipeline
	must(t, yaml.UnmarshalStrict([]byte(text), &p))
	images := map[string]*pipeline.ImageInfo{}
	for _, n := range p.Spec.Nodes {
		info := &pipeline.ImageInfo{Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: d}
		if n.ID == "start" {
			info.Descriptor = &pipeline.Descriptor{Category: pipeline.CategorySource}
		} else {
			valid(n.Config.Raw)
			if n.Rill != "bigquery@"+d.Version {
				t.Errorf("the docs name %s", n.Rill)
			}
		}
		images[n.ID] = info
	}
	if _, err := pipeline.Resolve(p.Spec, images); err != nil {
		t.Error(err)
	}
	blocks := strings.Split(d.Docs, "```json\n")[1:]
	if len(blocks) != 2 {
		t.Errorf("%d JSON examples", len(blocks))
	}
	for _, b := range blocks {
		text, _, _ := strings.Cut(b, "```")
		valid([]byte(text))
	}
}
