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

func descriptor(t *testing.T) *pipeline.Descriptor {
	t.Helper()
	d, err := pipeline.ParseDescriptor(read(t, "descriptor.json"))
	must(t, err)
	return d
}

func TestDescriptor(t *testing.T) {
	d := descriptor(t)
	if d.Version != "0.1.3" || d.Category != "transform" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, input %v, recovery %q", d.Version, d.Category, d.Network, d.Input, d.Recovery)
	}
	kinds := map[string]bool{}
	for _, n := range d.Needs {
		kinds[n.Kind] = n.Optional
	}
	if want := map[string]bool{"gcp": true, "aws": true, "static": true}; !reflect.DeepEqual(kinds, want) {
		t.Errorf("needs (optional) %v, want %v", kinds, want)
	}
	for _, s := range []string{"The input is not read", "A dbt project is code", "runs dbt again from the start", "can hold values of your data", "`gitToken`", "`ca`",
		"package-lock.yml", "Snowflake, Redshift, Databricks", "Without `maximumBytesBilled`", "18 seconds"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
}

// The schema has every field of the config, and no other, at any depth.
func TestSchemaFields(t *testing.T) {
	var schema map[string]any
	must(t, json.Unmarshal(descriptor(t).ConfigSchema, &schema))
	var check func(path string, s map[string]any, c reflect.Type)
	check = func(path string, s map[string]any, c reflect.Type) {
		props, _ := s["properties"].(map[string]any)
		if len(props) != c.NumField() {
			t.Errorf("%s: the schema has %d fields, the config %d", path, len(props), c.NumField())
		}
		for i := range c.NumField() {
			name := c.Field(i).Tag.Get("json")
			p, ok := props[name].(map[string]any)
			if !ok {
				t.Errorf("the schema has no %s%s", path, name)
				continue
			}
			ft := c.Field(i).Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				check(path+name+".", p, ft)
			}
		}
	}
	check("", schema, reflect.TypeFor[config]())
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t)
	for _, c := range []string{
		`{}`, `{` + bucketJSON + `}`, `{` + pgJSON + `}`,
		`{` + bucketJSON + `,` + pgJSON + `,"command":"docs"}`,
		`{` + bucketJSON + `,` + pgJSON + `,"args":["x"]}`,
		`{` + bucketJSON + `,` + pgJSON + `,"select":["--debug"]}`,
		`{` + bucketJSON + `,` + pgJSON + `,"vars":"a: 1"}`,
		`{` + bucketJSON + `,"target":{"type":"snowflake"}}`,
		`{` + bucketJSON + `,"target":{"type":"postgres","password":"x"}}`,
		`{"project":{"git":{"url":"https://h/x"}},` + pgJSON + `}`,
		`{"project":{"git":{"url":"ssh://h/x","ref":"main"}},` + pgJSON + `}`,
		`{"project":{"git":{"url":"https://me:x@h/x","ref":"main"}},` + pgJSON + `}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The Pipelines of the docs are valid, and the runner takes their configs.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t)
	seen := map[string]bool{}
	for _, text := range strings.Split(d.Docs, "```yaml\n")[1:] {
		text, _, _ = strings.Cut(text, "```")
		if !strings.HasPrefix(text, "apiVersion") {
			var n v1.Node
			must(t, yaml.UnmarshalStrict([]byte(text), &n))
			if len(n.Needs) != 1 || !n.Needs[0].Optional || !reflect.DeepEqual(n.Needs[0].Permissions.Actions, d.Needs[1].Permissions.Actions) {
				t.Errorf("needs %+v", n.Needs)
			}
			continue
		}
		var p v1.Pipeline
		must(t, yaml.UnmarshalStrict([]byte(text), &p))
		must(t, params.CheckPlaceholders(p.Spec))
		n := p.Spec.Nodes[1]
		if n.Rill != "dbt@"+d.Version {
			t.Errorf("the docs name %s", n.Rill)
		}
		images := map[string]*pipeline.ImageInfo{
			"start":  {Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: &pipeline.Descriptor{Category: pipeline.CategorySource}},
			"models": {Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: d},
		}
		if _, err := pipeline.Resolve(p.Spec, images); err != nil {
			t.Error(err)
		}
		if errs, err := params.ValidateConfig(d.ConfigSchema, n.Config.Raw); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", n.Config.Raw, err, errs)
		}
		var cfg config
		must(t, json.Unmarshal(n.Config.Raw, &cfg))
		must(t, cfg.check())
		seen[cfg.Target.Type] = true
	}
	if !seen[typePostgres] || !seen[typeBigQuery] {
		t.Errorf("examples for %v only", seen)
	}
	_, text, _ := strings.Cut(d.Docs, "```json\n")
	text, _, _ = strings.Cut(text, "```")
	for line := range strings.Lines(text) {
		var r row
		must(t, json.Unmarshal([]byte(line), &r))
		equal(t, r, json.RawMessage(line))
	}
}

// The docs name the versions the image installs, all of them pinned.
func TestVersions(t *testing.T) {
	constraints, docs := read(t, "constraints.txt"), descriptor(t).Docs
	pin := regexp.MustCompile(`^[A-Za-z0-9._-]+==[A-Za-z0-9.+!]+$`)
	for line := range strings.Lines(constraints) {
		if line = strings.TrimSpace(line); !strings.HasPrefix(line, "#") && !pin.MatchString(line) {
			t.Errorf("constraints.txt: %q pins nothing", line)
		}
	}
	dockerfile, err := os.ReadFile("../Dockerfile")
	must(t, err)
	for _, name := range []string{"dbt-core", "dbt-postgres", "dbt-bigquery"} {
		m := regexp.MustCompile(`(?m)^` + name + `==(.+)$`).FindStringSubmatch(constraints)
		if m == nil {
			t.Errorf("constraints.txt does not pin %s", name)
			continue
		}
		if !strings.Contains(docs, name+" "+m[1]) {
			t.Errorf("the docs do not say %s %s", name, m[1])
		}
		if !strings.Contains(string(dockerfile), name+"=="+m[1]) {
			t.Errorf("the Dockerfile does not install %s==%s", name, m[1])
		}
	}
}
