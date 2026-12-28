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
	if want := []pipeline.Need{{Kind: "static", Name: "SFTP password or private key"}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v: the credential is required", d.Needs)
	}
	for _, s := range []string{"can read and change the files and capture the\npassword", "ssh-keyscan -t ed25519", "Deleting cannot be undone",
		"reads again every file", "jump hosts", "login directory"} {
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
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t)
	const conn = `"host":"h","user":"u","credential":"box"`
	for _, c := range []string{
		`{}`, `{` + conn + `}`, `{"mode":"list","path":"x"}`, `{` + conn + `,"mode":"copy"}`, `{` + conn + `,"mode":"list","password":"p"}`,
		`{` + conn + `,"mode":"list","path":""}`, `{` + conn + `,"mode":"read","paths":[]}`, `{` + conn + `,"mode":"read","afterRead":"burn"}`,
		`{` + conn + `,"mode":"write","path":"x","fileMode":"rw"}`, `{` + conn + `,"mode":"list","port":0}`,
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
	modes := map[string]bool{}
	for _, block := range strings.Split(d.Docs, "```yaml\n")[1:] {
		text, _, _ := strings.Cut(block, "```")
		var p v1.Pipeline
		must(t, yaml.UnmarshalStrict([]byte(text), &p))
		images := map[string]*pipeline.ImageInfo{}
		for _, n := range p.Spec.Nodes {
			name, version, _ := strings.Cut(n.Rill, "@")
			nd := d
			if name != "sftp" {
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
			if name == "sftp" {
				var cfg config
				must(t, json.Unmarshal(raw, &cfg))
				must(t, cfg.check())
				if len(cfg.pins) != 0 || string(n.Credentials["static"]) != cfg.Credential {
					t.Errorf("%s: %d host keys, which a password's credential refuses, credential %q", p.Name, len(cfg.pins), cfg.Credential)
				}
				modes[cfg.Mode] = true
			}
			images[n.ID] = &pipeline.ImageInfo{Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: nd}
		}
		if _, err := pipeline.Resolve(p.Spec, images); err != nil {
			t.Errorf("%s: %v", p.Name, err)
		}
	}
	if len(modes) != 3 {
		t.Errorf("examples of the modes %v", modes)
	}
}
