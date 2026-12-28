package main

import (
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"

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
	if d.Version != "0.1.1" || !d.Network || d.Input == nil || d.Recovery != "atomic" {
		t.Errorf("version %q, network %v, input %v, recovery %q", d.Version, d.Network, d.Input, d.Recovery)
	}
	if want := []pipeline.Need{{Kind: "static", Name: "Slack bot token or webhook URL"}}; !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v: the credential is required", d.Needs)
	}
	for _, s := range []string{"does not promise exactly-once", "A message may be sent more than once", "`atomic`", "post one message twice", "`chat:write`", "40,000"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
}

func TestSchemaRefuses(t *testing.T) {
	d := descriptor(t)
	for _, c := range []string{
		`{}`, `{"text":"x"}`, `{"credential":"a"}`, `{"credential":"a","text":""}`, `{"credential":"../a","text":"x"}`,
		`{"credential":"a","text":"x","mode":"all"}`, `{"credential":"a","text":"x","blocks":{}}`,
		`{"credential":"a","text":"x","maxRetries":21}`, `{"credential":"a","text":"x","token":"t"}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c)); err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

// The config of the docs is valid and sends what they say.
func TestDocsExample(t *testing.T) {
	d := descriptor(t)
	ex := regexp.MustCompile("(?s)```json\n(.*?)```").FindStringSubmatch(d.Docs)
	if ex == nil {
		t.Fatal("no example")
	}
	if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(ex[1])); err != nil || len(errs) != 0 {
		t.Fatalf("%v %v", err, errs)
	}
	f := newFake(t)
	dir := withToken(t)
	must(t, os.Rename(dir+"/team", dir+"/team-slack"))
	code, _, errb := runSlack(t, f, dir, ex[1], `{"service":"web","version":"1.2","state":"done"}`+"\n")
	if code != 0 || len(f.got) != 1 || f.got[0].body["text"] != "web 1.2: done" {
		t.Errorf("exit %d, %d messages: %s", code, len(f.got), errb)
	}
}
