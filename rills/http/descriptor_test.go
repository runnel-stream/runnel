package main

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

func descriptor(t *testing.T) *pipeline.Descriptor {
	t.Helper()
	b, err := os.ReadFile("descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(string(b))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDescriptor(t *testing.T) {
	d := descriptor(t)
	if d.Version != "0.1.3" || d.Category != "transform" || !d.Network || d.Recovery != "atomic" {
		t.Errorf("version %q, category %q, network %v, recovery %q", d.Version, d.Category, d.Network, d.Recovery)
	}
	for _, s := range []string{"## Paging", "default 1000, at most 100000", "fails the node, so that a part of\n  a list never looks like all of it",
		"must have the scheme, host and port\nof `url`, with or without `auth`", "8 KiB", "again fetches from the first page"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
	if strings.Contains(d.Docs, "\u2014") {
		t.Error("an em dash in the docs")
	}
}

// The configs in the docs are valid for the schema.
func TestDocsExamples(t *testing.T) {
	d := descriptor(t)
	blocks := regexp.MustCompile("(?s)```json\n(.*?)```").FindAllStringSubmatch(d.Docs, -1)
	if len(blocks) != 2 {
		t.Fatalf("%d examples, want 2", len(blocks))
	}
	for _, m := range blocks {
		if errs, err := params.ValidateConfig(d.ConfigSchema, json.RawMessage(m[1])); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", m[1], err, errs)
		}
	}
}

func TestSchemaPaging(t *testing.T) {
	d := descriptor(t)
	for paging, ok := range map[string]bool{
		`{"type":"link"}`: true,
		`{"type":"cursor","path":"a.b","param":"c","morePath":"more","maxPages":100000}`:         true,
		`{"type":"offset","param":"o","itemsPath":"items","limitParam":"limit","limit":1000000}`: true,
		`{"type":"page","start":0}`:         true,
		`{}`:                                false,
		`{"type":"next"}`:                   false,
		`{"type":"link","maxPages":0}`:      false,
		`{"type":"link","maxPages":100001}`: false,
		`{"type":"page","start":-1}`:        false,
		`{"type":"offset","limit":0}`:       false,
		`{"type":"nextUrl","path":""}`:      false,
		`{"type":"link","pages":3}`:         false,
	} {
		errs, err := params.ValidateConfig(d.ConfigSchema, json.RawMessage(`{"url":"http://h","paging":`+paging+`}`))
		if err != nil || (len(errs) == 0) != ok {
			t.Errorf("%s: %v %v", paging, err, errs)
		}
	}
}
