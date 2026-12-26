package main

import (
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rilltest"
)

func TestConfigRefused(t *testing.T) {
	const at = `"hosts":["h:1"],"database":"d","collection":"c"`
	for cfg, text := range map[string]string{
		`{}`:                        "mode is required",
		`{"mode":"copy"}`:           "not one of",
		`{"mode":"find","uri":"x"}`: "unknown field",
		`{"mode":"find"}`:           "hosts is required",
		`{"mode":"find","hosts":["mongodb://u:` + payload + `@h:1"]}`:                          "hosts[0] is not host:port",
		`{"mode":"find","hosts":["/tmp/mongodb-27017.sock"]}`:                                  "hosts[0]",
		`{"mode":"find","hosts":["h:1,evil:1"]}`:                                               "hosts[0]",
		`{"mode":"find","hosts":["h:1/?tls=false"]}`:                                           "hosts[0]",
		`{"mode":"find","srv":true,"hosts":["a.b.c","d.e.f"]}`:                                 "with srv",
		`{"mode":"find","srv":true,"hosts":["a.b.c:27017"]}`:                                   "with srv",
		`{"mode":"find","srv":true,"hosts":["a.b.c/?tlsInsecure=true"]}`:                       "with srv",
		`{"mode":"find","srv":true,"hosts":["u:p@a.b.c"]}`:                                     "with srv",
		`{"mode":"find","hosts":["h:1"]}`:                                                      "database is required",
		`{"mode":"find","hosts":["h:1"],"database":"a.b"}`:                                     "not a database's name",
		`{"mode":"find","hosts":["h:1"],"database":"d"}`:                                       "collection is required",
		`{"mode":"find","hosts":["h:1"],"database":"d","collection":"$cmd"}`:                   "not a collection's name",
		`{"mode":"find",` + at + `,"credential":"../x"}`:                                       "not a credential name",
		`{"mode":"find",` + at + `,"authSource":"x"}`:                                          "without a credential",
		`{"mode":"find",` + at + `,"limit":-1}`:                                                "limit is -1",
		`{"mode":"find",` + at + `,"batchSize":100001}`:                                        "batchSize",
		`{"mode":"find",` + at + `,"filter":[1]}`:                                              "filter: not a JSON object",
		`{"mode":"find",` + at + `,"filter":""}`:                                               "filter: not a JSON object",
		`{"mode":"find",` + at + `,"filter":[]}`:                                               "filter: not a JSON object",
		`{"mode":"find",` + at + `,"projection":""}`:                                           "projection: not a JSON object",
		`{"mode":"find",` + at + `,"filter":{"a":[{"b":1,"b":2}]}}`:                            "same field twice",
		`{"mode":"aggregate",` + at + `,"pipeline":[{"$search":{"sort":{"a":1,"b":-1}}}]}`:     "$search with a sort of several fields",
		`{"mode":"aggregate",` + at + `,"pipeline":[{"$searchMeta":{"sort":{"a":1,"b":-1}}}]}`: "$searchMeta with a sort",
		`{"mode":"find",` + at + `,"filter":{"a":{"$oid":"x"}}}`:                               "filter: not valid Extended JSON",
		`{"mode":"find",` + at + `,"sort":{"a":1,"b":1}}`:                                      "no order here",
		`{"mode":"find",` + at + `,"sort":[{"a":1},2]}`:                                        "sort: not a JSON object",
		`{"mode":"find",` + at + `,"keyFields":["a"]}`:                                         "keyFields is not for mode find",
		`{"mode":"insert",` + at + `,"filter":{"a":1}}`:                                        "filter is not for mode insert",
		`{"mode":"insert",` + at + `,"merge":true}`:                                            "merge is not for mode insert",
		`{"mode":"insert",` + at + `,"onDuplicate":"update"}`:                                  "not fail or skip",
		`{"mode":"aggregate",` + at + `}`:                                                      "pipeline is required",
		`{"mode":"aggregate",` + at + `,"pipeline":{"$match":{}}}`:                             "not a JSON array",
		`{"mode":"aggregate",` + at + `,"pipeline":"[],\"x\":[1]"}`:                            "not a JSON array",
		`{"mode":"aggregate",` + at + `,"pipeline":[1]}`:                                       "stage 1 is not an object",
		`{"mode":"aggregate",` + at + `,"pipeline":[{"$sort":{"a":1,"b":1}}]}`:                 "as a text",
		`{"mode":"upsert",` + at + `}`:                                                         "keyFields is required",
		`{"mode":"delete",` + at + `,"keyFields":["a..b"]}`:                                    "keyFields[0]",
		`{"mode":"delete",` + at + `,"keyFields":["$where"]}`:                                  "keyFields[0]",
		`{"mode":"delete",` + at + `,"keyFields":["a","a"]}`:                                   "given twice",
	} {
		r := do(t, cfg, "")
		r.fails(t, text)
	}
}

func TestConfigAccepted(t *testing.T) {
	const at = `"hosts":["H.example:027017"],"database":"d","collection":"a.b"`
	for _, cfg := range []string{
		// The defaults of other modes, as a form writes them.
		`{"mode":"insert",` + at + `,"filter":{},"sort":[],"pipeline":[],"limit":0,"merge":false,"onDuplicate":"fail","keyFields":[],"allowWrite":false}`,
		`{"mode":"find",` + at + `,"sort":{"a":-1},"filter":null}`,
		`{"mode":"aggregate",` + at + `,"pipeline":[{"$sort":{"a":1}}]}`,
		`{"mode":"aggregate",` + at + `,"pipeline":[{"$search":{"sort":{"a":1}}},{"$match":{"sort":{"a":1,"b":1}}}]}`,
		`{"mode":"aggregate",` + at + `,"pipeline":"[{\"$search\":{\"sort\":{\"a\":1,\"b\":-1}}}]"}`,
		`{"mode":"find","srv":true,"hosts":["Cluster0.abc.mongodb.net"],"database":"d","collection":"c"}`,
	} {
		var c config
		must(t, rill.ReadConfig(rilltest.Config(t, cfg), &c))
		if err := c.check(); err != nil {
			t.Errorf("%s: %v", cfg, err)
		}
		if c.SRV != c.TLS || c.Hosts[0] != strings.ToLower(c.Hosts[0]) || !c.SRV && c.Hosts[0] != "h.example:27017" {
			t.Errorf("%s: %+v", cfg, c)
		}
	}
}
