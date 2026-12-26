package main

import (
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	bucketJSON = `"project":{"bucket":"gs://b/p/"}`
	pgJSON     = `"target":{"type":"postgres","host":"h","database":"d","user":"u","schema":"s"}`
	bqJSON     = `"target":{"type":"bigquery","project":"my-project","dataset":"d"}`
)

func TestConfigErrors(t *testing.T) {
	good := bucketJSON + `,"credential":"db",` + pgJSON
	target := func(s string) string { return `{` + bucketJSON + `,"credential":"db","target":` + s + `}` }
	git := func(s string) string { return `{"credential":"db",` + pgJSON + `,"project":{"git":` + s + `}}` }
	for cfg, want := range map[string]string{
		``:                     "one of project.bucket and project.git is required",
		`{` + bucketJSON + `}`: "target.type is required",
		`{"project":{"bucket":"gs://b/p/","git":{}}}`:             "both set",
		`{"project":{"bucket":"gs://b/"}}`:                        "whole bucket",
		`{"project":{"bucket":"gs://b/p.tar"}}`:                   "project.bucket must be a gs:// or s3:// URL",
		`{` + bucketJSON + `,` + pgJSON + `}`:                     "credential is required for postgres",
		`{` + bucketJSON + `,"credential":"../x",` + pgJSON + `}`: "is not a credential name",
		`{` + bucketJSON + `,"credential":"db",` + bqJSON + `}`:   "credential is for postgres and for a private git repository",

		`{` + good + `,"command":"docs"}`:                        `command "docs" is not`,
		`{` + good + `,"command":"run-operation"}`:               "is not run, build",
		`{` + good + `,"command":"test","fullRefresh":true}`:     "fullRefresh is not for the command test",
		`{` + good + `,"command":"snapshot","fullRefresh":true}`: "fullRefresh is not for the command snapshot",
		`{` + good + `,"select":["a","--profiles-dir=/x"]}`:      "select[1] is empty, starts with -",
		`{` + good + `,"exclude":[" "]}`:                         "exclude[0] is empty",
		`{` + good + `,"vars":[1]}`:                              "vars must be an object",
		`{` + good + `,"vars":"a: 1"}`:                           "vars must be an object",
		`{` + good + `,"timeoutMs":-1}`:                          "timeoutMs must be",
		`{` + good + `,"args":["--debug"]}`:                      `unknown field "args"`,

		target(`{"type":"snowflake"}`):                                                                     "is not postgres or bigquery",
		target(`{"type":"postgres","database":"d","user":"u","schema":"s"}`):                               "target.host is required",
		target(`{"type":"postgres","host":"h","database":"d","user":"u"}`):                                 "target.schema is required",
		target(`{"type":"postgres","host":"/tmp","database":"d","user":"u","schema":"s"}`):                 "is not a host name",
		target(`{"type":"postgres","host":"h","port":70000,"database":"d","user":"u","schema":"s"}`):       "target.port is",
		target(`{"type":"postgres","host":"h","database":"d","user":"{{ x }}","schema":"s"}`):              "target.user holds a template",
		target(`{"type":"postgres","host":"h","database":"d","user":"u","schema":"s","sslmode":"prefer"}`): "is not disable, require or verify-full",
		target(`{"type":"postgres","host":"h","database":"d","user":"u","schema":"s","dataset":"x"}`):      "target.dataset is not for type postgres",
		target(`{"type":"postgres","name":"a b"}`):                                                         "target.name",
		target(`{"type":"postgres","threads":-1}`):                                                         "target.threads",
		target(`{"type":"bigquery","dataset":"d"}`):                                                        "target.project is required",
		target(`{"type":"bigquery","project":"my-project"}`):                                               "target.dataset is required",
		target(`{"type":"bigquery","project":"my-project","dataset":"d","host":"h"}`):                      "target.host is not for type bigquery",
		target(`{"type":"bigquery","project":"my-project","dataset":"d","maximumBytesBilled":-1}`):         "maximumBytesBilled",
		target(`{"type":"bigquery","project":"my-project","dataset":"d","priority":"high"}`):               "target.priority",

		git(`{"url":"ssh://git@h/x.git","ref":"main"}`):               "must be the https:// URL",
		git(`{"url":"git@github.com:a/b.git","ref":"main"}`):          "must be the https:// URL",
		git(`{"url":"git://h/x","ref":"main"}`):                       "must be the https:// URL",
		git(`{"url":"http://h/x","ref":"main"}`):                      "must be the https:// URL",
		git(`{"url":"file:///etc","ref":"main"}`):                     "must be the https:// URL",
		git(`{"url":"/srv/repo","ref":"main"}`):                       "must be the https:// URL",
		git(`{"url":"../repo","ref":"main"}`):                         "must be the https:// URL",
		git(`{"url":"--upload-pack=x","ref":"main"}`):                 "must be the https:// URL",
		git(`{"url":"ext::sh -c x","ref":"main"}`):                    "must be the https:// URL",
		git(`{"url":"https://h/","ref":"main"}`):                      "must be the https:// URL",
		git(`{"url":"https://me:hidden@h/x.git","ref":"main"}`):       "holds a user or a password",
		git(`{"url":"https://h/x.git?token=hidden","ref":"main"}`):    "may not have a ?",
		git(`{"url":"https://h/x.git"}`):                              "ref is required",
		git(`{"url":"https://h/x.git","ref":"--upload-pack=x"}`):      "is not the name of a branch",
		git(`{"url":"https://h/x.git","ref":"a:refs/heads/b"}`):       "is not the name of a branch",
		git(`{"url":"https://h/x.git","ref":"+main"}`):                "is not the name of a branch",
		git(`{"url":"https://h/x.git","ref":"main","subdir":"../x"}`): "must be a folder inside",
		git(`{"url":"https://h/x.git","ref":"main","subdir":"/x"}`):   "must be a folder inside",
	} {
		_, err := readConfig(rilltest.Config(t, cfg))
		if err == nil || !strings.HasPrefix(err.Error(), "config") || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "hidden") {
			t.Errorf("%s: %v, want %q", cfg, err, want)
		}
	}
}

func TestConfigAccepts(t *testing.T) {
	for _, cfg := range []string{
		`{` + bucketJSON + `,"credential":"db",` + pgJSON + `}`,
		// A form may write the defaults of the other type.
		`{` + bucketJSON + `,"target":{"type":"bigquery","project":"my-project","dataset":"d","sslmode":"verify-full"},"vars":null}`,
		`{"project":{"git":{"url":"https://github.com/a/b.git","ref":"feature/x-1","subdir":"dbt"}},` + bqJSON + `}`,
		`{"project":{"git":{"url":"https://h:8443/a/b","ref":"v1.2.0"}},"credential":"db",` + bqJSON + `}`,
	} {
		if _, err := readConfig(rilltest.Config(t, cfg)); err != nil {
			t.Errorf("%s: %v", cfg, err)
		}
	}
}
