package main

import (
	"slices"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rilltest"
)

func TestConfigErrors(t *testing.T) {
	for cfg, want := range map[string]string{
		`{}`:                                                               "config: one of code and package is required",
		`{"code":"  "}`:                                                    "config: one of code and package is required",
		`{"code":"x","package":"gs://b/p/"}`:                               "config: code and package are both set: give one",
		`{"code":"x","entry":"a.py"}`:                                      "config: entry needs package",
		`{"package":"gs://b/p.tar"}`:                                       "config: package must be a gs:// or s3:// URL of a .zip or .tar.gz, or a prefix ending in /",
		`{"package":"https://x/p.zip"}`:                                    "config: package must be a gs:// or s3:// URL of a .zip or .tar.gz, or a prefix ending in /",
		`{"package":"gs://b/p.zip","entry":"../x.py"}`:                     "config: entry must be a file inside the package",
		`{"package":"gs://b/p.zip","entry":"/x.py"}`:                       "config: entry must be a file inside the package",
		`{"package":"gs://b/p.zip","entry":"a/.."}`:                        "config: entry must be a file inside the package",
		`{"code":"x","checkpoint":{}}`:                                     "config: checkpoint.url must be a gs:// or s3:// prefix ending in /",
		`{"code":"x","checkpoint":{"url":"gs://b/ckpt"}}`:                  "config: checkpoint.url must be a gs:// or s3:// prefix ending in /",
		`{"code":"x","checkpoint":{"url":"gs://b/ckpt//"}}`:                "config: checkpoint.url must be a gs:// or s3:// prefix ending in /",
		`{"code":"x","checkpoint":{"url":"gs://b/ckpt/","syncSeconds":9}}`: "config: checkpoint.syncSeconds must be at least 10",
		`{"code":"x","checkpoint":{"url":"gs://b/"}}`:                      `config: checkpoint.url "gs://b/" is a whole bucket: name a folder in it`,
		`{"code":"x","checkpoint":{"url":"s3://b/"}}`:                      `config: checkpoint.url "s3://b/" is a whole bucket: name a folder in it`,
		`{"code":"x","checkpoint":{"url":"gs://b/ /"}}`:                    `config: checkpoint.url "gs://b/ /" has a part that is only spaces`,
		`{"code":"x","checkpoint":{"url":"gs://b/a/\t/"}}`:                 `config: checkpoint.url "gs://b/a/\t/" has a part that is only spaces`,
		`{"package":"gs://b/"}`:                                            `config: package "gs://b/" is a whole bucket: name a folder in it`,
		`{"package":"gs://b/ /p.zip"}`:                                     `config: package "gs://b/ /p.zip" has a part that is only spaces`,
		`{"code":"x","checkpoints":{}}`:                                    `unknown field "checkpoints"`,
	} {
		_, err := readConfig(rilltest.Config(t, cfg))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", cfg, err, want)
		}
	}
}

func TestConfigDefaults(t *testing.T) {
	c, err := readConfig(rilltest.Config(t, `{"package":"s3://b/p.tar.gz","checkpoint":{"url":"s3://b/c/"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Entry != "main.py" || c.Checkpoint.SyncSeconds == nil || *c.Checkpoint.SyncSeconds != 60 {
		t.Errorf("entry %q, checkpoint %+v", c.Entry, c.Checkpoint)
	}
	c, err = readConfig(rilltest.Config(t, `{"code":"x"}`))
	if err != nil || c.Entry != "main.py" || c.Checkpoint != nil {
		t.Errorf("%+v, %v", c, err)
	}
}

func TestChildEnv(t *testing.T) {
	const region, fallback = "AWS_REGION=eu-west-1", "AWS_DEFAULT_REGION=eu-west-1"
	for name, c := range map[string]struct {
		environ     []string
		region, dir string
		want        []string
	}{
		"region":         {[]string{"A=1"}, "eu-west-1", "", []string{"A=1", region, fallback}},
		"region empty":   {[]string{"AWS_REGION="}, "eu-west-1", "", []string{"AWS_REGION=", region, fallback}},
		"region set":     {[]string{"AWS_REGION=x"}, "eu-west-1", "", []string{"AWS_REGION=x"}},
		"default set":    {[]string{"AWS_DEFAULT_REGION=x"}, "eu-west-1", "", []string{"AWS_DEFAULT_REGION=x"}},
		"no region":      {[]string{"A=1"}, "", "", []string{"A=1"}},
		"checkpoint dir": {[]string{"A=1"}, "", "/c", []string{"A=1", "RUNNEL_CHECKPOINT_DIR=/c"}},
	} {
		before := slices.Clone(c.environ)
		if got := childEnv(c.environ, c.region, c.dir); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
		if !slices.Equal(c.environ, before) {
			t.Errorf("%s: environ was changed", name)
		}
	}
}
