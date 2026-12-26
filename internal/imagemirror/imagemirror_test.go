package imagemirror

import (
	"testing"

	"github.com/stretchr/testify/require"
)

const digest = "sha256:4166f5a4b0e7a3b4c0d6c1a2f4e8b7d9a0c1e2f3a4b5c6d7e8f9a0b1c2d3e4f5"

func TestRewrite(t *testing.T) {
	const gar = "europe-west2-docker.pkg.dev/my-project/runnel/rills"
	rills := []string{"ghcr.io/runnel-stream=" + gar}
	for name, c := range map[string]struct {
		mirrors []string
		ref     string
		want    string // "" for no match
	}{
		"no mirrors":            {nil, "ghcr.io/runnel-stream/a:1", ""},
		"digest":                {rills, "ghcr.io/runnel-stream/pytorch@" + digest, gar + "/pytorch@" + digest},
		"tag":                   {rills, "ghcr.io/runnel-stream/pytorch:0.1.0", gar + "/pytorch:0.1.0"},
		"tag and digest":        {rills, "ghcr.io/runnel-stream/pytorch:0.1.0@" + digest, gar + "/pytorch:0.1.0@" + digest},
		"neither":               {rills, "ghcr.io/runnel-stream/pytorch", gar + "/pytorch"},
		"deeper":                {rills, "ghcr.io/runnel-stream/a/b:1", gar + "/a/b:1"},
		"name goes on, dash":    {rills, "ghcr.io/runnel-stream-evil/x", ""},
		"name goes on":          {rills, "ghcr.io/runnel-streamx", ""},
		"name goes on, path":    {rills, "ghcr.io/runnel-streamx/y:1", ""},
		"another host":          {rills, "docker.io/runnel-stream/x:1", ""},
		"not at the start":      {rills, "evil.io/ghcr.io/runnel-stream/x:1", ""},
		"whole repository tag":  {rills, "ghcr.io/runnel-stream:1", gar + ":1"},
		"whole repository":      {rills, "ghcr.io/runnel-stream@" + digest, gar + "@" + digest},
		"whole host":            {[]string{"ghcr.io=mirror.test/ghcr"}, "ghcr.io/a/b:1", "mirror.test/ghcr/a/b:1"},
		"port in FROM":          {[]string{"localhost:5001=mirror.test/x"}, "localhost:5001/x:2", "mirror.test/x/x:2"},
		"port in FROM and path": {[]string{"localhost:5001/x=mirror.test/y"}, "localhost:5001/x@" + digest, "mirror.test/y@" + digest},
		"port in TO":            {[]string{"ghcr.io/a=localhost:5001"}, "ghcr.io/a/x:2", "localhost:5001/x:2"},
		"a port is no tag":      {[]string{"localhost=mirror.test/x"}, "localhost:5001/x:2", ""},
		"longer port":           {[]string{"localhost:500=mirror.test/x"}, "localhost:5001/x:2", ""},
		"longest wins": {[]string{"ghcr.io=short.test", "ghcr.io/a/b=long.test", "ghcr.io/a=mid.test"},
			"ghcr.io/a/b/c:1", "long.test/c:1"},
		"longest that matches": {[]string{"ghcr.io=short.test", "ghcr.io/a/b=long.test", "ghcr.io/a=mid.test"},
			"ghcr.io/a/bc:1", "mid.test/bc:1"},
		"once only": {[]string{"a.test=b.test", "b.test=c.test"}, "a.test/x:1", "b.test/x:1"},
	} {
		t.Run(name, func(t *testing.T) {
			ms, err := Parse(c.mirrors)
			require.NoError(t, err)
			got, ok := ms.Rewrite(c.ref)
			require.Equal(t, c.want != "", ok)
			if c.want == "" {
				c.want = c.ref
			}
			require.Equal(t, c.want, got)
		})
	}
}

func TestParseRefuses(t *testing.T) {
	for v, want := range map[string]string{
		"":                              "FROM=TO",
		"ghcr.io/a":                     "FROM=TO",
		"=mirror.test/a":                "FROM is empty",
		"ghcr.io/a=":                    "TO is empty",
		"ghcr.io/a:1=mirror.test/a":     "tag",
		"ghcr.io/a=mirror.test/a:1":     "tag",
		"ghcr.io/a@" + digest + "=m.io": "digest",
		"ghcr.io/a=m.io/a@" + digest:    "digest",
		"https://ghcr.io/a=m.io/a":      "scheme",
		"ghcr.io/a=http://m.io/a":       "scheme",
		"ghcr.io/a =m.io/a":             "whitespace",
		"ghcr.io/a= m.io/a":             "whitespace",
		"ghcr.io/a\t=m.io/a":            "whitespace",
		"ghcr.io/a/=m.io/a":             "trailing slash",
		"ghcr.io/a=m.io/a/":             "trailing slash",
		"runnel-stream=m.io/a":          "registry host",
		"ghcr.io/a=rills":               "registry host",
		"ghcr.io/a=m.io/A":              "not a registry path",
		"ghcr.io//a=m.io/a":             "not a registry path",
		"ghcr.io/../a=m.io/a":           "not a registry path",
		"ghcr.io/a=m.io/a=b":            "not a registry path",
		"ghcr.io/a=ghcr.io/a":           "same",
		"localhost:port=m.io/a":         "not a registry path",
	} {
		_, err := Parse([]string{v})
		require.ErrorContains(t, err, want, "%q", v)
		require.ErrorContains(t, err, "--image-mirror", "%q", v)
	}
	_, err := Parse([]string{"ghcr.io/a=m.io/a", "ghcr.io/b=m.io/a", "ghcr.io/a=m.io/c"})
	require.ErrorContains(t, err, `ghcr.io/a is given twice`)
}
