package registry

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestUnderURL(t *testing.T) {
	const d = "@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for _, tc := range []struct {
		image, url string
		want       bool
	}{
		{"ghcr.io/runnel/x" + d, "ghcr.io/runnel", true},
		{"ghcr.io/runnel/x/y" + d, "ghcr.io/runnel", true},
		{"ghcr.io/runnel/x" + d, "ghcr.io/runnel/", true},
		{"ghcr.io/runnel/x" + d, "https://ghcr.io/runnel", true},
		{"ghcr.io/runnel/x" + d, "http://ghcr.io/runnel", true},
		{"ghcr.io/runnel/x" + d, "GHCR.IO/runnel", true},
		{"GHCR.io/runnel/x" + d, "ghcr.io/runnel", true},
		{"index.docker.io/org/x" + d, "docker.io/org", true},
		{"docker.io/org/x" + d, "index.docker.io/org", true},
		{"index.docker.io/org/x" + d, "docker.io/org/", true},
		{"reg.example:5000/a" + d, "reg.example:5000", true},
		{"reg.example:5000/a/b" + d, "reg.example:5000/", true},

		{"ghcr.io/runnel" + d, "ghcr.io/runnel", false},      // no repository under it
		{"ghcr.io/runnelx/y" + d, "ghcr.io/runnel", false},   // string prefix only
		{"ghcr.io/runnel/x" + d, "ghcr.io/run", false},       // string prefix only
		{"ghcr.io/runnel/../x" + d, "ghcr.io/runnel", false}, // dot segment
		{"ghcr.io/runnel/./x" + d, "ghcr.io/runnel", false},
		{"ghcr.io/runnel//x" + d, "ghcr.io/runnel", false},
		{"ghcr.io/runnel/x" + d, "ghcr.io/runnel/..", false},
		{"ghcr.io:5000/runnel/x" + d, "ghcr.io/runnel", false}, // another port
		{"ghcr.io/runnel/x" + d, "ghcr.io:443/runnel", false},
		{"evil.io/runnel/x" + d, "ghcr.io/runnel", false},
		{"ghcr.io/runnel/x" + d, "", false},
		{"ghcr.io/runnel/x" + d, "/", false},
		{"runnel/x" + d, "ghcr.io/runnel", false}, // Docker Hub, implied
		{"not a ref" + d, "ghcr.io", false},
	} {
		assert.Equal(t, tc.want, UnderURL(tc.image, tc.url), "UnderURL(%q, %q)", tc.image, tc.url)
	}
}

func TestValidateURL(t *testing.T) {
	for _, u := range []string{"ghcr.io/runnel-stream", "ghcr.io", "reg.example:5000/a/b/", "localhost:5000", "docker.io/org"} {
		assert.NoError(t, ValidateURL(u), u)
	}
	for _, u := range []string{"", "https://ghcr.io/x", "myreg/foo", "UPPER case/..", "ghcr.io/a//b", "ghcr.io/A"} {
		assert.ErrorIs(t, ValidateURL(u), ErrNotFound, u)
	}
}

func TestURLRegistryHost(t *testing.T) {
	for url, want := range map[string]string{
		"ghcr.io/runnel-stream": "ghcr.io", "GHCR.io": "ghcr.io", "https://reg.example:5000/a": "reg.example:5000",
		"docker.io/org": "index.docker.io",
	} {
		assert.Equal(t, want, URLRegistryHost(url), url)
	}
}
