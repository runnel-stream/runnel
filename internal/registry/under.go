package registry

import (
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
)

// UnderURL reports whether image (repo@digest) is a repository under url:
// the same registry host (case-insensitive, docker.io and index.docker.io
// being one, the port significant) and a repository path that starts with
// url's path on a segment boundary and has at least one more segment. No
// path segment of either may be empty, "." or "..". A scheme on url and a
// trailing slash are ignored. Install refuses a rill image that is not
// under its registry, and the operator checks it again at run start and
// in the verdict.
func UnderURL(image, url string) bool {
	repoStr, _, _ := strings.Cut(image, "@")
	base := url
	for _, scheme := range []string{"https://", "http://"} {
		base = strings.TrimPrefix(base, scheme)
	}
	base = strings.TrimRight(base, "/")
	if base == "" || badSegments(repoStr) || badSegments(base) {
		return false
	}
	host, prefix, _ := strings.Cut(base, "/")
	reg, err := name.NewRegistry(strings.ToLower(host))
	if err != nil {
		return false
	}
	imgHost, _, ok := strings.Cut(repoStr, "/")
	if !ok || !looksLikeHost(imgHost) {
		return false // a Docker Hub name with the host implied
	}
	repo, err := name.NewRepository(strings.ToLower(imgHost) + repoStr[len(imgHost):])
	if err != nil || !strings.EqualFold(repo.RegistryStr(), reg.RegistryStr()) {
		return false
	}
	path := repo.RepositoryStr()
	if prefix == "" {
		return path != ""
	}
	rest, ok := strings.CutPrefix(path, prefix+"/")
	return ok && rest != ""
}

// badSegments reports a path with an empty, "." or ".." segment.
func badSegments(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return true
		}
	}
	return false
}

// looksLikeHost is the Docker rule for the first segment of a reference:
// a registry host has a dot or a port, or is localhost.
func looksLikeHost(s string) bool {
	return strings.ContainsAny(s, ".:") || s == "localhost"
}

// URLRegistryHost is the registry host of a RillRegistry URL as
// go-containerregistry names it, the form HostAllowed compares: lowercase,
// with its port, docker.io as index.docker.io; a scheme is ignored.
func URLRegistryHost(url string) string {
	for _, scheme := range []string{"https://", "http://"} {
		url = strings.TrimPrefix(url, scheme)
	}
	host, _, _ := strings.Cut(url, "/")
	host = strings.ToLower(host)
	if reg, err := name.NewRegistry(host); err == nil {
		return reg.RegistryStr()
	}
	return host
}
