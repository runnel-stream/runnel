package registry

import (
	"context"
	"net/http"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
)

// Plain HTTP. go-containerregistry reads a registry over plain HTTP by
// itself when its host is an RFC 1918 or loopback address, localhost:,
// or ends in .local or .localhost, and sends credentials there too. The
// resolver does not: every request goes out over HTTPS unless plain HTTP
// is allowed for its host, per call with WithPlainHTTP (a RillRegistry
// marked insecure) or for all hosts with Options.Insecure (tests).

type plainHTTPKey struct{}

// WithPlainHTTP returns a context under which the resolver may talk plain
// HTTP to registry host (host[:port], compared case-insensitively). Calls
// made without it use HTTPS only, whatever the host.
func WithPlainHTTP(ctx context.Context, host string) context.Context {
	return context.WithValue(ctx, plainHTTPKey{}, strings.ToLower(host))
}

// plainHTTP reports whether plain HTTP is allowed for host under ctx.
func (r *resolver) plainHTTP(ctx context.Context, host string) bool {
	if r.opts.Insecure {
		return true
	}
	allowed, _ := ctx.Value(plainHTTPKey{}).(string)
	return allowed != "" && allowed == strings.ToLower(host)
}

// parseReference parses ref, marked insecure when plain HTTP is allowed
// for its registry host under ctx.
func (r *resolver) parseReference(ctx context.Context, ref string) (name.Reference, error) {
	parsed, err := name.ParseReference(ref)
	if err != nil || !r.plainHTTP(ctx, parsed.Context().RegistryStr()) {
		return parsed, err
	}
	return name.ParseReference(ref, name.Insecure)
}

// parseRepository is parseReference for a repository name.
func (r *resolver) parseRepository(ctx context.Context, repo string) (name.Repository, error) {
	parsed, err := name.NewRepository(repo)
	if err != nil || !r.plainHTTP(ctx, parsed.RegistryStr()) {
		return parsed, err
	}
	return name.NewRepository(repo, name.Insecure)
}

// scheme is the scheme of requests to reg under ctx.
func (r *resolver) scheme(ctx context.Context, reg name.Registry) string {
	if r.plainHTTP(ctx, reg.RegistryStr()) {
		return "http"
	}
	return "https"
}

// mode is the cache-key part for host under ctx: results read over plain
// HTTP are never served to a caller that did not allow it.
func (r *resolver) mode(ctx context.Context, host string) string {
	if r.plainHTTP(ctx, host) {
		return "plain"
	}
	return "tls"
}

// schemeGuard returns the resolver's outermost transport: a request for
// http:// whose host is not allowed plain HTTP under its context goes
// out as https:// instead.
func (r *resolver) schemeGuard(next http.RoundTripper) http.RoundTripper {
	return &schemeGuard{r: r, next: next}
}

type schemeGuard struct {
	r    *resolver
	next http.RoundTripper
}

func (g *schemeGuard) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme == "http" && !g.r.plainHTTP(req.Context(), req.URL.Host) {
		req = req.Clone(req.Context())
		req.URL.Scheme = "https"
	}
	return g.next.RoundTrip(req)
}
