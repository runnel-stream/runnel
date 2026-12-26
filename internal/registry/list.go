package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
)

// Bounds on listing a registry's catalog or a repository's tags. A
// registry is free to answer with anything, so every page has a deadline
// and a size limit, and a listing has a page and an entry limit.
const (
	listPageSize       = 1000
	maxListPages       = 20
	maxListEntries     = 10000
	maxListBody        = 4 << 20
	defaultListTimeout = 30 * time.Second
)

func (r *resolver) Repositories(ctx context.Context, registryURL string, pullSecret []byte) ([]string, error) {
	reg, prefix, err := r.parseRegistryURL(ctx, registryURL)
	if err != nil {
		return nil, err
	}
	what := "repositories of registry " + reg.RegistryStr()
	kc, err := newKeychain(secretList(pullSecret))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrUnauthorized, what, err)
	}
	client, err := r.listClient(ctx, reg, reg, kc, []string{reg.Scope("")})
	if err != nil {
		return nil, classifyAt(what, err)
	}
	all, err := r.list(ctx, client, reg, "/v2/_catalog")
	if err != nil {
		var le *limitError
		if errors.As(err, &le) {
			return nil, fmt.Errorf("%s: %w", what, le)
		}
		var te *transport.Error
		if errors.As(err, &te) && (te.StatusCode == http.StatusNotFound ||
			te.StatusCode == http.StatusMethodNotAllowed || te.StatusCode == http.StatusNotImplemented ||
			hasCode(te, transport.UnsupportedErrorCode)) {
			return nil, ErrCatalogUnsupported
		}
		return nil, classifyAt(what, err)
	}
	var out []string
	for _, repo := range all {
		rel := repo
		if prefix != "" {
			var ok bool
			if rel, ok = strings.CutPrefix(repo, prefix+"/"); !ok {
				continue
			}
		}
		if rel != "" {
			out = append(out, rel)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func (r *resolver) Tags(ctx context.Context, repo string, pullSecret []byte) ([]string, error) {
	parsed, err := r.parseRepository(ctx, repo)
	if err != nil {
		return nil, fmt.Errorf("%w: repository %q is invalid: %v", ErrNotFound, repo, err)
	}
	host := parsed.RegistryStr()
	what := fmt.Sprintf("tags of %s: registry %s", parsed.Name(), host)
	if !HostAllowed(host, r.opts.AllowHosts) {
		return nil, fmt.Errorf("%w: %s: registry host %s is not allowed", ErrNotFound, what, host)
	}
	kc, err := newKeychain(secretList(pullSecret))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrUnauthorized, what, err)
	}
	client, err := r.listClient(ctx, parsed.Registry, parsed, kc, []string{parsed.Scope(transport.PullScope)})
	if err != nil {
		return nil, classifyAt(what, err)
	}
	tags, err := r.list(ctx, client, parsed.Registry, "/v2/"+parsed.RepositoryStr()+"/tags/list")
	if err != nil {
		var le *limitError
		if errors.As(err, &le) {
			return nil, fmt.Errorf("%s: %w", what, le)
		}
		return nil, classifyAt(what, err)
	}
	return tags, nil
}

// ValidateURL checks a registry URL as a RillRegistry names it: a
// registry host (with a dot, a port, or localhost), optionally followed by
// a repository path prefix, no scheme. The error is ErrNotFound.
func ValidateURL(registryURL string) error {
	_, _, err := splitRegistryURL(registryURL, nil)
	return err
}

// splitRegistryURL validates registryURL and splits it into its repository
// (registry, and prefix or a placeholder) and the path prefix ("" for
// none). opts are passed to the name parser.
func splitRegistryURL(registryURL string, opts []name.Option) (name.Repository, string, error) {
	u := strings.TrimSuffix(registryURL, "/")
	host, prefix, _ := strings.Cut(u, "/")
	// Validate host and prefix together as a repository name; with no
	// prefix, as a repository under it.
	check := u
	if prefix == "" {
		check = host + "/x"
	}
	repo, err := name.NewRepository(check, opts...)
	// A first segment that is not a host (no dot, port or "localhost")
	// would be read as a Docker Hub path: refuse it. docker.io itself is
	// named index.docker.io.
	if err == nil && repo.RegistryStr() != host && !(host == "docker.io" && repo.RegistryStr() == name.DefaultRegistry) {
		err = errors.New("first segment is not a registry host")
	}
	if err != nil || badSegments(u) || strings.Contains(registryURL, "://") {
		return name.Repository{}, "", fmt.Errorf("%w: registry URL %q is invalid", ErrNotFound, registryURL)
	}
	return repo, prefix, nil
}

// parseRegistryURL splits a registry URL into the registry and a path
// prefix ("" for none), checking the host against the allow list. The
// registry is marked insecure when plain HTTP is allowed for its host.
func (r *resolver) parseRegistryURL(ctx context.Context, registryURL string) (name.Registry, string, error) {
	repo, prefix, err := splitRegistryURL(registryURL, nil)
	if err != nil {
		return name.Registry{}, "", err
	}
	host := repo.RegistryStr()
	if !HostAllowed(host, r.opts.AllowHosts) {
		return name.Registry{}, "", fmt.Errorf("%w: registry %s: registry host %s is not allowed", ErrNotFound, registryURL, host)
	}
	if r.plainHTTP(ctx, host) {
		if repo, _, err = splitRegistryURL(registryURL, []name.Option{name.Insecure}); err != nil {
			return name.Registry{}, "", err
		}
	}
	return repo.Registry, prefix, nil
}

// listClient returns an HTTP client that authenticates to reg with kc's
// credentials for resource, over the guarded transport.
func (r *resolver) listClient(ctx context.Context, reg name.Registry, resource authn.Resource, kc *keychain, scopes []string) (*http.Client, error) {
	auth, err := kc.Resolve(resource)
	if err != nil {
		return nil, fmt.Errorf("%w: pull secret credentials could not be resolved", ErrUnauthorized)
	}
	pingCtx, cancel := context.WithTimeout(ctx, r.listTimeout)
	defer cancel()
	rt, err := transport.NewWithContext(pingCtx, reg, auth, r.transport, scopes)
	if err != nil {
		return nil, err
	}
	return &http.Client{Transport: rt}, nil
}

// limitError is a listing refused for going over a bound, or for an
// answer that is not a list. Its text is ours, never the registry's.
type limitError struct{ msg string }

func (e *limitError) Error() string { return e.msg }

func limitErrorf(format string, a ...any) error { return &limitError{msg: fmt.Sprintf(format, a...)} }

// list reads a paginated catalog or tag list at path. It follows the
// registry's Link header only for its "last" parameter: the next page is
// always asked of reg at path.
func (r *resolver) list(ctx context.Context, client *http.Client, reg name.Registry, path string) ([]string, error) {
	var out []string
	last := ""
	for page := 0; ; page++ {
		if page == maxListPages {
			return nil, limitErrorf("the registry lists more than %d pages", maxListPages)
		}
		items, next, err := r.listPage(ctx, client, reg, path, last)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if len(out) > maxListEntries {
			return nil, limitErrorf("the registry lists more than %d entries", maxListEntries)
		}
		if next == "" || len(items) == 0 {
			return out, nil
		}
		if next == "\x00" { // a next page without a last parameter
			next = items[len(items)-1]
		}
		if next == last {
			return out, nil // no progress: stop rather than loop
		}
		last = next
	}
}

// listPage fetches one page. next is "" when there is no next page, the
// Link header's last parameter, or "\x00" when the header names none.
func (r *resolver) listPage(ctx context.Context, client *http.Client, reg name.Registry, path, last string) ([]string, string, error) {
	ctx, cancel := context.WithTimeout(ctx, r.listTimeout)
	defer cancel()
	q := url.Values{"n": {strconv.Itoa(listPageSize)}}
	if last != "" {
		q.Set("last", last)
	}
	u := url.URL{Scheme: r.scheme(ctx, reg), Host: reg.RegistryStr(), Path: path, RawQuery: q.Encode()}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if err := transport.CheckError(resp, http.StatusOK); err != nil {
		return nil, "", err
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxListBody+1))
	if err != nil {
		return nil, "", err
	}
	if len(body) > maxListBody {
		return nil, "", limitErrorf("a page of the list is more than %d bytes", maxListBody)
	}
	var doc struct {
		Repositories []string `json:"repositories"`
		Tags         []string `json:"tags"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, "", limitErrorf("the registry's list is not valid JSON")
	}
	items := doc.Tags
	if path == "/v2/_catalog" {
		items = doc.Repositories
	}
	return items, nextLast(resp.Header.Get("Link")), nil
}

// nextLast reads the last parameter of a Link header's rel="next" URL.
func nextLast(link string) string {
	if link == "" {
		return ""
	}
	start, end := strings.IndexByte(link, '<'), strings.IndexByte(link, '>')
	if start < 0 || end < start {
		return "\x00"
	}
	u, err := url.Parse(link[start+1 : end])
	if err != nil {
		return "\x00"
	}
	if l := u.Query().Get("last"); l != "" {
		return l
	}
	return "\x00"
}

func secretList(pullSecret []byte) [][]byte {
	if len(pullSecret) == 0 {
		return nil
	}
	return [][]byte{pullSecret}
}

// imageSize is the size a manifest declares: config and layers.
func imageSize(m *v1.Manifest) int64 {
	n := m.Config.Size
	for _, l := range m.Layers {
		if l.Size > 0 {
			n += l.Size
		}
	}
	return n
}

// limitManifests caps the body of manifest responses at maxManifestBytes,
// so a hostile registry cannot make the resolver buffer the library's own
// (much larger) limit. Blob bodies are bounded by the size their
// descriptor declares, which resolve checks for the config; layers are
// never fetched.
type limitManifests struct{ next http.RoundTripper }

func (l limitManifests) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := l.next.RoundTrip(req)
	if err != nil || !strings.Contains(req.URL.Path, "/manifests/") {
		return resp, err
	}
	if resp.ContentLength > maxManifestBytes {
		resp.Body.Close()
		return nil, fmt.Errorf("%w: manifest of %d bytes is over the %d allowed", ErrNotFound, resp.ContentLength, maxManifestBytes)
	}
	resp.Body = &cappedBody{rc: resp.Body, left: maxManifestBytes}
	return resp, nil
}

// cappedBody fails a read past its limit instead of truncating, so a cut
// manifest is never mistaken for a whole one.
type cappedBody struct {
	rc   io.ReadCloser
	left int64
}

func (c *cappedBody) Read(p []byte) (int, error) {
	if c.left <= 0 {
		// One more byte would exceed the limit: probe for it.
		var b [1]byte
		n, err := c.rc.Read(b[:])
		if n > 0 {
			return 0, fmt.Errorf("%w: manifest is over the %d bytes allowed", ErrNotFound, maxManifestBytes)
		}
		return 0, err
	}
	if int64(len(p)) > c.left {
		p = p[:c.left]
	}
	n, err := c.rc.Read(p)
	c.left -= int64(n)
	return n, err
}

func (c *cappedBody) Close() error { return c.rc.Close() }
