// Package registry looks up what the operator needs to know about a node's
// image (pinned digest, entrypoint, cmd and the Runnel descriptor label)
// straight from the registry, without pulling or running the image.
package registry

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"golang.org/x/sync/singleflight"

	apiv1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// Permanent failures. Any other error from Resolve is transient and worth
// retrying.
var (
	// ErrNotFound: the image, tag or repository does not exist, the
	// reference is invalid, or the image's descriptor label is invalid.
	ErrNotFound = errors.New("image not found")
	// ErrUnauthorized: the registry refused the credentials (or their
	// absence), or a pull secret is not a valid .dockerconfigjson.
	ErrUnauthorized = errors.New("image registry denied access")
	// ErrCatalogUnsupported: the registry does not list its repositories
	// (no _catalog), so they must be named.
	ErrCatalogUnsupported = errors.New("registry has no catalog; list its repositories")
)

// DescriptorError is an image whose descriptor label is invalid. It is
// permanent: errors.Is(err, ErrNotFound) holds. Err is the label's own
// error, which names the field at fault.
type DescriptorError struct {
	Ref string
	Err error
}

func (e *DescriptorError) Error() string {
	return fmt.Sprintf("%v: image %s: %v", ErrNotFound, e.Ref, e.Err)
}

func (e *DescriptorError) Unwrap() error { return e.Err }

func (e *DescriptorError) Is(target error) bool { return target == ErrNotFound }

// Resolver looks up image metadata.
type Resolver interface {
	// Resolve returns what the registry says about ref. pullSecrets are
	// the raw .dockerconfigjson documents of the node's pull secrets; with
	// none, the registry is accessed anonymously. The result belongs to
	// the caller.
	Resolve(ctx context.Context, ref string, pullSecrets [][]byte) (*pipeline.ImageInfo, error)

	// Repositories lists the repositories under registryURL (a registry
	// host, or a host and a path prefix such as ghcr.io/runnel-stream)
	// from the registry's _catalog, as names relative to registryURL,
	// sorted. ErrCatalogUnsupported when the registry has no catalog.
	// pullSecret is a .dockerconfigjson document, or nil for anonymous
	// access.
	Repositories(ctx context.Context, registryURL string, pullSecret []byte) ([]string, error)

	// Tags lists the tags of repo, a full repository name such as
	// ghcr.io/runnel-stream/router, in the registry's order.
	Tags(ctx context.Context, repo string, pullSecret []byte) ([]string, error)
}

// Options configure New. Zero values select the defaults.
type Options struct {
	TagTTL     time.Duration // how long tag → digest is trusted; default 5 min
	MaxEntries int           // size of the digest cache and of the tag cache; default 1024
	Platform   string        // os/arch[/variant]; default "linux/" + runtime.GOARCH
	Insecure   bool          // plain HTTP registries, for tests

	// The resolver deliberately ignores HTTP_PROXY/HTTPS_PROXY: a proxy
	// would connect on its behalf and bypass the address guard. Clusters
	// that reach registries only through an egress proxy are not
	// supported yet.

	// AllowLoopback lifts the refusal to connect to loopback addresses.
	// It is for tests against local servers; production leaves it false.
	// Link-local, unspecified and multicast addresses stay refused.
	AllowLoopback bool
	// AllowHosts, when non-empty, limits the registry host of a reference
	// to these entries: an exact host, or a suffix entry starting with a
	// dot (".corp.example" matches "reg.corp.example"). Hosts are compared
	// without port and case-insensitively, as go-containerregistry names
	// them (Docker Hub is "index.docker.io"). Empty allows any host.
	AllowHosts []string
}

const (
	defaultTagTTL     = 5 * time.Minute
	defaultMaxEntries = 1024
	// defaultHeaderTimeout bounds the wait for a registry's response
	// headers: a registry that accepts a request and never answers must not
	// hold a reconcile worker.
	defaultHeaderTimeout = 15 * time.Second

	// maxManifestBytes bounds a manifest or index read from a registry
	// (the distribution spec's recommended limit); maxConfigBytes bounds
	// the image config a manifest may declare. A hostile registry cannot
	// make the resolver hold more than this per request.
	maxManifestBytes = 4 << 20
	maxConfigBytes   = 4 << 20
)

// New returns a caching Resolver. Every connection it makes is checked
// against an address guard, and proxy environment variables are ignored
// (see Options). It panics if o.Platform is malformed, which is a
// programming error.
func New(o Options) Resolver {
	if o.TagTTL <= 0 {
		o.TagTTL = defaultTagTTL
	}
	if o.MaxEntries <= 0 {
		o.MaxEntries = defaultMaxEntries
	}
	if o.Platform == "" {
		o.Platform = "linux/" + runtime.GOARCH
	}
	p, err := v1.ParsePlatform(o.Platform)
	if err != nil {
		panic(fmt.Sprintf("registry: invalid platform %q: %v", o.Platform, err))
	}
	r := &resolver{
		opts:     o,
		platform: *p,
		now:      time.Now,
		tags:     newLRU[string, tagEntry](o.MaxEntries),
		digests:  newLRU[string, *pipeline.ImageInfo](o.MaxEntries),

		headerTimeout: defaultHeaderTimeout,
		listTimeout:   defaultListTimeout,
	}
	r.transport = r.schemeGuard(r.guardedTransport())
	return r
}

type tagEntry struct {
	digest  string
	expires time.Time
}

type resolver struct {
	opts     Options
	platform v1.Platform
	now      func() time.Time // replaced by tests

	// transport carries every connection: registry, token realm and
	// redirects alike. Its dialer refuses addresses checkAddr rejects, and
	// its outermost layer (schemeGuard) turns plain HTTP into HTTPS for a
	// host not allowed plain HTTP.
	transport http.RoundTripper
	// Test hooks: retry backoff (nil: library default) and an extra
	// check on every dialled address.
	backoff  *remote.Backoff
	dialHook func(netip.AddrPort) error
	// headerTimeout bounds the wait for a response's headers
	// (defaultHeaderTimeout; tests shorten it and rebuild transport).
	headerTimeout time.Duration
	// listTimeout bounds one page of a catalog or tag list, body included
	// (defaultListTimeout; tests shorten it).
	listTimeout time.Duration

	flight singleflight.Group

	// Cache keys start with the plain-HTTP mode and the caller's
	// credential identity for the registry (see identity), so a result
	// obtained with credentials, or over plain HTTP, is served only to
	// callers presenting the same credentials and allowance.
	mu      sync.Mutex
	tags    *lru[string, tagEntry]            // identity, tag reference → digest
	digests *lru[string, *pipeline.ImageInfo] // identity, repo@digest → info
}

func (r *resolver) Resolve(ctx context.Context, ref string, pullSecrets [][]byte) (*pipeline.ImageInfo, error) {
	parsed, err := r.parseReference(ctx, ref)
	if err != nil {
		return nil, fmt.Errorf("%w: image reference %q is invalid: %v", ErrNotFound, ref, err)
	}
	host := parsed.Context().RegistryStr()
	if !HostAllowed(host, r.opts.AllowHosts) {
		return nil, fmt.Errorf("%w: image %s: registry host %s is not allowed", ErrNotFound, ref, host)
	}
	kc, err := newKeychain(pullSecrets)
	if err != nil {
		return nil, fmt.Errorf("%w: image %s: %v", ErrUnauthorized, ref, err)
	}
	id, err := identity(kc, parsed.Context())
	if err != nil {
		return nil, fmt.Errorf("%w: image %s: %v", ErrUnauthorized, ref, err)
	}

	// Only callers with the same credentials, and the same allowance of
	// plain HTTP, share a request or a cached result.
	id = r.mode(ctx, host) + "\x00" + id
	key := id + "\x00" + ref
	for {
		ch := r.flight.DoChan(key, func() (any, error) {
			return r.resolve(ctx, ref, parsed, kc, id)
		})
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("image %s: %w", ref, ctx.Err())
		case res := <-ch:
			if res.Err != nil {
				// A shared request ran under another caller's context; if
				// that one was cancelled, ours is still live: try again.
				if res.Shared && ctx.Err() == nil &&
					(errors.Is(res.Err, context.Canceled) || errors.Is(res.Err, context.DeadlineExceeded)) {
					continue
				}
				return nil, res.Err
			}
			return cloneInfo(res.Val.(*pipeline.ImageInfo)), nil
		}
	}
}

// resolve does the lookup for one reference: tag → digest (cached for
// TagTTL), then digest → info (cached until evicted).
func (r *resolver) resolve(ctx context.Context, ref string, parsed name.Reference, kc *keychain, id string) (*pipeline.ImageInfo, error) {
	opts := []remote.Option{
		remote.WithContext(ctx),
		remote.WithAuthFromKeychain(kc),
		remote.WithTransport(limitManifests{r.transport}),
	}
	if r.backoff != nil {
		opts = append(opts, remote.WithRetryBackoff(*r.backoff))
	}
	repo := parsed.Context()
	host := repo.RegistryStr()
	tagKey := id + "\x00" + parsed.Name()

	var pinned name.Digest
	var desc *remote.Descriptor // the manifest, when already fetched
	switch p := parsed.(type) {
	case name.Digest:
		pinned = p
	default:
		if d, ok := r.cachedTag(tagKey); ok {
			pinned = repo.Digest(d)
			break
		}
		var err error
		if desc, err = remote.Get(parsed, opts...); err != nil {
			return nil, classify(ref, host, err)
		}
		pinned = repo.Digest(desc.Digest.String())
		r.putTag(tagKey, desc.Digest.String())
	}

	digestKey := id + "\x00" + pinned.Name()
	if info, ok := r.cachedDigest(digestKey); ok {
		return info, nil
	}
	if desc == nil {
		var err error
		if desc, err = remote.Get(pinned, opts...); err != nil {
			return nil, classify(ref, host, err)
		}
	}
	img, err := r.platformImage(desc)
	if err != nil {
		return nil, classify(ref, host, err)
	}
	m, err := img.Manifest()
	if err != nil {
		return nil, classify(ref, host, err)
	}
	if m.Config.Size < 0 || m.Config.Size > maxConfigBytes {
		return nil, fmt.Errorf("%w: image %s: config of %d bytes is over the %d allowed",
			ErrNotFound, ref, m.Config.Size, maxConfigBytes)
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return nil, classify(ref, host, err)
	}

	info := &pipeline.ImageInfo{
		Pinned:     pinned.Name(),
		Entrypoint: cfg.Config.Entrypoint,
		Cmd:        cfg.Config.Cmd,
		Size:       imageSize(m),
	}
	if label, ok := cfg.Config.Labels[names.DescriptorLabel]; ok {
		d, err := pipeline.ParseDescriptor(label)
		if err != nil {
			return nil, &DescriptorError{Ref: ref, Err: err}
		}
		info.Descriptor = d
	}
	r.putDigest(digestKey, info)
	return info, nil
}

// platformImage returns the image itself, or for an index the manifest
// matching the platform, the first one if none matches.
func (r *resolver) platformImage(desc *remote.Descriptor) (v1.Image, error) {
	if !desc.MediaType.IsIndex() {
		return desc.Image()
	}
	idx, err := desc.ImageIndex()
	if err != nil {
		return nil, err
	}
	m, err := idx.IndexManifest()
	if err != nil {
		return nil, err
	}
	if len(m.Manifests) == 0 {
		return nil, fmt.Errorf("%w: index %s has no manifests", ErrNotFound, desc.Digest)
	}
	pick := m.Manifests[0]
	for _, d := range m.Manifests {
		if d.Platform != nil && d.Platform.Satisfies(r.platform) {
			pick = d
			break
		}
	}
	if pick.MediaType.IsIndex() {
		return nil, fmt.Errorf("%w: index %s: nested image index is not supported", ErrNotFound, desc.Digest)
	}
	return idx.Image(pick.Digest)
}

// classify maps a registry error to ErrNotFound, ErrUnauthorized or a
// plain (transient) error. The message is built here, never copied from
// the remote: it names the image, the registry host, the HTTP status and
// known registry error codes, and a fixed phrase. Context errors stay
// wrapped so callers can tell cancellation apart.
//
// Typed errors are judged first: the address guard's refusal, our own
// sentinels, the caller's cancellation or deadline, and a registry's
// HTTP error. Only then are the library's untyped refusals recognised, by
// the prefix of one error in the chain (see libraryRefusal), so a phrase
// that appears in a URL or a response body cannot turn a timeout into a
// permanent refusal.
func classify(ref, host string, err error) error {
	return classifyAt(fmt.Sprintf("image %s: registry %s", ref, host), err)
}

// classifyAt is classify with the message prefix given.
func classifyAt(prefix string, err error) error {
	var refused *addrRefusedError
	var te *transport.Error
	var ne net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w", prefix, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", prefix, context.DeadlineExceeded)
	case errors.As(err, &refused):
		return fmt.Errorf("%w: %s: %w", ErrNotFound, prefix, refused)
	case errors.Is(err, ErrNotFound) || errors.Is(err, ErrUnauthorized):
		return fmt.Errorf("%s: %w", prefix, err) // our own message
	case errors.As(err, &te):
		status := fmt.Sprintf("HTTP %d%s", te.StatusCode, knownCodes(te))
		switch {
		case te.StatusCode == http.StatusNotFound || hasCode(te,
			transport.ManifestUnknownErrorCode, transport.NameUnknownErrorCode, transport.BlobUnknownErrorCode):
			return fmt.Errorf("%w: %s: %s", ErrNotFound, prefix, status)
		case te.StatusCode == http.StatusUnauthorized || te.StatusCode == http.StatusForbidden ||
			hasCode(te, transport.UnauthorizedErrorCode, transport.DeniedErrorCode):
			return fmt.Errorf("%w: %s: %s", ErrUnauthorized, prefix, status)
		}
		return fmt.Errorf("%s: request failed: %s", prefix, status)
	}
	if phrase := libraryRefusal(err); phrase != "" {
		return fmt.Errorf("%w: %s: %s", ErrNotFound, prefix, phrase)
	}
	switch {
	case errors.As(err, &ne) && ne.Timeout():
		return fmt.Errorf("%s: request timed out", prefix)
	case errors.As(err, &ne):
		return fmt.Errorf("%s: connection failed", prefix)
	}
	return fmt.Errorf("%s: unexpected response", prefix)
}

// libraryRefusal recognises go-containerregistry's untyped refusals of a
// token realm or a redirect: an error in err's chain whose text starts
// with one of the library's phrases. It returns the fixed phrase to report,
// or "" when there is none.
func libraryRefusal(err error) string {
	var realm, realmScheme, realmParse, redirect bool
	walkErrors(err, func(e error) {
		msg := e.Error()
		realm = realm || strings.HasPrefix(msg, realmRejected) || strings.HasPrefix(msg, realmRedirectRejected)
		realmScheme = realmScheme || strings.HasPrefix(msg, realmSchemeRejected)
		realmParse = realmParse || strings.HasPrefix(msg, realmUnparsable)
		redirect = redirect || strings.HasPrefix(msg, redirectRejected)
	})
	switch {
	case realm && realmScheme:
		return "token realm scheme is not allowed"
	case realm && realmParse:
		return "token realm is not a valid URL"
	case realm:
		return "token realm address is not allowed"
	case redirect:
		return "redirect target address is not allowed"
	}
	return ""
}

// walkErrors calls f for err and every error it wraps, depth first.
func walkErrors(err error, f func(error)) {
	if err == nil {
		return
	}
	f(err)
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		walkErrors(u.Unwrap(), f)
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			walkErrors(e, f)
		}
	}
}

// Texts of the errors go-containerregistry returns when it refuses a
// registry's token realm, or a redirect from the token server, before
// dialling: for an IP literal in a private, loopback or link-local range,
// a disallowed scheme, or an unparsable URL. They have no error type, so
// they are recognised by text; the refusal is permanent.
const (
	realmRejected         = "invalid realm in www-authenticate"
	realmRedirectRejected = "refusing token-server redirect"
	realmSchemeRejected   = "realm scheme"
	realmUnparsable       = "parsing realm"
	// The library also refuses manifest and blob redirects to private or
	// link-local IP literals. Each phrase starts the library's error text.
	redirectRejected = "SSRF protection:"
)

// registryCodes are the error codes of the distribution spec; only these
// are repeated in messages.
var registryCodes = []transport.ErrorCode{
	transport.BlobUnknownErrorCode, transport.BlobUploadInvalidErrorCode,
	transport.BlobUploadUnknownErrorCode, transport.DigestInvalidErrorCode,
	transport.ManifestBlobUnknownErrorCode, transport.ManifestInvalidErrorCode,
	transport.ManifestUnknownErrorCode, transport.ManifestUnverifiedErrorCode,
	transport.NameInvalidErrorCode, transport.NameUnknownErrorCode,
	transport.SizeInvalidErrorCode, transport.TagInvalidErrorCode,
	transport.UnauthorizedErrorCode, transport.DeniedErrorCode,
	transport.UnsupportedErrorCode, transport.TooManyRequestsErrorCode,
	transport.UnknownErrorCode, transport.UnavailableErrorCode,
}

// knownCodes lists te's known registry error codes as " (A, B)", or "".
func knownCodes(te *transport.Error) string {
	var codes []string
	for _, d := range te.Errors {
		if slices.Contains(registryCodes, d.Code) && !slices.Contains(codes, string(d.Code)) {
			codes = append(codes, string(d.Code))
		}
	}
	if len(codes) == 0 {
		return ""
	}
	return " (" + strings.Join(codes, ", ") + ")"
}

func hasCode(te *transport.Error, codes ...transport.ErrorCode) bool {
	for _, d := range te.Errors {
		if slices.Contains(codes, d.Code) {
			return true
		}
	}
	return false
}

// identity names the credentials kc presents to repo's registry:
// "anonymous", or a hash of the resolved AuthConfig.
func identity(kc *keychain, repo name.Repository) (string, error) {
	auth, err := kc.Resolve(repo)
	if err != nil {
		return "", errors.New("pull secret credentials could not be resolved")
	}
	if auth == authn.Anonymous {
		return "anonymous", nil
	}
	cfg, err := auth.Authorization()
	if err != nil {
		return "", errors.New("pull secret credentials could not be resolved")
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		return "", errors.New("pull secret credentials could not be resolved")
	}
	sum := sha256.Sum256(b)
	return "cred:" + hex.EncodeToString(sum[:]), nil
}

// cloneInfo returns a copy of info that shares no memory with it.
func cloneInfo(info *pipeline.ImageInfo) *pipeline.ImageInfo {
	out := *info
	out.Entrypoint = slices.Clone(info.Entrypoint)
	out.Cmd = slices.Clone(info.Cmd)
	if info.Descriptor != nil {
		d := *info.Descriptor
		d.Input = info.Descriptor.Input.DeepCopy()
		if info.Descriptor.Outputs != nil {
			d.Outputs = make([]apiv1.Output, len(info.Descriptor.Outputs))
			for i := range info.Descriptor.Outputs {
				info.Descriptor.Outputs[i].DeepCopyInto(&d.Outputs[i])
			}
		}
		d.ConfigSchema = slices.Clone(info.Descriptor.ConfigSchema)
		d.Needs = pipeline.CloneNeeds(info.Descriptor.Needs)
		out.Descriptor = &d
	}
	return &out
}

func (r *resolver) cachedTag(tag string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tags.get(tag)
	if !ok {
		return "", false
	}
	if !r.now().Before(e.expires) {
		r.tags.remove(tag)
		return "", false
	}
	return e.digest, true
}

func (r *resolver) putTag(tag, digest string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tags.put(tag, tagEntry{digest: digest, expires: r.now().Add(r.opts.TagTTL)})
}

func (r *resolver) cachedDigest(pinned string) (*pipeline.ImageInfo, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.digests.get(pinned)
}

func (r *resolver) putDigest(pinned string, info *pipeline.ImageInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.digests.put(pinned, info)
}

// keychain serves credentials from .dockerconfigjson documents only. It
// never consults the local Docker config or credential helpers, so the
// operator behaves the same in a pod and on a developer machine.
type keychain struct {
	docs []map[string]authn.AuthConfig
}

func newKeychain(secrets [][]byte) (*keychain, error) {
	k := &keychain{}
	for i, s := range secrets {
		var doc struct {
			Auths map[string]authn.AuthConfig `json:"auths"`
		}
		if err := json.Unmarshal(s, &doc); err != nil {
			return nil, fmt.Errorf("pull secret %d is not a valid .dockerconfigjson", i)
		}
		k.docs = append(k.docs, doc.Auths)
	}
	return k, nil
}

// Resolve returns the credentials of the first document with an entry for
// the target's registry (an exact key first, then keys that differ only by
// scheme or path), or anonymous.
func (k *keychain) Resolve(target authn.Resource) (authn.Authenticator, error) {
	host := target.RegistryStr()
	for _, doc := range k.docs {
		if cfg, ok := doc[host]; ok {
			return authn.FromConfig(cfg), nil
		}
		keys := make([]string, 0, len(doc))
		for key := range doc {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if configHost(key) == host {
				return authn.FromConfig(doc[key]), nil
			}
		}
	}
	return authn.Anonymous, nil
}

// configHost reduces a .dockerconfigjson key such as
// "https://index.docker.io/v1/" to the registry host it stands for.
func configHost(key string) string {
	h := strings.TrimPrefix(strings.TrimPrefix(key, "https://"), "http://")
	if i := strings.IndexByte(h, '/'); i >= 0 {
		h = h[:i]
	}
	if h == "docker.io" || h == "registry-1.docker.io" {
		return name.DefaultRegistry
	}
	return h
}

// lru is a size-bounded map that evicts the least recently used entry.
// It is not safe for concurrent use.
type lru[K comparable, V any] struct {
	max   int
	order *list.List // front: most recently used; elements hold *lruItem
	items map[K]*list.Element
}

type lruItem[K comparable, V any] struct {
	key K
	val V
}

func newLRU[K comparable, V any](max int) *lru[K, V] {
	return &lru[K, V]{max: max, order: list.New(), items: map[K]*list.Element{}}
}

func (c *lru[K, V]) get(k K) (V, bool) {
	e, ok := c.items[k]
	if !ok {
		var zero V
		return zero, false
	}
	c.order.MoveToFront(e)
	return e.Value.(*lruItem[K, V]).val, true
}

func (c *lru[K, V]) put(k K, v V) {
	if e, ok := c.items[k]; ok {
		e.Value.(*lruItem[K, V]).val = v
		c.order.MoveToFront(e)
		return
	}
	c.items[k] = c.order.PushFront(&lruItem[K, V]{key: k, val: v})
	for c.order.Len() > c.max {
		oldest := c.order.Back()
		c.order.Remove(oldest)
		delete(c.items, oldest.Value.(*lruItem[K, V]).key)
	}
}

func (c *lru[K, V]) remove(k K) {
	if e, ok := c.items[k]; ok {
		c.order.Remove(e)
		delete(c.items, k)
	}
}

func (c *lru[K, V]) len() int { return c.order.Len() }
