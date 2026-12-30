package gcsx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"

	htransport "google.golang.org/api/transport/http"
	"runnel.stream/runnel/rills/internal/rill"
)

// ErrNoCredentials says that the environment names no source of Google
// credentials.
var ErrNoCredentials = errors.New("no Google credentials: give the node a gcp credential")

// Configured says whether the environment names a source of Google
// credentials: the shim's metadata stand-in, a key file or, for tests, an
// emulator that needs none. Without one the client would look for the
// metadata server of the machine and act as that machine.
func Configured() bool {
	pinEnv()
	for _, name := range []string{"GCE_METADATA_HOST", "GOOGLE_APPLICATION_CREDENTIALS", "STORAGE_EMULATOR_HOST"} {
		if os.Getenv(name) != "" {
			return true
		}
	}
	return false
}

// pinEnv keeps a node with its operator's credential from being sent to an
// emulator or given a key file by its environment, and says in the log what
// it removed.
func pinEnv() {
	if gone, _ := rill.PinCloudEnv(); len(gone) > 0 {
		fmt.Fprintf(os.Stderr, "WARNING: the node has a gcp credential, so these variables of its env are not used: %s\n", strings.Join(gone, ", "))
	}
}

// AllowTestEmulator lets the environment's emulator hold beside the shim's
// credential, and returns what undoes it. It is for tests: no program calls
// it, and nothing in the environment turns it on.
func AllowTestEmulator() (undo func()) { return rill.KeepEmulatorsForTest() }

// newHTTPClient makes the client with the credentials (tests see that it is
// not called).
var newHTTPClient = htransport.NewClient

// NewClient makes a client as storage.NewClient does, but over a transport
// that keeps it from resuming a broken read by itself: it would do so
// without end or pause while each answer breaks, whatever its retry policy.
// The client repeats no read, listing or single request by itself: Retry
// does. Every request has agent as its User-Agent. The token goes to the
// host the client calls and to no other. It is asked for with the first
// request, and had within DefaultLimits.Token or not at all; how long a
// request may take is up to its context. Unless Configured, the error is
// ErrNoCredentials.
func NewClient(ctx context.Context, agent string, opts ...option.ClientOption) (*storage.Client, error) {
	if !Configured() {
		return nil, ErrNoCredentials
	}
	hc, err := authorized(ctx, DefaultLimits.Token, false, opts)
	if err != nil {
		return nil, err
	}
	client, err := newClient(ctx, hc, agent, opts)
	if err != nil {
		return nil, err
	}
	client.SetRetry(storage.WithPolicy(storage.RetryNever))
	return client, nil
}

// Open makes the client of a program that waits for nothing else, such as
// the gcs rills. It differs from NewClient in that
//
//   - the first token is got at once, so that a node without a credential
//     fails before it does anything;
//   - it takes any default credentials, those of the machine too;
//   - the client repeats by itself what fails for a passing reason, and
//     resumes a broken read, within the limits; logf gets a line when the
//     repeating begins;
//   - it is for one request at a time.
//
// Its errors, and those of its client, are for Explain.
func Open(ctx context.Context, agent string, limits Limits, logf func(string, ...any), opts ...option.ClientOption) (*storage.Client, error) {
	hc, err := authorized(ctx, limits.Token, true, opts)
	if err != nil {
		return nil, err
	}
	hc.Transport = &guard{RoundTripper: hc.Transport, limits: limits, logf: logf}
	client, err := newClient(ctx, hc, agent, opts)
	if err != nil {
		return nil, err
	}
	client.SetRetry(storage.WithErrorFunc(Passing))
	return client, nil
}

// authorized is an HTTP client with the environment's Google credential,
// which now makes prove itself with a token; for an emulator it has none.
func authorized(ctx context.Context, limit time.Duration, now bool, opts []option.ClientOption) (*http.Client, error) {
	pinEnv()
	if os.Getenv("STORAGE_EMULATOR_HOST") != "" {
		return &http.Client{Transport: http.DefaultTransport}, nil
	}
	creds, err := findCredentials(limit)
	if err != nil {
		return nil, err
	}
	if now {
		if _, err := creds.Token(ctx); err != nil {
			return nil, err
		}
	}
	// What storage.NewClient gives the client it makes itself, but for the
	// credentials.
	hc, _, err := newHTTPClient(ctx, append([]option.ClientOption{
		option.WithAuthCredentials(creds),
		internaloption.WithDefaultEndpointTemplate("https://storage.UNIVERSE_DOMAIN/storage/v1/"),
		internaloption.WithDefaultMTLSEndpoint("https://storage.mtls.googleapis.com/storage/v1/"),
		internaloption.WithDefaultUniverseDomain("googleapis.com"),
		internaloption.EnableNewAuthLibrary(),
	}, opts...)...)
	return hc, err
}

func newClient(ctx context.Context, hc *http.Client, agent string, opts []option.ClientOption) (*storage.Client, error) {
	hc.Transport = transport{hc.Transport, agent}
	hc.CheckRedirect = sameServer
	return storage.NewClient(ctx, append(slices.Clone(opts), option.WithHTTPClient(hc))...)
}

// sameServer refuses a redirect to another host or scheme: the transport
// would send the token along.
func sameServer(r *http.Request, via []*http.Request) error {
	if from := via[0].URL; r.URL.Scheme != from.Scheme || r.URL.Host != from.Host {
		return errors.New("the storage server redirects to another address, which is not followed")
	}
	if len(via) >= 10 {
		return errors.New("the storage server redirects too often")
	}
	return nil
}

// transport names the rill in every request, and fails each one made with
// the context of a read whose content broke off, with the error it broke
// off with.
type transport struct {
	http.RoundTripper
	agent string
}

// broken is the error the content of one read broke off with.
type broken struct{ err error }

type brokenKey struct{}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("User-Agent", t.agent)
	b, ok := r.Context().Value(brokenKey{}).(*broken)
	if !ok {
		return t.RoundTripper.RoundTrip(r)
	}
	if b.err != nil {
		return nil, b.err
	}
	res, err := t.RoundTripper.RoundTrip(r)
	if err == nil {
		res.Body = &watchedBody{res.Body, b}
	}
	return res, err
}

type watchedBody struct {
	io.ReadCloser
	broken *broken
}

func (w *watchedBody) Read(p []byte) (int, error) {
	n, err := w.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		w.broken.err = err
	}
	return n, err
}

// Attempts is how often a request is made that fails for a passing reason,
// as the AWS SDK does. The GCS client alone would repeat a read or a listing
// until the call's time is up, whose timeout then hides the reason, and
// never repeat a write.
const Attempts = 3

// retryPause is the pause before the second attempt; each next is three
// times as long. Short, since it counts toward js's timeoutMs of 1 s.
const retryPause = 100 * time.Millisecond

// Retry calls f until it succeeds, fails for good or has had its Attempts.
func Retry(ctx context.Context, f func() error) error {
	pause := retryPause
	for n := 1; ; n++ {
		err := f()
		if err == nil || n == Attempts || ctx.Err() != nil || !Passing(err) {
			return err
		}
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return err
		}
		pause *= 3
	}
}

// Passing says whether a request that failed with err may succeed when it
// is made again: 408, 429, 5xx, network errors and content that broke off.
// The client has asked for a token more than once already.
func Passing(err error) bool {
	reason := Explain(err)
	if final(err) || strings.HasPrefix(reason, "no Google credentials") || strings.HasPrefix(reason, tokenError{}.Error()) {
		return false
	}
	// net/http does not export its HTTP/2 errors.
	for _, text := range []string{"stream error: ", goAway, "http2: client connection lost"} {
		if strings.Contains(reason, text) {
			return true
		}
	}
	var ne *net.OpError
	var off brokenOff
	return storage.ShouldRetry(err) || errors.As(err, &ne) || errors.As(err, &off)
}

// brokenOff is the failure of a read whose content broke off.
type brokenOff struct{ error }

func (b brokenOff) Unwrap() error { return b.error }

// Read gives f the content of o, in one attempt. When f fails since the
// content broke off, the error is Passing.
func Read(ctx context.Context, o *storage.ObjectHandle, f func(io.Reader) error) error {
	content := new(broken)
	r, err := o.NewReader(context.WithValue(ctx, brokenKey{}, content))
	if err != nil {
		return err
	}
	defer r.Close()
	err = f(r)
	if err != nil && content.err != nil {
		return brokenOff{err}
	}
	return err
}
