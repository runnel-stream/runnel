package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/auth/httptransport"
	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"

	"runnel.stream/runnel/rills/internal/rill"
)

// limits bound the waiting for Google. BigQuery's client bounds nothing: it
// repeats a request without end, and without a word, while the connection
// is refused or times out, the one for a token included.
type limits struct {
	token   time.Duration // getting one token
	request time.Duration // one request, its answer's body included
	retry   time.Duration // requests that fail one after another
}

var defaultLimits = limits{
	token: 30 * time.Second,
	// An upload sends up to 16 MiB in one request. BigQuery answers a
	// question about a running query after some 10 s.
	request: 5 * time.Minute,
	retry:   2 * time.Minute,
}

// tokenError says why there is no token. It hides its cause from the
// client, which would otherwise try again.
type tokenError struct{ reason string }

func (e tokenError) Error() string {
	return "the node's Google credential could not produce a token: " + e.reason
}

// tokens gets tokens within a time.
type tokens struct {
	auth.TokenProvider
	limit time.Duration
}

func (t tokens) Token(ctx context.Context) (*auth.Token, error) {
	tctx, cancel := context.WithTimeout(ctx, t.limit)
	defer cancel()
	tok, err := t.TokenProvider.Token(tctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, tokenError{tokenReason(err)}
	}
	return tok, nil
}

// authorized is a client with the node's Google credential. It gets the
// first token at once, so that a node without one fails before it reads its
// input.
func authorized(ctx context.Context, l limits) (*http.Client, error) {
	// The author of the Pipeline sets the env: with the operator's
	// credential it must not name a key file or another server.
	if gone, _ := rill.PinCloudEnv(); len(gone) > 0 {
		fmt.Fprintf(os.Stderr, "WARNING: the node has a gcp credential, so these variables of its env are not used: %s\n", strings.Join(gone, ", "))
	}
	found, err := credentials.DetectDefault(&credentials.DetectOptions{Scopes: []string{bigquery.Scope}})
	if err != nil {
		return nil, tokenError{tokenReason(err)}
	}
	creds := auth.NewCredentials(&auth.CredentialsOptions{
		TokenProvider:          tokens{found, l.token},
		JSON:                   found.JSON(),
		ProjectIDProvider:      auth.CredentialsPropertyFunc(found.ProjectID),
		QuotaProjectIDProvider: auth.CredentialsPropertyFunc(found.QuotaProjectID),
		UniverseDomainProvider: auth.CredentialsPropertyFunc(found.UniverseDomain),
	})
	if _, err := creds.Token(ctx); err != nil {
		return nil, err
	}
	return httptransport.NewClient(&httptransport.Options{Credentials: creds})
}

// noAnswer is a request that took longer than its limit.
type noAnswer struct{ limit time.Duration }

func (e noAnswer) Error() string { return fmt.Sprintf("BigQuery did not answer within %v", e.limit) }

// gaveUp ends the client's repeating. The client looks at an error's text
// and at what it wraps, so neither has the last failure.
type gaveUp struct{ last error }

func (gaveUp) Error() string { return "gave up" }

// As finds BigQuery's own answer, if the last failure was one.
func (e gaveUp) As(target any) bool { return errors.As(e.last, target) }

// transport holds the client to the limits.
type transport struct {
	http.RoundTripper
	limits
	logf func(string, ...any)

	mu     sync.Mutex
	since  time.Time // the first of the failures in a row
	failed int       // how many they are
}

func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	begin := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), t.request)
	res, err := t.RoundTripper.RoundTrip(r.WithContext(ctx))
	if err != nil {
		overdue := ctx.Err() != nil && r.Context().Err() == nil
		cancel()
		var te tokenError
		switch {
		case overdue:
			return nil, noAnswer{t.request}
		case r.Context().Err() != nil, errors.As(err, &te):
			return nil, err
		}
		return nil, t.failure(begin, err)
	}
	res.Body = &limitedBody{res.Body, r.Context(), ctx, cancel, t.request}
	if res.StatusCode < 400 {
		t.success()
		return res, nil
	}
	// An error's answer is short; the client looks for the reason in it.
	b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	res.Body.Close()
	if err != nil {
		return nil, t.failure(begin, err)
	}
	res.Body = io.NopCloser(bytes.NewReader(b))
	if !repeats(res.StatusCode, b) {
		t.success()
		return res, nil
	}
	answer := *res
	answer.Body = io.NopCloser(bytes.NewReader(b))
	if err := t.failure(begin, googleapi.CheckResponse(&answer)); errors.As(err, new(gaveUp)) {
		return nil, err
	}
	return res, nil
}

// repeats says whether the client repeats a request with such an answer.
func repeats(status int, body []byte) bool {
	if status >= 500 {
		return true
	}
	text := strings.ToLower(string(body))
	for _, reason := range []string{`"backenderror"`, `"internalerror"`, `"ratelimitexceeded"`, `"jobratelimitexceeded"`} {
		if strings.Contains(text, reason) {
			return true
		}
	}
	return false
}

func (t *transport) success() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failed = 0
}

// failure notes a failure that the client may repeat; it is a gaveUp when
// requests have failed for too long.
func (t *transport) failure(begin time.Time, err error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failed == 0 {
		t.since = begin
	}
	t.failed++
	if time.Since(t.since) >= t.retry {
		return gaveUp{err}
	}
	if t.failed == 2 {
		reason := requestError(err)
		if f := failureOf(err); f != nil {
			reason = f.reason
		}
		t.logf("requests to BigQuery fail, trying again for up to %v: %s", t.retry, reason)
	}
	return err
}

// limitedBody ends a request's time with its answer's body.
type limitedBody struct {
	io.ReadCloser
	parent, ctx context.Context
	cancel      context.CancelFunc
	limit       time.Duration
}

func (b *limitedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF && b.ctx.Err() != nil && b.parent.Err() == nil {
		err = noAnswer{b.limit}
	}
	return n, err
}

func (b *limitedBody) Close() error {
	defer b.cancel()
	return b.ReadCloser.Close()
}
