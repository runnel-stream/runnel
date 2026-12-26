//go:build cgo

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/utils/clock"
)

const (
	// refreshMargin is how long before a credential's expiry it is read
	// again from the shim, which mints a new one about as early.
	refreshMargin = 5 * time.Minute
	// retryInterval is how soon a failed read, or one that found the
	// same credential at expiry-5m (the shim not yet refreshed), is tried
	// again.
	retryInterval = 15 * time.Second
	// gcpPollInterval is how often the gcp token file, which carries no
	// expiry, is read again.
	gcpPollInterval = time.Minute
	// fetchTimeout bounds one request to the shim's AWS endpoint.
	fetchTimeout = 10 * time.Second
	// maxShimAnswer caps what is read of the shim's answer.
	maxShimAnswer = 1 << 16
)

// awsCredentials is the answer of the shim's AWS container-credentials
// endpoint (AWS_CONTAINER_CREDENTIALS_FULL_URI).
type awsCredentials struct {
	AccessKeyID     string `json:"AccessKeyId"`
	SecretAccessKey string `json:"SecretAccessKey"`
	Token           string `json:"Token"`
	Expiration      string `json:"Expiration"` // RFC 3339
}

// cred is a credential read from the shim, as the DuckDB secret statement
// that installs it.
type cred struct {
	stmt    string
	secrets []string  // the values in stmt, for redaction
	expiry  time.Time // zero: unknown
}

// source reads one kind's credential from the shim.
type source interface {
	kind() string
	fetch(ctx context.Context) (cred, error)
}

// execFunc runs a secret statement; secrets are its values, which an
// error must not repeat.
type execFunc func(ctx context.Context, stmt string, secrets []string) error

// refresher keeps a DuckDB secret per credential kind the node has, made
// from what the shim serves: before the query and again before each
// credential expires.
type refresher struct {
	clk     clock.Clock
	log     io.Writer
	exec    execFunc
	sources []source

	applied map[string][32]byte // kind → hash of the statement in force
	logged  map[string]string   // kind → the failure last logged
}

// newRefresher finds the node's credentials from the variables the shim
// sets: aws when AWS_CONTAINER_CREDENTIALS_FULL_URI is set, gcp when
// GCE_METADATA_HOST is. region is the S3 region ("" takes AWS_REGION or
// AWS_DEFAULT_REGION, else DuckDB's default).
func newRefresher(e env, region string, log io.Writer, exec execFunc) *refresher {
	r := &refresher{clk: e.clk, log: log, exec: exec, applied: map[string][32]byte{}, logged: map[string]string{}}
	if u := e.getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"); u != "" {
		if region == "" {
			region = e.getenv("AWS_REGION")
		}
		if region == "" {
			region = e.getenv("AWS_DEFAULT_REGION")
		}
		hc := e.http
		if hc == nil {
			hc = &http.Client{Timeout: fetchTimeout}
		}
		r.sources = append(r.sources, &awsSource{url: u, bearer: e.getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN"), region: region, hc: hc})
	}
	if e.getenv("GCE_METADATA_HOST") != "" {
		r.sources = append(r.sources, &gcpSource{path: filepath.Join(e.tokensDir, "gcp")})
	}
	return r
}

// kinds names the sources' kinds, joined by commas.
func (r *refresher) kinds() string {
	ks := make([]string, len(r.sources))
	for i, s := range r.sources {
		ks[i] = s.kind()
	}
	return strings.Join(ks, ",")
}

// refresh reads every credential and recreates the secret of each that
// changed. It returns when to refresh next: expiry-5m, sooner after a
// failure or when the shim still served a credential due for renewal.
func (r *refresher) refresh(ctx context.Context) time.Time {
	now := r.clk.Now()
	var next time.Time
	soonest := func(t time.Time) {
		if next.IsZero() || t.Before(next) {
			next = t
		}
	}
	for _, s := range r.sources {
		k := s.kind()
		c, err := s.fetch(ctx)
		if err == nil {
			err = r.apply(ctx, k, c)
		}
		if err != nil {
			if ctx.Err() != nil {
				return now
			}
			r.note(k, err.Error())
			soonest(now.Add(retryInterval))
			continue
		}
		if r.logged[k] != "" {
			r.say(k, "secret created again")
			r.logged[k] = ""
		}
		switch due := c.expiry.Add(-refreshMargin); {
		case c.expiry.IsZero():
			soonest(now.Add(gcpPollInterval))
		case !due.After(now):
			soonest(now.Add(retryInterval))
		default:
			soonest(due)
		}
	}
	return next
}

// apply runs c's statement unless the same one is in force.
func (r *refresher) apply(ctx context.Context, kind string, c cred) error {
	h := sha256.Sum256([]byte(c.stmt))
	if old, ok := r.applied[kind]; ok && old == h {
		return nil
	}
	if err := r.exec(ctx, c.stmt, c.secrets); err != nil {
		return fmt.Errorf("creating the DuckDB secret: %s", redact(err.Error(), c.secrets))
	}
	_, again := r.applied[kind]
	r.applied[kind] = h
	if !again {
		r.say(kind, "DuckDB secret runnel_"+kind+" created")
	}
	return nil
}

// loop refreshes at next and then whenever refresh says, until ctx ends.
func (r *refresher) loop(ctx context.Context, next time.Time) {
	for !next.IsZero() {
		t := r.clk.NewTimer(next.Sub(r.clk.Now()))
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
		if next = r.refresh(ctx); ctx.Err() != nil {
			return
		}
	}
}

// note logs a failure once per change of reason.
func (r *refresher) note(kind, reason string) {
	if r.logged[kind] == reason {
		return
	}
	r.logged[kind] = reason
	r.say(kind, reason)
}

// say writes "credential <kind>: <msg>" to the node's log. Messages never
// hold credential values.
func (r *refresher) say(kind, msg string) {
	_, _ = fmt.Fprintf(r.log, "credential %s: %s\n", kind, msg)
}

// awsSource reads the shim's AWS container-credentials endpoint.
type awsSource struct {
	url, bearer, region string
	hc                  *http.Client
}

func (*awsSource) kind() string { return "aws" }

func (s *awsSource) fetch(ctx context.Context) (cred, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return cred{}, errors.New("AWS_CONTAINER_CREDENTIALS_FULL_URI is not a URL")
	}
	req.Header.Set("Authorization", s.bearer)
	resp, err := s.hc.Do(req)
	if err != nil {
		return cred{}, fmt.Errorf("reaching the shim: %w", unwrapURL(err))
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxShimAnswer))
	if err != nil {
		return cred{}, fmt.Errorf("reading the shim's answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		// The shim's error messages hold reasons, never values.
		var e struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &e)
		return cred{}, fmt.Errorf("the shim answered %d: %s", resp.StatusCode, e.Message)
	}
	var a awsCredentials
	if err := json.Unmarshal(body, &a); err != nil {
		return cred{}, errors.New("the shim's answer is not JSON")
	}
	if a.AccessKeyID == "" || a.SecretAccessKey == "" || a.Token == "" {
		return cred{}, errors.New("the shim's answer lacks keys or a session token")
	}
	exp, err := time.Parse(time.RFC3339, a.Expiration)
	if err != nil {
		return cred{}, errors.New("the shim's answer has no RFC 3339 Expiration")
	}
	stmt := "CREATE OR REPLACE SECRET runnel_aws (TYPE s3, KEY_ID " + quote(a.AccessKeyID) +
		", SECRET " + quote(a.SecretAccessKey) + ", SESSION_TOKEN " + quote(a.Token)
	if s.region != "" {
		stmt += ", REGION " + quote(s.region)
	}
	stmt += ")"
	return cred{stmt: stmt, secrets: []string{a.AccessKeyID, a.SecretAccessKey, a.Token}, expiry: exp}, nil
}

// unwrapURL drops the URL from a client error: the message names the
// shim without it.
func unwrapURL(err error) error {
	var ue interface{ Unwrap() error }
	if errors.As(err, &ue) && ue.Unwrap() != nil {
		return ue.Unwrap()
	}
	return err
}

// gcpSource reads the shim's gcp token file (an access token).
type gcpSource struct{ path string }

func (*gcpSource) kind() string { return "gcp" }

func (s *gcpSource) fetch(context.Context) (cred, error) {
	b, err := os.ReadFile(s.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return cred{}, fmt.Errorf("no token file %s (the shim serves none now)", s.path)
	case err != nil:
		return cred{}, fmt.Errorf("reading the token file %s: %v", s.path, unwrapPath(err))
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return cred{}, fmt.Errorf("the token file %s is empty", s.path)
	}
	return cred{stmt: "CREATE OR REPLACE SECRET runnel_gcp (TYPE gcs, BEARER_TOKEN " + quote(tok) + ")", secrets: []string{tok}}, nil
}

func unwrapPath(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

// quote is s as a SQL string literal.
func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// redact replaces each non-empty secret in msg, as it is and as quoted in
// SQL, with ***.
func redact(msg string, secrets []string) string {
	for _, s := range secrets {
		if s == "" {
			continue
		}
		msg = strings.ReplaceAll(msg, strings.ReplaceAll(s, "'", "''"), "***")
		msg = strings.ReplaceAll(msg, s, "***")
	}
	return msg
}
