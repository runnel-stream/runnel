package coordapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history"
)

// maxResponseBytes caps the response body read.
const maxResponseBytes = 8 << 20

// Variables, so that tests can shorten them.
var (
	// requestTimeout bounds every request, within the caller's context,
	// but a queue lease.
	requestTimeout = 10 * time.Second
	// leaseTimeout bounds a queue lease: the coordinator starts the leased
	// items one at a time, about six store calls each, and a lease of the
	// dispatcher's most (10 items) must fit on a slow bucket.
	leaseTimeout = 60 * time.Second
)

// ErrRejected is wrapped by the error of a call the coordinator answered
// with a 4xx other than 409: it refused this request, which says nothing
// about its health.
var ErrRejected = errors.New("coordapi: request rejected")

// Client speaks the API of a coordinator.
type Client interface {
	// RunStatus returns the coordinator's view of a run; found is false when
	// it holds none, and st.Waiting then says so if the run waits for room.
	RunStatus(ctx context.Context, namespace, runUID string) (st RunStatus, found bool, err error)
	// Evict tells the coordinator the run is over: it drops the run from
	// memory and, when e is not nil, records when the run's data is due
	// (the run's ended object). A coordinator of the previous version
	// ignores e and only drops the run.
	Evict(ctx context.Context, namespace, runUID string, e *coord.Ended) error
	// ReplicaFailed reports that the pod (slot, attempt) of a parallel node
	// is gone with a failure that counts; charged tells whether the
	// coordinator charged it to the batch the pod held. start: the pod
	// failed before its worker was ready (exit 93), which is never charged
	// to a batch.
	ReplicaFailed(ctx context.Context, namespace, runUID, node string, slot, attempt, exitCode int, message string, start bool) (charged bool, err error)
	// RecordRun hands a run record to the coordinator, which keeps it in
	// the bucket; only the operator may. A record already kept is
	// success, so a resend is harmless.
	RecordRun(ctx context.Context, r history.Record) error
	// RecordMints hands credential mint audits to the coordinator; only
	// the credential broker may.
	RecordMints(ctx context.Context, mints []history.Mint) error
	// RecordCost hands cost points to the coordinator; only the operator
	// may. Every call is kept as new chunks, as RecordMints: a resend of
	// points already kept is kept twice.
	RecordCost(ctx context.Context, points []history.CostPoint) error
}

type client struct {
	base    string
	token   func() (string, error)
	http    *http.Client
	tls     bool     // built with a tlsConfig: a redirect may be followed
	follow  bool     // a redirect to a run's owner is followed (NewClient)
	observe Observer // nil: calls are not observed
}

// Observer is told of every call of a Client once it returned: which call
// (CallRunStatus, CallEvict, CallReplicaFailed, CallRecordRun,
// CallRecordMints, CallRecordCost), its outcome (OutcomeOK,
// ...) and how long it took, a followed redirect included. It must not
// block.
type Observer func(call, outcome string, d time.Duration)

// Option configures NewClient and NewQueueClient.
type Option func(*client)

// WithObserver makes the client tell obs of every call; nil observes none.
func WithObserver(obs Observer) Option {
	return func(c *client) { c.observe = obs }
}

// The calls of a Client, as an Observer names them.
const (
	CallRunStatus     = "run_status"
	CallEvict         = "evict"
	CallReplicaFailed = "replica_failed"
	CallRecordRun     = "record_run"
	CallRecordMints   = "record_mints"
	CallRecordCost    = "record_cost"
)

// The outcomes of a call, as an Observer names them: answered as wanted;
// the coordinator does not hold the run (404); a replica's session is
// still connected (409); the coordinator is unavailable (503); the call's
// deadline passed; anything else (unreachable, another answer, a body
// that does not decode).
const (
	OutcomeOK          = "ok"
	OutcomeNotFound    = "not_found"
	OutcomeConflict    = "conflict"
	OutcomeUnavailable = "unavailable"
	OutcomeTimeout     = "timeout"
	OutcomeError       = "error"
)

// outcomeOf is the outcome of a call that ended with the status code (0:
// none) and err.
func outcomeOf(code int, err error) string {
	var ne net.Error
	switch {
	case code == http.StatusNotFound:
		return OutcomeNotFound
	case err == nil:
		return OutcomeOK
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return OutcomeTimeout
	case code == http.StatusConflict:
		return OutcomeConflict
	case code == http.StatusServiceUnavailable:
		return OutcomeUnavailable
	}
	return OutcomeError
}

// observed tells the observer of a call that started at start.
func (c *client) observed(call string, start time.Time, code int, err error) {
	if c.observe != nil {
		c.observe(call, outcomeOf(code, err), time.Since(start))
	}
}

// NewClient returns a Client for the coordinator at baseURL. token is called
// for every request, so a rotated token is picked up. tlsConfig is called
// for every new connection to an https baseURL, so a renewed CA bundle is
// picked up; its error fails the request. Nil tlsConfig: plain HTTP.
//
// A 307 or 308 from a replica that does not own the run is followed once,
// and only with a tlsConfig and to an https URL whose host is an IP
// literal: the token is sent again to that address, whose certificate is
// verified like the first one's, under the name tlsConfig sets. Any other
// redirect fails the request.
func NewClient(baseURL string, token func() (string, error), tlsConfig func() (*tls.Config, error), opts ...Option) Client {
	c := newClient(baseURL, token, tlsConfig, opts)
	c.follow = true
	return c
}

// newClient is the plumbing of NewClient and NewQueueClient: a client that
// follows no redirect.
func newClient(baseURL string, token func() (string, error), tlsConfig func() (*tls.Config, error), opts []Option) *client {
	// Redirects are followed by do, not by http.Client, which would drop
	// the token on a cross-host hop and follow up to 10.
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if tlsConfig != nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		// The connection is made by DialTLSContext, which a proxy would
		// bypass: there is none.
		tr.Proxy = nil
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			cfg, err := tlsConfig()
			if err != nil {
				return nil, err
			}
			d := &tls.Dialer{Config: cfg}
			return d.DialContext(ctx, network, addr)
		}
		hc.Transport = tr
	}
	c := &client{base: strings.TrimSuffix(baseURL, "/"), token: token, http: hc, tls: tlsConfig != nil}
	for _, o := range opts {
		o(c)
	}
	return c
}

func (c *client) RunStatus(ctx context.Context, namespace, runUID string) (st RunStatus, found bool, err error) {
	start := time.Now()
	code, body, err := c.do(ctx, http.MethodGet, c.runURL(namespace, runUID), nil)
	defer func() { c.observed(CallRunStatus, start, code, err) }()
	switch {
	case err != nil:
		return st, false, err
	case code == http.StatusNotFound:
		// The plain text of a run that does not wait, and of a coordinator
		// that predates Waiting, is no JSON object: nothing is known then.
		var w RunStatus
		if json.Unmarshal(body, &w) == nil {
			st.Waiting = w.Waiting
		}
		return st, false, nil
	case code != http.StatusOK:
		return st, false, statusErr(http.MethodGet, code, body)
	}
	if err := json.Unmarshal(body, &st); err != nil {
		return st, false, fmt.Errorf("coordapi: decoding run status: %w", err)
	}
	return st, true, nil
}

func (c *client) Evict(ctx context.Context, namespace, runUID string, e *coord.Ended) (err error) {
	var req []byte
	if e != nil {
		if req, err = json.Marshal(e); err != nil {
			return fmt.Errorf("coordapi: encoding release: %w", err)
		}
	}
	start := time.Now()
	code, body, err := c.do(ctx, http.MethodDelete, c.runURL(namespace, runUID), req)
	defer func() { c.observed(CallEvict, start, code, err) }()
	if err != nil {
		return err
	}
	if code != http.StatusNoContent {
		return statusErr(http.MethodDelete, code, body)
	}
	return nil
}

func (c *client) ReplicaFailed(ctx context.Context, namespace, runUID, node string, slot, attempt, exitCode int, message string, start bool) (charged bool, err error) {
	req, err := json.Marshal(ReplicaFailure{Slot: slot, Attempt: attempt, ExitCode: exitCode, Message: message, Start: start})
	if err != nil {
		return false, fmt.Errorf("coordapi: encoding replica failure: %w", err)
	}
	began := time.Now()
	u := c.base + failuresPath(url.PathEscape(namespace), url.PathEscape(runUID), url.PathEscape(node))
	code, body, err := c.do(ctx, http.MethodPost, u, req)
	if err == nil && code == http.StatusBadRequest && start {
		// A coordinator that predates the start field decodes the report
		// strictly and refuses it. Sent again without start, it applies
		// its own rules (it charges the batch the pod held), which is what
		// it would have done for an older operator; its answer is used. A
		// newer coordinator refuses only an argument out of range, which
		// it refuses again.
		if req, err = json.Marshal(ReplicaFailure{Slot: slot, Attempt: attempt, ExitCode: exitCode, Message: message}); err != nil {
			return false, fmt.Errorf("coordapi: encoding replica failure: %w", err)
		}
		code, body, err = c.do(ctx, http.MethodPost, u, req)
	}
	defer func() { c.observed(CallReplicaFailed, began, code, err) }()
	switch {
	case err != nil:
		return false, err
	case code != http.StatusOK:
		return false, statusErr(http.MethodPost, code, body)
	}
	var res ReplicaFailed
	if err := json.Unmarshal(body, &res); err != nil {
		return false, fmt.Errorf("coordapi: decoding replica failure answer: %w", err)
	}
	return res.Charged, nil
}

func (c *client) RecordRun(ctx context.Context, r history.Record) error {
	return c.postHistory(ctx, CallRecordRun, HistoryRunsPath, r)
}

func (c *client) RecordMints(ctx context.Context, mints []history.Mint) error {
	return c.postHistory(ctx, CallRecordMints, HistoryMintsPath, mints)
}

func (c *client) RecordCost(ctx context.Context, points []history.CostPoint) error {
	return c.postHistory(ctx, CallRecordCost, HistoryCostPath, points)
}

// postHistory posts v to a history route, which answers 204; it is
// never redirected, any replica writes.
func (c *client) postHistory(ctx context.Context, call, path string, v any) (err error) {
	req, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("coordapi: encoding %s: %w", call, err)
	}
	start := time.Now()
	code, body, err := c.do(ctx, http.MethodPost, c.base+path, req)
	defer func() { c.observed(call, start, code, err) }()
	if err != nil {
		return err
	}
	if code != http.StatusNoContent {
		return statusErr(http.MethodPost, code, body)
	}
	return nil
}

func (c *client) runURL(namespace, runUID string) string {
	return c.base + runPath(url.PathEscape(namespace), url.PathEscape(runUID))
}

// do sends one request to u with body (nil: none), following at most one
// redirect to the run's owner, to which the same body is sent again, when
// c.follow (otherwise a redirect is answered as it came), and returns the
// status code and body. It is bounded by requestTimeout.
func (c *client) do(ctx context.Context, method, u string, reqBody []byte) (int, []byte, error) {
	return c.doWithin(ctx, requestTimeout, method, u, reqBody)
}

// doWithin is do bounded by timeout.
func (c *client) doWithin(ctx context.Context, timeout time.Duration, method, u string, reqBody []byte) (int, []byte, error) {
	tok, err := c.token()
	if err != nil {
		return 0, nil, fmt.Errorf("coordapi: reading token: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	code, body, loc, err := c.send(ctx, method, u, tok, reqBody)
	if err != nil || !c.follow || !isRedirect(code) {
		return code, body, err
	}
	target, err := c.redirectTarget(code, loc)
	if err != nil {
		return 0, nil, fmt.Errorf("coordapi: %s %s: refusing redirect to %q: %w", method, u, loc, err)
	}
	code, body, _, err = c.send(ctx, method, target, tok, reqBody)
	if err == nil && isRedirect(code) {
		return 0, nil, fmt.Errorf("coordapi: %s %s: redirected again by %s", method, u, target)
	}
	return code, body, err
}

// send sends one request with tok and reqBody (nil: none) and returns the
// status code, body and Location header.
func (c *client) send(ctx context.Context, method, u, tok string, reqBody []byte) (int, []byte, string, error) {
	var rd io.Reader
	if reqBody != nil {
		rd = bytes.NewReader(reqBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return 0, nil, "", fmt.Errorf("coordapi: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, "", fmt.Errorf("coordapi: %s %s: %w", method, u, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return 0, nil, "", fmt.Errorf("coordapi: %s %s: reading response: %w", method, u, err)
	}
	if len(body) > maxResponseBytes {
		return 0, nil, "", fmt.Errorf("coordapi: %s %s: response exceeds %d bytes", method, u, maxResponseBytes)
	}
	return resp.StatusCode, body, resp.Header.Get("Location"), nil
}

func isRedirect(code int) bool { return code >= 300 && code < 400 }

// redirectTarget returns the URL a redirect with code to loc may be
// followed to, or why it may not: only with TLS, only a 307 or 308, only
// to https at an IP literal (no zone) with a port.
func (c *client) redirectTarget(code int, loc string) (string, error) {
	if !c.tls {
		return "", errors.New("redirects are followed only over TLS")
	}
	if code != http.StatusTemporaryRedirect && code != http.StatusPermanentRedirect {
		return "", fmt.Errorf("status %d is not followed", code)
	}
	u, err := url.Parse(loc)
	if err != nil {
		return "", err
	}
	if u.Scheme != "https" || u.Opaque != "" || u.User != nil {
		return "", errors.New("not an https URL")
	}
	ip, err := netip.ParseAddr(u.Hostname())
	if err != nil || ip.Zone() != "" {
		return "", errors.New("host is not an IP literal")
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 {
		return "", errors.New("no valid port")
	}
	return "https://" + net.JoinHostPort(ip.String(), strconv.FormatUint(port, 10)) + u.RequestURI(), nil
}

// statusErr describes an unexpected response; a 503 wraps
// coord.ErrUnavailable, a 409 coord.ErrReplicaConnected (the server's
// answer to a replica failure reported while its session is live), any
// other 4xx ErrRejected, and of these a 429 coord.ErrNoRoom too (the run is
// not loaded for want of memory).
func statusErr(method string, code int, body []byte) error {
	msg := strings.TrimSpace(string(body))
	if len(msg) > 200 {
		msg = msg[:200]
	}
	switch code {
	case http.StatusServiceUnavailable:
		return fmt.Errorf("coordapi: %s: %d %s: %s: %w", method, code, http.StatusText(code), msg, coord.ErrUnavailable)
	case http.StatusConflict:
		return fmt.Errorf("coordapi: %s: %d %s: %s: %w", method, code, http.StatusText(code), msg, coord.ErrReplicaConnected)
	case http.StatusTooManyRequests:
		return fmt.Errorf("coordapi: %s: %d %s: %s: %w: %w", method, code, http.StatusText(code), msg, coord.ErrNoRoom, ErrRejected)
	}
	if code >= 400 && code < 500 {
		return fmt.Errorf("coordapi: %s: %d %s: %s: %w", method, code, http.StatusText(code), msg, ErrRejected)
	}
	return fmt.Errorf("coordapi: %s: %d %s: %s", method, code, http.StatusText(code), msg)
}
