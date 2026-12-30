package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

const (
	userAgent = "runnel-pubsub"
	// maxAnswer bounds the answer to a pull, which is in memory as a whole.
	maxAnswer = 64 << 20
	maxError  = 64 << 10
	maxPause  = 10 * time.Second
	// maxMessageText is how much of Google's message an error has.
	maxMessageText = 500
)

// client talks to one server. It may be used by several goroutines.
type client struct {
	http     *http.Client
	endpoint string
	tokens   tokenSource
	limits   limits
	log      func(string, ...any)
	// reached is whether there ever was a connection to the server.
	reached atomic.Bool
}

// callError is a request that failed.
type callError struct {
	status int    // 0: there was no answer
	name   string // Google's, such as NOT_FOUND
	text   string
	hint   string
	// maybe: the server may have done what it was asked to.
	maybe bool
	again bool // another try may do better
	quiet bool // the server had the request and took all its time
}

func (e *callError) Error() string {
	s := e.text
	if e.status != 0 {
		s = fmt.Sprintf("HTTP %d", e.status)
		if e.name != "" {
			s += " " + e.name
		}
		if e.text != "" {
			s += ": " + e.text
		}
	}
	if e.hint != "" {
		s += " (" + e.hint + ")"
	}
	return s
}

// call sends in as JSON and reads the answer into out. What fails for a
// passing reason is sent again, until it has failed for limits.retry; each
// answer must begin within limit. With long, a request that the server lets
// wait for all of limit is not sent again: its error is quiet.
//
// Its error is a *callError, a tokenError or the cause of ctx's end; the
// last only when nothing had failed before.
func (c *client) call(ctx context.Context, path string, in, out any, limit time.Duration, long bool) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	var since time.Time
	var last *callError
	maybe, renewed := false, false
	wait := c.limits.backoff
	for n := 1; ; n++ {
		begin := time.Now()
		token, err := c.tokens.token(ctx)
		if err == nil {
			err = c.once(ctx, path, token, body, out, limit)
		}
		if err == nil {
			return nil
		}
		var ce *callError
		if !errors.As(err, &ce) {
			// Not when an earlier try may have done it: the caller must know.
			if last != nil && (maybe || ctx.Err() != nil) {
				last.maybe = maybe
				return last
			}
			return err
		}
		maybe = maybe || ce.maybe
		ce.maybe = maybe
		if long && ce.quiet {
			return ce
		}
		if ce.status == http.StatusUnauthorized && !renewed {
			renewed = true
			c.tokens.drop(token)
			continue
		}
		if !ce.again {
			return ce
		}
		if last == nil {
			since = begin
		}
		last = ce
		if time.Since(since)+wait >= c.limits.retry {
			ce.text = strings.TrimSpace(fmt.Sprintf("%s; gave up after %d tries", ce.text, n))
			return ce
		}
		if n == 2 {
			c.log("requests to Pub/Sub fail, trying again for up to %v: %v", c.limits.retry, ce)
		}
		if !pause(ctx, wait/2+rand.N(wait/2+1)) {
			return ce
		}
		wait = min(2*wait, maxPause)
	}
}

func (c *client) once(parent context.Context, path, token string, body []byte, out any, limit time.Duration) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var overdue atomic.Bool
	clock := time.AfterFunc(limit, func() { overdue.Store(true); cancel() })
	defer clock.Stop()
	answered := false
	// Whether the request was, or may have been, sent.
	var connected, sent atomic.Bool
	tctx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn:      func(string) { connected.Store(false); sent.Store(false) },
		GotConn:      func(httptrace.GotConnInfo) { connected.Store(true); c.reached.Store(true) },
		WroteRequest: func(i httptrace.WroteRequestInfo) { sent.Store(i.Err == nil) },
	})
	failed := func(err error) error {
		if parent.Err() != nil {
			return context.Cause(parent)
		}
		e := &callError{again: true, maybe: connected.Load()}
		switch {
		case !overdue.Load():
			e.text = "the connection to Pub/Sub failed: " + reason(err)
		case answered:
			e.text = fmt.Sprintf("Pub/Sub's answer did not end within %v", c.limits.request)
		case sent.Load():
			e.quiet = true
			e.text = fmt.Sprintf("Pub/Sub did not answer within %v", limit)
		default:
			e.text = fmt.Sprintf("the request could not be sent to Pub/Sub within %v", limit)
		}
		return e
	}
	req, err := http.NewRequestWithContext(tctx, http.MethodPost, c.endpoint+path, bytes.NewReader(body))
	if err != nil {
		return &callError{text: "the request could not be made"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return failed(err)
	}
	defer resp.Body.Close()
	// The answer has begun: a large one may take longer than a pull waits.
	answered = true
	clock.Reset(c.limits.request)
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, maxError))
		return refusal(resp.StatusCode, b, token)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err != nil {
		return failed(err)
	}
	if len(b) > maxAnswer {
		return &callError{maybe: true, text: fmt.Sprintf("Pub/Sub's answer has more than %d MiB", maxAnswer>>20)}
	}
	if json.Unmarshal(b, out) != nil {
		// Not the error's text, which may quote a message.
		return &callError{maybe: true, text: "Pub/Sub's answer is not the JSON expected"}
	}
	return nil
}

var statusRE = regexp.MustCompile(`^[A-Z_]{1,40}$`)

// refusal is the error for an answer that is not a success.
func refusal(status int, body []byte, token string) *callError {
	e := &callError{status: status}
	if status >= 300 && status <= 399 {
		e.text = "a redirect, which is not followed"
		return e
	}
	var a struct {
		Error struct {
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &a) == nil {
		if statusRE.MatchString(a.Error.Status) {
			e.name = a.Error.Status
		}
		e.text = a.Error.Message
		if token != "" {
			e.text = strings.ReplaceAll(e.text, token, "[token]")
		}
		if len(e.text) > maxMessageText {
			e.text = strings.ToValidUTF8(e.text[:maxMessageText], "") + "…"
		}
	}
	switch {
	case status == http.StatusUnauthorized:
		e.hint = "Google does not accept the node's credential"
	case status == http.StatusForbidden:
		e.hint = "the credential's service account needs the role roles/pubsub.subscriber on the subscription to pull, or roles/pubsub.publisher on the topic to publish"
	case status == http.StatusNotFound:
		e.hint = "the rill makes no topic or subscription"
	case status == http.StatusRequestTimeout, status == http.StatusConflict, status == http.StatusTooManyRequests, status == 499:
		e.again = true
	case status >= 500:
		e.again, e.maybe = true, true
		e.quiet = e.name == "DEADLINE_EXCEEDED"
	}
	return e
}

// reason is err without the request's URL and without what a server sent.
func reason(err error) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	var ne *net.OpError
	switch {
	case errors.As(err, &ne):
		return ne.Error()
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "it was closed before the end of the answer"
	case strings.Contains(err.Error(), "malformed"):
		return "the answer is not HTTP"
	}
	return err.Error()
}
