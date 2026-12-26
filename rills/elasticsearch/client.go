package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Bounds of a request's answer and of trying again.
const (
	maxErrorBody  = 64 << 10
	maxReason     = 300 // characters of a server's text in the log
	retries       = 5   // after the first try: 31 s of waiting in all
	maxRetryAfter = 30 * time.Second
)

// client talks to one server and sends the login to no other.
type client struct {
	http           *http.Client
	base           string
	authorization  string // "": none
	requestTimeout time.Duration
	retryWait      time.Duration // before the first repeat, doubled after each
	scrub          *scrubber
	// answered is whether the server has answered before. Until then a
	// connection that cannot be made is a wrong url rather than a server that
	// restarts, and fails at once.
	answered bool
}

func newClient(c *config, sec secrets, o options, scrub *scrubber) *client {
	connect := time.Duration(c.ConnectTimeoutMs) * time.Millisecond
	return &client{
		http: &http.Client{
			// No proxy: with one, the environment and not the credential's
			// list would say where the login goes.
			Transport: &http.Transport{
				DialContext:         (&net.Dialer{Timeout: connect, KeepAlive: 30 * time.Second}).DialContext,
				TLSClientConfig:     sec.tlsConfig(),
				TLSHandshakeTimeout: connect,
				IdleConnTimeout:     90 * time.Second,
			},
			// A redirect is not followed: it could take the login, or the
			// documents, to another host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		base:           c.base,
		authorization:  sec.authorization,
		requestTimeout: time.Duration(c.RequestTimeoutMs) * time.Millisecond,
		retryWait:      o.retryWait,
		scrub:          scrub,
	}
}

// request is a request and what may be done when it fails.
type request struct {
	what        string // for errors: the search
	method      string
	path        string // with its query
	contentType string
	body        []byte
	limit       int64 // bytes of the answer
	tooLarge    string
	wait        time.Duration // for the answer; 0: the client's requestTimeout
	busy        bool          // try again after 429 and 503
	repeat      bool          // try again also when it may have been carried out
	bulk        bool          // sends documents: the server's words may quote one, so they are left out
}

// call sends r until the server carries it out, and reads the answer into
// buf.
func (c *client) call(ctx context.Context, r *request, buf *bytes.Buffer) error {
	wait := c.retryWait
	for attempt := 0; ; attempt++ {
		status, after, err := c.once(ctx, r, buf)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		again, unsent := false, errors.As(err, new(notSent))
		switch {
		case errors.As(err, new(permanent)):
		case status == http.StatusTooManyRequests:
			again = r.busy
		case status == http.StatusServiceUnavailable:
			// A proxy answers so too, also when the server had the request
			// already.
			again = r.busy && (!r.bulk || r.repeat)
		case status == http.StatusBadGateway, status == http.StatusGatewayTimeout:
			again = r.repeat
		case status == 0:
			again = c.answered && (r.repeat || unsent)
		}
		if !again {
			if r.bulk && !unsent && (status == 0 || status >= 500) {
				return fmt.Errorf("%w; it may have been written", err)
			}
			return err
		}
		if attempt == retries {
			return fmt.Errorf("%w (tried %d times)", err, attempt+1)
		}
		if !pause(ctx, retryAfter(after, wait)) {
			return context.Cause(ctx)
		}
		wait *= 2
	}
}

// retryAfter is how long to wait before the next try: what the header
// Retry-After asks for, bounded, or else.
func retryAfter(header string, or time.Duration) time.Duration {
	if n, err := strconv.Atoi(header); err == nil && n > 0 {
		return time.Duration(min(n, int(maxRetryAfter/time.Second))) * time.Second
	}
	return or
}

// pause waits for d; false when ctx ended first.
func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// permanent marks an error that a second try cannot help.
type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// notSent marks an error from before there was a connection to the server.
type notSent struct{ error }

func (n notSent) Unwrap() error { return n.error }

// once sends r one time. status is 0 when no whole answer came.
func (c *client) once(ctx context.Context, r *request, buf *bytes.Buffer) (status int, after string, err error) {
	wait, option := c.requestTimeout, " (requestTimeoutMs)"
	if r.wait > 0 {
		wait, option = r.wait, ""
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	connected := false
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected = true }})
	failed := func(err error) error {
		over := errors.Is(ctx.Err(), context.DeadlineExceeded)
		switch {
		case !connected && over:
			return notSent{fmt.Errorf("%s: no connection to the server within %v%s", r.what, wait, option)}
		case !connected:
			return notSent{fmt.Errorf("%s: %w", r.what, urlless(err))}
		case over:
			return fmt.Errorf("%s: no answer within %v%s", r.what, wait, option)
		}
		return fmt.Errorf("%s: %w", r.what, urlless(err))
	}
	req, err := http.NewRequestWithContext(ctx, r.method, c.base+r.path, bytes.NewReader(r.body))
	if err != nil {
		return 0, "", permanent{failed(err)}
	}
	req.Header.Set("Content-Type", r.contentType)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "runnel-elasticsearch")
	if c.authorization != "" {
		req.Header.Set("Authorization", c.authorization)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, "", failed(err)
	}
	defer resp.Body.Close()
	c.answered = true
	buf.Reset()
	if resp.StatusCode != http.StatusOK {
		_, _ = buf.ReadFrom(io.LimitReader(resp.Body, maxErrorBody))
		return resp.StatusCode, resp.Header.Get("Retry-After"), c.refusal(r, resp.StatusCode, buf.Bytes())
	}
	// Unpacked bytes count: the client unpacks a gzip answer.
	if err := readUpTo(buf, resp.Body, int(r.limit)+1); err != nil {
		return 0, "", failed(err)
	}
	if int64(buf.Len()) > r.limit {
		return 0, "", permanent{fmt.Errorf("%s: the answer is more than %s%s", r.what, size(r.limit), r.tooLarge)}
	}
	if !json.Valid(buf.Bytes()) {
		return 0, "", permanent{fmt.Errorf("%s: the answer is not JSON: is url an Elasticsearch or OpenSearch server?", r.what)}
	}
	return resp.StatusCode, "", nil
}

// readUpTo reads r into the empty buf, up to most bytes. Unlike ReadFrom of
// a bytes.Buffer it never makes room for more than that.
func readUpTo(buf *bytes.Buffer, r io.Reader, most int) error {
	b := buf.AvailableBuffer()
	// What came before an error is kept: it may name a scroll to close.
	defer func() { *buf = *bytes.NewBuffer(b) }()
	for len(b) < most {
		if len(b) == cap(b) {
			b = append(make([]byte, 0, min(max(2*cap(b), 64<<10), most)), b...)
		}
		n, err := r.Read(b[len(b):min(cap(b), most)])
		b = b[:len(b)+n]
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// refusal is the error for an answer with a status other than 200.
func (c *client) refusal(r *request, status int, body []byte) error {
	err := fmt.Sprintf("%s: HTTP %d", r.what, status)
	if status >= 300 && status <= 399 {
		return errors.New(err + ": a redirect, which is not followed: give the server's own address in url")
	}
	if kind, reason := serverError(body); kind != "" || reason != "" {
		if kind != "" {
			err += " " + kindOf(kind)
		}
		if reason != "" && !r.bulk {
			err += ": " + c.short(reason)
		}
		if kind == scrollGone {
			err += scrollGoneHint
		}
	} else if text := http.StatusText(status); text != "" {
		err += " " + text
	}
	switch status {
	case http.StatusUnauthorized:
		if c.authorization == "" {
			err += " (the server wants a login: name a static credential in credential)"
		} else {
			err += " (the server refuses the credential's login)"
		}
	case http.StatusRequestEntityTooLarge:
		err += " (the server takes no request this large: lower batchBytes)"
	}
	return errors.New(err)
}

// kindOf is the type of an error if it looks like one: it is logged also
// where the server's other words are not.
func kindOf(s string) string {
	if kindRE.MatchString(s) {
		return s
	}
	return "error of an unknown type"
}

var kindRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}$`)

// size is n bytes in words.
func size(n int64) string {
	if n < 1<<20 {
		return strconv.FormatInt(n>>10, 10) + " KiB"
	}
	return strconv.FormatInt(n>>20, 10) + " MiB"
}

// cause is an error as both products write it.
type cause struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

// serverError is the kind and the reason of an answer's error: of its first
// root cause, which says more than the error around it.
func serverError(body []byte) (kind, reason string) {
	var answer struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &answer) != nil || len(answer.Error) == 0 {
		return "", ""
	}
	var text string
	if json.Unmarshal(answer.Error, &text) == nil {
		return "", text
	}
	var e struct {
		cause
		RootCause []cause `json:"root_cause"`
	}
	if json.Unmarshal(answer.Error, &e) != nil {
		return "", ""
	}
	if len(e.RootCause) > 0 && e.RootCause[0].Type != "" {
		return e.RootCause[0].Type, e.RootCause[0].Reason
	}
	return e.Type, e.Reason
}

// short is the start of a server's text. Secrets are taken out first, so
// that the cut leaves no part of one.
func (c *client) short(text string) string {
	text = c.scrub.scrub(text)
	n := 0
	for i := range text {
		if n == maxReason {
			return text[:i] + "…"
		}
		n++
	}
	return text
}

// urlless is err without the URL net/http puts in it.
func urlless(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// marshal is v, which always can be encoded, as JSON.
func marshal(v any) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		panic(err)
	}
	return bytes.TrimSpace(b.Bytes())
}

// plural is n with its noun.
func plural(n int64, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	if strings.HasSuffix(noun, "ch") {
		return strconv.FormatInt(n, 10) + " " + noun + "es"
	}
	return strconv.FormatInt(n, 10) + " " + noun + "s"
}
