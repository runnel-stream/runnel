package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"time"
)

const (
	maxErrorBody = 64 << 10 // the server's own limit is 16 KiB
	retries      = 5        // after the first try: 31 s of waiting in all
)

// client talks to one server and sends the login to no other.
type client struct {
	cfg       *config
	sec       secrets
	http      *http.Client
	retryWait time.Duration // before the first repeat, doubled after each
	// answered is whether the server has answered before. Until then a
	// connection that cannot be made is a wrong host rather than a server
	// that restarts, and fails at once.
	answered bool
}

func newClient(c *config, sec secrets, retryWait time.Duration) *client {
	return &client{cfg: c, sec: sec, retryWait: retryWait, http: &http.Client{
		// No proxy: with one, the environment and not the credential's list
		// would say where the login goes.
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: c.connectTimeout(), KeepAlive: 30 * time.Second}).DialContext,
			TLSClientConfig:     c.tlsConfig(sec),
			TLSHandshakeTimeout: c.connectTimeout(),
			DisableCompression:  true,
			// Below the server's own keep_alive_timeout, 3 s in old versions:
			// a batch sent as the server closes the connection is one that
			// was perhaps written.
			IdleConnTimeout: 2 * time.Second,
		},
		// A redirect is not followed: it could take the login, or the rows,
		// to another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// notRun marks an error of a statement that the server did not begin.
type notRun struct {
	error
	again bool // it is worth another try
}

func (n notRun) Unwrap() error { return n.error }

// readError marks an error of reading the answer.
type readError struct{ error }

func (r readError) Unwrap() error { return r.error }

// answer is the body of an answer, whose errors are readErrors.
type answer struct{ r io.Reader }

func (a answer) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	if err != nil && err != io.EOF {
		err = readError{err}
	}
	return n, err
}

// send sends a statement and gives the answer to read. It tries again only
// when the server did not begin with it.
func (c *client) send(ctx context.Context, query url.Values, body []byte, read func(io.Reader) error) error {
	wait := c.retryWait
	for attempt := 0; ; attempt++ {
		err := c.once(ctx, query, body, read)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var nr notRun
		if !errors.As(err, &nr) || !nr.again {
			return err
		}
		if attempt == retries {
			return notRun{error: fmt.Errorf("%w (tried %d times)", nr.error, attempt+1)}
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		wait *= 2
	}
}

func (c *client) once(ctx context.Context, query url.Values, body []byte, read func(io.Reader) error) error {
	// Checked at the start too; the login leaves the program here only.
	if err := c.cfg.checkHosts(c.sec.hosts); err != nil {
		return notRun{error: err}
	}
	if ms := c.cfg.StatementTimeoutMs; ms > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
		defer cancel()
	}
	// The HTTP client itself takes a new connection only when it has written
	// nothing to an old one, so GetConn means that nothing was sent yet.
	connected := false
	tctx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) { connected = false },
		GotConn: func(httptrace.GotConnInfo) { connected = true },
	})
	failed := func(err error) error {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = fmt.Errorf("the statement took more than %d ms (statementTimeoutMs)", c.cfg.StatementTimeoutMs)
			if !connected {
				return notRun{error: err}
			}
			return err
		}
		if !connected {
			return notRun{error: c.cfg.connectError(err), again: c.answered}
		}
		if err = urlless(err); errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return errors.New("the server closed the connection before the end of its answer")
		}
		if strings.Contains(err.Error(), "malformed") { // it quotes what came
			return fmt.Errorf("the answer is not HTTP: is %s the HTTP port of a ClickHouse server, and does tls fit it?", c.cfg.addr())
		}
		return fmt.Errorf("the connection to %s failed: %w", c.cfg.addr(), err)
	}
	req, err := http.NewRequestWithContext(tctx, http.MethodPost, c.cfg.base()+"?"+query.Encode(), bytes.NewReader(body))
	if err != nil {
		return notRun{error: urlless(err)}
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("User-Agent", "runnel-clickhouse")
	if c.sec.user != "" {
		req.Header.Set("X-ClickHouse-User", c.sec.user)
	}
	if c.sec.password != "" {
		req.Header.Set("X-ClickHouse-Key", c.sec.password)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return failed(err)
	}
	defer resp.Body.Close()
	c.answered = true
	// The code can come with status 200 too, when the server began its answer
	// before it had a result.
	code := resp.Header.Get("X-ClickHouse-Exception-Code")
	if resp.StatusCode != http.StatusOK || code != "" {
		text, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		return c.refusal(resp, code, string(text))
	}
	err = read(answer{resp.Body})
	var re readError
	if errors.As(err, &re) {
		return failed(re.error)
	}
	var se *streamError
	if errors.As(err, &se) {
		se.id = queryID(resp)
	}
	return err
}

// refusal is the error for an answer that is one.
func (c *client) refusal(resp *http.Response, code, text string) error {
	if s := resp.StatusCode; s >= 300 && s <= 399 {
		return notRun{error: fmt.Errorf("HTTP %d: a redirect, which is not followed: give the server's own address in host and port", s)}
	}
	e := parseError(code, text)
	if e.code == 0 {
		return fmt.Errorf("HTTP %d %s, and no ClickHouse error: is %s the HTTP port of a ClickHouse server?", resp.StatusCode, http.StatusText(resp.StatusCode), c.cfg.addr())
	}
	err := error(&refused{e, c.cfg.describe(e, queryID(resp))})
	if e.code == codeTooManyQueries {
		return notRun{error: err, again: true}
	}
	return err
}

// refused is an answer that is an error of the server.
type refused struct {
	*serverError
	text string
}

func (r *refused) Error() string { return r.text }

// queryID is where to find the whole message on the server; "" without one.
func queryID(resp *http.Response) string {
	if id := resp.Header.Get("X-ClickHouse-Query-Id"); queryIDRE.MatchString(id) {
		return id
	}
	return ""
}

// describe is e as it is logged.
func (c *config) describe(e *serverError, id string) string {
	s := e.about()
	if d := e.detail(c); d != "" {
		s += ": " + d
	}
	var more []string
	if h := hints[e.code]; h != "" {
		more = append(more, h)
	}
	if id != "" {
		more = append(more, "the server's system.query_log has the whole message under query_id "+id)
	}
	if len(more) > 0 {
		s += " (" + strings.Join(more, "; ") + ")"
	}
	return s
}
