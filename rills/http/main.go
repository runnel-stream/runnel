// Command http is the http rill: an HTTP client. As a transform it sends
// one request per input row (fields of the row may fill the URL, query,
// headers and body) and writes each response; in source mode it sends one
// request and writes its response.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rowtemplate"
)

// CredentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const CredentialsDir = "/runnel/credentials"

// Defaults and bounds of the config.
const (
	defaultTimeout = 30 * time.Second
	maxTimeoutMs   = 600_000
	defaultMaxBody = 32 << 20
	maxMaxBody     = 1 << 30
	defaultRetries = 2
	maxRetries     = 10
	maxRetryWait   = 30 * time.Second
	maxRetryAfter  = 60 * time.Second
	maxRedirects   = 10
	errorSnippet   = 200 // bytes of an error response shown
)

type authConfig struct {
	Credential string `json:"credential"`
	Type       string `json:"type"`   // bearer|basic|header
	Key        string `json:"key"`    // bearer, header: the file; default token
	Header     string `json:"header"` // header: the header's name
}

type config struct {
	Mode         string            `json:"mode"` // transform (default) or source
	Method       string            `json:"method"`
	URL          string            `json:"url"`
	Params       map[string]string `json:"params"`
	Headers      map[string]string `json:"headers"`
	Body         json.RawMessage   `json:"body"`
	Auth         *authConfig       `json:"auth"`
	Output       string            `json:"output"` // body (default) or response
	TimeoutMs    int               `json:"timeoutMs"`
	MaxBodyBytes *int64            `json:"maxBodyBytes"`
	Retries      *int              `json:"retries"`
}

// options are what main fixes and tests change.
type options struct {
	configPath     string
	credentialsDir string
	retryWait      time.Duration     // the first wait before a retry; doubles
	transport      http.RoundTripper // nil: http.DefaultTransport
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, options{configPath: rill.ConfigPath, credentialsDir: CredentialsDir, retryWait: time.Second},
		os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := fetch(ctx, o, stdin, stdout); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "http: %v\n", err)
		return 1
	}
	return 0
}

var (
	methodRE = regexp.MustCompile(`^[A-Z]+$`)
	headerRE = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$")
	// A credential's name and key are one path step each.
	credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
)

// client is a checked config, ready to send requests.
type client struct {
	o       options
	cfg     config
	method  string
	url     *rowtemplate.URL
	params  map[string]*rowtemplate.Template
	headers map[string]*rowtemplate.Template
	body    *rowtemplate.JSON     // a JSON body other than a string
	text    *rowtemplate.Template // a string body
	maxBody int64
	retries int
	http    *http.Client
	usesRow bool // templates read fields of the row
}

func newClient(o options, cfg config) (*client, error) {
	c := &client{o: o, cfg: cfg, method: http.MethodGet, maxBody: defaultMaxBody, retries: defaultRetries,
		params: map[string]*rowtemplate.Template{}, headers: map[string]*rowtemplate.Template{}}
	switch cfg.Mode {
	case "", "transform", "source":
	default:
		return nil, fmt.Errorf("config: mode %q is not transform or source", cfg.Mode)
	}
	if cfg.Method != "" {
		if !methodRE.MatchString(cfg.Method) {
			return nil, fmt.Errorf("config: method %q is not an HTTP method (upper-case letters)", cfg.Method)
		}
		c.method = cfg.Method
	}
	if cfg.URL == "" {
		return nil, errors.New("config: url is required")
	}
	var err error
	if c.url, err = rowtemplate.ParseURL(cfg.URL); err != nil {
		return nil, fmt.Errorf("config: url: %v", err)
	}
	if u, err := url.Parse(cfg.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("config: url must be an http or https URL with a host")
	}
	if dotSegment(templatePath(cfg.URL)) {
		return nil, errors.New("config: url: a path segment . or .. would move up the path")
	}
	c.usesRow = !c.url.Fixed()
	for k, v := range cfg.Params {
		t, err := rowtemplate.Parse(v)
		if err != nil {
			return nil, fmt.Errorf("config: params.%s: %v", k, err)
		}
		c.params[k] = t
		c.usesRow = c.usesRow || !t.Fixed()
	}
	for k, v := range cfg.Headers {
		if !headerRE.MatchString(k) {
			return nil, fmt.Errorf("config: headers: %q is not a header name", k)
		}
		t, err := rowtemplate.Parse(v)
		if err != nil {
			// The value is not shown: it may be a secret.
			return nil, fmt.Errorf("config: headers.%s: {{ without }}", k)
		}
		c.headers[k] = t
		c.usesRow = c.usesRow || !t.Fixed()
	}
	if len(cfg.Body) > 0 && string(cfg.Body) != "null" {
		var s string
		if json.Unmarshal(cfg.Body, &s) == nil {
			if c.text, err = rowtemplate.Parse(s); err != nil {
				return nil, fmt.Errorf("config: body: %v", err)
			}
			c.usesRow = c.usesRow || !c.text.Fixed()
		} else {
			if c.body, err = rowtemplate.ParseJSON(cfg.Body, nil); err != nil {
				return nil, fmt.Errorf("config: body: %v", err)
			}
			c.usesRow = c.usesRow || !c.body.Fixed()
		}
	}
	if cfg.Mode == "source" && c.usesRow {
		return nil, errors.New("config: mode source has no rows: {{…}} placeholders are for mode transform")
	}
	if a := cfg.Auth; a != nil {
		if !credRE.MatchString(a.Credential) {
			return nil, fmt.Errorf("config: auth.credential %q is not a credential name", a.Credential)
		}
		if a.Key != "" && !credRE.MatchString(a.Key) {
			return nil, fmt.Errorf("config: auth.key %q is not a key name", a.Key)
		}
		switch a.Type {
		case "bearer", "basic":
		case "header":
			if !headerRE.MatchString(a.Header) {
				return nil, fmt.Errorf("config: auth.header %q is not a header name", a.Header)
			}
		default:
			return nil, fmt.Errorf("config: auth.type %q is not bearer, basic or header", a.Type)
		}
		if a.Type == "basic" && a.Key != "" {
			return nil, errors.New("config: auth.key is not for type basic, which reads the keys username and password")
		}
	}
	switch cfg.Output {
	case "", "body", "response":
	default:
		return nil, fmt.Errorf("config: output %q is not body or response", cfg.Output)
	}
	timeout := defaultTimeout
	if cfg.TimeoutMs != 0 {
		if cfg.TimeoutMs < 0 || cfg.TimeoutMs > maxTimeoutMs {
			return nil, fmt.Errorf("config: timeoutMs is %d, want 0 to %d", cfg.TimeoutMs, maxTimeoutMs)
		}
		timeout = time.Duration(cfg.TimeoutMs) * time.Millisecond
	}
	if m := cfg.MaxBodyBytes; m != nil {
		if *m <= 0 || *m > maxMaxBody {
			return nil, fmt.Errorf("config: maxBodyBytes is %d, want 1 to %d", *m, maxMaxBody)
		}
		c.maxBody = *m
	}
	if r := cfg.Retries; r != nil {
		if *r < 0 || *r > maxRetries {
			return nil, fmt.Errorf("config: retries is %d, want 0 to %d", *r, maxRetries)
		}
		c.retries = *r
	}
	c.http = &http.Client{Timeout: timeout, CheckRedirect: sameHostRedirect, Transport: o.transport}
	return c, nil
}

// sameHostRedirect follows redirects on the first request's host only:
// headers set by the config (auth among them) must not reach another host.
func sameHostRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("stopped after %d redirects", maxRedirects)
	}
	if req.URL.Host != via[0].URL.Host || req.URL.Scheme != via[0].URL.Scheme {
		return fmt.Errorf("refused a redirect from %s to another host, %s", via[0].URL.Host, req.URL.Host)
	}
	return nil
}

func fetch(ctx context.Context, o options, stdin io.Reader, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	c, err := newClient(o, cfg)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	if cfg.Mode == "source" {
		if err := c.do(ctx, w, nil, nil); err != nil {
			_ = w.Flush()
			return err
		}
		return w.Flush()
	}
	n := 0
	err = rill.Lines(ctx, stdin, w.Flush, func(line []byte) error {
		n++
		var row any
		if c.usesRow {
			var err error
			if row, err = rowtemplate.ParseRow(line); err != nil {
				return fmt.Errorf("line %d: %v", n, err)
			}
		}
		if err := c.do(ctx, w, row, line[:len(line)-1]); err != nil {
			return fmt.Errorf("line %d: %v", n, err)
		}
		return nil
	})
	if err != nil {
		_ = w.Flush()
		return err
	}
	return w.Flush()
}

// request is one request's parts, filled from a row.
type request struct {
	url         string
	headers     map[string]string
	body        []byte
	contentType string
}

func (c *client) build(row any, line []byte) (*request, error) {
	r := &request{headers: map[string]string{}}
	u, err := c.url.Render(row)
	if err != nil {
		return nil, fmt.Errorf("url: %v", err)
	}
	pu, err := url.Parse(u)
	if err != nil || (pu.Scheme != "http" && pu.Scheme != "https") || pu.Host == "" {
		return nil, errors.New("url: the filled-in URL is not an http or https URL with a host")
	}
	if dotSegment(pu.EscapedPath()) {
		// A row value made a segment . or .. that would move up the path.
		return nil, errors.New("url: the filled-in URL's path has a segment . or .. (from the row's values)")
	}
	if len(c.params) > 0 {
		q := pu.Query()
		for k, t := range c.params {
			v, err := t.Render(row, nil)
			if err != nil {
				return nil, fmt.Errorf("params.%s: %v", k, err)
			}
			q.Set(k, v)
		}
		pu.RawQuery = q.Encode()
	}
	r.url = pu.String()
	for k, t := range c.headers {
		v, err := t.Render(row, nil)
		if err != nil {
			return nil, fmt.Errorf("headers.%s: %v", k, err)
		}
		r.headers[k] = v
	}
	switch {
	case c.text != nil:
		s, err := c.text.Render(row, nil)
		if err != nil {
			return nil, fmt.Errorf("body: %v", err)
		}
		r.body, r.contentType = []byte(s), "text/plain; charset=utf-8"
	case c.body != nil:
		if r.body, err = c.body.Render(row); err != nil {
			return nil, fmt.Errorf("body: %v", err)
		}
		r.contentType = "application/json"
	case line != nil && (c.method == http.MethodPost || c.method == http.MethodPut || c.method == http.MethodPatch):
		r.body, r.contentType = line, "text/plain; charset=utf-8"
		if json.Valid(line) {
			r.contentType = "application/json"
		}
	}
	return r, nil
}

// do sends the request of row (nil in source mode) and writes its
// response, retrying what may pass on a second try.
func (c *client) do(ctx context.Context, w *bufio.Writer, row any, line []byte) error {
	r, err := c.build(row, line)
	if err != nil {
		return err
	}
	wait := c.o.retryWait
	for attempt := 0; ; attempt++ {
		status, header, body, err := c.send(ctx, r)
		retry := c.retryable(status, err)
		if err == nil && (!retry || attempt == c.retries) {
			return c.write(w, r, status, header, body)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !retry || attempt == c.retries {
			return err
		}
		d := wait
		if ra, e := strconv.Atoi(header.Get("Retry-After")); e == nil && ra >= 0 {
			d = min(time.Duration(ra)*time.Second, maxRetryAfter)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
		}
		wait = min(wait*2, maxRetryWait)
	}
}

// permanent marks an error a second try cannot help: a credential file
// that is missing, a response body over the limit.
type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// retryable reports whether a try that ended with status or err may be
// tried again. GET and the other methods are retried after any error but a
// permanent one, and on 429, 502, 503 and 504. POST, PUT and PATCH, which
// may have taken effect, are retried only when the request cannot have
// reached the server: on 429 and 503, and after errors before a
// connection was made (name lookup, dial).
func (c *client) retryable(status int, err error) bool {
	once := c.method == http.MethodPost || c.method == http.MethodPut || c.method == http.MethodPatch
	if err != nil {
		var p permanent
		if errors.As(err, &p) {
			return false
		}
		return !once || beforeConnection(err)
	}
	switch status {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return true
	case http.StatusBadGateway, http.StatusGatewayTimeout:
		return !once
	}
	return false
}

// beforeConnection reports whether err happened before a connection to
// the server was made.
func beforeConnection(err error) bool {
	var dns *net.DNSError
	var op *net.OpError
	return errors.As(err, &dns) || errors.As(err, &op) && op.Op == "dial"
}

// send sends r once and reads the response, at most maxBody bytes of it.
func (c *client) send(ctx context.Context, r *request) (int, http.Header, []byte, error) {
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	req, err := http.NewRequestWithContext(ctx, c.method, r.url, body)
	if err != nil {
		return 0, nil, nil, permanent{fmt.Errorf("%s %s: %w", c.method, shown(r.url), plain(err))}
	}
	if r.contentType != "" {
		req.Header.Set("Content-Type", r.contentType)
	}
	for k, v := range r.headers {
		req.Header.Set(k, v)
	}
	if err := c.authorize(req); err != nil {
		return 0, nil, nil, permanent{err}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("%s %s: %w", c.method, shown(r.url), plain(err))
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		return 0, resp.Header, nil, fmt.Errorf("%s %s: reading the response: %w", c.method, shown(r.url), plain(err))
	}
	if int64(len(b)) > c.maxBody {
		return 0, resp.Header, nil, permanent{fmt.Errorf("%s %s: the response body is more than %d bytes (maxBodyBytes)", c.method, shown(r.url), c.maxBody)}
	}
	return resp.StatusCode, resp.Header, b, nil
}

// write writes a response: its body, or in output response an object with
// status, headers and body. In output body a status other than 2xx fails.
func (c *client) write(w *bufio.Writer, r *request, status int, header http.Header, body []byte) error {
	if c.cfg.Output == "response" {
		h := make(map[string]string, len(header))
		for k, v := range header {
			h[k] = strings.Join(v, ", ")
		}
		env := struct {
			Status  int               `json:"status"`
			Headers map[string]string `json:"headers"`
			Body    any               `json:"body"`
		}{status, h, string(body)}
		if len(body) > 0 && json.Valid(body) {
			env.Body = json.RawMessage(body)
		}
		b, err := rill.Marshal(env)
		if err != nil {
			return err
		}
		w.Write(b)
		return w.WriteByte('\n')
	}
	if status < 200 || status > 299 {
		snip := body
		if len(snip) > errorSnippet {
			snip = snip[:errorSnippet]
		}
		return fmt.Errorf("%s %s: HTTP %d %s: %q", c.method, shown(r.url), status, http.StatusText(status), snip)
	}
	if len(body) == 0 {
		return nil
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	if body[len(body)-1] != '\n' {
		return w.WriteByte('\n')
	}
	return nil
}

// authorize sets the request's auth from the credential files, read for
// every request since the shim may rewrite them.
func (c *client) authorize(req *http.Request) error {
	a := c.cfg.Auth
	if a == nil {
		return nil
	}
	key := a.Key
	if key == "" {
		key = "token"
	}
	switch a.Type {
	case "bearer":
		tok, err := c.secret(a.Credential, key)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	case "header":
		tok, err := c.secret(a.Credential, key)
		if err != nil {
			return err
		}
		req.Header.Set(a.Header, tok)
	case "basic":
		user, err := c.secret(a.Credential, "username")
		if err != nil {
			return err
		}
		pass, err := c.secret(a.Credential, "password")
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(user+":"+pass)))
	}
	return nil
}

// secret reads the credential file name/key, without its last line end.
// Errors name the file, never its content.
func (c *client) secret(name, key string) (string, error) {
	p := filepath.Join(c.o.credentialsDir, name, key)
	b, err := os.ReadFile(p)
	if err != nil {
		var pe *os.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return "", fmt.Errorf("auth: credential file %s/%s: %v (does the node have the static credential %q?)", name, key, err, name)
	}
	s := strings.TrimRight(string(b), "\r\n")
	if s == "" || strings.ContainsAny(s, "\r\n") {
		return "", fmt.Errorf("auth: credential file %s/%s is empty or holds more than one line", name, key)
	}
	return s, nil
}

// shown is a URL for messages: scheme, host and path, without the query
// and user info, which may hold secrets.
func shown(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "(the URL)"
	}
	return u.Scheme + "://" + u.Host + u.EscapedPath()
}

// plain is err without the URL net/http puts in it.
func plain(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}
