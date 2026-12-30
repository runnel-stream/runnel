// Command http is the http rill: an HTTP client. As a transform it sends
// one request per input row (fields of the row may fill the URL, query,
// headers and body) and writes each response; in source mode it sends one
// request and writes its response. With paging a request is followed by those
// for the list's other pages.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
	// AllowPlaintext is the author's yes to a login over http://; the
	// credential's key allowPlaintext is the operator's.
	AllowPlaintext bool `json:"allowPlaintext"`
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
	Paging       *pagingConfig     `json:"paging"`
}

// options are what main fixes and tests change.
type options struct {
	configPath     string
	credentialsDir string
	retryWait      time.Duration                    // the first wait before a retry; doubles
	transport      http.RoundTripper                // nil: http.DefaultTransport; with auth, as newClient changes it
	scrub          *scrubber                        // set by run
	log            func(format string, args ...any) // set by run; takes the secrets out
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, options{configPath: rill.ConfigPath, credentialsDir: CredentialsDir, retryWait: time.Second},
		os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	o.scrub = &scrubber{}
	o.log = func(format string, args ...any) {
		fmt.Fprintf(stderr, "http: %s\n", o.scrub.scrub(fmt.Sprintf(format, args...)))
	}
	if err := fetch(ctx, o, stdin, stdout); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		o.log("%v", err)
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
	usesRow bool     // templates read fields of the row
	warned  bool     // the warning about * in hosts was logged
	short   bool     // the warning about a short secret was logged
	server  *url.URL // the config's url, its placeholders not filled in
	paging  *paging  // nil: one request
	fetched int      // pages, with paging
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
	// A placeholder in the scheme, host or port does not parse, and the values
	// after them are escaped: every request goes to the server named here.
	server, err := url.Parse(cfg.URL)
	if err != nil || (server.Scheme != "http" && server.Scheme != "https") || server.Host == "" {
		return nil, errors.New("config: url must be an http or https URL with a host")
	}
	if dotSegment(templatePath(cfg.URL)) {
		return nil, errors.New("config: url: a path segment . or .. would move up the path")
	}
	c.server = server
	if cfg.Paging != nil {
		if c.method != http.MethodGet {
			return nil, fmt.Errorf("config: paging is for method GET, not %s", c.method)
		}
		if c.paging, err = newPaging(*cfg.Paging, server, cfg.Params); err != nil {
			return nil, err
		}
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
	transport := o.transport
	if a := cfg.Auth; a != nil {
		pool, err := readCA(o.credentialsDir, a.Credential)
		if err != nil {
			return nil, err
		}
		if pool != nil {
			if server.Scheme != "https" {
				return nil, fmt.Errorf("config: url is http://, and the credential %s has the key ca, which is for https://", a.Credential)
			}
		}
		// Also before each request, see authorize; here so that the node
		// fails before it reads its input.
		if _, _, err := c.login(); err != nil {
			return nil, err
		}
		if err := c.checkServer(server); err != nil {
			return nil, err
		}
		if transport == nil {
			t := http.DefaultTransport.(*http.Transport).Clone()
			if pool != nil {
				t.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
			}
			if server.Scheme == "http" {
				// The node's env, which the Pipeline's author writes, would
				// name a proxy that reads the login. Through one for
				// https:// goes only TLS with the server itself.
				t.Proxy = nil
			}
			transport = t
		}
	}
	c.http = &http.Client{Timeout: timeout, CheckRedirect: sameHostRedirect, Transport: transport}
	return c, nil
}

// readCA reads the credential's key ca: the authorities the server's
// certificate is checked against, in place of those of the image. It
// returns nil when the credential has no such key, or is not there at all
// (the request then fails on the key it does need).
func readCA(dir, name string) (*x509.CertPool, error) {
	b, err := os.ReadFile(filepath.Join(dir, name, "ca"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		var pe *fs.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return nil, fmt.Errorf("auth: credential file %s/ca: %v", name, err)
	}
	pool, ok := parseCA(b)
	if !ok {
		return nil, fmt.Errorf("auth: credential file %s/ca is not one or more certificates in PEM form", name)
	}
	return pool, nil
}

// parseCA is stricter than AppendCertsFromPEM, which skips what it cannot
// read: a CA left out would show up only as a server that is not trusted.
func parseCA(b []byte) (*x509.CertPool, bool) {
	pool := x509.NewCertPool()
	n, begins := 0, strings.Count(string(b), "-----BEGIN")
	for {
		block, rest := pem.Decode(b)
		if block == nil {
			break
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if block.Type != "CERTIFICATE" || err != nil {
			return nil, false
		}
		pool.AddCert(cert)
		n++
		b = rest
	}
	return pool, n > 0 && n == begins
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
	// Before any connection: the node's environment must not choose the
	// authorities a login is sent under.
	if err := rill.DropAuthorityEnv(); err != nil {
		return err
	}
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
		if c.paging != nil {
			o.log("pages fetched from %s: %d", shown(cfg.URL), c.fetched)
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
	if c.paging != nil {
		o.log("pages fetched: %d, for %d input rows", c.fetched, n)
	}
	return w.Flush()
}

// request is one request's parts, filled from a row.
type request struct {
	url         string
	headers     map[string]string
	body        []byte
	contentType string
	later       bool // a page whose URL holds what the server chose
}

// response is a response read whole.
type response struct {
	status int
	header http.Header
	body   []byte
	url    *url.URL // where it came from, after redirects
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
// response, or its pages.
func (c *client) do(ctx context.Context, w *bufio.Writer, row any, line []byte) error {
	r, err := c.build(row, line)
	if err != nil {
		return err
	}
	if c.paging != nil {
		return c.pages(ctx, w, r)
	}
	resp, err := c.try(ctx, r)
	if err != nil {
		return err
	}
	return c.write(w, r, resp)
}

// try sends r, retrying what may pass on a second try.
func (c *client) try(ctx context.Context, r *request) (*response, error) {
	wait := c.o.retryWait
	for attempt := 0; ; attempt++ {
		resp, err := c.send(ctx, r)
		retry := c.retryable(resp.status, err)
		if err == nil && (!retry || attempt == c.retries) {
			return resp, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !retry || attempt == c.retries {
			return nil, err
		}
		d := wait
		if ra, e := strconv.Atoi(resp.header.Get("Retry-After")); e == nil && ra >= 0 {
			d = min(time.Duration(ra)*time.Second, maxRetryAfter)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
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
// With an error the response, never nil, has only the header, if any.
func (c *client) send(ctx context.Context, r *request) (*response, error) {
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	req, err := http.NewRequestWithContext(ctx, c.method, r.url, body)
	if err != nil {
		return &response{}, permanent{fmt.Errorf("%s %s: %w", c.method, shown(r.url), plain(err))}
	}
	if r.contentType != "" {
		req.Header.Set("Content-Type", r.contentType)
	}
	for k, v := range r.headers {
		req.Header.Set(k, v)
	}
	if err := c.authorize(req); err != nil {
		return &response{}, permanent{err}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return &response{}, fmt.Errorf("%s %s: %w", c.method, shown(r.url), plain(err))
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		return &response{header: resp.Header}, fmt.Errorf("%s %s: reading the response: %w", c.method, shown(r.url), plain(err))
	}
	if int64(len(b)) > c.maxBody {
		return &response{header: resp.Header}, permanent{fmt.Errorf("%s %s: the response body is more than %d bytes (maxBodyBytes)", c.method, shown(r.url), c.maxBody)}
	}
	return &response{status: resp.StatusCode, header: resp.Header, body: b, url: resp.Request.URL}, nil
}

// write writes a response: its body, or in output response an object with
// status, headers and body. In output body a status other than 2xx fails.
func (c *client) write(w *bufio.Writer, r *request, resp *response) error {
	status, header, body := resp.status, resp.header, resp.body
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
		return c.statusError(r, resp)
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

// statusError is the error for a status other than 2xx.
func (c *client) statusError(r *request, resp *response) error {
	if r.later {
		return fmt.Errorf("%s %s: HTTP %d %s (the answer's text is not shown: it may repeat the page's cursor or URL)", c.method, shown(r.url), resp.status, http.StatusText(resp.status))
	}
	// A server may repeat the login. It is taken out before the cut, so
	// that the cut leaves no part of it.
	snip := c.o.scrub.scrub(string(resp.body))
	if len(snip) > errorSnippet {
		snip = snip[:errorSnippet]
	}
	return fmt.Errorf("%s %s: HTTP %d %s: %q", c.method, shown(r.url), resp.status, http.StatusText(resp.status), snip)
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
		// Two errors of net/http show a header the server sent, which may be
		// the URL of a next page or of a redirect, query and all.
		switch text := ue.Err.Error(); {
		case strings.HasPrefix(text, "failed to parse Location header"):
			return errors.New("the redirect's Location header does not parse")
		case strings.Contains(text, "malformed HTTP") || strings.Contains(text, "malformed MIME"):
			return errors.New("the server's answer is not valid HTTP")
		}
		return ue.Err
	}
	return err
}
