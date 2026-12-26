package queueapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

// maxAnswerBytes bounds the body of an answer the client reads: a listing
// of 1000 items of 64 KiB params each, with room to spare.
const maxAnswerBytes = 128 << 20

// BusyError is the answer 503: the server, its authorization or its store
// had no room for the request now; it may be sent again after RetryAfter.
// errors.Is(err, ErrBusy) holds for it.
type BusyError struct {
	RetryAfter time.Duration
}

func (e *BusyError) Error() string {
	return fmt.Sprintf("queueapi: busy, retry after %v", e.RetryAfter)
}

// Is makes a BusyError match ErrBusy.
func (e *BusyError) Is(target error) bool { return target == ErrBusy }

// Client calls the queue API of one Queue.
type Client struct {
	base  string // the queue's URL, without a trailing slash
	token func() (string, error)
	http  *http.Client
}

// NewClient returns a Client of the Queue named queue in namespace, at the
// coordinator at baseURL. token is called for every request, so a rotated
// token is picked up; a nil token, or one that returns "", sends no
// Authorization header. tlsConfig is called for every new connection to an
// https baseURL, so a renewed CA bundle is picked up; its error fails the
// request; a nil tlsConfig, or one that returns a nil config, means the
// system's defaults. No redirect is followed. Requests are bounded only by
// the caller's context.
func NewClient(baseURL, namespace, queue string, token func() (string, error), tlsConfig func() (*tls.Config, error)) *Client {
	return NewClientWith(HTTPClient(tlsConfig), baseURL, namespace, queue, token)
}

// NewClientWith is NewClient over hc, which a caller shares between the
// Clients of many Queues (and its own requests to the coordinator), so
// that they reuse connections; HTTPClient makes one.
func NewClientWith(hc *http.Client, baseURL, namespace, queue string, token func() (string, error)) *Client {
	base := strings.TrimSuffix(baseURL, "/") + names.QueueAPIPrefix +
		"/namespaces/" + url.PathEscape(namespace) + "/queues/" + url.PathEscape(queue)
	return &Client{base: base, token: token, http: hc}
}

// HTTPClient is the HTTP client of NewClient: tlsConfig is called for every
// new connection to an https URL, so a renewed CA bundle is picked up; its
// error fails the request; a nil tlsConfig, or one that returns a nil
// config, means the system's defaults. No proxy is used and no redirect is
// followed.
func HTTPClient(tlsConfig func() (*tls.Config, error)) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	// The connection is made by DialTLSContext, which a proxy would
	// bypass: there is none.
	tr.Proxy = nil
	if tlsConfig != nil {
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			cfg, err := tlsConfig()
			if err != nil {
				return nil, err
			}
			if cfg == nil {
				cfg = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			d := &tls.Dialer{Config: cfg}
			return d.DialContext(ctx, network, addr)
		}
	}
	return &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// Push pushes items in one request and returns one result per item, in
// order. At most queue.MaxPushItems items; Params empty means {}.
func (c *Client) Push(ctx context.Context, items []queue.PushItem) ([]queue.PushResult, error) {
	if len(items) > queue.MaxPushItems {
		return nil, fmt.Errorf("queueapi: a push of %d items, at most %d", len(items), queue.MaxPushItems)
	}
	var body bytes.Buffer
	for _, it := range items {
		b, err := json.Marshal(pushWire{Key: it.Key, Params: it.Params})
		if err != nil {
			return nil, fmt.Errorf("queueapi: encoding an item: %w", err)
		}
		body.Write(b)
		body.WriteByte('\n')
	}
	ans, err := c.do(ctx, http.MethodPost, "/items", body.Bytes(), false)
	if err != nil {
		return nil, err
	}
	results := make([]queue.PushResult, 0, len(items))
	dec := json.NewDecoder(bytes.NewReader(ans))
	for dec.More() {
		var r queue.PushResult
		if err := dec.Decode(&r); err != nil {
			return nil, fmt.Errorf("queueapi: decoding the push answer: %w", err)
		}
		results = append(results, r)
	}
	if len(results) != len(items) {
		return nil, fmt.Errorf("queueapi: %d answers for %d items", len(results), len(items))
	}
	return results, nil
}

// List returns a page of up to limit items in state st after the token
// after, and the token of the next page ("" at the end). limit 0 means the
// server's default.
func (c *Client) List(ctx context.Context, st queue.State, after string, limit int) ([]ItemView, string, error) {
	q := url.Values{"state": {string(st)}}
	if after != "" {
		q.Set("after", after)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	ans, err := c.do(ctx, http.MethodGet, "/items?"+q.Encode(), nil, false)
	if err != nil {
		return nil, "", err
	}
	var page listAnswer
	if err := json.Unmarshal(ans, &page); err != nil {
		return nil, "", fmt.Errorf("queueapi: decoding the listing: %w", err)
	}
	return page.Items, page.Next, nil
}

// Get returns item id with its history; queue.ErrNoItem when there is none.
func (c *Client) Get(ctx context.Context, id string) (ItemView, error) {
	var v ItemView
	ans, err := c.do(ctx, http.MethodGet, "/items/"+url.PathEscape(id), nil, true)
	if err != nil {
		return v, err
	}
	if err := json.Unmarshal(ans, &v); err != nil {
		return v, fmt.Errorf("queueapi: decoding the item: %w", err)
	}
	return v, nil
}

// Stats returns the queue's counts.
func (c *Client) Stats(ctx context.Context) (queue.Stats, error) {
	var s queue.Stats
	ans, err := c.do(ctx, http.MethodGet, "/stats", nil, false)
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(ans, &s); err != nil {
		return s, fmt.Errorf("queueapi: decoding the stats: %w", err)
	}
	return s, nil
}

// Requeue queues a failed or dropped item again: queue.ErrNoItem,
// queue.ErrWrongState, queue.ErrConflict (the caller may repeat).
func (c *Client) Requeue(ctx context.Context, id string) error {
	_, err := c.do(ctx, http.MethodPost, "/items/"+url.PathEscape(id)+"/requeue", nil, true)
	return err
}

// Drop removes an item that is not running: queue.ErrNoItem,
// queue.ErrWrongState (running), queue.ErrConflict (the caller may repeat).
func (c *Client) Drop(ctx context.Context, id string) error {
	_, err := c.do(ctx, http.MethodDelete, "/items/"+url.PathEscape(id), nil, true)
	return err
}

// do sends one request to the queue's path with body (nil: none) and
// returns the body of a 2xx answer; item tells whether the route
// addresses an item, for the meaning of a 404.
func (c *Client) do(ctx context.Context, method, path string, body []byte, item bool) ([]byte, error) {
	var tok string
	if c.token != nil {
		t, err := c.token()
		if err != nil {
			return nil, fmt.Errorf("queueapi: reading the token: %w", err)
		}
		tok = t
	}
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return nil, fmt.Errorf("queueapi: %w", err)
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/jsonl")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("queueapi: %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	ans, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes+1))
	if err != nil {
		return nil, fmt.Errorf("queueapi: %s %s: reading the answer: %w", method, path, err)
	}
	if len(ans) > maxAnswerBytes {
		return nil, fmt.Errorf("queueapi: %s %s: an answer over %d bytes", method, path, maxAnswerBytes)
	}
	if resp.StatusCode/100 == 2 {
		return ans, nil
	}
	return nil, answerError(method, path, resp, ans, item)
}

// answerError is the error of a non-2xx answer.
func answerError(method, path string, resp *http.Response, ans []byte, item bool) error {
	var eb errorBody
	if json.Unmarshal(ans, &eb) != nil || eb.Error == "" {
		eb.Error = strings.TrimSpace(string(ans))
		if len(eb.Error) > 512 {
			eb.Error = eb.Error[:512]
		}
	}
	code := resp.StatusCode
	var sentinel error
	switch {
	case code == http.StatusServiceUnavailable:
		return &BusyError{RetryAfter: retryAfter(resp.Header.Get("Retry-After"))}
	case code == http.StatusUnauthorized:
		sentinel = ErrUnauthenticated
	case code == http.StatusForbidden:
		sentinel = ErrForbidden
	case code == http.StatusNotFound && eb.Reason == reasonNoItem && item:
		sentinel = queue.ErrNoItem
	case code == http.StatusNotFound && eb.Reason == reasonNoQueue:
		sentinel = ErrNoQueue
	case code == http.StatusConflict && eb.Reason == reasonWrongState:
		sentinel = queue.ErrWrongState
	case code == http.StatusConflict && eb.Reason == reasonConflict:
		sentinel = queue.ErrConflict
	}
	if sentinel != nil {
		return fmt.Errorf("queueapi: %s %s: %s: %w", method, path, eb.Error, sentinel)
	}
	return fmt.Errorf("queueapi: %s %s: %s: %s", method, path, resp.Status, eb.Error)
}

// retryAfter reads a Retry-After of seconds; 1 s when absent or not that.
func retryAfter(h string) time.Duration {
	if n, err := strconv.Atoi(strings.TrimSpace(h)); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return time.Second
}
