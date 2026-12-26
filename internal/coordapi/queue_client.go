package coordapi

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// QueueClient speaks the dispatch routes of a coordinator (see
// NewDispatchHandler). Every call names the Queue by namespace, name and
// the UID the caller knows it by. Errors: ErrQueueChanged (the Queue under
// that name has another UID), queueapi.ErrNoQueue, an error wrapping
// coord.ErrUnavailable (503: retry later), one wrapping ErrRejected (any
// other 4xx: the request was refused; a 404 without a reason also wraps
// ErrNotServed: the coordinator does not serve the dispatch routes); Finish also queue.ErrConflict and
// queue.ErrNoItem.
type QueueClient interface {
	// Lease starts up to limit (1..100) due items, never more than
	// maxConcurrent (0..1000) in flight. It is bounded by 60 s, the other
	// calls by 10 s: the coordinator starts the items one at a time.
	Lease(ctx context.Context, namespace, name, uid string, maxConcurrent, limit int) (LeaseAnswer, error)
	// Finish records how an attempt ended; f.Life is required (the
	// attempt's queue.Attempt.Life), else the request is refused
	// (ErrRejected). A repeat answers nil.
	// queue.ErrConflict: the attempt is not the item's current one (or of
	// another life), there is nothing to report; queue.ErrNoItem: the item expired or never
	// existed. Any other error, a 500 included (the end may be recorded
	// and its index work not done), is repeated by the caller.
	Finish(ctx context.Context, namespace, name, uid string, f queue.Finish) error
	// Running returns the page of the attempts in flight after after ("":
	// the first), at most 100.
	Running(ctx context.Context, namespace, name, uid, after string) (RunningAnswer, error)
	// Stats counts the queue's items by state.
	Stats(ctx context.Context, namespace, name, uid string) (queue.Stats, error)
}

// ErrNotServed is wrapped, with ErrRejected, by the error of a dispatch
// call answered 404 without a reason: the coordinator does not serve the
// dispatch routes (one older than queues).
var ErrNotServed = errors.New("coordapi: the coordinator does not serve this route")

// NewQueueClient returns a QueueClient for the coordinator at baseURL; token
// and tlsConfig are used as by NewClient, and so are opts (WithObserver
// observes the calls CallQueueLease, CallQueueFinish, CallQueueRunning
// and CallQueueStats). Unlike NewClient, it follows no redirect: the
// dispatch routes are served by every replica, so a redirect is an error.
func NewQueueClient(baseURL string, token func() (string, error), tlsConfig func() (*tls.Config, error), opts ...Option) QueueClient {
	return &queueClient{c: newClient(baseURL, token, tlsConfig, opts)}
}

type queueClient struct {
	c *client
}

func (q *queueClient) url(namespace, name, rest string, query url.Values) string {
	u := q.c.base + queuePath(url.PathEscape(namespace), url.PathEscape(name)) + rest
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

// call sends one request, bounded by timeout, and decodes a 200 answer
// into out (nil: a 204 is wanted), observing it as name.
func (q *queueClient) call(ctx context.Context, timeout time.Duration, name, method, u string, in, out any) (err error) {
	var req []byte
	if in != nil {
		if req, err = json.Marshal(in); err != nil {
			return fmt.Errorf("coordapi: encoding %s: %w", name, err)
		}
	}
	start := time.Now()
	code, body, err := q.c.doWithin(ctx, timeout, method, u, req)
	defer func() { q.c.observed(name, start, code, err) }()
	want := http.StatusOK
	if out == nil {
		want = http.StatusNoContent
	}
	switch {
	case err != nil:
		return err
	case code != want:
		return queueStatusErr(method, code, body)
	case out == nil:
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("coordapi: decoding %s answer: %w", name, err)
	}
	return nil
}

func (q *queueClient) Lease(ctx context.Context, namespace, name, uid string, maxConcurrent, limit int) (LeaseAnswer, error) {
	var ans LeaseAnswer
	err := q.call(ctx, leaseTimeout, CallQueueLease, http.MethodPost, q.url(namespace, name, "/lease", nil),
		LeaseRequest{UID: uid, MaxConcurrent: maxConcurrent, Limit: limit}, &ans)
	return ans, err
}

func (q *queueClient) Finish(ctx context.Context, namespace, name, uid string, f queue.Finish) error {
	req := FinishRequest{UID: uid, ID: f.ID, Life: f.Life, Attempt: f.Attempt, Outcome: f.Outcome, Message: f.Message, Final: f.Final}
	if f.RetryAfter != 0 {
		req.RetryAfter = f.RetryAfter.String()
	}
	if f.Keep != 0 {
		req.Keep = f.Keep.String()
	}
	return q.call(ctx, requestTimeout, CallQueueFinish, http.MethodPost, q.url(namespace, name, "/finish", nil), req, nil)
}

func (q *queueClient) Running(ctx context.Context, namespace, name, uid, after string) (RunningAnswer, error) {
	query := url.Values{"uid": {uid}}
	if after != "" {
		query.Set("after", after)
	}
	var ans RunningAnswer
	err := q.call(ctx, requestTimeout, CallQueueRunning, http.MethodGet, q.url(namespace, name, "/running", query), nil, &ans)
	return ans, err
}

func (q *queueClient) Stats(ctx context.Context, namespace, name, uid string) (queue.Stats, error) {
	var s queue.Stats
	err := q.call(ctx, requestTimeout, CallQueueStats, http.MethodGet, q.url(namespace, name, "/stats", url.Values{"uid": {uid}}), nil, &s)
	return s, err
}

// queueStatusErr describes an unexpected answer of a dispatch route: 412
// wraps ErrQueueChanged, 409 queue.ErrConflict, a 404 with reason no_item
// queue.ErrNoItem, with reason no_queue queueapi.ErrNoQueue and without a
// reason ErrNotServed besides ErrRejected; any other is statusErr's (503:
// coord.ErrUnavailable, another 4xx: ErrRejected).
func queueStatusErr(method string, code int, body []byte) error {
	var eb errorBody
	_ = json.Unmarshal(body, &eb)
	msg := eb.Error
	if msg == "" {
		msg = strings.TrimSpace(string(body))
	}
	if len(msg) > 200 {
		msg = msg[:200]
	}
	var sentinel error
	switch {
	case code == http.StatusPreconditionFailed:
		sentinel = ErrQueueChanged
	case code == http.StatusConflict:
		sentinel = queue.ErrConflict
	case code == http.StatusNotFound && eb.Reason == reasonNoItem:
		sentinel = queue.ErrNoItem
	case code == http.StatusNotFound && eb.Reason == reasonNoQueue:
		sentinel = queueapi.ErrNoQueue
	case code == http.StatusNotFound && eb.Reason == "":
		return fmt.Errorf("%w: %w", statusErr(method, code, body), ErrNotServed)
	default:
		return statusErr(method, code, body)
	}
	return fmt.Errorf("coordapi: %s: %d %s: %s: %w", method, code, http.StatusText(code), msg, sentinel)
}
