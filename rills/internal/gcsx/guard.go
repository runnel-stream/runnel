package gcsx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"google.golang.org/api/googleapi"
)

// Limits bound the waiting of a client made by Open. None of them is a
// limit on a whole transfer.
type Limits struct {
	Token time.Duration // getting one token
	Stall time.Duration // a request that sends and gets no byte
	Retry time.Duration // a request that fails again and again
}

// DefaultLimits are those of the gcs rills.
var DefaultLimits = Limits{Token: 30 * time.Second, Stall: 2 * time.Minute, Retry: 2 * time.Minute}

// stalled is a request in which nothing moved for so long.
type stalled struct{ limit time.Duration }

func (e stalled) Error() string {
	return fmt.Sprintf("Google Cloud Storage sent and took nothing for %v", e.limit)
}

// gaveUp ends the client's repeating. The client looks at an error's text
// and at what it wraps, so neither has the last failure.
type gaveUp struct{ last error }

func (gaveUp) Error() string { return "gave up" }

// final says whether err ends the repeating, whatever its cause.
func final(err error) bool {
	return errors.As(err, new(tokenError)) || errors.As(err, new(stalled)) || errors.As(err, new(gaveUp))
}

// guard holds a client that repeats its requests by itself to the limits.
// The client repeats them without end and without a word. It is for a client
// that makes one request at a time.
type guard struct {
	http.RoundTripper
	limits Limits
	logf   func(string, ...any)

	mu     sync.Mutex
	key    string    // the request that was made last
	failed int       // its failures in a row
	since  time.Time // the first of them
	broke  bool      // the last of them was that of an answer's content
	dead   error     // what ended the client
}

// before notes that r is about to be made, and waits if its answer keeps
// breaking off: the client resumes a read without a pause.
func (g *guard) before(r *http.Request) error {
	g.mu.Lock()
	// A read resumed further on, the next page and the next chunk are other
	// requests: the transfer goes on.
	if key := r.Method + r.URL.String() + r.Header.Get("Range") + r.Header.Get("Content-Range"); key != g.key {
		g.key, g.failed = key, 0
	}
	dead, pause := g.dead, time.Duration(0)
	if g.failed > 0 && g.broke {
		pause = min(time.Duration(g.failed*g.failed)*retryPause, 5*time.Second)
	}
	g.mu.Unlock()
	if dead != nil || pause == 0 {
		return dead
	}
	select {
	case <-time.After(pause):
		return nil
	case <-r.Context().Done():
		return r.Context().Err()
	}
}

func (g *guard) success() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failed = 0
}

// failure notes a failure that the client may repeat, of something that
// began at begin; it is a gaveUp when the request has failed for too long.
func (g *guard) failure(begin time.Time, broke bool, err error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed == 0 {
		g.since = begin
	}
	g.failed++
	g.broke = broke
	if time.Since(g.since) >= g.limits.Retry {
		g.dead = gaveUp{err}
		return g.dead
	}
	if g.failed == 2 {
		g.logf("requests to Google Cloud Storage fail, trying again for up to %v: %s", g.limits.Retry, Explain(err))
	}
	return err
}

func (g *guard) stall() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.dead = stalled{g.limits.Stall}
	return g.dead
}

func (g *guard) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := g.before(r); err != nil {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, err
	}
	parent, begin := r.Context(), time.Now()
	ctx, cancel := context.WithCancelCause(parent)
	idle := newIdle(g.limits.Stall, func() { cancel(stalled{g.limits.Stall}) })
	r = r.Clone(ctx)
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = sentBody{r.Body, idle}
		if again := r.GetBody; again != nil {
			r.GetBody = func() (io.ReadCloser, error) {
				b, err := again()
				if err != nil {
					return nil, err
				}
				return sentBody{b, idle}, nil
			}
		}
	}
	res, err := g.RoundTripper.RoundTrip(r)
	idle.end()
	if err != nil {
		overdue := errors.As(context.Cause(ctx), new(stalled))
		cancel(nil)
		switch {
		case parent.Err() != nil, errors.As(err, new(tokenError)):
			return nil, err
		case overdue:
			return nil, g.stall()
		}
		return nil, g.failure(begin, false, err)
	}
	ok := res.StatusCode < 400
	res.Body = &gotBody{ReadCloser: res.Body, g: g, parent: parent, ctx: ctx, cancel: cancel, ok: ok}
	if s := res.StatusCode; s == http.StatusRequestTimeout || s == http.StatusTooManyRequests || s >= 500 {
		if err := g.failure(begin, false, &googleapi.Error{Code: s}); final(err) {
			res.Body.Close()
			return nil, err
		}
	}
	return res, nil
}

// idle calls a function when it was not touched for a time.
type idle struct {
	mu    sync.Mutex
	timer *time.Timer
	limit time.Duration
	ended bool
}

func newIdle(limit time.Duration, f func()) *idle {
	return &idle{timer: time.AfterFunc(limit, f), limit: limit}
}

func (i *idle) pause() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.timer.Stop()
}

func (i *idle) resume() {
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.ended {
		i.timer.Reset(i.limit)
	}
}

func (i *idle) end() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.ended = true
	i.timer.Stop()
}

// sentBody is a request's body. It is read when the bytes before were sent;
// waiting for its own source is no stall.
type sentBody struct {
	io.ReadCloser
	idle *idle
}

func (b sentBody) Read(p []byte) (int, error) {
	b.idle.pause()
	defer b.idle.resume()
	return b.ReadCloser.Read(p)
}

// gotBody is an answer's body. Only a Read waits for the server: a reader
// that takes its time is no stall.
type gotBody struct {
	io.ReadCloser
	g           *guard
	parent, ctx context.Context
	cancel      context.CancelCauseFunc
	ok          bool // the answer is no error
}

func (b *gotBody) Read(p []byte) (int, error) {
	begin := time.Now()
	timer := time.AfterFunc(b.g.limits.Stall, func() { b.cancel(stalled{b.g.limits.Stall}) })
	n, err := b.ReadCloser.Read(p)
	timer.Stop()
	switch {
	case err == nil, b.parent.Err() != nil:
	case err == io.EOF:
		if b.ok {
			b.g.success()
		}
	case errors.As(context.Cause(b.ctx), new(stalled)):
		err = b.g.stall()
	default:
		err = b.g.failure(begin, true, err)
	}
	return n, err
}

func (b *gotBody) Close() error {
	defer b.cancel(nil)
	return b.ReadCloser.Close()
}
