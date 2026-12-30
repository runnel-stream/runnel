// Command pubsub is the pubsub rill, for Google Cloud Pub/Sub over its REST
// API. Mode pull writes a row per message of a subscription and then
// acknowledges them; publish sends each input row as a message.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"

	"runnel.stream/runnel/rills/internal/rill"
)

// limits bound the waiting (tests make them small).
type limits struct {
	token   time.Duration // getting one token
	pull    time.Duration // one pull without a message
	request time.Duration // any other request
	retry   time.Duration // requests that fail one after another
	backoff time.Duration // before the first repeat, doubled after each
	lease   time.Duration // what the messages held are kept for
	renew   time.Duration // between two renewals of that
	release time.Duration // giving messages back
	linger  time.Duration // a batch that is not full waits for more rows
}

var defaultLimits = limits{
	token:   30 * time.Second,
	pull:    5 * time.Second,
	request: time.Minute,
	retry:   time.Minute,
	backoff: 500 * time.Millisecond,
	lease:   2 * time.Minute,
	renew:   40 * time.Second,
	release: 10 * time.Second,
	linger:  time.Second,
}

// options are what main fixes and tests change. Nothing of the environment
// or the config sets endpoint and tokens: the node's token goes to Google
// and nowhere else.
type options struct {
	configPath string
	limits     limits
	endpoint   string      // "": Google's
	tokens     tokenSource // nil: the node's gcp credential
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, limits: defaultLimits}, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// maxLogLine is the most bytes of a log line.
const maxLogLine = 2000

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	var mu sync.Mutex
	log := func(format string, args ...any) {
		// One line.
		text := strings.Map(func(r rune) rune {
			if unicode.IsControl(r) {
				return ' '
			}
			return r
		}, fmt.Sprintf(format, args...))
		text = strings.Join(strings.Fields(text), " ")
		if len(text) > maxLogLine {
			text = strings.ToValidUTF8(text[:maxLogLine], "") + "…"
		}
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(stderr, "pubsub: %s\n", text)
	}
	if err := work(ctx, o, log, stdin, stdout); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		log("%v", err)
		return 1
	}
	return 0
}

var errTimeout = errors.New("timeoutMs is over")

// job is one run of the program.
type job struct {
	cfg    *config
	limits limits
	client *client
	log    func(string, ...any)
	// stop ends when the node is stopped, and not when timeoutMs is over.
	stop context.Context
	// sofar goes on after the error of a timeout.
	sofar string
}

func work(stop context.Context, o options, log func(string, ...any), stdin io.Reader, stdout io.Writer) error {
	// The author of a Pipeline sets the environment: it must not choose the
	// authorities a token is trusted to.
	if err := rill.DropAuthorityEnv(); err != nil {
		return err
	}
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	if err := cfg.check(); err != nil {
		return err
	}
	ctx := stop
	if cfg.TimeoutMs > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(stop, time.Duration(cfg.TimeoutMs)*time.Millisecond, errTimeout)
		defer cancel()
	}
	if o.tokens == nil {
		o.tokens = newMetadata(os.Getenv(envMetadata), o.limits)
	}
	if o.endpoint == "" {
		o.endpoint = cfg.endpoint()
	}
	j := &job{cfg: &cfg, limits: o.limits, log: log, stop: stop,
		client: &client{http: newHTTP(), endpoint: o.endpoint, tokens: o.tokens, limits: o.limits, log: log}}
	defer j.client.http.CloseIdleConnections()
	// The first token at once: a node without a credential fails before it
	// does anything.
	_, err := o.tokens.token(ctx)
	if err == nil {
		if cfg.Mode == modePull {
			err = j.pull(ctx, stdout)
		} else {
			err = j.publish(ctx, stdin)
		}
	}
	if err != nil && stop.Err() == nil && errors.Is(context.Cause(ctx), errTimeout) {
		return fmt.Errorf("the node took more than %d ms (timeoutMs)%s", cfg.TimeoutMs, j.sofar)
	}
	return err
}

// newHTTP is a client that sends a token to no other host than the one it
// was asked to: it follows no redirect, and takes no proxy from the
// environment.
//
// HTTP/1.1 only: a request that runs out of time closes its connection, so
// that a dead one is not used again.
func newHTTP() *http.Client {
	var only http.Protocols
	only.SetHTTP1(true)
	return &http.Client{
		Transport: &http.Transport{
			Protocols:           &only,
			TLSHandshakeTimeout: 20 * time.Second,
			IdleConnTimeout:     time.Minute,
			MaxIdleConnsPerHost: 2,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// output is a writer to w that stops waiting when ctx ends. The write goes
// on then, so what it was given must not be changed.
type output struct {
	ctx context.Context
	w   io.Writer
}

func (out *output) Write(p []byte) (int, error) {
	if out.ctx.Err() != nil {
		return 0, context.Cause(out.ctx)
	}
	type result struct {
		n   int
		err error
	}
	c := make(chan result, 1)
	go func() {
		n, err := out.w.Write(p)
		c <- result{n, err}
	}()
	select {
	case <-out.ctx.Done():
		return 0, context.Cause(out.ctx)
	case r := <-c:
		return r.n, r.err
	}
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
