// Command redis is the redis rill. It works on the keys of a Redis or Valkey
// server: scan and pop write rows of what is there, get adds values to the
// input rows, and set, delete, publish and push write to the server for each
// input row, which they pass on.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode"

	"runnel.stream/runnel/rills/internal/rill"
)

// options are what main fixes and tests change.
type options struct {
	configPath     string
	credentialsDir string
	// answer is how long the server may take for the answer to a batch.
	answer time.Duration
	// grace is how long a pop that has begun may go on after a stop.
	grace time.Duration
	// idle is how long a connection may wait for the next request before
	// another is made: servers and proxies close idle ones, and with TLS that
	// shows only when the request fails.
	idle time.Duration
	// emptyPages is how many answers of SCAN in a row may have no new key.
	emptyPages int
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: credentialsDir, answer: 30 * time.Second, grace: 5 * time.Second,
		idle: 5 * time.Second, emptyPages: 10_000_000},
		os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	log := func(format string, args ...any) {
		fmt.Fprintf(stderr, "redis: %s\n", logText(shortenKeys(scrub.scrub(fmt.Sprintf(format, args...)))))
	}
	if err := work(ctx, o, scrub, log, stdin, stdout); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		log("%v", err)
		return 1
	}
	return 0
}

// Bounds of a log line.
const (
	maxLogWord = 300
	maxLogLine = 2000
)

var longWordRE = regexp.MustCompile(`\S{301,}`)

// logText is text, free of secrets, as one line of a sensible length.
func logText(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, text)
	text = strings.Join(strings.Fields(text), " ")
	text = longWordRE.ReplaceAllStringFunc(text, func(w string) string {
		return strings.ToValidUTF8(w[:maxLogWord], "") + "…"
	})
	if len(text) > maxLogLine {
		text = strings.ToValidUTF8(text[:maxLogLine], "") + "…"
	}
	return text
}

var errTimeout = errors.New("timeoutMs is over")

func work(ctx context.Context, o options, scrub *scrubber, log func(string, ...any), stdin io.Reader, stdout io.Writer) error {
	// The author of a Pipeline sets the environment: it must not choose the
	// authorities a login is trusted to.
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
	sec, err := cfg.readSecrets(o.credentialsDir, scrub, log)
	if err != nil {
		return err
	}
	if cfg.TimeoutMs > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, time.Duration(cfg.TimeoutMs)*time.Millisecond, errTimeout)
		defer cancel()
	}
	r := &runner{cfg: &cfg, log: log, options: o, chunk: cfg.BatchSize}
	if err = r.connect(ctx, sec); err == nil {
		defer r.close()
		switch cfg.Mode {
		case modeScan:
			err = r.scan(ctx, stdin, stdout)
		case modePop:
			err = r.pop(ctx, stdin, stdout)
		case modeGet:
			err = r.get(ctx, stdin, stdout)
		default:
			err = r.write(ctx, stdin, stdout)
		}
	}
	if err != nil && errors.Is(context.Cause(ctx), errTimeout) {
		return fmt.Errorf("the node took more than %d ms (timeoutMs)%s", cfg.TimeoutMs, r.sofar)
	}
	if err != nil && ctx.Err() != nil {
		log("stopped%s", r.sofar)
		return err
	}
	if err != nil {
		return fmt.Errorf("%w%s", err, r.sofar)
	}
	return nil
}

// input is a reader of r that stops waiting when ctx ends. The read goes on
// then, into buf, so r must not be used again.
type input struct {
	ctx context.Context
	r   io.Reader
	buf []byte
}

func (in *input) Read(p []byte) (int, error) {
	if in.buf == nil {
		in.buf = make([]byte, 64<<10)
	}
	buf := in.buf[:min(len(p), len(in.buf))]
	n, err := during(in.ctx, func() (int, error) { return in.r.Read(buf) })
	return copy(p, buf[:n]), err
}

// output is a writer to w that stops waiting when ctx ends. The write goes
// on then, so what it was given must not be changed.
type output struct {
	ctx context.Context
	w   io.Writer
}

func (out *output) Write(p []byte) (int, error) {
	return during(out.ctx, func() (int, error) { return out.w.Write(p) })
}

// during is f's result, or the cause of ctx's end when that comes first.
func during(ctx context.Context, f func() (int, error)) (int, error) {
	if ctx.Err() != nil {
		return 0, context.Cause(ctx)
	}
	type result struct {
		n   int
		err error
	}
	c := make(chan result, 1)
	go func() {
		n, err := f()
		c <- result{n, err}
	}()
	select {
	case <-ctx.Done():
		return 0, context.Cause(ctx)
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
