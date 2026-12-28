// Command kafka is the kafka rill. Mode consume writes a row per message of
// a topic, up to the end the topic had when the node started, and then
// commits the offsets of a consumer group; produce sends each input row as a
// message.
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
	// stall is how long the brokers may bring the work no further, while the
	// client tries again, before the node fails.
	stall time.Duration
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: credentialsDir, stall: time.Minute},
		os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	log := func(format string, args ...any) {
		fmt.Fprintf(stderr, "kafka: %s\n", logText(scrub.scrub(fmt.Sprintf(format, args...))))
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
	var cfg config
	// The author of a Pipeline sets the environment: it must not choose the
	// authorities a login is trusted to.
	if err := rill.DropAuthorityEnv(); err != nil {
		return err
	}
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
	ctx, refuse := context.WithCancelCause(ctx)
	defer refuse(nil)
	r := &runner{cfg: &cfg, log: log, stall: o.stall}
	if err = r.connect(ctx, sec, refuse); err == nil {
		defer r.close()
		if cfg.Mode == modeConsume {
			err = r.consume(ctx, stdout)
		} else {
			err = r.produce(ctx, stdin)
		}
	}
	if err != nil && errors.Is(context.Cause(ctx), errTimeout) {
		return fmt.Errorf("the node took more than %d ms (timeoutMs)%s", cfg.TimeoutMs, r.sofar)
	}
	var refused *refusedError
	if err != nil && errors.As(context.Cause(ctx), &refused) {
		return fmt.Errorf("%w%s", refused, r.sofar)
	}
	return err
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
		in.buf = make([]byte, 256<<10)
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
