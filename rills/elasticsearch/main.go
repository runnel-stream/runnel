// Command elasticsearch is the elasticsearch rill, for Elasticsearch and
// OpenSearch. Mode search writes a row per hit of a search; bulk indexes,
// creates, updates or deletes a document per input row and passes the rows
// on.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
	"unicode"

	"runnel.stream/runnel/rills/internal/rill"
)

// options are what main fixes and tests change.
type options struct {
	configPath     string
	credentialsDir string
	retryWait      time.Duration // before the first repeat of a request
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: credentialsDir, retryWait: time.Second},
		os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// maxLogLine is the most characters of a log line.
const maxLogLine = 2000

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	log := func(format string, args ...any) {
		// One line, without secrets.
		text := strings.Map(func(r rune) rune {
			if unicode.IsControl(r) {
				return ' '
			}
			return r
		}, scrub.scrub(fmt.Sprintf(format, args...)))
		text = strings.Join(strings.Fields(text), " ")
		if len(text) > maxLogLine {
			text = strings.ToValidUTF8(text[:maxLogLine], "") + "…"
		}
		fmt.Fprintf(stderr, "elasticsearch: %s\n", text)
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

// job is one run of the program.
type job struct {
	cfg    *config
	client *client
	log    func(string, ...any)
	stdin  io.Reader
	w      *bufio.Writer
	answer bytes.Buffer // of the last request

	rows, batches             int64 // written; of bulk without the next three
	existed, missing, skipped int64
	firstSkipped              string
	skippedLine               int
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
	j := &job{cfg: &cfg, client: newClient(&cfg, sec, o, scrub), log: log, stdin: &input{ctx: ctx, r: stdin},
		w: bufio.NewWriterSize(&output{ctx: ctx, w: stdout}, 64<<10)}
	defer j.client.http.CloseIdleConnections()
	if cfg.Mode == modeSearch {
		err = j.search(ctx)
	} else {
		err = j.bulk(ctx)
	}
	if err != nil && errors.Is(context.Cause(ctx), errTimeout) {
		return fmt.Errorf("the node took more than %d ms (timeoutMs); %s done", cfg.TimeoutMs, plural(j.rows, "row"))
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
