// Command sqs is the sqs rill. Mode receive writes a row per message of an
// Amazon SQS queue, until the queue is empty, and then deletes them; send
// sends each input row as a message.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"runnel.stream/runnel/rills/internal/rill"
)

// options are what main fixes and tests change.
type options struct {
	configPath string
	// maxBackoff is the longest wait before a repeat of a request.
	maxBackoff time.Duration
	// endpoint and credentials, for tests only, are another server than
	// Amazon SQS and the credentials for it. Nothing a Pipeline says sets
	// them.
	endpoint    string
	credentials aws.CredentialsProvider
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, maxBackoff: 20 * time.Second}, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	log := func(format string, args ...any) {
		fmt.Fprintf(stderr, "sqs: %s\n", logText(fmt.Sprintf(format, args...)))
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

const maxLogLine = 2000

// logText is text as one line of a sensible length.
func logText(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, text)
	text = strings.Join(strings.Fields(text), " ")
	if len(text) > maxLogLine {
		text = strings.ToValidUTF8(text[:maxLogLine], "") + "…"
	}
	return text
}

// runner is one run of the program.
type runner struct {
	cfg        *config
	log        func(string, ...any)
	client     *sqs.Client
	queue      string // the queue's URL
	maxBackoff time.Duration
	// deleted is how many messages the service has said it deleted.
	deleted int
}

var errTimeout = errors.New("timeoutMs is over")

func work(stopped context.Context, o options, log func(string, ...any), stdin io.Reader, stdout io.Writer) error {
	// The author of a Pipeline sets the environment: it must not choose the
	// authorities a server is trusted by.
	if err := rill.DropAuthorityEnv(); err != nil {
		return err
	}
	env, err := takeEnv()
	if err != nil {
		return err
	}
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	if cfg.Region == "" && cfg.QueueURL == "" {
		cfg.Region = env.region
	}
	if err := cfg.check(); err != nil {
		return err
	}
	ctx := stopped
	if cfg.TimeoutMs > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, time.Duration(cfg.TimeoutMs)*time.Millisecond, errTimeout)
		defer cancel()
	}
	r := &runner{cfg: &cfg, log: log, maxBackoff: o.maxBackoff}
	if r.client, err = newClient(&cfg, env, o); err != nil {
		return err
	}
	if err = r.find(ctx); err == nil {
		if cfg.Mode == modeReceive {
			err = r.receive(ctx, stopped, stdout)
		} else {
			err = r.send(ctx, stdin)
		}
	}
	if err != nil && errors.Is(context.Cause(ctx), errTimeout) {
		// What failed as the time ended failed for that.
		var so *sofar
		if errors.As(err, &so) {
			return fmt.Errorf("the node took more than %d ms (timeoutMs)%s", cfg.TimeoutMs, so.text)
		}
		return fmt.Errorf("the node took more than %d ms (timeoutMs)", cfg.TimeoutMs)
	}
	return err
}

// sofar is an error with what was done before it.
type sofar struct {
	error
	text string
}

func (s *sofar) Error() string { return s.error.Error() + s.text }
func (s *sofar) Unwrap() error { return s.error }

// find finds the queue's URL.
func (r *runner) find(ctx context.Context) error {
	if r.queue = r.cfg.QueueURL; r.queue != "" {
		return nil
	}
	in := &sqs.GetQueueUrlInput{QueueName: &r.cfg.Queue}
	if r.cfg.AccountID != "" {
		in.QueueOwnerAWSAccountId = &r.cfg.AccountID
	}
	out, err := r.client.GetQueueUrl(ctx, in)
	if err != nil {
		return fmt.Errorf("looking up the queue %s: %s", r.cfg.Queue, explain(err))
	}
	r.queue = aws.ToString(out.QueueUrl)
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

// Repeats of the entries of a batch that the service did not take.
const (
	entryTries = 5
	firstWait  = 200 * time.Millisecond
)

// pause waits before the repeat after the given one, counted from 0; false
// when ctx ended first.
func (r *runner) pause(ctx context.Context, try int) bool {
	t := time.NewTimer(min(firstWait<<try, r.maxBackoff))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
