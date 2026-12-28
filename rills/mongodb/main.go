// Command mongodb is the mongodb rill. Modes find and aggregate write a row
// per document of a query's result; insert, upsert and delete change the
// documents of a collection by the input rows, and pass the rows on.
package main

import (
	"bufio"
	"bytes"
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
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: credentialsDir}, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	log := func(format string, args ...any) {
		fmt.Fprintf(stderr, "mongodb: %s\n", logText(scrub.scrub(fmt.Sprintf(format, args...))))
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
	// Go would take the authorities it trusts from these, and the author of
	// a Pipeline sets the environment: only the image and the credential say
	// whom a login may go to.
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
	r := &runner{cfg: &cfg, log: log}
	if err = r.connect(ctx, sec); err == nil {
		defer r.close()
		in, out := &input{ctx: ctx, r: stdin}, &output{ctx: ctx, w: stdout}
		if cfg.reads() {
			err = r.read(ctx, in, out)
		} else {
			err = r.write(ctx, in, out)
		}
	}
	if err != nil && errors.Is(context.Cause(ctx), errTimeout) {
		return fmt.Errorf("the node took more than %d ms (timeoutMs)", cfg.TimeoutMs)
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
	n, err := during(out.ctx, func() (int, error) { return out.w.Write(p) })
	if err != nil {
		err = fmt.Errorf("writing: %w", err)
	}
	return n, err
}

// during is f's result, or the cause of ctx's end when that comes first.
func during[T any](ctx context.Context, f func() (T, error)) (T, error) {
	var none T
	if ctx.Err() != nil {
		return none, context.Cause(ctx)
	}
	type result struct {
		v   T
		err error
	}
	c := make(chan result, 1)
	go func() {
		var r result
		r.err = safely(func() (err error) {
			r.v, err = f()
			return err
		})
		c <- r
	}()
	select {
	case <-ctx.Done():
		return none, context.Cause(ctx)
	case r := <-c:
		return r.v, r.err
	}
}

var errAnswer = errors.New("the server sent an answer that cannot be read")

// safely is f's error. The driver panics on some answers that are not valid
// BSON, or that name a row there is none of.
func safely(f func() error) (err error) {
	defer func() {
		if recover() != nil {
			err = errAnswer
		}
	}()
	return f()
}

// eachLine calls f for each line of r that is not blank, LF included (a last
// line without one gets one), with its number. A line of more than limit
// bytes is an error, found before the rest of it is read. f must not keep
// the line.
func eachLine(r io.Reader, limit int, f func(n int, line []byte) error) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var line []byte
	for n := 1; ; n++ {
		line = line[:0]
		var err error
		for more := true; more; {
			var part []byte
			part, err = br.ReadSlice('\n')
			if len(line)+len(part) > limit {
				return fmt.Errorf("line %d: the row is more than %d MiB", n, limit>>20)
			}
			line = append(line, part...)
			more = errors.Is(err, bufio.ErrBufferFull)
		}
		if err != nil && err != io.EOF {
			return fmt.Errorf("reading stdin: %w", err)
		}
		if len(bytes.TrimSpace(line)) > 0 {
			if line[len(line)-1] != '\n' {
				line = append(line, '\n')
			}
			if err := f(n, line); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}
