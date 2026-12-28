// Command email is the email rill: it sends an email over SMTP for each
// input row, or one at the end of the input, and passes the rows on.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rowtemplate"
)

// envWorkID names what every attempt of this node in this Run, or of this
// batch, does alike. The engine leaves it out where an attempt may have
// other input.
const envWorkID = "RUNNEL_WORK_ID"

// options are what main fixes and tests change.
type options struct {
	configPath     string
	credentialsDir string
	workID         string // "": none
	// stopWait is how long the email that is being sent may take once the
	// node is told to stop; 0: the default.
	stopWait time.Duration
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: credentialsDir, workID: os.Getenv(envWorkID)},
		os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	log := func(format string, args ...any) {
		// One line, without secrets.
		text := strings.Join(strings.Fields(scrub.scrub(fmt.Sprintf(format, args...))), " ")
		fmt.Fprintf(stderr, "email: %s\n", text)
	}
	if err := work(ctx, o, scrub, log, stdin, stdout); err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return 0 // stopped
		}
		log("%v", err)
		if ctx.Err() != nil {
			return 0
		}
		return 1
	}
	return 0
}

// workRE is what may stand in a Message-ID as it is.
var workRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,400}$`)

// job is one run of the program.
type job struct {
	*emails
	s      *sender
	log    func(string, ...any)
	workID string // "": emails get random Message-IDs
	stdin  io.Reader
	w      *bufio.Writer
}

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
	m, err := newEmails(cfg)
	if err != nil {
		return err
	}
	sec, err := m.cfg.readSecrets(o.credentialsDir, scrub, log)
	if err != nil {
		return err
	}
	if o.stopWait == 0 {
		o.stopWait = stopWait
	}
	j := &job{emails: m, log: log, workID: o.workID,
		s:     &sender{cfg: &m.cfg, sec: sec, scrub: scrub, log: log, stopWait: o.stopWait},
		stdin: &input{ctx: ctx, r: stdin},
		w:     bufio.NewWriterSize(&output{ctx: ctx, w: stdout}, 64<<10)}
	if j.workID != "" && !workRE.MatchString(j.workID) {
		log("%s cannot be part of a Message-ID: a node that is started again sends its emails with other ones", envWorkID)
		j.workID = ""
	}
	defer j.s.close()
	if m.cfg.Mode == modeSummary {
		err = j.summary(ctx)
	} else {
		err = j.each(ctx)
	}
	if ferr := j.w.Flush(); err == nil {
		err = ferr
	}
	return err
}

// send sends e; key says which email of this work it is.
func (j *job) send(ctx context.Context, e *email, key string) error {
	id := newMessageID()
	if j.workID != "" {
		id = "runnel." + j.workID + "." + key
	}
	data, err := e.encode(j.from, id, time.Now())
	if err != nil {
		return err
	}
	return j.s.send(ctx, j.from.Address, e.envelope, data)
}

// decodeRow decodes a row for the templates. A decoded row takes many times its
// size, so a large one is refused before.
func decodeRow(line []byte) (any, error) {
	if len(line) > maxRow {
		return nil, fmt.Errorf("the row is more than %d MiB, too much for a template to read", maxRow>>20)
	}
	return rowtemplate.ParseRow(line)
}

// makeEach is the email of a row in mode each.
func (j *job) makeEach(line []byte) (*email, error) {
	var row any // stays nil when the templates read nothing
	if len(j.roots) > 0 {
		var err error
		if row, err = decodeRow(line); err != nil {
			return nil, err
		}
	}
	return j.make(row)
}

// each sends an email for each row and passes the row on once the server has
// accepted it. It reads all rows and makes every email before it sends the
// first, so that too many rows, or one that makes no email, send nothing.
func (j *job) each(ctx context.Context) error {
	type row struct {
		line int
		text []byte
	}
	var rows []row
	size := 0
	err := lines(ctx, j.stdin, maxRow, func() error { return nil }, func(n int, line []byte) error {
		if len(rows) == j.maxMessages {
			return fmt.Errorf("the input has more than %d rows (maxMessages): use mode summary, or raise maxMessages", j.maxMessages)
		}
		if size += len(line); size > maxHeldRows {
			return fmt.Errorf("the rows are more than %d MiB: pass on only the fields the emails need", maxHeldRows>>20)
		}
		if _, err := j.makeEach(line); err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		rows = append(rows, row{n, bytes.Clone(line)})
		return nil
	})
	if err != nil {
		return unsent(ctx, err)
	}
	stopped := func(sent int) error {
		j.log("stopped: %d of %d emails were sent", sent, len(rows))
		return ctx.Err()
	}
	for i, r := range rows {
		if ctx.Err() != nil {
			return stopped(i)
		}
		e, err := j.makeEach(r.text)
		if err != nil {
			return err
		}
		if err := j.send(ctx, e, strconv.Itoa(i+1)); err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return stopped(i)
			}
			return fmt.Errorf("line %d: %w; %d of %d emails were sent before it", r.line, err, i, len(rows))
		}
		_, err = j.w.Write(r.text)
		if err == nil {
			err = j.w.Flush()
		}
		if err != nil && ctx.Err() != nil {
			return stopped(i + 1)
		}
		if err != nil {
			return fmt.Errorf("writing the row of line %d: %w; %d of %d emails were sent", r.line, err, i+1, len(rows))
		}
	}
	if ctx.Err() != nil {
		return stopped(len(rows))
	}
	switch len(rows) {
	case 0:
		j.log("no rows came in, so no email was sent")
	case 1:
		j.log("sent 1 email, for the one row")
	default:
		j.log("sent %d emails, one for each row", len(rows))
	}
	return nil
}

// unsent is err, an error before any email was sent, saying so.
func unsent(ctx context.Context, err error) error {
	if ctx.Err() != nil || errors.Is(err, errMaybeSent) {
		return err
	}
	return fmt.Errorf("%w; no email was sent", err)
}

// summary passes the rows on and sends one email after the last.
func (j *job) summary(ctx context.Context) error {
	if err := j.report(ctx); err != nil {
		return unsent(ctx, err)
	}
	return nil
}

func (j *job) report(ctx context.Context) error {
	reads := func(root string) bool { return slices.Contains(j.roots, root) }
	count, lastLine, rowsSize := 0, 0, 0
	var first any
	var last []byte
	rows := []any{}         // for {{rows}}
	var attach bytes.Buffer // for attachRows
	err := lines(ctx, j.stdin, maxLine, j.w.Flush, func(n int, line []byte) error {
		count++
		if count == 1 && reads("first") {
			var err error
			if first, err = decodeRow(line); err != nil {
				return fmt.Errorf("line %d: %v", n, err)
			}
		}
		if count <= maxTemplateRows && reads("rows") {
			if rowsSize += len(line); rowsSize > maxRow {
				return fmt.Errorf("{{rows}}: the first %d rows are more than %d MiB", count, maxRow>>20)
			}
			row := first // decoded once only
			if count > 1 || !reads("first") {
				var err error
				if row, err = decodeRow(line); err != nil {
					return fmt.Errorf("line %d: %v", n, err)
				}
			}
			rows = append(rows, row)
		}
		if reads("last") {
			last, lastLine = append(last[:0], line...), n
		}
		if j.cfg.AttachRows != nil {
			if attach.Len()+len(line) > maxAttachment {
				return errAttachment
			}
			attach.Write(line)
		}
		_, err := j.w.Write(line)
		return err
	})
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err() // stopped: the input may have more rows
	}
	if count == 0 && !j.cfg.SendWhenEmpty {
		j.log("no rows came in, so no email was sent (sendWhenEmpty is off)")
		return nil
	}
	if err := j.w.Flush(); err != nil {
		return err
	}
	row := map[string]any{"count": json.Number(strconv.Itoa(count)), "first": first, "rows": rows}
	if reads("last") {
		if row["last"], err = decodeRow(last); err != nil {
			return fmt.Errorf("line %d: %v", lastLine, err)
		}
	}
	e, err := j.make(row)
	if err != nil {
		return err
	}
	if a := j.cfg.AttachRows; a != nil {
		if e.file, e.fileType, err = attachment(a, attach.Bytes()); err != nil {
			return err
		}
	}
	if err := j.send(ctx, e, "summary"); err != nil {
		return err
	}
	j.log("sent one email about %d rows", count)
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

// during is f's result, or ctx's error when it ends first.
func during(ctx context.Context, f func() (int, error)) (int, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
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
		return 0, ctx.Err()
	case r := <-c:
		return r.n, r.err
	}
}
