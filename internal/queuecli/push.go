package queuecli

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/internal/queue"
)

// Limits and waits of a push.
const (
	maxLine        = queue.MaxParamsBytes // a longer line cannot become params
	maxBatchBytes  = 4 << 20              // the encoded items of one request
	itemRetryWait  = 2 * time.Second      // before an item answered busy or error is pushed again
	busyItemBudget = 5 * time.Minute      // how long an item answered busy is pushed again
	maxErrorTries  = 3                    // how often an item answered error is pushed again
	maxShown       = 100                  // bad lines and refused items printed of each
	// quietFlush is how long a partial batch waits for more lines: a slow
	// stream's items are not held back until a batch fills.
	quietFlush = time.Second
	// noKeyPrefix starts the key --no-keys gives a line, so that a person
	// listing the queue sees what it is.
	noKeyPrefix = "nokey-"
)

// pushOpts are the flags of push.
type pushOpts struct {
	file        string
	param       string
	keyField    string
	noKeys      bool
	wait        bool
	waitTimeout time.Duration
}

// pending is an item read from a line, until the coordinator has it.
type pending struct {
	line      int
	item      queue.PushItem
	size      int // bytes of its encoding
	errTries  int // answers error so far
	busySince time.Time
	retried   bool // answered busy or error before
}

// pushed is the first answer for an item of this push: created, or there
// already in a state.
type pushed struct {
	key    string
	result string
	state  queue.State // the state of an item that was there already
}

// pushReport is what a push did. It counts lines; it keeps the first
// maxShown bad lines and refused items, and, only when keep is set (for
// --wait), the first answer for every item.
type pushReport struct {
	created, exists int
	keep            bool
	ids             map[string]pushed // by item id; a repeated line is one item
	refused, bad    []string
	nRefused, nBad  int
	lastAnswer      time.Time // when the coordinator last answered a push
}

func (r *pushReport) addBad(msg string) {
	r.nBad++
	if len(r.bad) < maxShown {
		r.bad = append(r.bad, msg)
	}
}

func (r *pushReport) addRefused(msg string) {
	r.nRefused++
	if len(r.refused) < maxShown {
		r.refused = append(r.refused, msg)
	}
}

func (s *sys) pushCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("push", flag.ContinueOnError)
	var o pushOpts
	fs.StringVar(&o.file, "f", "", "")
	fs.StringVar(&o.param, "param", "", "")
	fs.StringVar(&o.keyField, "key-field", "", "")
	fs.BoolVar(&o.noKeys, "no-keys", false, "")
	fs.BoolVar(&o.wait, "wait", false, "")
	fs.DurationVar(&o.waitTimeout, "wait-timeout", 0, "")
	var cf connFlags
	cf.register(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || pos[0] == "" {
		return usagef("queue push: name the queue")
	}
	if len(pos) > 1 {
		return usagef("queue push: unexpected %q", pos[1])
	}
	if o.file == "" {
		return usagef("queue push: give -f FILE, or -f - for standard input")
	}
	if o.keyField != "" && o.noKeys {
		return usagef("queue push: --key-field and --no-keys exclude each other")
	}
	if o.keyField != "" && o.param != "" {
		return usagef("queue push: --key-field reads a JSON line; with --param a line is plain text")
	}
	if o.waitTimeout < 0 {
		return usagef("queue push: --wait-timeout must not be negative")
	}
	if o.waitTimeout > 0 && !o.wait {
		return usagef("queue push: --wait-timeout needs --wait")
	}
	if err := cf.check(); err != nil {
		return err
	}
	// The file is opened before any connection is made or token minted.
	in := s.stdin
	if o.file != "-" {
		f, err := os.Open(o.file)
		if err != nil {
			return usagef("-f: %v", err)
		}
		defer func() { _ = f.Close() }()
		in = f
	}
	c, _, err := s.connectTo(ctx, &cf, pos[0], nil)
	if err != nil {
		return err
	}
	rep, err := s.push(ctx, c, &o, in)
	s.printPush(rep)
	if err != nil {
		return err
	}
	failed := rep.nRefused > 0 || rep.nBad > 0
	if o.wait && len(rep.ids) > 0 {
		f, err := s.waitAndReport(ctx, c, rep, o.waitTimeout)
		if err != nil {
			return err
		}
		failed = failed || f
	}
	if failed {
		return &exitError{code: exitFailed}
	}
	return nil
}

// lineMsg is a line read, or the error that ended the reading.
type lineMsg struct {
	n       int
	text    []byte
	tooLong bool
	err     error
}

// readLines reads the lines of in into the channel it returns, which is
// closed after the last line, after an error (sent as a lineMsg), or when
// ctx ends. A Read of in that blocks keeps it until in yields; in is the
// command's file (closed when the command ends) or the process's stdin.
func readLines(ctx context.Context, in io.Reader) <-chan lineMsg {
	lines := make(chan lineMsg)
	go func() {
		defer close(lines)
		lr := newLineReader(in)
		for {
			n, text, tooLong, err := lr.next()
			select {
			case lines <- lineMsg{n, text, tooLong, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return lines
}

// push reads the lines of in and pushes their items, batch after batch: a
// batch is sent when it is full, when no line has come for quietFlush, and
// at the end. Its error ends the command; the report holds what was done
// until then.
func (s *sys) push(ctx context.Context, c *command, o *pushOpts, in io.Reader) (*pushReport, error) {
	rep := &pushReport{keep: o.wait}
	if o.wait {
		rep.ids = map[string]pushed{}
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	lines := readLines(rctx, in)
	var batch []*pending
	size := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := s.pushBatch(ctx, c, rep, batch)
		batch, size = nil, 0
		if s.onBatch != nil {
			s.onBatch()
		}
		return err
	}
	var quiet <-chan time.Time
	var lastLine time.Time
	for {
		select {
		case <-ctx.Done():
			return rep, ctx.Err()
		case <-quiet:
			quiet = nil
			if len(batch) == 0 {
				continue
			}
			if wait := quietFlush - s.clock.Now().Sub(lastLine); wait > 0 {
				quiet = s.clock.After(wait)
				continue
			}
			if err := flush(); err != nil {
				return rep, err
			}
		case m, ok := <-lines:
			if !ok {
				// Closed without an error: ctx ended.
				return rep, ctx.Err()
			}
			if errors.Is(m.err, io.EOF) {
				return rep, flush()
			}
			if m.err != nil {
				if err := flush(); err != nil {
					return rep, err
				}
				return rep, &exitError{exitFailed, fmt.Sprintf("reading the items: %v", m.err)}
			}
			lastLine = s.clock.Now()
			if m.tooLong {
				rep.addBad(fmt.Sprintf("line %d: longer than %d KiB", m.n, maxLine>>10))
				continue
			}
			p, why := o.item(m.n, m.text)
			if why != "" {
				rep.addBad(fmt.Sprintf("line %d: %s", m.n, why))
				continue
			}
			if len(batch) > 0 && size+p.size > maxBatchBytes {
				if err := flush(); err != nil {
					return rep, err
				}
			}
			batch = append(batch, p)
			size += p.size
			if len(batch) == queue.MaxPushItems {
				if err := flush(); err != nil {
					return rep, err
				}
			}
			if len(batch) > 0 && quiet == nil {
				quiet = s.clock.After(quietFlush)
			}
		}
	}
}

// pushBatch pushes the items of one request, and again those answered busy
// or error, until each is created, there already, or refused.
func (s *sys) pushBatch(ctx context.Context, c *command, rep *pushReport, round []*pending) error {
	for len(round) > 0 {
		items := make([]queue.PushItem, len(round))
		for i, p := range round {
			items[i] = p.item
		}
		results, err := retryBusy(ctx, s.clock, func() ([]queue.PushResult, error) { return c.cl.Push(ctx, items) })
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return c.callError(err)
		}
		now := s.clock.Now()
		rep.lastAnswer = now
		var again []*pending
		for i, r := range results {
			p := round[i]
			switch r.Result {
			case "created", "exists":
				// An item answered exists (and not done) after an answer
				// busy or error was stored by this push's earlier try:
				// it counts as created. Each line is counted once, at
				// its last answer.
				result := r.Result
				if result == "exists" && p.retried && r.State != queue.StateDone {
					result = "created"
				}
				if result == "created" {
					rep.created++
				} else {
					rep.exists++
				}
				if _, seen := rep.ids[r.ID]; rep.keep && !seen {
					rep.ids[r.ID] = pushed{key: p.item.Key, result: result, state: r.State}
				}
			case "busy":
				p.retried = true
				if p.busySince.IsZero() {
					p.busySince = now
				}
				if now.Sub(p.busySince) >= busyItemBudget {
					rep.addRefused(fmt.Sprintf("line %d: busy for %v", p.line, durationWords(busyItemBudget)))
					continue
				}
				again = append(again, p)
			default:
				p.errTries++
				p.retried = true
				if p.errTries > maxErrorTries {
					msg := r.Error
					if msg == "" {
						msg = "answered " + r.Result
					}
					rep.addRefused(fmt.Sprintf("line %d: %s", p.line, msg))
					continue
				}
				again = append(again, p)
			}
		}
		if len(again) > 0 {
			if err := s.clock.Sleep(ctx, itemRetryWait); err != nil {
				return err
			}
		}
		round = again
	}
	return nil
}

// durationWords is d as people say it: "5 minutes".
func durationWords(d time.Duration) string {
	if d%time.Minute == 0 {
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
	return d.String()
}

// item is the item of line n, or why the line is bad.
func (o *pushOpts) item(n int, text []byte) (*pending, string) {
	if len(text) == 0 {
		return nil, "empty"
	}
	var params []byte
	if o.param != "" {
		if !utf8.Valid(text) {
			return nil, "not valid UTF-8"
		}
		b, err := json.Marshal(map[string]string{o.param: string(text)})
		if err != nil {
			return nil, err.Error()
		}
		params = b
	} else {
		params = bytes.Clone(text)
	}
	if err := queue.ValidatePush("", params); err != nil {
		return nil, strings.TrimPrefix(err.Error(), "queue: ")
	}
	var key string
	switch {
	case o.noKeys:
		// A key of its own for this line in this invocation: a retry of
		// the line (after an answer error or busy, when the item may
		// already have been stored) names the same item, while another
		// invocation makes new ones.
		key = noKeyPrefix + queue.RandomID()
	case o.keyField != "":
		k, why := keyOf(params, o.keyField)
		if why != "" {
			return nil, why
		}
		key = k
	default:
		sum := sha256.Sum256(text)
		key = hex.EncodeToString(sum[:])
	}
	if err := queue.ValidatePush(key, params); err != nil {
		return nil, strings.TrimPrefix(err.Error(), "queue: ")
	}
	it := queue.PushItem{Key: key, Params: params}
	enc, err := json.Marshal(struct {
		Key    string          `json:"key,omitempty"`
		Params json.RawMessage `json:"params,omitempty"`
	}{key, params})
	if err != nil {
		return nil, err.Error()
	}
	return &pending{line: n, item: it, size: len(enc) + 1}, ""
}

// keyOf is the value of the top-level field of params, a JSON object, as
// text: a string as it is, a number as it is written.
func keyOf(params []byte, field string) (string, string) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(params, &obj); err != nil {
		return "", err.Error()
	}
	raw, ok := obj[field]
	if !ok {
		return "", fmt.Sprintf("no field %q", field)
	}
	raw = bytes.TrimSpace(raw)
	var key string
	switch {
	case len(raw) > 0 && raw[0] == '"':
		if err := json.Unmarshal(raw, &key); err != nil {
			return "", err.Error()
		}
	case len(raw) > 0 && (raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9')):
		key = string(raw)
	default:
		return "", fmt.Sprintf("field %q is not a string or a number", field)
	}
	if key == "" {
		return "", fmt.Sprintf("field %q is empty", field)
	}
	return key, ""
}

// lineReader reads lines of any length, keeping at most maxLine bytes of
// each: a longer line is reported as too long and skipped.
type lineReader struct {
	r *bufio.Reader
	n int
}

func newLineReader(r io.Reader) *lineReader {
	return &lineReader{r: bufio.NewReaderSize(r, 64<<10)}
}

// next returns the number and text of the next line, without its line
// end (\n or \r\n); io.EOF at the end.
func (lr *lineReader) next() (n int, text []byte, tooLong bool, err error) {
	var buf []byte
	got := false
	for {
		chunk, err := lr.r.ReadSlice('\n')
		if len(chunk) > 0 {
			got = true
			if !tooLong {
				if len(buf)+len(chunk) > maxLine+2 { // room for \r\n
					tooLong, buf = true, nil
				} else {
					buf = append(buf, chunk...)
				}
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			if !got {
				return 0, nil, false, io.EOF
			}
			break
		}
		if err != nil {
			return 0, nil, false, err
		}
		break
	}
	lr.n++
	buf = bytes.TrimSuffix(buf, []byte("\n"))
	buf = bytes.TrimSuffix(buf, []byte("\r"))
	if len(buf) > maxLine {
		tooLong, buf = true, nil
	}
	return lr.n, buf, tooLong, nil
}

// printPush prints the summary of a push on stdout, and its bad lines and
// refused items on stderr.
func (s *sys) printPush(rep *pushReport) {
	printSome(s.stderr, rep.bad, rep.nBad)
	printSome(s.stderr, rep.refused, rep.nRefused)
	fmt.Fprintf(s.stdout, "pushed %d: %d created, %d already there, %d refused, %d bad lines\n",
		rep.created+rep.exists+rep.nRefused, rep.created, rep.exists, rep.nRefused, rep.nBad)
}

// printSome prints the lines kept, made printable, and how many more of
// the total n there were.
func printSome(w io.Writer, lines []string, n int) {
	for _, l := range lines {
		fmt.Fprintln(w, clean(l, maxPrinted))
	}
	if n > len(lines) {
		fmt.Fprintf(w, "… and %d more\n", n-len(lines))
	}
}
