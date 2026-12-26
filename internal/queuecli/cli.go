// Package queuecli is the command-line tool runnel: it pushes items to a
// Queue, waits for them and reports how they ended, and shows, requeues and
// drops items, through the coordinator's queue API.
//
// It reaches a Kubernetes API server only to mint a token, and only through
// the context named by --context of the file named by --kubeconfig; or, with
// --local, that of the local cluster of `runnel up`, from which it also takes
// the coordinator's CA and a port-forward to it.
package queuecli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"unicode"
	"unicode/utf8"

	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// Exit codes.
const (
	exitOK          = 0
	exitFailed      = 1 // an item failed, was dropped or refused, or a line was bad
	exitUsage       = 2
	exitUnreachable = 3 // the coordinator could not be reached or refused the caller
)

// Waits and limits of the commands.
const (
	busyBudget     = 2 * time.Minute // how long a request answered 503 is repeated
	minRetryAfter  = time.Second
	listPage       = 1000 // items asked per page of a listing
	defaultLimit   = 100  // items of `list`
	messageColumns = 200  // characters of a message shown
	maxPrinted     = 2000 // characters of any other line made of text from outside
)

// exitError ends a command with code after printing msg.
type exitError struct {
	code int
	msg  string
}

func (e *exitError) Error() string { return e.msg }

func usagef(format string, a ...any) error {
	return &exitError{exitUsage, fmt.Sprintf(format, a...)}
}

func unreachablef(format string, a ...any) error {
	return &exitError{exitUnreachable, fmt.Sprintf(format, a...)}
}

// clock is the time of the tool; every wait goes through Sleep or After.
type clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

func (realClock) Sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sys is what the tool touches of the world.
type sys struct {
	stdin          io.Reader
	stdout, stderr io.Writer
	getenv         func(string) string
	clock          clock
	// root is prepended to the pod's token path; "" outside tests.
	root     string
	readFile func(string) ([]byte, error)
	exists   func(string) bool
	// onBatch, when set, runs after each batch of a push (tests).
	onBatch func()
	// forwarder makes the port-forward of --local; tunnel is the one the
	// command opened, closed when it ends.
	forwarder func(*rest.Config) consolecli.Opener
	tunnel    *tunnel
}

// Main runs the tool with args (without the program's name) and returns
// its exit code. An interrupt (or SIGTERM) ends the command: a push prints
// what it pushed so far and exits 1.
func Main(args []string, stdin io.Reader, stdout, stderr io.Writer, env func(string) string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s := &sys{stdin: stdin, stdout: stdout, stderr: stderr, getenv: env, clock: realClock{},
		readFile: os.ReadFile, exists: fileExists, forwarder: newForwarder}
	return s.main(ctx, args)
}

func fileExists(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}

func isHelp(a string) bool {
	return a == "help" || a == "-h" || a == "-help" || a == "--help"
}

func (s *sys) main(ctx context.Context, args []string) int {
	if len(args) == 0 {
		fmt.Fprint(s.stderr, usage())
		return exitUsage
	}
	if isHelp(args[0]) {
		fmt.Fprint(s.stdout, usage())
		return exitOK
	}
	if args[0] != "queue" {
		fmt.Fprintf(s.stderr, "runnel: unknown command %q\n\n%s", args[0], usage())
		return exitUsage
	}
	if len(args) == 1 {
		fmt.Fprint(s.stderr, usage())
		return exitUsage
	}
	if isHelp(args[1]) {
		fmt.Fprint(s.stdout, usage())
		return exitOK
	}
	var run func(context.Context, []string) error
	switch args[1] {
	case "push":
		run = s.pushCmd
	case "stats":
		run = s.statsCmd
	case "list":
		run = s.listCmd
	case "requeue":
		run = s.requeueCmd
	case "drop":
		run = s.dropCmd
	default:
		fmt.Fprintf(s.stderr, "runnel: unknown command \"queue %s\"\n\n%s", args[1], usage())
		return exitUsage
	}
	defer func() {
		if s.tunnel != nil {
			s.tunnel.close()
		}
	}()
	err := run(ctx, args[2:])
	if err != nil && !errors.Is(err, errHelp) && ctx.Err() != nil {
		fmt.Fprintln(s.stderr, "runnel: interrupted")
		return exitFailed
	}
	return s.exit(err)
}

// errHelp ends a command that was asked for help.
var errHelp = errors.New("help")

// exit prints err and returns its exit code.
func (s *sys) exit(err error) int {
	if err == nil {
		return exitOK
	}
	if errors.Is(err, errHelp) {
		fmt.Fprint(s.stdout, usage())
		return exitOK
	}
	var ee *exitError
	if !errors.As(err, &ee) {
		ee = &exitError{exitUnreachable, err.Error()}
	}
	if ee.msg != "" {
		fmt.Fprintf(s.stderr, "runnel: %s\n", clean(ee.msg, maxPrinted))
	}
	if ee.code == exitUsage {
		fmt.Fprintln(s.stderr, "Run 'runnel help' for usage.")
	}
	return ee.code
}

// parse parses args with fs, flags and positional arguments in any order,
// and returns the positional ones.
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	fs.SetOutput(io.Discard)
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, errHelp
			}
			return nil, usagef("%v", err)
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return pos, nil
		}
		pos = append(pos, rest[0])
		args = rest[1:]
	}
}

// command is a parsed command line: its connection and its queue.
type command struct {
	t     *target
	queue string
	cl    *queueapi.Client
}

// connectTo connects to the queue q with the connection flags cf.
func (s *sys) connectTo(ctx context.Context, cf *connFlags, q string, rest []string) (*command, []string, error) {
	t, err := s.resolve(ctx, cf)
	if err != nil {
		return nil, nil, err
	}
	hc := t.http
	if hc == nil {
		hc = queueapi.HTTPClient(t.tlsConfig)
	}
	cl := queueapi.NewClientWith(hc, t.baseURL, t.namespace, q, t.token)
	return &command{t: t, queue: q, cl: cl}, rest, nil
}

// callError is the error of a call that failed for the whole command.
func (c *command) callError(err error) error {
	switch {
	case errors.Is(err, queueapi.ErrNoQueue):
		return unreachablef("there is no queue %q in the namespace %q: check the queue's name and namespace", c.queue, c.t.namespace)
	case errors.Is(err, queueapi.ErrForbidden):
		return unreachablef("not allowed on the queue %s/%s: the token's service account needs the role %s (push, stats, list) or %s (also requeue, drop) bound in the namespace %q",
			c.t.namespace, c.queue, names.QueuePusherRole, names.QueueAdminRole, c.t.namespace)
	case errors.Is(err, queueapi.ErrUnauthenticated):
		return unreachablef("the coordinator did not accept the token (it must be a service account's token for the audience %s): %v", names.TokenAudience, err)
	case errors.Is(err, queueapi.ErrBusy):
		return unreachablef("the coordinator at %s stayed busy for %v; try again later", c.t.baseURL, busyBudget)
	}
	return unreachablef("the coordinator at %s: %v", c.t.baseURL, err)
}

// retryBusy calls f again while it answers busy, after the time it asks
// for, for up to busyBudget.
func retryBusy[T any](ctx context.Context, clk clock, f func() (T, error)) (T, error) {
	start := clk.Now()
	for {
		v, err := f()
		var be *queueapi.BusyError
		if !errors.As(err, &be) {
			return v, err
		}
		wait := max(be.RetryAfter, minRetryAfter)
		if clk.Now().Add(wait).Sub(start) > busyBudget {
			return v, err
		}
		if err := clk.Sleep(ctx, wait); err != nil {
			return v, err
		}
	}
}

// listAll returns every item in state st, page after page, up to limit (0:
// no limit).
func (s *sys) listAll(ctx context.Context, c *command, st queue.State, limit int) ([]queueapi.ItemView, error) {
	var all []queueapi.ItemView
	after := ""
	for {
		n := listPage
		if limit > 0 {
			n = min(n, limit-len(all))
		}
		type page struct {
			items []queueapi.ItemView
			next  string
		}
		p, err := retryBusy(ctx, s.clock, func() (page, error) {
			items, next, err := c.cl.List(ctx, st, after, n)
			return page{items, next}, err
		})
		if err != nil {
			return nil, c.callError(err)
		}
		all = append(all, p.items...)
		if limit > 0 && len(all) >= limit {
			return all[:limit], nil
		}
		if p.next == "" {
			return all, nil
		}
		after = p.next
	}
}

func (s *sys) statsCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("stats", flag.ContinueOnError)
	var cf connFlags
	cf.register(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || pos[0] == "" {
		return usagef("queue stats: name the queue")
	}
	if len(pos) > 1 {
		return usagef("queue stats: unexpected %q", pos[1])
	}
	c, _, err := s.connectTo(ctx, &cf, pos[0], nil)
	if err != nil {
		return err
	}
	st, err := retryBusy(ctx, s.clock, func() (queue.Stats, error) { return c.cl.Stats(ctx) })
	if err != nil {
		return c.callError(err)
	}
	oldest := "-"
	if !st.OldestWaiting.IsZero() {
		oldest = s.clock.Now().Sub(st.OldestWaiting).Round(time.Second).String()
	}
	fmt.Fprintf(s.stdout, "waiting   %d\nretrying  %d\nrunning   %d\ndone      %d\nfailed    %d\ndropped   %d\noldest waiting  %s\n",
		st.Waiting, st.Retrying, st.Running, st.Done, st.Failed, st.Dropped, oldest)
	return nil
}

// states are the states `list` takes.
var states = []queue.State{queue.StateWaiting, queue.StateRetrying, queue.StateRunning, queue.StateDone, queue.StateFailed, queue.StateDropped}

func (s *sys) listCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	state := fs.String("state", "", "")
	limit := fs.Int("limit", defaultLimit, "")
	var cf connFlags
	cf.register(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || pos[0] == "" {
		return usagef("queue list: name the queue")
	}
	if len(pos) > 1 {
		return usagef("queue list: unexpected %q", pos[1])
	}
	st := queue.State(*state)
	known := false
	for _, k := range states {
		known = known || k == st
	}
	if !known {
		return usagef("queue list: --state is required, one of waiting, retrying, running, done, failed, dropped")
	}
	if *limit < 1 {
		return usagef("queue list: --limit must be at least 1")
	}
	c, _, err := s.connectTo(ctx, &cf, pos[0], nil)
	if err != nil {
		return err
	}
	items, err := s.listAll(ctx, c, st, *limit)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(s.stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tKEY\tSTATE\tTRIES\tMESSAGE")
	for _, it := range items {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\n", clean(it.ID, messageColumns), clean(it.Key, messageColumns),
			clean(string(it.State), messageColumns), tries(it), clean(it.Message, messageColumns))
	}
	return tw.Flush()
}

// tries is the attempts of an item since it was pushed or requeued.
func tries(it queueapi.ItemView) int {
	if it.Try > 0 {
		return it.Try
	}
	return it.Attempt
}

// clean makes text from outside the tool (a message, a key, an error's
// text) safe to print: every rune that is not printable (C0, DEL, C1) and
// every bidirectional control is escaped as \xNN or \uNNNN, runs of white
// space become one space, and the result is cut to at most n characters,
// never inside a rune or an escape. Ordinary non-ASCII text is kept.
func clean(text string, n int) string {
	var b strings.Builder
	count, space := 0, false
	for _, r := range text {
		if unicode.IsSpace(r) {
			space = true
			continue
		}
		tok := string(r)
		if isBidi(r) || !unicode.IsPrint(r) {
			tok = escapeRune(r)
		}
		if space && count > 0 {
			if count+1 > n {
				break
			}
			b.WriteByte(' ')
			count++
		}
		space = false
		w := utf8.RuneCountInString(tok)
		if count+w > n {
			break
		}
		b.WriteString(tok)
		count += w
	}
	return b.String()
}

// isBidi reports whether r is a bidirectional control.
func isBidi(r rune) bool {
	return (r >= 0x202a && r <= 0x202e) || (r >= 0x2066 && r <= 0x2069) || r == 0x200e || r == 0x200f || r == 0x061c
}

func escapeRune(r rune) string {
	switch {
	case r < 0x80:
		return fmt.Sprintf("\\x%02x", r)
	case r <= 0xffff:
		return fmt.Sprintf("\\u%04x", r)
	}
	return fmt.Sprintf("\\U%08x", r)
}

func (s *sys) requeueCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("requeue", flag.ContinueOnError)
	allFailed := fs.Bool("all-failed", false, "")
	var cf connFlags
	cf.register(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || pos[0] == "" {
		return usagef("queue requeue: name the queue")
	}
	ids := pos[1:]
	if *allFailed == (len(ids) > 0) {
		return usagef("queue requeue: give item ids or --all-failed, not both")
	}
	c, _, err := s.connectTo(ctx, &cf, pos[0], nil)
	if err != nil {
		return err
	}
	if *allFailed {
		items, err := s.listAll(ctx, c, queue.StateFailed, 0)
		if err != nil {
			return err
		}
		for _, it := range items {
			ids = append(ids, it.ID)
		}
	}
	return s.eachItem(ctx, c, "requeue", "requeued", ids, c.cl.Requeue)
}

func (s *sys) dropCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("drop", flag.ContinueOnError)
	var cf connFlags
	cf.register(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || pos[0] == "" {
		return usagef("queue drop: name the queue")
	}
	if len(pos) == 1 {
		return usagef("queue drop: give the ids of the items to drop")
	}
	c, _, err := s.connectTo(ctx, &cf, pos[0], nil)
	if err != nil {
		return err
	}
	return s.eachItem(ctx, c, "drop", "dropped", pos[1:], c.cl.Drop)
}

// eachItem calls op on every id and reports how many it did and each
// refusal; an id refused makes the exit code 1.
func (s *sys) eachItem(ctx context.Context, c *command, verb, done string, ids []string, op func(context.Context, string) error) error {
	n, refused := 0, 0
	for _, id := range ids {
		why, err := s.oneItem(ctx, c, verb, id, op)
		if err != nil {
			fmt.Fprintf(s.stdout, "%s %d\n", done, n)
			return err
		}
		if why != "" {
			refused++
			fmt.Fprintf(s.stderr, "%s: %s\n", clean(id, messageColumns), why)
			continue
		}
		n++
	}
	fmt.Fprintf(s.stdout, "%s %d\n", done, n)
	if refused > 0 {
		return &exitError{code: exitFailed}
	}
	return nil
}

// oneItem calls op on id and returns why it was refused ("" when it was
// not), or an error that ends the command.
func (s *sys) oneItem(ctx context.Context, c *command, verb, id string, op func(context.Context, string) error) (string, error) {
	if !queue.ValidID(id) {
		hint := "--state STATE"
		if verb == "requeue" {
			hint = "--state failed (or use --all-failed)"
		}
		return "not an item id; ids are shown by: runnel queue list " + clean(c.queue, messageColumns) + " " + hint, nil
	}
	call := func() (struct{}, error) { return struct{}{}, op(ctx, id) }
	_, err := retryBusy(ctx, s.clock, call)
	if errors.Is(err, queue.ErrConflict) {
		_, err = retryBusy(ctx, s.clock, call)
	}
	switch {
	case err == nil:
		return "", nil
	case errors.Is(err, queue.ErrConflict):
		return "it changed meanwhile, twice; try again", nil
	case errors.Is(err, queue.ErrWrongState):
		return "cannot " + verb + " in its current state", nil
	case errors.Is(err, queue.ErrNoItem):
		return "no such item", nil
	case errors.Is(err, queueapi.ErrBusy):
		return fmt.Sprintf("busy for %v (an item whose old record is being cleaned up answers busy for a while); try again later", busyBudget), nil
	}
	return "", c.callError(err)
}

// usage is the text of `runnel help`.
func usage() string {
	return fmt.Sprintf(`runnel pushes work to a Runnel queue and follows it.

Usage:
  runnel queue push <queue> -f <file|-> [--param NAME] [--key-field FIELD | --no-keys] [--wait] [--wait-timeout D]
  runnel queue stats <queue>
  runnel queue list <queue> --state STATE [--limit N]     (--state is required)
  runnel queue requeue <queue> (<id>... | --all-failed)
  runnel queue drop <queue> <id>...
  runnel help

push: each line of the file (- for standard input) becomes one item.
  Without --param a line is a JSON object: the item's params. Empty lines,
  lines longer than 64 KiB and lines that are not valid are bad lines: each
  is reported with its number and skipped, and the other lines are pushed.
  An item's key is the SHA-256 of its line, so pushing the same file again
  queues nothing new. Items are sent at most %d to a request, and a
  partial batch as soon as no line has come for a second (a slow stream's
  items are not held back). The summary line counts lines: a line repeated
  in the file counts each time, as created or already there.
  -f FILE             the file of items; - reads standard input
  --param NAME        a line is plain text, the value of the parameter NAME
  --key-field FIELD   take the key from the top-level field FIELD of each
                      line (a string or a number); not with --param
  --no-keys           no key from the line: each line gets a random key
                      (nokey-…) for this run only, so retries inside one
                      run never make a second item, but running the
                      command again makes new items and repeats the work
  --wait              then wait until the queue has nothing waiting,
                      retrying or running, and report how the items of this
                      push ended. The report counts items: lines repeated in
                      the file are one item. The whole queue must be idle:
                      items pushed by others keep the wait going, and a
                      paused queue (maxConcurrent: 0) with waiting items
                      waits until --wait-timeout. A coordinator that
                      cannot be reached, or refuses a token that can be
                      renewed (--token-file, the pod's, a minted one), is
                      asked again every 2 s, growing to 30 s, until it
                      answers or --wait-timeout passes; a refused
                      %s ends the wait. The items keep
                      running meanwhile. --wait remembers every item of
                      the push (its id, key and first answer), so its
                      memory grows with the push
  --wait-timeout D    stop waiting after D (for example 30m), report what is
                      known and exit 1; 0, the default, waits as long as it
                      takes

stats: the queue's counts by state and the age of its oldest waiting item.

list: the items in one state, with their id, key, state, tries and message.
  --state STATE       required: waiting, retrying, running, done, failed or
                      dropped
  --limit N           at most N items (default %d)

requeue: queues failed or dropped items again; --all-failed requeues every
  failed item. Both take item ids (32 hex characters), the first column
  of list and of the --wait report.

drop: removes items that are not running.

Connection (every command):
  Inside a pipeline's pod no connection flag is needed: the tool uses the
  token the pod has for the coordinator, and the pod's namespace unless
  --namespace names another.
  From a workstation:
  --coordinator URL   the coordinator's queue API, for example
                      https://localhost:%d through a port forward to the
                      coordinator's port %d
  --ca-file F         the CA bundle of the coordinator's certificate; an
                      https URL without it trusts the system's roots. A
                      plain http URL off this machine sends the token
                      unencrypted (the tool warns)
  --server-name NAME  the name in the coordinator's certificate, when it is
                      not the URL's host
  --namespace NS      the queue's namespace (required outside a pod)
  --token-file F      a token for the audience %s, read
                      again for every request (or the variable
                      %s holds the token)
  --kubeconfig F --context C --service-account SA
                      mint short-lived tokens for the service account SA of
                      --namespace through the context C of the file F. Only
                      that file and that context are used, and both must be
                      named; this needs the right to create that account's
                      tokens. The coordinator's address and CA are not taken
                      from the cluster: give --coordinator and --ca-file too.
  --local --service-account SA
                      the local cluster of runnel up: its coordinator,
                      through a port forward the tool opens itself, and
                      tokens minted for the service account SA of
                      --namespace. You make that account and give it a role
                      yourself. Of the other flags here only --namespace
                      goes with it
  The token's service account needs the role %s (push,
  stats, list) or %s (also requeue and drop) in the
  queue's namespace.

Exit codes:
  0  all went well
  1  an item failed, was dropped or was refused, or a line was bad; or,
     with --local, there is no local cluster or its kubeconfig was refused
  2  the command line is wrong
  3  the coordinator could not be reached, or refused the caller
`, queue.MaxPushItems, envQueueToken, defaultLimit, names.APIPort, names.APIPort, names.TokenAudience, envQueueToken,
		names.QueuePusherRole, names.QueueAdminRole)
}
