// Package runscli is `runnel runs`: it lists runs, shows one and prints a
// node's log, over the console's API (internal/console/api, runs.go): the
// run history, with the live Runs of Kubernetes laid over it, so a run is
// found after its Run, its pods and its environment are gone. It reaches
// the console as `runnel console` and `runnel mcp` do: a port-forward to
// the console's pod and the bearer token of its Secret, read with the
// user's kubeconfig and never printed.
package runscli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/local"
)

const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

// Bounds of a request to the console.
const (
	requestTimeout = 60 * time.Second // one request but a followed log
	connectTimeout = 30 * time.Second // reading the token and opening the port-forward
	maxAnswer      = 64 << 20         // bytes of an answer read
	allPage        = 1000             // log lines per page of --all (the API's most)
	maxRunsLimit   = 500              // runs per page at most (the API's cap)
	maxLogLine     = 1 << 20          // the longest line of a followed log
)

const usage = `runnel runs lists runs, shows one and prints a node's log, from the console's
run history (every run, ended or live, its environment removed or not) with
the live Runs laid over it. It reaches the console with your kubeconfig, or
with --local the cluster of runnel up, as runnel console does.

  runnel runs list [--project P] [--env E] [--pipeline X] [--phase PH]...
      [--label key=value]... [--started-by VIA] [--search TEXT]
      [--from TIME] [--to TIME] [--limit N] [--cursor C] [-o table|json]
  runnel runs get RUN --project P --env E [-o text|json]
  runnel runs logs RUN --project P --env E --node N [--attempt A] [--slot S]
      [--tail N | --after SEQ [--limit N] | --all [--after SEQ] | --follow]

RUN is a run's name or UID; a name is the newest run of that name in the
environment. list prints the newest runs first, 50 a page (--limit up to 500),
and on stderr the --cursor of the next page. A phase is pending, running,
succeeded, failed or cancelled; TIME is RFC 3339. logs prints the last lines
(--tail, default 200) of the node's latest attempt (or --attempt), from its
pod while it has one, else from the history; --after and --limit page the
attempt's log from the history (the next --after on stderr), --all prints
all of it, --follow follows a live pod's log.

Flags:
`

// stringList is a repeatable flag.
type stringList []string

func (l *stringList) String() string     { return strings.Join(*l, ",") }
func (l *stringList) Set(v string) error { *l = append(*l, v); return nil }

type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return &usageError{fmt.Sprintf(format, a...)} }

// options are the flags of every subcommand; each uses its own.
type options struct {
	cluster                           local.ClusterFlags
	project, env, pipeline, startedBy string
	search, from, to, cursor, output  string
	node, slot                        string
	phases, labels                    stringList
	limit, tail, attempt              int
	after                             int64
	all, follow                       bool
	set                               map[string]bool // the flags given
}

func flags(o *options) *flag.FlagSet {
	fs := flag.NewFlagSet("runnel runs", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o.cluster.Register(fs)
	fs.StringVar(&o.project, "project", "", "the project (list: only its runs)")
	fs.StringVar(&o.env, "env", "", "the environment (list: only its runs)")
	fs.StringVar(&o.pipeline, "pipeline", "", "list: only the runs of this pipeline")
	fs.Var(&o.phases, "phase", "list: only runs in this phase (repeat, or comma-separated)")
	fs.Var(&o.labels, "label", "list: only runs with this label, key=value or key (repeat; all must match)")
	fs.StringVar(&o.startedBy, "started-by", "", "list: only runs started this way: console, mcp, cli, queue, run, cron or kubectl")
	fs.StringVar(&o.search, "search", "", "list: only runs whose name or pipeline contains this text, or of this UID")
	fs.StringVar(&o.from, "from", "", "list: only runs created at or after this time (RFC 3339)")
	fs.StringVar(&o.to, "to", "", "list: only runs created before this time (RFC 3339)")
	fs.StringVar(&o.cursor, "cursor", "", "list: the page after the one that printed this cursor")
	fs.StringVar(&o.output, "output", "", "list: table or json; get: text or json")
	fs.StringVar(&o.output, "o", "", "short for --output")
	fs.StringVar(&o.node, "node", "", "logs: the node's id (required)")
	fs.StringVar(&o.slot, "slot", "", "logs: a parallel node's replica slot")
	fs.IntVar(&o.limit, "limit", 0, "list: runs per page, 1 to 500 (default 50); logs: lines per page of the history, 1 to 1000 (default 500)")
	fs.IntVar(&o.tail, "tail", 0, "logs: how many of the last lines (default 200)")
	fs.IntVar(&o.attempt, "attempt", -1, "logs: the node's attempt, 1 for the first (default: its latest)")
	fs.Int64Var(&o.after, "after", 0, "logs: the lines after this sequence number, from the history")
	fs.BoolVar(&o.all, "all", false, "logs: the attempt's whole log, from the history")
	fs.BoolVar(&o.follow, "follow", false, "logs: follow a live pod's log until it ends")
	fs.BoolVar(&o.follow, "f", false, "short for --follow")
	return fs
}

// Main runs `runnel runs args…` and returns the exit code.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return exitCode(run(ctx, args, connect, stdout, stderr), stdout, stderr)
}

// exitCode reports err (a usage error, help, or a failure) and returns
// the exit code.
func exitCode(err error, stdout, stderr io.Writer) int {
	var ue *usageError
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, usage)
		var o options
		fs := flags(&o)
		fs.SetOutput(stdout)
		fs.PrintDefaults()
		return exitOK
	case errors.As(err, &ue):
		fmt.Fprintf(stderr, "runnel runs: %s\nRun 'runnel runs --help' for usage.\n", ue.msg)
		return exitUsage
	case err != nil:
		fmt.Fprintf(stderr, "runnel runs: %v\n", err)
		return exitFailed
	}
	return exitOK
}

// connectFunc reaches the console: a client and the function that closes
// the connection.
type connectFunc func(ctx context.Context, o *options, stderr io.Writer) (*Client, func(), error)

// connect opens a port-forward to the console of the cluster o
// names, with its token; it says which context on stderr.
func connect(ctx context.Context, o *options, stderr io.Writer) (*Client, func(), error) {
	consolecli.QuietClientGo()
	target, err := o.cluster.Target()
	if err != nil {
		return nil, nil, err
	}
	fmt.Fprintf(stderr, "Context %s (cluster %s)\n", target.Name, target.Server)
	cfg, err := target.RESTConfig()
	if err != nil {
		return nil, nil, err
	}
	cfg.WarningHandler = rest.NoWarnings{}
	cctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	tok, err := consolecli.ReadToken(cctx, cfg, target.Local)
	if err != nil {
		return nil, nil, err
	}
	fw, err := (&consolecli.KubeForwarder{Config: cfg, Local: target.Local}).Open(cctx)
	if err != nil {
		return nil, nil, err
	}
	return &Client{Base: "http://" + fw.Addr, Token: tok, HTTP: &http.Client{}}, fw.Stop, nil
}

func run(ctx context.Context, args []string, conn connectFunc, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usagef("give a command: list, get or logs")
	}
	cmd, args := args[0], args[1:]
	switch cmd {
	case "help", "-h", "-help", "--help":
		return flag.ErrHelp
	case "list", "get", "logs":
	default:
		if strings.HasPrefix(cmd, "-") {
			return usagef("give a command first: list, get or logs")
		}
		return usagef("unknown command %q", "runs "+cmd)
	}
	o := options{set: map[string]bool{}}
	fs := flags(&o)
	// RUN may come before the flags or after them.
	var rest []string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		rest, args = append(rest, args[0]), args[1:]
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usagef("%v", err)
	}
	if err := o.cluster.Check(); err != nil {
		return usagef("%v", err)
	}
	fs.Visit(func(f *flag.Flag) { o.set[f.Name] = true })
	rest = append(rest, fs.Args()...)

	var do func(c *Client) error
	switch cmd {
	case "list":
		if len(rest) > 0 {
			return usagef("unexpected argument %q", rest[0])
		}
		q, err := o.listQuery()
		if err != nil {
			return err
		}
		do = func(c *Client) error { return list(ctx, c, q, o.output, stdout, stderr) }
	default:
		if len(rest) == 0 {
			return usagef("%s needs the run's name or UID", cmd)
		}
		if len(rest) > 1 {
			return usagef("unexpected argument %q", rest[1])
		}
		if o.project == "" || o.env == "" {
			return usagef("%s needs --project and --env", cmd)
		}
		path := "/api/envs/" + url.PathEscape(o.project) + "/" + url.PathEscape(o.env) + "/runs/" + url.PathEscape(rest[0])
		if cmd == "get" {
			if o.output != "" && o.output != "text" && o.output != "json" {
				return usagef("--output %q: give text or json", o.output)
			}
			do = func(c *Client) error { return get(ctx, c, path, o.output == "json", stdout, stderr) }
			break
		}
		lr, err := o.logsRequest()
		if err != nil {
			return err
		}
		do = func(c *Client) error { return logs(ctx, c, path+"/logs", lr, stdout, stderr) }
	}
	c, stop, err := conn(ctx, &o, stderr)
	if err != nil {
		return err
	}
	defer stop()
	return do(c)
}

// listQuery is the query of GET /api/runs the list flags ask for.
func (o *options) listQuery() (url.Values, error) {
	q := url.Values{}
	for k, v := range map[string]string{"project": o.project, "env": o.env, "pipeline": o.pipeline,
		"startedBy": o.startedBy, "q": o.search, "cursor": o.cursor} {
		if v != "" {
			q.Set(k, v)
		}
	}
	if len(o.phases) > 0 {
		q.Set("phase", strings.Join(o.phases, ","))
	}
	for _, l := range o.labels {
		q.Add("label", l)
	}
	for _, p := range []struct{ name, v string }{{"from", o.from}, {"to", o.to}} {
		if p.v == "" {
			continue
		}
		if _, err := time.Parse(time.RFC3339Nano, p.v); err != nil {
			return nil, usagef("--%s %q is not an RFC 3339 time (as 2026-12-10T09:00:00Z)", p.name, p.v)
		}
		q.Set(p.name, p.v)
	}
	if o.set["limit"] {
		if o.limit < 1 || o.limit > maxRunsLimit {
			return nil, usagef("--limit %d: give 1 to %d", o.limit, maxRunsLimit)
		}
		q.Set("limit", strconv.Itoa(o.limit))
	}
	if o.output != "" && o.output != "table" && o.output != "json" {
		return nil, usagef("--output %q: give table or json", o.output)
	}
	return q, nil
}

// --- the console's API ---

// Client calls the console's API at Base (http://host:port, the forward)
// with its bearer Token.
type Client struct {
	Base  string
	Token string
	HTTP  *http.Client
}

// apiError is an answer of the console that is not a success.
type apiError struct {
	code int
	msg  string
}

func (e *apiError) Error() string { return fmt.Sprintf("%s (HTTP %d)", e.msg, e.code) }

// open sends GET path asking for accept and returns the answer of a
// success; the caller closes its body.
func (c *Client) open(ctx context.Context, path, accept string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Accept", accept)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("the console: %w", err)
	}
	if resp.StatusCode/100 == 2 {
		return resp, nil
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var e struct {
		Error string `json:"error"`
	}
	msg := strings.TrimSpace(string(b))
	if json.Unmarshal(b, &e) == nil && e.Error != "" {
		msg = e.Error
	}
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	return nil, &apiError{code: resp.StatusCode, msg: msg}
}

// get sends GET path and returns the answer's media type and body.
func (c *Client) get(ctx context.Context, path, accept string) (string, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	resp, err := c.open(ctx, path, accept)
	if err != nil {
		return "", nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err != nil {
		return "", nil, fmt.Errorf("reading the console's answer: %w", err)
	}
	if len(b) > maxAnswer {
		return "", nil, fmt.Errorf("the console answered more than %d bytes", maxAnswer)
	}
	return resp.Header.Get("Content-Type"), b, nil
}

func isJSON(ctype string) bool { return strings.HasPrefix(ctype, "application/json") }

// --- list ---

type startedBy struct {
	Via       string `json:"via"`
	Queue     string `json:"queue"`
	Item      string `json:"item"`
	ParentRun string `json:"parentRun"`
	Schedule  string `json:"schedule"`
}

func (s startedBy) String() string {
	switch {
	case s.Queue != "":
		return s.Via + " " + s.Queue
	case s.ParentRun != "":
		return s.Via + " " + s.ParentRun
	case s.Schedule != "":
		return s.Via + " " + s.Schedule
	case s.Via == "":
		return "-"
	}
	return s.Via
}

type runRow struct {
	Name        string     `json:"name"`
	Project     string     `json:"project"`
	Environment string     `json:"environment"`
	Pipeline    string     `json:"pipeline"`
	Phase       string     `json:"phase"`
	StartedBy   startedBy  `json:"startedBy"`
	CreatedAt   *time.Time `json:"createdAt"`
	StartedAt   *time.Time `json:"startedAt"`
	EndedAt     *time.Time `json:"endedAt"`
	Nodes       int        `json:"nodes"`
	NodesDone   int        `json:"nodesDone"`
	Live        bool       `json:"live"`
}

func list(ctx context.Context, c *Client, q url.Values, output string, stdout, stderr io.Writer) error {
	path := "/api/runs"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	_, body, err := c.get(ctx, path, "application/json")
	if err != nil {
		return err
	}
	var page struct {
		Runs     []runRow `json:"runs"`
		Next     string   `json:"next"`
		Degraded bool     `json:"degraded"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return fmt.Errorf("reading the console's runs: %w", err)
	}
	if output == "json" {
		_, err := stdout.Write(append(indent(body), '\n'))
		return err
	}
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tPROJECT\tENV\tPIPELINE\tPHASE\tSTARTED BY\tCREATED\tDURATION\tNODES")
	for _, r := range page.Runs {
		phase := r.Phase
		if r.Live {
			phase += " (live)"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d/%d\n", clean(r.Name), clean(or(r.Project)), clean(or(r.Environment)),
			clean(r.Pipeline), clean(phase), clean(r.StartedBy.String()), when(r.CreatedAt), took(r.StartedAt, r.EndedAt), r.NodesDone, r.Nodes)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if page.Degraded {
		fmt.Fprintln(stderr, "warning: the run history could not be read: only live Runs are listed")
	}
	if page.Next != "" {
		fmt.Fprintf(stderr, "more: add --cursor %s for the next page\n", page.Next)
	}
	return nil
}

// indent is the JSON b indented, or b when it is not JSON.
func indent(b []byte) []byte {
	var v any
	if json.Unmarshal(b, &v) != nil {
		return b
	}
	out, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return b
	}
	return out
}

func or(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func when(t *time.Time) string {
	if t == nil || t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

// took is the time from start to end, or to now while not ended.
func took(start, end *time.Time) string {
	if start == nil || start.IsZero() {
		return "-"
	}
	e := time.Now()
	if end != nil && !end.IsZero() {
		e = *end
	}
	return e.Sub(*start).Round(time.Second).String()
}

// --- get ---

type nodeFailure struct {
	Attempt  int32  `json:"attempt"`
	ExitCode int32  `json:"exitCode"`
	Reason   string `json:"reason"`
	Message  string `json:"message"`
}

type runDetail struct {
	runRow
	UID          string `json:"uid"`
	Namespace    string `json:"namespace"`
	Message      string `json:"message"`
	Summary      string `json:"summary"`
	FailureClass string `json:"failureClass"`
	FailedNode   string `json:"failedNode"`
	Bytes        int64  `json:"bytes"`
	Degraded     bool   `json:"degraded"`
	Nodes        []struct {
		ID          string       `json:"id"`
		Phase       string       `json:"phase"`
		Attempt     int32        `json:"attempt"`
		Restarts    int32        `json:"restarts"`
		LastFailure *nodeFailure `json:"lastFailure"`
		Ports       []struct {
			Bytes int64 `json:"bytes"`
		} `json:"ports"`
		Metrics map[string]float64 `json:"metrics"`
	} `json:"nodes"`
}

func get(ctx context.Context, c *Client, path string, asJSON bool, stdout, stderr io.Writer) error {
	_, body, err := c.get(ctx, path, "application/json")
	if err != nil {
		return err
	}
	if asJSON {
		_, err := stdout.Write(append(indent(body), '\n'))
		return err
	}
	var d runDetail
	if err := json.Unmarshal(body, &d); err != nil {
		return fmt.Errorf("reading the console's run: %w", err)
	}
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	phase := d.Phase
	if d.Live {
		phase += " (live)"
	}
	row := func(k, v string) {
		if v != "" {
			fmt.Fprintf(tw, "%s\t%s\n", k, clean(v))
		}
	}
	row("Run", fmt.Sprintf("%s (uid %s)", d.Name, d.UID))
	row("Environment", fmt.Sprintf("%s/%s (namespace %s)", or(d.Project), or(d.Environment), or(d.Namespace)))
	row("Pipeline", d.Pipeline)
	row("Phase", phase)
	row("Message", d.Message)
	if d.FailureClass != "" {
		row("Failure", d.FailureClass+" at node "+or(d.FailedNode))
	}
	row("Summary", d.Summary)
	row("Started by", d.StartedBy.String())
	row("Created", when(d.CreatedAt))
	row("Started", when(d.StartedAt))
	row("Ended", when(d.EndedAt))
	row("Took", took(d.StartedAt, d.EndedAt))
	row("Bytes", size(d.Bytes))
	fmt.Fprintln(tw)
	fmt.Fprintln(tw, "NODE\tPHASE\tATTEMPT\tRESTARTS\tBYTES\tMETRICS\tLAST FAILURE")
	for _, n := range d.Nodes {
		var bytes int64
		for _, p := range n.Ports {
			bytes += p.Bytes
		}
		var metrics []string
		for k, v := range n.Metrics {
			metrics = append(metrics, k+"="+strconv.FormatFloat(v, 'f', -1, 64))
		}
		slices.Sort(metrics)
		failure := "-"
		if f := n.LastFailure; f != nil {
			failure = fmt.Sprintf("attempt %d: exit %d %s: %s", f.Attempt, f.ExitCode, f.Reason, f.Message)
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%s\t%s\t%s\n", clean(n.ID), clean(n.Phase), n.Attempt, n.Restarts, size(bytes),
			clean(or(strings.Join(metrics, ","))), clean(failure))
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if d.Degraded {
		fmt.Fprintln(stderr, "warning: the run history could not be read: this is the live Run alone")
	}
	return nil
}

// size is n bytes in binary units.
func size(n int64) string {
	const unit = 1024
	if n < unit {
		return strconv.FormatInt(n, 10) + " B"
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit && exp < 5; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// --- logs ---

// logsRequest is what the logs flags ask for.
type logsRequest struct {
	query  url.Values // node, attempt, slot
	tail   int
	paging bool  // --after or --limit: one page
	all    bool  // --all: every page
	after  int64 // where a page (or --all) starts
	limit  int
	follow bool
}

func (o *options) logsRequest() (logsRequest, error) {
	if o.node == "" {
		return logsRequest{}, usagef("logs needs --node")
	}
	lr := logsRequest{query: url.Values{"node": {o.node}}, tail: o.tail, all: o.all, after: o.after, limit: o.limit,
		follow: o.follow, paging: o.set["after"] || o.set["limit"]}
	if o.attempt >= 0 {
		lr.query.Set("attempt", strconv.Itoa(o.attempt))
	}
	if o.slot != "" {
		lr.query.Set("slot", o.slot)
	}
	switch {
	case o.after < 0:
		return lr, usagef("--after %d is below 0", o.after)
	case o.set["tail"] && o.tail < 1:
		return lr, usagef("--tail %d is below 1", o.tail)
	case o.set["limit"] && (o.limit < 1 || o.limit > allPage):
		return lr, usagef("--limit %d: give 1 to %d", o.limit, allPage)
	case o.all && (o.set["tail"] || o.set["limit"] || o.follow):
		return lr, usagef("--all prints the whole log: not with --tail, --limit or --follow")
	case o.set["tail"] && lr.paging:
		return lr, usagef("--tail prints the last lines: not with --after or --limit, which page from the first")
	case o.follow && lr.paging:
		return lr, usagef("--follow follows a live pod's log: not with --after or --limit")
	}
	if lr.all {
		lr.paging = false
	}
	return lr, nil
}

// logPage is the console's JSON answer to a log read from the history.
type logPage struct {
	Lines []struct {
		Seq int64  `json:"seq"`
		Msg string `json:"msg"`
	} `json:"lines"`
	Next int64 `json:"next"`
}

func logs(ctx context.Context, c *Client, path string, lr logsRequest, stdout, stderr io.Writer) error {
	page := func(after int64, limit int) (*logPage, error) {
		q := cloneValues(lr.query)
		q.Set("after", strconv.FormatInt(after, 10))
		q.Set("limit", strconv.Itoa(limit))
		ctype, body, err := c.get(ctx, path+"?"+q.Encode(), "application/json")
		if err != nil {
			return nil, err
		}
		if !isJSON(ctype) {
			return nil, fmt.Errorf("the console answered a page of the log as %q, not JSON", ctype)
		}
		var p logPage
		if err := json.Unmarshal(body, &p); err != nil {
			return nil, fmt.Errorf("reading the console's log: %w", err)
		}
		return &p, nil
	}
	printPage := func(p *logPage) error {
		w := bufio.NewWriter(stdout)
		for _, l := range p.Lines {
			_, _ = w.WriteString(l.Msg)
			_ = w.WriteByte('\n')
		}
		return w.Flush()
	}
	switch {
	case lr.paging:
		limit := lr.limit
		if limit <= 0 {
			limit = 500
		}
		p, err := page(lr.after, limit)
		if err != nil {
			return err
		}
		if err := printPage(p); err != nil {
			return err
		}
		if len(p.Lines) >= limit {
			fmt.Fprintf(stderr, "more: add --after %d for the next page\n", p.Next)
		}
		return nil
	case lr.all:
		after := lr.after
		for {
			p, err := page(after, allPage)
			if err != nil {
				return err
			}
			if err := printPage(p); err != nil {
				return err
			}
			if len(p.Lines) < allPage || p.Next <= after {
				return nil
			}
			after = p.Next
		}
	}
	q := cloneValues(lr.query)
	if lr.tail > 0 {
		q.Set("tail", strconv.Itoa(lr.tail))
	}
	if lr.follow {
		q.Set("follow", "1")
		return follow(ctx, c, path+"?"+q.Encode(), stdout)
	}
	ctype, body, err := c.get(ctx, path+"?"+q.Encode(), "text/plain")
	if err != nil {
		return err
	}
	return printLog(ctype, body, stdout)
}

// printLog prints a log answer: text as it is, a JSON page its lines.
func printLog(ctype string, body []byte, stdout io.Writer) error {
	if !isJSON(ctype) {
		_, err := stdout.Write(body)
		return err
	}
	var p logPage
	if err := json.Unmarshal(body, &p); err != nil {
		return fmt.Errorf("reading the console's log: %w", err)
	}
	w := bufio.NewWriter(stdout)
	for _, l := range p.Lines {
		_, _ = w.WriteString(l.Msg)
		_ = w.WriteByte('\n')
	}
	return w.Flush()
}

// follow prints a followed log: the console's server-sent events (event
// line, then end) while the pod lives; any other answer (no pod: the log
// from the history) is printed as it is.
func follow(ctx context.Context, c *Client, path string, stdout io.Writer) error {
	resp, err := c.open(ctx, path, "text/event-stream")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	ctype := resp.Header.Get("Content-Type")
	if !strings.HasPrefix(ctype, "text/event-stream") {
		b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
		if err != nil {
			return err
		}
		return printLog(ctype, b, stdout)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), maxLogLine+64)
	event := ""
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data := strings.TrimPrefix(line, "data: ")
			switch event {
			case "line":
				if _, err := fmt.Fprintln(stdout, data); err != nil {
					return err
				}
			case "end":
				return nil
			case "error":
				return errors.New(data)
			}
		case line == "":
			event = ""
		}
	}
	if err := sc.Err(); err != nil && ctx.Err() == nil {
		return fmt.Errorf("following the log: %w", err)
	}
	return nil
}

func cloneValues(v url.Values) url.Values {
	out := make(url.Values, len(v))
	for k, vs := range v {
		out[k] = slices.Clone(vs)
	}
	return out
}

// clean is s fit for one cell of a table on a terminal: a newline, a tab
// or a carriage return becomes a space, any other control character (C0,
// DEL, C1: ESC among them, which starts a terminal's escape sequences)
// U+FFFD. Run messages and the rest are written by pipelines and people.
func clean(s string) string {
	if !strings.ContainsFunc(s, unicode.IsControl) {
		return s
	}
	return strings.Map(func(r rune) rune {
		switch {
		case r == '\n' || r == '\t' || r == '\r':
			return ' '
		case unicode.IsControl(r):
			return unicode.ReplacementChar
		}
		return r
	}, s)
}
