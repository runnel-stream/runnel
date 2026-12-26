// Package costcli is `runnel cost`: what the cluster's machines cost over
// a range, by project, environment, pipeline, queue, machine or line, from
// the console's API (internal/console/api, cost.go). The figures are an
// estimate from the prices an admin typed in the price list. It reaches
// the console as `runnel runs` does: a port-forward to the console's pod
// and the bearer token of its Secret, read with the user's kubeconfig and
// never printed.
package costcli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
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

// Bounds of a request to the console and of the range asked for.
const (
	requestTimeout = 60 * time.Second     // the request
	connectTimeout = 30 * time.Second     // reading the token and opening the port-forward
	maxAnswer      = 64 << 20             // bytes of an answer read
	maxSince       = 366 * 24 * time.Hour // the API's longest range
)

const usage = `runnel cost prints what the cluster's machines cost over the last --since,
one row per key of the grouping, from the console's cost history. The figures
are an estimate from the prices an admin typed in the price list: a machine's
price is split among the Runnel pods on it, the unreserved part included;
a machine kept for Runnel with no Runnel pod on it is overhead: idle, and
Runnel's own pods are overhead: system. AMOUNT reads "at least" in the total
when part of the time had no price (UNPRICED-HOURS); minutes the meter did
not record are counted on a last line. It reaches the console with your
kubeconfig, or with --local the cluster of runnel up, as runnel console does.

  runnel cost [--project P] [--environment E]
      [--by project|environment|pipeline|queue|machine|machineGroup|instanceType|line]
      [--since 24h] [-o table|json]

--since is a Go duration in hours, minutes or seconds (30m, 6h, 24h; a week
is 168h: there is no d), at most 8784h (366 days). The step follows it: up to
6h one bucket per 5 minutes, up to 168h per hour, else per day. --by
environment, pipeline or queue needs --project, as their names repeat across
projects. Without --by the rows are the lines project, system and idle.
-o json prints the console's answer as it is.

Flags:
`

type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return &usageError{fmt.Sprintf(format, a...)} }

// options are the flags.
type options struct {
	cluster          local.ClusterFlags
	project, env, by string
	output           string
	since            time.Duration
}

func flags(o *options) *flag.FlagSet {
	fs := flag.NewFlagSet("runnel cost", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o.cluster.Register(fs)
	fs.StringVar(&o.project, "project", "", "only this project's cost")
	fs.StringVar(&o.env, "environment", "", "only this environment's cost (in every project unless --project is given)")
	fs.StringVar(&o.env, "env", "", "short for --environment")
	fs.StringVar(&o.by, "by", "", "one row per project, environment, pipeline, queue, machine, machineGroup, instanceType or line (default line)")
	fs.DurationVar(&o.since, "since", 24*time.Hour, "the range: this long before now, in hours, minutes or seconds (at most 8784h)")
	fs.StringVar(&o.output, "output", "", "table or json")
	fs.StringVar(&o.output, "o", "", "short for --output")
	return fs
}

// groupings are the values of --by; byProject those that need --project.
var (
	groupings = []string{"project", "environment", "pipeline", "queue", "machine", "machineGroup", "instanceType", "line"}
	byProject = []string{"environment", "pipeline", "queue"}
)

// Main runs `runnel cost args…` and returns the exit code.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return exitCode(run(ctx, args, connect, time.Now, stdout, stderr), stdout, stderr)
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
		fmt.Fprintf(stderr, "runnel cost: %s\nRun 'runnel cost --help' for usage.\n", ue.msg)
		return exitUsage
	case err != nil:
		fmt.Fprintf(stderr, "runnel cost: %v\n", err)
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

func run(ctx context.Context, args []string, conn connectFunc, now func() time.Time, stdout, stderr io.Writer) error {
	if len(args) > 0 {
		switch args[0] {
		case "help", "-h", "-help", "--help":
			return flag.ErrHelp
		}
	}
	o := options{}
	fs := flags(&o)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usagef("%v", err)
	}
	if err := o.cluster.Check(); err != nil {
		return usagef("%v", err)
	}
	if fs.NArg() > 0 {
		return usagef("unexpected argument %q", fs.Arg(0))
	}
	q, err := o.query(now())
	if err != nil {
		return err
	}
	c, stop, err := conn(ctx, &o, stderr)
	if err != nil {
		return err
	}
	defer stop()
	body, err := c.get(ctx, "/api/cost?"+q.Encode())
	if err != nil {
		return err
	}
	if o.output == "json" {
		if !strings.HasSuffix(string(body), "\n") {
			body = append(body, '\n')
		}
		_, err := stdout.Write(body)
		return err
	}
	return table(body, stdout)
}

// query is the query of GET /api/cost the flags ask for, its range ending
// at now.
func (o *options) query(now time.Time) (url.Values, error) {
	switch {
	case o.by != "" && !slices.Contains(groupings, o.by):
		return nil, usagef("--by %q: give one of %s", o.by, strings.Join(groupings, ", "))
	case slices.Contains(byProject, o.by) && o.project == "":
		return nil, usagef("--by %s needs --project: %s names repeat across projects and would be summed together", o.by, o.by)
	case o.since <= 0:
		return nil, usagef("--since %s: give a positive duration, as 24h", o.since)
	case o.since > maxSince:
		return nil, usagef("--since %s: at most 8784h (366 days)", o.since)
	case o.output != "" && o.output != "table" && o.output != "json":
		return nil, usagef("--output %q: give table or json", o.output)
	}
	q := url.Values{}
	for k, v := range map[string]string{"project": o.project, "environment": o.env, "groupBy": o.by} {
		if v != "" {
			q.Set(k, v)
		}
	}
	to := now.UTC().Truncate(time.Second)
	q.Set("from", to.Add(-o.since).Format(time.RFC3339))
	q.Set("to", to.Format(time.RFC3339))
	q.Set("step", stepFor(o.since))
	return q, nil
}

// stepFor is the step of a range this long: one bucket per 5 minutes up
// to 6 hours, per hour up to 7 days, else per day.
func stepFor(d time.Duration) string {
	switch {
	case d <= 6*time.Hour:
		return "5m"
	case d <= 7*24*time.Hour:
		return "1h"
	}
	return "1d"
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

// get sends GET path and returns the body of a success.
func (c *Client) get(ctx context.Context, path string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Accept", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("the console: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err != nil {
		return nil, fmt.Errorf("reading the console's answer: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error string `json:"error"`
		}
		msg := strings.TrimSpace(string(b[:min(len(b), 64<<10)]))
		if json.Unmarshal(b, &e) == nil && e.Error != "" {
			msg = e.Error
		}
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return nil, &apiError{code: resp.StatusCode, msg: clean(msg)}
	}
	if len(b) > maxAnswer {
		return nil, fmt.Errorf("the console answered more than %d bytes", maxAnswer)
	}
	return b, nil
}

// --- the table ---

// costAnswer is the part of GET /api/cost's answer the table shows.
type costAnswer struct {
	Currency string `json:"currency"`
	Series   []struct {
		Key     string `json:"key"`
		Buckets []struct {
			Amount          float64 `json:"amount"`
			MachineSeconds  float64 `json:"machineSeconds"`
			UnpricedSeconds float64 `json:"unpricedSeconds"`
		} `json:"buckets"`
	} `json:"series"`
	Gaps []struct {
		From time.Time `json:"from"`
		To   time.Time `json:"to"`
	} `json:"gaps"`
	GapsTruncated bool `json:"gapsTruncated"`
	Summary       struct {
		Amount      float64  `json:"amount"`
		AtLeast     bool     `json:"atLeast"`
		BurnPerHour *float64 `json:"burnPerHour"`
	} `json:"summary"`
}

// table prints the answer body: one row per series with its totals over
// the range, the total and burn rate, and the minutes not recorded.
func table(body []byte, stdout io.Writer) error {
	var a costAnswer
	if err := json.Unmarshal(body, &a); err != nil {
		return fmt.Errorf("reading the console's cost: %w", err)
	}
	currency := clean(a.Currency)
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "KEY\tAMOUNT\tMACHINE-HOURS\tUNPRICED-HOURS")
	for _, s := range a.Series {
		// The amounts are summed as integer micros, as the console sums them.
		var micros int64
		var seconds, unpriced float64
		for _, b := range s.Buckets {
			micros += toMicros(b.Amount)
			seconds += b.MachineSeconds
			unpriced += b.UnpricedSeconds
		}
		fmt.Fprintf(tw, "%s\t%s\t%.1f\t%.1f\n", clean(s.Key), withCurrency(money(micros), currency), seconds/3600, unpriced/3600)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	total := withCurrency(money(toMicros(a.Summary.Amount)), currency)
	if a.Summary.AtLeast {
		total = "at least " + total
	}
	burn := "-"
	if a.Summary.BurnPerHour != nil {
		burn = money(toMicros(*a.Summary.BurnPerHour)) + "/h"
	}
	fmt.Fprintf(stdout, "total %s  burn %s (estimate)\n", total, burn)
	if len(a.Gaps) > 0 {
		var missed time.Duration
		for _, g := range a.Gaps {
			missed += g.To.Sub(g.From)
		}
		atLeast := ""
		if a.GapsTruncated {
			atLeast = "at least "
		}
		fmt.Fprintf(stdout, "not recorded: %s%d minutes\n", atLeast, int64(missed/time.Minute))
	}
	return nil
}

// toMicros is an amount of the API (micros / 1e6) as integer micros.
func toMicros(amount float64) int64 { return int64(math.Round(amount * 1e6)) }

// money is micros as currency units: 2 decimals from 1 unit up, 4 below.
func money(micros int64) string {
	sign := ""
	if micros < 0 {
		sign, micros = "-", -micros
	}
	decimals := 4
	if micros >= 1_000_000 {
		decimals = 2
	}
	unit := int64(math.Pow10(6 - decimals)) // micros per last digit shown
	n := (micros + unit/2) / unit           // rounded half up
	scale := int64(math.Pow10(decimals))
	return fmt.Sprintf("%s%d.%0*d", sign, n/scale, decimals, n%scale)
}

func withCurrency(amount, currency string) string {
	if currency == "" {
		return amount
	}
	return amount + " " + currency
}

// clean is s fit for one cell of a table on a terminal: a newline, a tab
// or a carriage return becomes a space, any other control character
// U+FFFD. Keys are names written by people.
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
