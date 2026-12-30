// Command bigquery is the bigquery rill: mode query runs a GoogleSQL query
// and writes its result rows, load loads the input rows into a table with
// one load job.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/google/uuid"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"runnel.stream/runnel/rills/internal/rill"
)

const (
	// stopGrace is how long a request that may be making a job goes on after
	// the node was stopped: its answer says whether there is a job to cancel.
	stopGrace = 3 * time.Second
	// cancelTime bounds looking for a job and cancelling it. With stopGrace
	// it fits well into a pod's grace period of 30 s.
	cancelTime = 5 * time.Second
	idPrefix   = "runnel_bigquery_"
	// The time between two looks at a load job.
	firstPoll = 200 * time.Millisecond
	maxPoll   = 5 * time.Second
)

// options are what main fixes and tests change.
type options struct {
	configPath string
	endpoint   string       // "" is BigQuery's own
	http       *http.Client // nil: one with the node's credential
	limits     limits
}

func main() {
	// The author of the Pipeline sets the env: GODEBUG could make the
	// program print the credential it sends.
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, limits: defaultLimits}, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	logf := func(format string, args ...any) {
		// One line: an error of the connection may have several.
		fmt.Fprintf(stderr, "bigquery: %s\n", strings.Join(strings.Fields(fmt.Sprintf(format, args...)), " "))
	}
	if err := work(ctx, o, logf, stdin, stdout); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		logf("%v", err)
		return 1
	}
	return 0
}

func work(ctx context.Context, o options, logf func(string, ...any), stdin io.Reader, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	if err := cfg.check(); err != nil {
		return err
	}
	switch {
	case cfg.Mode == modeLoad:
		logf("loading into %s.%s.%s", cfg.Project, cfg.Dataset, cfg.Table)
	case cfg.DryRun:
		logf("dry run in project %s", cfg.Project)
	default:
		logf("running a query in project %s", cfg.Project)
	}
	hc := o.http
	if hc == nil {
		var err error
		if hc, err = authorized(ctx, o.limits); err != nil {
			return cfg.explain(err, "")
		}
	}
	base := hc.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	hc = &http.Client{Transport: &transport{RoundTripper: base, limits: o.limits, logf: logf}}
	copts := []option.ClientOption{option.WithHTTPClient(hc)}
	if o.endpoint != "" {
		copts = append(copts, option.WithEndpoint(o.endpoint))
	}
	client, err := bigquery.NewClient(ctx, cfg.Project, copts...)
	if err != nil {
		return fmt.Errorf("BigQuery client: %w", cfg.explain(err, ""))
	}
	defer client.Close()
	r := &runner{cfg: &cfg, client: client, logf: logf, id: idPrefix + uuid.NewString()}
	r.ctx, r.end = context.WithCancelCause(ctx)
	defer r.end(nil)
	if cfg.Mode == modeLoad {
		err = r.load(stdin)
	} else {
		err = r.query(stdout)
	}
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(r.ctx), errTimeout) {
		return fmt.Errorf("the job took more than %d ms (timeoutMs)", cfg.TimeoutMs)
	}
	return err
}

var errTimeout = errors.New("timeoutMs is over")

// runner runs one job.
type runner struct {
	cfg    *config
	client *bigquery.Client
	logf   func(string, ...any)
	// ctx ends when the node is stopped and when timeoutMs is over.
	ctx context.Context
	end context.CancelCauseFunc
	// id is the job's. It is chosen here so that a job whose making was not
	// answered can be found.
	id string
	// work is the part of the ID that every attempt of this work has; ""
	// when a repeat cannot be recognised.
	work string
}

// startClock starts timeoutMs; its result stops it.
func (r *runner) startClock() (stop func()) {
	if t := r.cfg.timeout(); t > 0 {
		timer := time.AfterFunc(t, func() { r.end(errTimeout) })
		return func() { timer.Stop() }
	}
	return func() {}
}

// name is the job as BigQuery's tools take it.
func name(j *bigquery.Job) string { return j.ProjectID() + ":" + j.Location() + "." + j.ID() }

// outlive is a context that ends d after ctx does.
func outlive(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			cancel()
		case <-out.Done():
		}
	})
	return out, func() { stop(); cancel() }
}

// submit makes the job. When the answer is lost it looks whether the job was
// made: it would otherwise run, and be billed, with nobody waiting for it.
// maybe tells whether BigQuery had everything to make it. conflict: there
// was a job of this ID already, and it is the result.
func (r *runner) submit(insert func(context.Context) (*bigquery.Job, error), maybe func() bool) (job *bigquery.Job, conflict bool, err error) {
	ctx, cancel := outlive(r.ctx, stopGrace)
	defer cancel()
	job, err = insert(ctx)
	if err == nil {
		return job, false, nil
	}
	var ge *googleapi.Error
	answered := errors.As(err, &ge)
	conflict = answered && ge.Code == http.StatusConflict
	refused := answered && ge.Code < http.StatusInternalServerError
	if !conflict && (refused || !maybe()) {
		return nil, false, r.cfg.explain(err, "")
	}
	fctx, fcancel := context.WithTimeout(context.WithoutCancel(r.ctx), cancelTime)
	defer fcancel()
	if job, ferr := r.client.JobFromIDLocation(fctx, r.id, r.cfg.Location); ferr == nil {
		return job, conflict, nil
	}
	return nil, false, r.cfg.explain(err, "")
}

// cancel tells BigQuery to stop the job, also when the node was stopped.
func (r *runner) cancel(job *bigquery.Job) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), cancelTime)
	defer cancel()
	if err := job.Cancel(ctx); err != nil {
		r.logf("job %s could not be cancelled, it may go on and be billed: %v", name(job), r.cfg.explain(err, ""))
		return
	}
	r.logf("asked BigQuery to cancel job %s", name(job))
}

func always() bool { return true }

func (r *runner) query(stdout io.Writer) error {
	r.startClock()
	cfg := r.cfg
	q := r.client.Query(cfg.Query)
	q.JobID, q.Location, q.DryRun = r.id, cfg.Location, cfg.DryRun
	var err error
	if q.Parameters, err = cfg.parameters(); err != nil {
		return err
	}
	if cfg.MaximumBytesBilled != nil {
		q.MaxBytesBilled = *cfg.MaximumBytesBilled
	}
	if cfg.DryRun {
		return r.dryRun(q, stdout)
	}
	job, _, err := r.submit(q.Run, always)
	if err != nil {
		return err
	}
	ended := false
	defer func() {
		if !ended {
			r.cancel(job)
		}
	}()
	it, err := job.Read(r.ctx)
	if err != nil {
		if r.ctx.Err() == nil {
			// The query failed, or only the question about it did.
			if st, serr := job.Status(r.ctx); serr == nil {
				ended = st.Done()
			}
		}
		return cfg.explain(err, name(job))
	}
	ended = true
	r.logCost(job)
	return r.rows(it, job, stdout)
}

func (r *runner) dryRun(q *bigquery.Query, stdout io.Writer) error {
	job, err := q.Run(r.ctx)
	if err != nil {
		return r.cfg.explain(err, "")
	}
	st := job.LastStatus()
	if st == nil || st.Statistics == nil {
		return errors.New("BigQuery's answer to the dry run has no statistics")
	}
	if _, err := fmt.Fprintf(stdout, "{\"totalBytesProcessed\":%s}\n", jsonInt(st.Statistics.TotalBytesProcessed)); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	return nil
}

// logCost logs what a query that ended was billed, and the rows it changed.
func (r *runner) logCost(job *bigquery.Job) {
	st, err := job.Status(r.ctx)
	if err != nil {
		if r.ctx.Err() == nil {
			r.logf("job %s ended; what it was billed could not be read: %v", name(job), r.cfg.explain(err, ""))
		}
		return
	}
	var q *bigquery.QueryStatistics
	if st.Statistics != nil {
		q, _ = st.Statistics.Details.(*bigquery.QueryStatistics)
	}
	if q == nil {
		r.logf("job %s ended, without statistics", name(job))
		return
	}
	text := fmt.Sprintf("job %s: %d bytes processed, %d bytes billed", name(job), q.TotalBytesProcessed, q.TotalBytesBilled)
	if q.CacheHit {
		text += " (result from the cache)"
	}
	switch q.StatementType {
	case "INSERT", "UPDATE", "DELETE", "MERGE":
		text += fmt.Sprintf(", %d rows affected", q.NumDMLAffectedRows)
	default:
		if q.NumDMLAffectedRows > 0 {
			text += fmt.Sprintf(", %d rows affected", q.NumDMLAffectedRows)
		}
	}
	r.logf("%s", text)
}

// rows writes the result, a page at a time.
func (r *runner) rows(it *bigquery.RowIterator, job *bigquery.Job, stdout io.Writer) error {
	if len(it.Schema) == 0 {
		return nil // DDL or DML
	}
	if err := checkNames(it.Schema); err != nil {
		return err
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	var buf []byte
	for {
		if it.PageInfo().Remaining() == 0 { // the next page takes its time
			if err := w.Flush(); err != nil {
				return fmt.Errorf("writing: %w", err)
			}
		}
		var vals []bigquery.Value
		err := it.Next(&vals)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			var ue *url.Error
			if failureOf(err) == nil && !errors.As(err, &ue) && r.ctx.Err() == nil {
				// The client's own error, which quotes the value.
				return errors.New("the result has a value that the rill cannot read, such as a RANGE inside a STRUCT: CAST it to STRING in the query")
			}
			return fmt.Errorf("reading the result: %w", r.cfg.explain(err, name(job)))
		}
		if buf, err = appendObject(buf[:0], it.Schema, vals); err != nil {
			return err
		}
		if _, err := w.Write(append(buf, '\n')); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	return nil
}
