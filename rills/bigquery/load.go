package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
)

// load loads the whole input with one load job, which BigQuery makes once
// the upload is complete and which loads all rows or none.
func (r *runner) load(stdin io.Reader) error {
	cfg := r.cfg
	r.work = r.workID(os.Getenv(envWorkID))
	if r.work != "" {
		job, err := r.earlier()
		if err != nil {
			return err
		}
		if job != nil {
			return r.skip(job, r.input(stdin))
		}
	}
	in := r.input(stdin)
	src := bigquery.NewReaderSource(in)
	src.SourceFormat = bigquery.JSON
	src.AutoDetect = cfg.Autodetect
	src.IgnoreUnknownValues = cfg.IgnoreUnknownValues
	src.MaxBadRecords = cfg.MaxBadRecords
	var err error
	if src.Schema, err = cfg.schema(); err != nil {
		return err
	}
	l := r.client.Dataset(cfg.Dataset).Table(cfg.Table).LoaderFrom(src)
	l.JobID, l.Location = r.id, cfg.Location
	l.WriteDisposition = map[string]bigquery.TableWriteDisposition{writeAppend: bigquery.WriteAppend,
		writeTruncate: bigquery.WriteTruncate, writeEmpty: bigquery.WriteEmpty}[cfg.WriteDisposition]
	l.CreateDisposition = map[string]bigquery.TableCreateDisposition{createNever: bigquery.CreateNever,
		createIfNeeded: bigquery.CreateIfNeeded}[cfg.CreateDisposition]
	l.MediaOptions = []googleapi.MediaOption{googleapi.ContentType("application/octet-stream")}

	job, conflict, err := r.submit(l.Run, in.complete.Load)
	if err != nil {
		if r.ctx.Err() != nil && !in.complete.Load() {
			r.logf("stopped before the end of the input: nothing was loaded")
		}
		return err
	}
	st, err := r.finish(job)
	if err != nil {
		return err
	}
	another := conflict && r.work != ""
	if st.Err() != nil {
		err := cfg.loadFailure(st, name(job))
		if another {
			return fmt.Errorf("another attempt of this node made the job at the same time, and it loaded nothing; this one has read its input already and cannot load it again, so the node must be started again: %w", err)
		}
		return err
	}
	if another {
		return r.skip(job, in)
	}
	where := cfg.Project + "." + cfg.Dataset + "." + cfg.Table
	rows := "the input"
	if st.Statistics != nil {
		if s, ok := st.Statistics.Details.(*bigquery.LoadStatistics); ok {
			rows = fmt.Sprintf("%d rows", s.OutputRows)
		}
	}
	r.logf("job %s: loaded %s into %s", name(job), rows, where)
	if bad := cfg.rowErrors(st.Errors); bad != "" {
		r.logf("rows were left out (maxBadRecords is %d): %s", cfg.MaxBadRecords, bad)
	}
	return nil
}

// finish waits for the end of the job, and cancels it if that fails.
func (r *runner) finish(job *bigquery.Job) (*bigquery.JobStatus, error) {
	st, err := r.wait(job)
	if err == nil {
		return st, nil
	}
	r.cancel(job)
	if r.ctx.Err() != nil {
		r.logf("the rows are in the table only if the job had ended before")
		return nil, err
	}
	return nil, r.cfg.explain(err, name(job))
}

// wait waits for the end of the job.
func (r *runner) wait(job *bigquery.Job) (*bigquery.JobStatus, error) {
	for pause := firstPoll; ; pause = min(pause*3/2, maxPoll) {
		st, err := job.Status(r.ctx)
		if err != nil || st.Done() {
			return st, err
		}
		select {
		case <-r.ctx.Done():
			return nil, r.ctx.Err()
		case <-time.After(pause):
		}
	}
}

// input is the upload's reader of stdin.
type input struct {
	io.Reader
	// complete: the reader was given the end of the input. Before that
	// BigQuery makes no job.
	complete atomic.Bool
}

// input reads stdin in the background, so that a read that waits for rows
// does not hold up a stop: the reader then fails, which ends the upload
// without a job. timeoutMs begins with the end of the input.
func (r *runner) input(stdin io.Reader) *input {
	pr, pw := io.Pipe()
	in := &input{}
	in.Reader = readerFunc(func(p []byte) (int, error) {
		n, err := pr.Read(p)
		if err == io.EOF {
			// An input that ends because the node is stopped is not whole.
			if r.ctx.Err() != nil {
				return n, context.Cause(r.ctx)
			}
			if !in.complete.Swap(true) {
				r.startClock()
			}
		}
		return n, err
	})
	context.AfterFunc(r.ctx, func() { pw.CloseWithError(context.Cause(r.ctx)) })
	go func() {
		_, err := io.Copy(pw, stdin)
		if err != nil {
			err = inputError{err}
		}
		pw.CloseWithError(err)
	}()
	return in
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
