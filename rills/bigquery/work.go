package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
)

const (
	// envWorkID names what every attempt of this node in this Run, or of
	// this batch, does alike. The engine leaves it out where an attempt may
	// have other input.
	envWorkID = "RUNNEL_WORK_ID"
	// maxTries is how many load jobs one work may have.
	maxTries = 50
	// maxJobID is BigQuery's limit.
	maxJobID = 1024
)

var workRE = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// workID is the part of the load job's ID that names the work; "" when a
// repeat cannot be recognised.
func (r *runner) workID(id string) string {
	switch {
	case id == "":
		return ""
	case !workRE.MatchString(id) || len(idPrefix)+len(id)+len(fmt.Sprintf("_%d", maxTries-1)) > maxJobID:
		r.logf("restart protection is off: %s cannot be part of a job's ID; a node that is started again may load its rows twice", envWorkID)
		return ""
	case r.cfg.Location == "":
		// BigQuery would not find a job outside US and EU, and say that
		// there is none.
		r.logf("restart protection is off: the config has no location; a node that is started again may load its rows twice")
		return ""
	}
	return idPrefix + id
}

// earlier is the job with which an earlier attempt loaded the input; nil
// when there is none, and r.id is then that of the job to make. A failed or
// cancelled job loaded nothing, and its ID cannot be used again: the next
// number is.
func (r *runner) earlier() (*bigquery.Job, error) {
	var failed error
	for n := range maxTries {
		r.id = fmt.Sprintf("%s_%d", r.work, n)
		job, err := r.client.JobFromIDLocation(r.ctx, r.id, r.cfg.Location)
		var ge *googleapi.Error
		if errors.As(err, &ge) && ge.Code == http.StatusNotFound {
			if n > 0 {
				r.logf("earlier attempts of this node made %d jobs that loaded nothing: loading as job %s", n, r.id)
			}
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("looking for the load job of an earlier attempt, nothing was loaded: %w", r.cfg.explain(err, ""))
		}
		st := job.LastStatus()
		if !st.Done() {
			r.logf("job %s of an earlier attempt of this node is not done: waiting for it", name(job))
			stop := r.startClock() // its input ended long ago
			st, err = r.finish(job)
			stop()
			if err != nil {
				return nil, err
			}
		}
		// Not st.Errors: a job that succeeded lists there the rows it left out.
		if st.Err() == nil {
			return job, nil
		}
		failed = r.cfg.loadFailure(st, name(job))
	}
	return nil, fmt.Errorf("%d load jobs of this node failed, no more are made in this Run; the last: %w", maxTries, failed)
}

// skip ends a node whose rows job has loaded. It reads the input to its end,
// as the nodes that write it expect.
func (r *runner) skip(job *bigquery.Job, in *input) error {
	r.logf("already loaded by job %s in an earlier attempt of this node: nothing loaded again", name(job))
	if _, err := io.Copy(io.Discard, in); err != nil {
		return errors.New(requestError(err))
	}
	return nil
}
