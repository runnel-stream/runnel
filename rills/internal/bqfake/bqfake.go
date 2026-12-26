// Package bqfake is a small in-memory stand-in for the BigQuery REST API,
// for the bigquery rill's tests: query jobs (dry runs, pages of results,
// maximumBytesBilled), load jobs with their upload (multipart and
// resumable), job state and cancelling. It runs no SQL and reads no rows of
// a load: what a job answers is set in the Server's fields.
package bqfake

import (
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	bq "google.golang.org/api/bigquery/v2"
)

// Server is the stand-in. Its fields are set before the first request.
type Server struct {
	// Schema and Rows are the result of every query; a row has a cell, in
	// the API's form, for each field. Without Schema a query has no result.
	Schema []*bq.TableFieldSchema
	Rows   [][]any
	// PageSize is the most rows of one page of results; 0: all.
	PageSize int
	// Location is where jobs run that ask for none; "US" when empty.
	Location string

	StatementType  string // of every query
	Affected       int64  // rows changed by every query
	BytesProcessed int64
	BytesBilled    int64

	// JobError makes jobs end as failed; JobErrors are their errors, and
	// those of jobs that do not fail.
	JobError  *bq.ErrorProto
	JobErrors []*bq.ErrorProto
	// Hold keeps jobs running until they are cancelled.
	Hold bool
	// OnJob, if set, is called when a job was made, before the answer.
	OnJob func(id string)
	// Break, if set, says which requests get no answer: their connection is
	// closed.
	Break func(r *http.Request) bool

	srv     *httptest.Server
	mu      sync.Mutex
	jobs    map[string]*Job
	order   []string
	uploads map[string]*Job
	fails   map[string]*failure
	counts  map[string]int
	cancels []string
}

// Job is a job as the stand-in was given it.
type Job struct {
	Ref    bq.JobReference
	Config bq.JobConfiguration
	// Raw is the configuration as it was sent.
	Raw  map[string]any
	Data []byte // what a load job uploaded

	state string
	err   *bq.ErrorProto
	errs  []*bq.ErrorProto
	looks int
}

// Past is a job that was made before the test, or by somebody else.
type Past struct {
	// Location is where it ran; "US" when empty.
	Location string
	// Error makes it a failed or cancelled job. Errors are its other
	// errors, which a job that succeeded may have too.
	Error  *bq.ErrorProto
	Errors []*bq.ErrorProto
	// Running is how many times it is still running when it is asked for;
	// negative: until it is cancelled.
	Running int
}

// Cancelled is the error of a job that was cancelled.
var Cancelled = &bq.ErrorProto{Reason: "stopped", Message: "Job execution was cancelled: User requested cancellation"}

// Add makes the load job id.
func (s *Server) Add(id string, p Past) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := &Job{Ref: bq.JobReference{ProjectId: "my-project", JobId: id, Location: p.Location}, state: "DONE", err: p.Error, errs: p.Errors, looks: p.Running}
	j.Config.Load = &bq.JobConfigurationLoad{DestinationTable: &bq.TableReference{ProjectId: "my-project", DatasetId: "d", TableId: "t"}}
	if j.Ref.Location == "" {
		j.Ref.Location = "US"
	}
	if p.Running != 0 {
		j.state = "RUNNING"
	}
	s.jobs[id] = j
	s.order = append(s.order, id)
}

type failure struct {
	status  int
	reason  string
	message string
	times   int
	after   bool
}

// The operations Fail and Count know.
const (
	OpInsert  = "insert"
	OpUpload  = "upload"
	OpGet     = "get"
	OpResults = "results"
	OpCancel  = "cancel"
)

// New starts a stand-in, which ends with t.
func New(t testing.TB) *Server {
	t.Helper()
	s := &Server{jobs: map[string]*Job{}, uploads: map[string]*Job{}, fails: map[string]*failure{}, counts: map[string]int{}}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.srv.Close)
	return s
}

// Endpoint is the client's option.WithEndpoint.
func (s *Server) Endpoint() string { return s.srv.URL + "/bigquery/v2/" }

// Fail makes the next times requests of op fail.
func (s *Server) Fail(op string, times, status int, reason, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fails[op] = &failure{status: status, reason: reason, message: message, times: times}
}

// FailAfter is Fail, but the request is carried out before its answer is
// lost.
func (s *Server) FailAfter(op string, times, status int, reason, message string) {
	s.Fail(op, times, status, reason, message)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fails[op].after = true
}

// Jobs are the jobs made, oldest first. A dry run makes none.
func (s *Server) Jobs() []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Job
	for _, id := range s.order {
		out = append(out, *s.jobs[id])
	}
	return out
}

// Cancelled are the IDs of the jobs a cancel was sent for.
func (s *Server) Cancelled() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.cancels)
}

// Count is how many requests of op came.
func (s *Server) Count(op string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[op]
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	if s.Break != nil && s.Break(r) {
		_, _ = io.Copy(io.Discard, r.Body)
		panic(http.ErrAbortHandler)
	}
	path := strings.Trim(r.URL.Path, "/")
	path, upload := strings.CutPrefix(path, "upload/")
	path, ok := strings.CutPrefix(path, "bigquery/v2/projects/")
	parts := strings.Split(path, "/")
	switch {
	case !ok || len(parts) < 2:
		fail(w, http.StatusNotFound, "notFound", "no such path "+r.URL.Path)
	case upload && len(parts) == 2 && parts[1] == "jobs":
		s.op(w, OpUpload, func(w http.ResponseWriter) { s.upload(w, r, parts[0]) })
	case r.Method == http.MethodPost && len(parts) == 2 && parts[1] == "jobs":
		s.op(w, OpInsert, func(w http.ResponseWriter) {
			b, _ := io.ReadAll(r.Body)
			if j := s.parse(w, b, parts[0]); j != nil {
				s.insert(w, j)
			}
		})
	case r.Method == http.MethodGet && len(parts) == 3 && parts[1] == "jobs":
		s.op(w, OpGet, func(w http.ResponseWriter) {
			if j := s.find(w, r, parts[2]); j != nil {
				write(w, s.resource(j))
				s.looked(j)
			}
		})
	case r.Method == http.MethodPost && len(parts) == 4 && parts[1] == "jobs" && parts[3] == "cancel":
		s.op(w, OpCancel, func(w http.ResponseWriter) { s.cancel(w, r, parts[2]) })
	case r.Method == http.MethodGet && len(parts) == 3 && parts[1] == "queries":
		s.op(w, OpResults, func(w http.ResponseWriter) { s.results(w, r, parts[2]) })
	default:
		fail(w, http.StatusNotFound, "notFound", "no such path "+r.Method+" "+r.URL.Path)
	}
}

// op counts a request and makes it fail if it is to.
func (s *Server) op(w http.ResponseWriter, op string, f func(http.ResponseWriter)) {
	s.mu.Lock()
	s.counts[op]++
	x := s.fails[op]
	if x != nil && x.times == 0 {
		x = nil
	}
	if x != nil {
		x.times--
	}
	s.mu.Unlock()
	if x == nil {
		f(w)
		return
	}
	if x.after {
		f(httptest.NewRecorder())
	}
	fail(w, x.status, x.reason, x.message)
}

func write(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, reason, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": status, "message": message,
		"errors": []any{map[string]any{"domain": "global", "reason": reason, "message": message}}}})
}

func (s *Server) parse(w http.ResponseWriter, body []byte, project string) *Job {
	var in bq.Job
	var raw struct{ Configuration map[string]any }
	if json.Unmarshal(body, &in) != nil || json.Unmarshal(body, &raw) != nil || in.JobReference == nil || in.Configuration == nil {
		fail(w, http.StatusBadRequest, "invalid", "not a job")
		return nil
	}
	if in.JobReference.ProjectId != project {
		fail(w, http.StatusBadRequest, "invalid", "the job is of another project than the path")
		return nil
	}
	return &Job{Ref: *in.JobReference, Config: *in.Configuration, Raw: raw.Configuration}
}

// insert starts the job and answers it.
func (s *Server) insert(w http.ResponseWriter, j *Job) {
	s.mu.Lock()
	if j.Ref.Location == "" {
		j.Ref.Location = s.Location
	}
	if j.Ref.Location == "" {
		j.Ref.Location = "US"
	}
	if j.Config.DryRun {
		s.mu.Unlock()
		write(w, &bq.Job{JobReference: &bq.JobReference{ProjectId: j.Ref.ProjectId, Location: j.Ref.Location}, Configuration: &j.Config,
			Status: &bq.JobStatus{State: "DONE"}, Statistics: s.stats(j)})
		return
	}
	if s.jobs[j.Ref.JobId] != nil {
		s.mu.Unlock()
		fail(w, http.StatusConflict, "duplicate", "Already Exists: Job "+j.Ref.JobId)
		return
	}
	j.state = "RUNNING"
	if !s.Hold {
		j.state = "DONE"
		j.err, j.errs = s.JobError, s.JobErrors
		if q := j.Config.Query; q != nil && q.MaximumBytesBilled > 0 && s.BytesBilled > q.MaximumBytesBilled {
			j.err = &bq.ErrorProto{Reason: "bytesBilledLimitExceeded", Message: fmt.Sprintf(
				"Query exceeded limit for bytes billed: %d. %d or higher required.", q.MaximumBytesBilled, s.BytesBilled)}
		}
	}
	s.jobs[j.Ref.JobId] = j
	s.order = append(s.order, j.Ref.JobId)
	s.mu.Unlock()
	if s.OnJob != nil {
		s.OnJob(j.Ref.JobId)
	}
	res := s.resource(j)
	res.Status.State = "RUNNING" // an answer is never the end already
	res.Status.ErrorResult, res.Status.Errors = nil, nil
	write(w, res)
}

func (s *Server) upload(w http.ResponseWriter, r *http.Request, project string) {
	id := r.URL.Query().Get("upload_id")
	if id == "" && r.URL.Query().Get("uploadType") == "multipart" {
		_, p, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		mr := multipart.NewReader(r.Body, p["boundary"])
		var parts [][]byte
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				return // cut off: no job
			}
			b, err := io.ReadAll(part)
			if err != nil {
				return
			}
			parts = append(parts, b)
		}
		if len(parts) != 2 {
			fail(w, http.StatusBadRequest, "invalid", "want two parts")
			return
		}
		if j := s.parse(w, parts[0], project); j != nil {
			j.Data = parts[1]
			s.insert(w, j)
		}
		return
	}
	b, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	if id == "" {
		j := s.parse(w, b, project)
		if j == nil {
			return
		}
		s.mu.Lock()
		if s.jobs[j.Ref.JobId] != nil {
			s.mu.Unlock()
			fail(w, http.StatusConflict, "duplicate", "Already Exists: Job "+j.Ref.JobId)
			return
		}
		id = strconv.Itoa(len(s.uploads) + 1)
		s.uploads[id] = j
		s.mu.Unlock()
		w.Header().Set("Location", s.srv.URL+r.URL.Path+"?upload_id="+id)
		return
	}
	s.mu.Lock()
	j := s.uploads[id]
	s.mu.Unlock()
	if j == nil {
		fail(w, http.StatusNotFound, "notFound", "no such upload")
		return
	}
	j.Data = append(j.Data, b...)
	if strings.HasSuffix(r.Header.Get("Content-Range"), "/*") {
		w.Header().Set("X-Http-Status-Code-Override", "308")
		return
	}
	s.insert(w, j)
}

// find is the job id, for which a request must name the location, unless it
// is US or EU.
func (s *Server) find(w http.ResponseWriter, r *http.Request, id string) *Job {
	s.mu.Lock()
	j := s.jobs[id]
	s.mu.Unlock()
	loc := r.URL.Query().Get("location")
	if j == nil || loc != j.Ref.Location && (loc != "" || j.Ref.Location != "US" && j.Ref.Location != "EU") {
		fail(w, http.StatusNotFound, "notFound", "Not found: Job "+id)
		return nil
	}
	return j
}

func (s *Server) stats(j *Job) *bq.JobStatistics {
	st := &bq.JobStatistics{TotalBytesProcessed: s.BytesProcessed}
	if j.Config.Load != nil {
		st.Load = &bq.JobStatistics3{InputFileBytes: int64(len(j.Data)), OutputRows: int64(strings.Count(string(j.Data), "\n"))}
		return st
	}
	st.Query = &bq.JobStatistics2{StatementType: s.StatementType, NumDmlAffectedRows: s.Affected, TotalBytesProcessed: s.BytesProcessed}
	if !j.Config.DryRun {
		st.Query.TotalBytesBilled = s.BytesBilled
	}
	return st
}

func (s *Server) resource(j *Job) *bq.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := &bq.JobStatus{State: j.state}
	if j.state == "DONE" {
		st.ErrorResult, st.Errors = j.err, j.errs
	}
	ref := j.Ref
	return &bq.Job{JobReference: &ref, Configuration: &j.Config, Status: st, Statistics: s.stats(j)}
}

// looked counts down a job of Add that is running.
func (s *Server) looked(j *Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j.looks > 0 {
		if j.looks--; j.looks == 0 {
			j.state = "DONE"
		}
	}
}

func (s *Server) cancel(w http.ResponseWriter, r *http.Request, id string) {
	j := s.find(w, r, id)
	if j == nil {
		return
	}
	s.mu.Lock()
	s.cancels = append(s.cancels, id)
	if j.state != "DONE" {
		j.state = "DONE"
		j.err = Cancelled
	}
	s.mu.Unlock()
	write(w, &bq.JobCancelResponse{Job: s.resource(j)})
}

func (s *Server) results(w http.ResponseWriter, r *http.Request, id string) {
	j := s.find(w, r, id)
	if j == nil {
		return
	}
	s.mu.Lock()
	state, jerr := j.state, j.err
	s.mu.Unlock()
	if state != "DONE" {
		write(w, map[string]any{"jobComplete": false})
		return
	}
	if jerr != nil {
		status := http.StatusBadRequest
		if jerr.Reason == "accessDenied" {
			status = http.StatusForbidden
		}
		fail(w, status, jerr.Reason, jerr.Message)
		return
	}
	res := map[string]any{"jobComplete": true, "totalRows": strconv.Itoa(len(s.Rows))}
	if s.Schema != nil {
		res["schema"] = &bq.TableSchema{Fields: s.Schema}
	}
	q := r.URL.Query()
	if q.Get("maxResults") != "0" {
		from, _ := strconv.Atoi(q.Get("pageToken"))
		to := len(s.Rows)
		if s.PageSize > 0 && from+s.PageSize < to {
			to = from + s.PageSize
			res["pageToken"] = strconv.Itoa(to)
		}
		var rows []any
		for _, row := range s.Rows[from:to] {
			rows = append(rows, Struct(row...))
		}
		res["rows"] = rows
	}
	write(w, res)
}

// Struct is a STRUCT's value in the API's form, and a row's.
func Struct(cells ...any) any {
	f := make([]any, len(cells))
	for i, c := range cells {
		f[i] = map[string]any{"v": c}
	}
	return map[string]any{"f": f}
}

// Array is an ARRAY's value in the API's form.
func Array(vals ...any) any {
	out := make([]any, len(vals))
	for i, v := range vals {
		out[i] = map[string]any{"v": v}
	}
	return out
}
