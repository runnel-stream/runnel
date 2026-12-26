package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	bq "google.golang.org/api/bigquery/v2"

	"runnel.stream/runnel/rills/internal/bqfake"
)

const (
	testWork = "0b7e2f9a-3c1d-4f00-9a55-1234567890ab_load_b1024"
	twoRows  = "{\"id\":1}\n{\"id\":2}\n"
	inEU     = `,"location":"europe-west1"`
	skipped  = " in an earlier attempt of this node: nothing loaded again"
)

func workJob(n int) string { return fmt.Sprintf("runnel_bigquery_%s_%d", testWork, n) }

// watched is an input that knows what was read of it.
type watched struct {
	r     io.Reader
	begun atomic.Bool
	ended atomic.Bool
}

func (w *watched) Read(p []byte) (int, error) {
	w.begun.Store(true)
	n, err := w.r.Read(p)
	if err == io.EOF {
		w.ended.Store(true)
	}
	return n, err
}

// loadAgain runs a load of in as an attempt of testWork.
func loadAgain(t *testing.T, s *bqfake.Server, cfg, in string) (code int, errb string, rd *watched) {
	t.Helper()
	t.Setenv(envWorkID, testWork)
	rd = &watched{r: strings.NewReader(in)}
	code, out, errb := runCtx(context.Background(), t, s, `"mode":"load","dataset":"sales","table":"orders"`+cfg, rd)
	if out != "" {
		t.Errorf("stdout %q", out)
	}
	return code, errb, rd
}

func ids(s *bqfake.Server) []string {
	var out []string
	for _, j := range s.Jobs() {
		out = append(out, j.Ref.JobId)
	}
	return out
}

func TestLoadEarlierJobs(t *testing.T) {
	bad := &bq.ErrorProto{Reason: "invalid", Message: "Error while reading data. Value: " + sentinel}
	failed, cancelled := bqfake.Past{Error: bad, Errors: []*bq.ErrorProto{bad}}, bqfake.Past{Error: bqfake.Cancelled}
	for name, tc := range map[string]struct {
		past []bqfake.Past
		made int // the number of the job this attempt makes; -1: none
		log  string
	}{
		"none":                    {nil, 0, "loaded 2 rows"},
		"succeeded":               {[]bqfake.Past{{}}, -1, skipped},
		"succeeded, rows omitted": {[]bqfake.Past{{Errors: []*bq.ErrorProto{bad}}}, -1, skipped},
		"running, succeeds":       {[]bqfake.Past{{Running: 2}}, -1, "is not done: waiting for it"},
		"running, fails":          {[]bqfake.Past{{Running: 2, Error: bad}}, 1, "made 1 jobs that loaded nothing"},
		"failed":                  {[]bqfake.Past{failed}, 1, "loaded 2 rows"},
		"cancelled":               {[]bqfake.Past{cancelled}, 1, "loaded 2 rows"},
		"failed, succeeded":       {[]bqfake.Past{failed, cancelled, {}}, -1, workJob(2) + skipped},
		"failed three times":      {[]bqfake.Past{failed, cancelled, failed}, 3, "made 3 jobs that loaded nothing"},
	} {
		t.Run(name, func(t *testing.T) {
			s := bqfake.New(t)
			for n, p := range tc.past {
				p.Location = "europe-west1"
				s.Add(workJob(n), p)
			}
			code, errb, rd := loadAgain(t, s, inEU, twoRows)
			if code != 0 || !rd.ended.Load() || !strings.Contains(errb, tc.log) || strings.Contains(errb, sentinel) {
				t.Errorf("exit %d, input read to its end: %v, stderr %s", code, rd.ended.Load(), errb)
			}
			if tc.made < 0 && !strings.Contains(errb, "already loaded by job my-project:europe-west1."+workJob(len(tc.past)-1)+skipped) {
				t.Errorf("stderr %s", errb)
			}
			jobs := s.Jobs()[len(tc.past):]
			switch {
			case tc.made < 0 && (len(jobs) != 0 || s.Count(bqfake.OpUpload) != 0):
				t.Errorf("made %d jobs", len(jobs))
			case tc.made >= 0 && (len(jobs) != 1 || jobs[0].Ref.JobId != workJob(tc.made) || string(jobs[0].Data) != twoRows):
				t.Errorf("made %+v", jobs)
			}
			if len(s.Cancelled()) != 0 {
				t.Errorf("cancelled %v", s.Cancelled())
			}
		})
	}
}

// Attempts of one work, one after another: the bad ones load nothing, the
// first good one loads, and the next does not.
func TestLoadAttempts(t *testing.T) {
	s := bqfake.New(t)
	s.JobError = &bq.ErrorProto{Reason: "invalid", Message: "Error while reading data"}
	for range 2 {
		if code, errb, _ := loadAgain(t, s, inEU, twoRows); code != 1 {
			t.Fatalf("exit %d, %s", code, errb)
		}
	}
	s.JobError = nil
	for range 2 {
		if code, errb, _ := loadAgain(t, s, inEU, twoRows); code != 0 {
			t.Fatalf("exit %d, %s", code, errb)
		}
	}
	if want := []string{workJob(0), workJob(1), workJob(2)}; !slices.Equal(ids(s), want) {
		t.Errorf("jobs %v", ids(s))
	}
}

func TestLoadTriesAreBounded(t *testing.T) {
	s := bqfake.New(t)
	for n := range maxTries {
		s.Add(workJob(n), bqfake.Past{Location: "EU", Error: bqfake.Cancelled})
	}
	code, errb, _ := loadAgain(t, s, `,"location":"EU"`, twoRows)
	if code != 1 || !strings.Contains(errb, "50 load jobs of this node failed") || !strings.Contains(errb, workJob(maxTries-1)+": stopped") || len(s.Jobs()) != maxTries {
		t.Errorf("exit %d, %d jobs, %s", code, len(s.Jobs()), errb)
	}
}

func TestLoadLookupFails(t *testing.T) {
	s := bqfake.New(t)
	s.Fail(bqfake.OpGet, -1, http.StatusForbidden, "accessDenied", "Access Denied: Job x")
	code, errb, rd := loadAgain(t, s, inEU, twoRows)
	clean(t, s, code, errb, "looking for the load job of an earlier attempt, nothing was loaded: accessDenied: ")
	if s.Count(bqfake.OpUpload) != 0 || rd.begun.Load() {
		t.Errorf("%d uploads, input read: %v", s.Count(bqfake.OpUpload), rd.begun.Load())
	}
}

// Another pod of the same work makes the job after this one looked for it.
func TestLoadRace(t *testing.T) {
	large := strings.Repeat("{\"id\":\""+strings.Repeat("x", 1000)+"\"}\n", 40<<10)
	bad := &bq.ErrorProto{Reason: "invalid", Message: "Error while reading data"}
	for name, tc := range map[string]struct {
		in     string
		upload int // the upload request before which the other's job is made
		past   bqfake.Past
		code   int
		log    string
	}{
		"succeeded":                      {twoRows, 1, bqfake.Past{}, 0, workJob(0) + skipped},
		"running":                        {twoRows, 1, bqfake.Past{Running: 2}, 0, workJob(0) + skipped},
		"failed":                         {twoRows, 1, bqfake.Past{Error: bad}, 1, "the node must be started again: job my-project:europe-west1." + workJob(0) + ": invalid"},
		"before the input is read":       {large, 1, bqfake.Past{}, 0, workJob(0) + skipped},
		"at the end of a large input":    {large, 3, bqfake.Past{Running: 1}, 0, workJob(0) + skipped},
		"failed, before the input's end": {large, 1, bqfake.Past{Error: bad}, 1, "the node must be started again"},
	} {
		t.Run(name, func(t *testing.T) {
			s := bqfake.New(t)
			tc.past.Location = "europe-west1"
			uploads := 0
			s.Break = func(r *http.Request) bool {
				if strings.HasPrefix(r.URL.Path, "/upload/") {
					if uploads++; uploads == tc.upload {
						s.Add(workJob(0), tc.past)
					}
				}
				return false
			}
			code, errb, rd := loadAgain(t, s, inEU, tc.in)
			if code != tc.code || !strings.Contains(errb, tc.log) || code == 0 && !rd.ended.Load() {
				t.Errorf("exit %d, input read to its end: %v, stderr %s", code, rd.ended.Load(), errb)
			}
			if len(s.Jobs()) != 1 || len(s.Cancelled()) != 0 {
				t.Errorf("jobs %v, cancelled %v", ids(s), s.Cancelled())
			}
		})
	}
}

// Where a repeat cannot be recognised the load goes on as ever, with a job
// ID of its own and nothing looked for.
func TestLoadUnprotected(t *testing.T) {
	const off = "restart protection is off: "
	for name, tc := range map[string]struct{ work, cfg, log string }{
		"no work ID":           {"", inEU, ""},
		"no work ID, location": {"", "", ""},
		"no location":          {testWork, "", off + "the config has no location"},
		"bad characters":       {"a/b", inEU, off + "RUNNEL_WORK_ID cannot be"},
		"a line's end":         {"ab\n", inEU, off + "RUNNEL_WORK_ID cannot be"},
		"too long":             {strings.Repeat("a", 1024-16-3+1), inEU, off + "RUNNEL_WORK_ID cannot be"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(envWorkID, tc.work)
			s := bqfake.New(t)
			lookedFirst := false
			s.Break = func(r *http.Request) bool {
				lookedFirst = lookedFirst || r.Method == http.MethodGet && len(s.Jobs()) == 0
				return false
			}
			for range 2 {
				code, _, errb := runLoad(t, s, tc.cfg, twoRows)
				if code != 0 || strings.Count(errb, off) != min(len(tc.log), 1) || !strings.Contains(errb, tc.log) {
					t.Errorf("exit %d, %s", code, errb)
				}
			}
			got := ids(s)
			if len(got) != 2 || got[0] == got[1] || len(got[0]) != len(idPrefix)+36 || lookedFirst {
				t.Errorf("jobs %v, looked first: %v", got, lookedFirst)
			}
		})
	}
	t.Run("longest", func(t *testing.T) {
		work := strings.Repeat("a", 1024-16-3)
		t.Setenv(envWorkID, work)
		s := bqfake.New(t)
		if code, _, errb := runLoad(t, s, inEU, twoRows); code != 0 || !slices.Equal(ids(s), []string{idPrefix + work + "_0"}) {
			t.Errorf("exit %d, %s", code, errb)
		}
	})
}

// A query is not protected: its job's ID is new each time.
func TestQueryHasNoWork(t *testing.T) {
	t.Setenv(envWorkID, testWork)
	s := bqfake.New(t)
	for range 2 {
		if code, _, errb := runQuery(t, s, `"query":"DELETE FROM t WHERE true","location":"EU"`); code != 0 {
			t.Fatal(errb)
		}
	}
	if got := ids(s); len(got) != 2 || strings.Contains(got[0]+got[1], testWork) {
		t.Errorf("jobs %v", got)
	}
}

// Waiting for an earlier attempt's job ends as waiting for one's own does.
func TestEarlierJobStopAndTimeout(t *testing.T) {
	for _, timeout := range []bool{true, false} {
		t.Run(fmt.Sprintf("timeout %v", timeout), func(t *testing.T) {
			t.Setenv(envWorkID, testWork)
			s := bqfake.New(t)
			s.Add(workJob(0), bqfake.Past{Location: "europe-west1", Running: -1})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg, want := `"mode":"load","dataset":"d","table":"t"`+inEU, 0
			if timeout {
				cfg, want = cfg+`,"timeoutMs":300`, 1
			} else {
				time.AfterFunc(300*time.Millisecond, cancel)
			}
			code, _, errb := runCtx(ctx, t, s, cfg, strings.NewReader(twoRows))
			if code != want || timeout != strings.Contains(errb, "took more than 300 ms") || !slices.Equal(s.Cancelled(), []string{workJob(0)}) || len(s.Jobs()) != 1 {
				t.Errorf("exit %d, cancelled %v, %s", code, s.Cancelled(), errb)
			}
		})
	}
}

// timeoutMs is the job's time, not that of an input which comes slowly after
// the earlier job was waited for.
func TestSlowInputAfterEarlierJob(t *testing.T) {
	for name, past := range map[string]bqfake.Past{"succeeds": {Running: 1}, "fails": {Running: 1, Error: bqfake.Cancelled}} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(envWorkID, testWork)
			s := bqfake.New(t)
			past.Location = "europe-west1"
			s.Add(workJob(0), past)
			pr, pw := io.Pipe()
			go func() {
				_, _ = io.WriteString(pw, twoRows)
				time.Sleep(1500 * time.Millisecond)
				pw.Close()
			}()
			code, _, errb := runCtx(context.Background(), t, s, `"mode":"load","dataset":"d","table":"t","timeoutMs":1200`+inEU, pr)
			if code != 0 {
				t.Errorf("exit %d, %s", code, errb)
			}
		})
	}
}
