package operator

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coordapi"
)

// specWith is inlineSpec with retention r.
func specWith(r *v1alpha1.Retention) v1alpha1.PipelineSpec {
	spec := inlineSpec()
	spec.Retention = r
	return spec
}

// At wind-down the release of a run whose frozen spec sets afterEnd
// carries deleteAfter = completionTime + afterEnd (0 honoured) and
// Explicit when it is made at completion, the same on every try; status.retention.deleteAfter is written before the first try,
// the release is repeated until it succeeds, and only then is
// status.coordinatorReleased written.
func TestReleaseNamesDeleteAfter(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		retention *v1alpha1.Retention
		after     time.Duration
	}{
		"a week":        {&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: week}}, week},
		"two hours":     {&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: 2 * time.Hour}}, 2 * time.Hour},
		"zero":          {&v1alpha1.Retention{AfterEnd: &metav1.Duration{}}, 0},
		"part a second": {&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: 1500 * time.Millisecond}}, 2 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newSupEnvOf(t, specWith(c.retention), "", nil)
			s.passOK()
			s.finish(srcNode, 1, 0)
			s.finish(dstNode, 1, 0)
			s.coord.FailEvict(errors.New("connection refused"), errors.New("503"))
			s.passOK()
			run := s.getRun(runName)
			require.Equal(t, v1alpha1.RunSucceeded, run.Status.Phase)
			require.Equal(t, c.retention, run.Status.PipelineSpec.Retention, "retention is frozen into the run")
			require.NotNil(t, run.Status.CompletionTime)
			want := run.Status.CompletionTime.Add(c.after).UTC()

			// The phase is stored before every release; neither field is
			// before one succeeds.
			s.coord.OnEvict(func() {
				run := s.getRun(runName)
				require.Equal(t, v1alpha1.RunSucceeded, run.Status.Phase)
				require.False(t, run.Status.CoordinatorReleased)
				require.True(t, want.Equal(run.Status.Retention.DeleteAfter.Time), "deleteAfter is recorded before every try")
			})
			for range 2 {
				_, err := s.pass()
				require.Error(t, err)
				run := s.getRun(runName)
				require.False(t, run.Status.CoordinatorReleased)
				require.True(t, want.Equal(run.Status.Retention.DeleteAfter.Time))
			}
			s.passOK()
			s.coord.OnEvict(nil)
			run = s.getRun(runName)
			require.True(t, run.Status.CoordinatorReleased)
			require.NotNil(t, run.Status.Retention)
			require.NotNil(t, run.Status.Retention.DeleteAfter)
			require.True(t, want.Equal(run.Status.Retention.DeleteAfter.Time), "deleteAfter %s, want %s", run.Status.Retention.DeleteAfter, want)

			ended := s.coord.Ended()
			require.Len(t, ended, 3)
			for _, e := range ended {
				require.NotNil(t, e)
				require.Equal(t, *ended[0], *e, "every try names the same object")
			}
			require.Equal(t, runName, ended[0].Run)
			require.Equal(t, string(v1alpha1.RunSucceeded), ended[0].Phase)
			require.True(t, ended[0].EndedAt.Equal(run.Status.CompletionTime.Time))
			require.True(t, want.Equal(ended[0].DeleteAfter))
			require.True(t, ended[0].Explicit)

			s.passOK()
			require.Len(t, s.coord.Ended(), 3, "released once")
		})
	}
}

// week is the afterEnd the tests set where the default used to be.
const week = 168 * time.Hour

// A run whose frozen spec sets no afterEnd (no retention, or retention
// without it) is kept: no status.retention.deleteAfter is recorded, and
// every release says so (Explicit false, no deleteAfter), the same on
// every try. A deleteAfter in status (an earlier version's, or a
// person's) does not make it explicit.
func TestUnsetAfterEndKeeps(t *testing.T) {
	t.Parallel()
	for name, retention := range map[string]*v1alpha1.Retention{
		"no retention": nil,
		"unset":        {TrimConsumed: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newSupEnvOf(t, specWith(retention), "", nil)
			s.passOK()
			s.finish(srcNode, 1, 0)
			s.finish(dstNode, 1, 0)
			s.coord.FailEvict(errors.New("connection refused"))
			s.passOK()
			_, err := s.pass()
			require.Error(t, err)
			run := s.getRun(runName)
			require.False(t, run.Status.CoordinatorReleased)
			require.True(t, run.Status.Retention == nil || run.Status.Retention.DeleteAfter == nil, "no deleteAfter: kept")
			s.passOK()
			run = s.getRun(runName)
			require.True(t, run.Status.CoordinatorReleased)
			require.True(t, run.Status.Retention == nil || run.Status.Retention.DeleteAfter == nil, "no deleteAfter: kept")
			ended := s.coord.Ended()
			require.Len(t, ended, 2)
			for _, e := range ended {
				require.NotNil(t, e)
				require.Equal(t, *ended[0], *e, "every try names the same object")
			}
			require.False(t, ended[0].Explicit)
			require.True(t, ended[0].DeleteAfter.IsZero())
			require.Equal(t, runName, ended[0].Run)
			require.True(t, ended[0].EndedAt.Equal(run.Status.CompletionTime.Time))
		})
	}

	// An earlier version recorded a deleteAfter before its release failed;
	// this version releases the run as kept.
	s := newSupEnvOf(t, specWith(nil), "", nil)
	s.passOK()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.coord.FailEvict(errors.New("connection refused"))
	s.passOK()
	_, err := s.pass()
	require.Error(t, err)
	old := metav1.NewTime(s.clock.Now().Add(week).UTC())
	run := s.getRun(runName)
	run.Status.Retention = &v1alpha1.RetentionStatus{DeleteAfter: &old}
	require.NoError(t, s.c.Status().Update(s.ctx, run))
	s.passOK()
	ended := s.coord.Ended()
	require.False(t, ended[len(ended)-1].Explicit)
	require.True(t, ended[len(ended)-1].DeleteAfter.IsZero())
}

// previousCoordinator answers as a plan-5 coordinator does: the DELETE is a
// 204 whatever its body (which it never reads), the GET a 404.
func previousCoordinator(t *testing.T) (*httptest.Server, *int) {
	released := new(int)
	mux := http.NewServeMux()
	mux.HandleFunc("DELETE /v1/namespaces/{ns}/runs/{uid}", func(w http.ResponseWriter, _ *http.Request) {
		*released++
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/namespaces/{ns}/runs/{uid}", http.NotFound)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, released
}

// A coordinator of the previous version ignores the release's body and
// answers 204: the run is recorded as released, with its deleteAfter (the
// slow sweep adopts the run at that time).
func TestReleaseToPreviousCoordinator(t *testing.T) {
	t.Parallel()
	s := newSupEnvOf(t, specWith(&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: time.Hour}}), "", nil)
	old, released := previousCoordinator(t)
	s.r.Cfg.Coord = coordapi.NewClient(old.URL, func() (string, error) { return "tok", nil }, nil)
	s.passOK()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.passOK()
	s.passOK()
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunSucceeded, run.Status.Phase)
	require.True(t, run.Status.CoordinatorReleased)
	require.Equal(t, 1, *released)
	require.NotNil(t, run.Status.Retention)
	require.True(t, run.Status.CompletionTime.Add(time.Hour).Equal(run.Status.Retention.DeleteAfter.Time))
}

// dueAt is t + after rounded up to the second, as endedOf rounds.
func dueAt(t time.Time, after time.Duration) time.Time {
	due := t.Add(after)
	if s := due.Truncate(time.Second); s.Before(due) {
		due = s.Add(time.Second)
	}
	return due.UTC()
}

// A run first released long after it completed (its namespace was not
// ready for weeks, say) is due afterEnd after that first release, not at
// completionTime + afterEnd, which is already past (ruling P27). afterEnd 0
// still means at once: now, not the past.
func TestReleaseLateCountsFromFirstRelease(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		retention *v1alpha1.Retention
		after     time.Duration
	}{
		"a week": {&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: week}}, week},
		"zero":   {&v1alpha1.Retention{AfterEnd: &metav1.Duration{}}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newSupEnvOf(t, specWith(c.retention), "", nil)
			s.passOK()
			s.finish(srcNode, 1, 0)
			s.finish(dstNode, 1, 0)
			s.coord.FailEvict(errors.New("namespace not ready"))
			s.passOK()
			run := s.getRun(runName)
			require.Equal(t, v1alpha1.RunSucceeded, run.Status.Phase)
			completed := run.Status.CompletionTime.Time
			_, err := s.pass()
			require.Error(t, err, "the first release fails")

			s.clock.Advance(30 * 24 * time.Hour)
			s.r = s.reconciler() // an operator restart in between
			s.passOK()
			run = s.getRun(runName)
			require.True(t, run.Status.CoordinatorReleased)
			first := dueAt(completed, c.after) // the failed try counted from completion, which was then
			require.True(t, first.Equal(run.Status.Retention.DeleteAfter.Time),
				"deleteAfter %s, want the value recorded before the first try, %s", run.Status.Retention.DeleteAfter, first)
			ended := s.coord.Ended()
			require.Len(t, ended, 2)
			require.Equal(t, *ended[0], *ended[1], "the retry names the recorded time")
		})
	}
}

// The scratch test of review C turned around: a Run that completed 30 days
// ago and was never released is released now with deleteAfter = now +
// afterEnd. Its retry, after a failed call and after an operator restart,
// names that same time; status records it before the first call.
func TestReleaseOfLongEndedRun(t *testing.T) {
	t.Parallel()
	s := newSupEnvOf(t, specWith(&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: week}}), "", nil)
	s.passOK()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.coord.FailEvict(errors.New("namespace not ready"))
	// The pass that stores the phase does not release; the clock then
	// moves 30 days before the first wind-down pass.
	s.passOK()
	s.clock.Advance(30 * 24 * time.Hour)
	released := s.clock.Now()
	want := dueAt(released, week)
	s.coord.OnEvict(func() {
		run := s.getRun(runName)
		require.False(t, run.Status.CoordinatorReleased)
		require.NotNil(t, run.Status.Retention, "deleteAfter is recorded before the call")
		require.True(t, want.Equal(run.Status.Retention.DeleteAfter.Time), "recorded %s, want %s", run.Status.Retention.DeleteAfter, want)
	})
	_, err := s.pass()
	require.Error(t, err)
	s.clock.Advance(time.Hour)
	s.coord.FailEvict(errors.New("503"))
	_, err = s.pass()
	require.Error(t, err)
	s.clock.Advance(time.Hour)
	s.r = s.reconciler() // an operator restart: no memory of the passes
	s.passOK()
	s.coord.OnEvict(nil)

	run := s.getRun(runName)
	require.True(t, run.Status.CoordinatorReleased)
	require.True(t, want.Equal(run.Status.Retention.DeleteAfter.Time), "deleteAfter %s, want %s", run.Status.Retention.DeleteAfter, want)
	require.True(t, want.After(run.Status.CompletionTime.Add(week)))
	ended := s.coord.Ended()
	require.Len(t, ended, 3)
	for _, e := range ended {
		require.Equal(t, *ended[0], *e, "every try names the recorded time")
	}
	require.True(t, want.Equal(ended[0].DeleteAfter))
	require.True(t, ended[0].EndedAt.Equal(run.Status.CompletionTime.Time), "endedAt is still the completion")
}

// A deleteAfter already in status (written by a person to postpone the
// deletion) is never replaced: the release names it.
func TestReleaseKeepsAWrittenDeleteAfter(t *testing.T) {
	t.Parallel()
	s := newSupEnvOf(t, specWith(&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: week}}), "", nil)
	s.passOK()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.coord.FailEvict(errors.New("connection refused"))
	s.passOK()
	_, err := s.pass()
	require.Error(t, err)
	later := metav1.NewTime(s.clock.Now().Add(90 * 24 * time.Hour).UTC())
	run := s.getRun(runName)
	run.Status.Retention = &v1alpha1.RetentionStatus{DeleteAfter: &later}
	require.NoError(t, s.c.Status().Update(s.ctx, run))
	s.passOK()
	run = s.getRun(runName)
	require.True(t, run.Status.CoordinatorReleased)
	require.True(t, later.Equal(run.Status.Retention.DeleteAfter), "deleteAfter %s, want %s", run.Status.Retention.DeleteAfter, later)
	ended := s.coord.Ended()
	require.True(t, later.Time.Equal(ended[len(ended)-1].DeleteAfter))
}

// The ordinary case: released a few seconds after completion, the run is
// due afterEnd after that release, to the second.
func TestReleaseSecondsAfterCompletion(t *testing.T) {
	t.Parallel()
	s := newSupEnvOf(t, specWith(&v1alpha1.Retention{AfterEnd: &metav1.Duration{Duration: 2 * time.Hour}}), "", nil)
	s.passOK()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.coord.FailEvict(errors.New("connection refused"))
	s.passOK()
	s.clock.Advance(3 * time.Second)
	_, err := s.pass()
	require.Error(t, err)
	run := s.getRun(runName)
	want := dueAt(s.clock.Now(), 2*time.Hour)
	require.True(t, want.Equal(run.Status.CompletionTime.Add(2*time.Hour+3*time.Second)))
	s.clock.Advance(3 * time.Second)
	s.passOK()
	run = s.getRun(runName)
	require.True(t, want.Equal(run.Status.Retention.DeleteAfter.Time), "deleteAfter %s, want %s", run.Status.Retention.DeleteAfter, want)
}
