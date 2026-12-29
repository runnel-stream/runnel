package operator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/schedule"
	"runnel.stream/runnel/test/envtest"
)

// scheduleMaxWait is the controller's MaxWait in tests: a pass every
// 100 ms whatever the next fire time.
const scheduleMaxWait = 100 * time.Millisecond

// scheduleClock is a frozen clock that the test sets.
type scheduleClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *scheduleClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *scheduleClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func (c *scheduleClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// scheduleEnv is one test's Schedule controller: a namespace with the
// Pipeline pipelineName, a clock frozen at the real time when it was made,
// and no Run controller (tests write a Run's phase themselves).
type scheduleEnv struct {
	*testEnv
	clock *scheduleClock
}

// newScheduleEnv makes the namespace and the Pipeline; no controller runs
// until start.
func newScheduleEnv(t *testing.T) *scheduleEnv {
	t.Helper()
	e, _ := newTestEnvOn(t, server.Client, true)
	se := &scheduleEnv{testEnv: e, clock: &scheduleClock{t: time.Now()}}
	se.createPipeline(schedulePipeline())
	return se
}

// startScheduler is newScheduleEnv with the controller started.
func startScheduler(t *testing.T) *scheduleEnv {
	t.Helper()
	e := newScheduleEnv(t)
	e.start()
	return e
}

func schedulePipeline() v1alpha1.PipelineSpec {
	return v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "fetch", Image: "example.com/fetch:1"}}}
}

// start runs a manager with a ScheduleReconciler on the test's namespace;
// the returned stop stops it and waits for it to end (also called at the
// end of the test).
func (e *scheduleEnv) start() (stop func()) {
	e.t.Helper()
	ctx, cancel := context.WithCancel(e.ctx)
	mgr := newTestManager(e.t, server.Config, e.ns)
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(e.t, p.SetupWithManager(mgr))
	r := &ScheduleReconciler{Client: mgr.GetClient(), Projects: p, Now: e.clock.Now, MaxWait: scheduleMaxWait,
		Recorder: e.events, StartCheck: 100 * time.Millisecond}
	require.NoError(e.t, r.SetupWithManager(mgr))
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				e.t.Errorf("manager: %v", err)
			}
		})
	}
	e.t.Cleanup(stop)
	return stop
}

// createSchedule creates a Schedule of pipelineName every minute; mutate
// adjusts its spec first. It returns the Schedule as created.
func (e *scheduleEnv) createSchedule(name string, mutate ...func(*v1alpha1.ScheduleSpec)) *v1alpha1.Schedule {
	e.t.Helper()
	s := &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns},
		Spec: v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}, Cron: "* * * * *"}}
	for _, m := range mutate {
		m(&s.Spec)
	}
	require.NoError(e.t, e.c.Create(e.ctx, s))
	return s
}

// first is the first fire time of s after its creation.
func (e *scheduleEnv) first(s *v1alpha1.Schedule) time.Time {
	e.t.Helper()
	spec, err := schedule.Parse(s.Spec.Cron, s.Spec.TimeZone, s.CreationTimestamp.Time)
	require.NoError(e.t, err)
	return spec.Next(s.CreationTimestamp.Time).UTC()
}

func (e *scheduleEnv) getSchedule(name string) *v1alpha1.Schedule {
	e.t.Helper()
	var s v1alpha1.Schedule
	require.NoError(e.t, e.c.Get(e.ctx, e.key(name), &s))
	return &s
}

// updateSchedule changes the Schedule's spec, retrying on conflicts.
func (e *scheduleEnv) updateSchedule(name string, mutate func(*v1alpha1.ScheduleSpec)) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		s := e.getSchedule(name)
		mutate(&s.Spec)
		err := e.c.Update(e.ctx, s)
		require.True(e.t, err == nil || apierrors.IsConflict(err), "%v", err)
		return err == nil
	}, waitTimeout, waitTick)
}

// scheduleRuns lists the Runs of s straight from the API server.
func (e *scheduleEnv) scheduleRuns(s *v1alpha1.Schedule) []v1alpha1.Run {
	e.t.Helper()
	var list v1alpha1.RunList
	require.NoError(e.t, e.c.List(e.ctx, &list, client.InNamespace(e.ns), client.MatchingLabels{names.LabelScheduleUID: string(s.UID)}))
	return list.Items
}

// waitSchedule waits until cond holds for the Schedule and returns it.
func (e *scheduleEnv) waitSchedule(name, what string, cond func(*v1alpha1.Schedule) bool) *v1alpha1.Schedule {
	e.t.Helper()
	var last v1alpha1.Schedule
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		if err := e.c.Get(e.ctx, e.key(name), &last); err == nil && cond(&last) {
			return &last
		}
		time.Sleep(waitTick)
	}
	e.t.Fatalf("schedule %s: want %s; last status %+v", name, what, last.Status)
	return nil
}

// scheduleReady is the Ready condition of s, nil when there is none.
func scheduleReady(s *v1alpha1.Schedule) *metav1.Condition {
	return meta.FindStatusCondition(s.Status.Conditions, v1alpha1.ConditionReady)
}

// isScheduleReady: Ready has status and reason.
func isScheduleReady(s *v1alpha1.Schedule, status metav1.ConditionStatus, reason string) bool {
	c := scheduleReady(s)
	return c != nil && c.Status == status && c.Reason == reason
}

// waitNext waits until the Schedule is Ready, has its anchor and its next
// fire time is next: the controller has seen it while the clock is before
// next.
func (e *scheduleEnv) waitNext(name string, next time.Time) *v1alpha1.Schedule {
	e.t.Helper()
	return e.waitSchedule(name, "Ready, next "+next.String(), func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionTrue, reasonScheduleReady) && s.Status.Anchor != nil &&
			s.Status.NextScheduleTime != nil && s.Status.NextScheduleTime.Time.Equal(next)
	})
}

// waitRunOf waits until the Run of s for fire time t exists.
func (e *scheduleEnv) waitRunOf(s *v1alpha1.Schedule, t time.Time) *v1alpha1.Run {
	e.t.Helper()
	return e.waitExists(schedule.RunName(s.Name, t))
}

func (e *scheduleEnv) waitExists(name string) *v1alpha1.Run {
	e.t.Helper()
	return e.waitRun(name, "existence", func(*v1alpha1.Run) bool { return true })
}

// noRunFor checks for d that s has no Run for fire time t.
func (e *scheduleEnv) noRunFor(s *v1alpha1.Schedule, t time.Time, d time.Duration) {
	e.t.Helper()
	name := schedule.RunName(s.Name, t)
	require.Never(e.t, func() bool {
		var run v1alpha1.Run
		return e.c.Get(context.Background(), e.key(name), &run) == nil
	}, d, waitTick, "run %s was created", name)
}

// runCountStays checks for d that s keeps n Runs.
func (e *scheduleEnv) runCountStays(s *v1alpha1.Schedule, n int, d time.Duration) {
	e.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		require.Len(e.t, e.scheduleRuns(s), n)
		time.Sleep(waitTick)
	}
}

// setPhase writes phase into the Run's status, as the Run controller would.
func (e *scheduleEnv) setPhase(name string, phase v1alpha1.RunPhase) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		run := e.getRun(name)
		run.Status.Phase = phase
		if phase.Terminal() {
			now := metav1.Now()
			run.Status.CompletionTime = &now
		}
		err := e.c.Status().Update(e.ctx, run)
		require.True(e.t, err == nil || apierrors.IsConflict(err), "%v", err)
		return err == nil
	}, waitTimeout, waitTick)
}

// eventCount counts the Events so far whose type and reason are typeReason
// ("Warning MissedDeadline").
func (e *scheduleEnv) eventCount(typeReason string) int {
	n := 0
	for _, ev := range e.events.List() {
		if strings.HasPrefix(ev, typeReason+" ") {
			n++
		}
	}
	return n
}

func timeEq(mt *metav1.Time, t time.Time) bool { return mt != nil && mt.Time.Equal(t) }

func TestScheduleFires(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	restarts := int32(3)
	s := e.createSchedule("nightly", func(spec *v1alpha1.ScheduleSpec) {
		spec.Params = &apiextensionsv1.JSON{Raw: []byte(`{"day":"monday"}`)}
		spec.MaxRestarts = &restarts
	})
	m := e.first(s)
	e.waitNext(s.Name, m)
	require.Empty(t, e.scheduleRuns(s))

	e.clock.Set(m)
	run := e.waitRunOf(s, m)
	require.Equal(t, s.Name, run.Labels[names.LabelSchedule])
	require.Equal(t, string(s.UID), run.Labels[names.LabelScheduleUID])
	require.Equal(t, names.StartedViaCron, run.Labels[names.StartedViaLabel])
	require.Equal(t, m.UTC().Format(time.RFC3339), run.Annotations[names.AnnotationScheduledTime])
	require.Equal(t, pipelineName, run.Spec.PipelineRef.Name)
	require.NotNil(t, run.Spec.Params)
	require.JSONEq(t, `{"day":"monday"}`, string(run.Spec.Params.Raw))
	require.Equal(t, &restarts, run.Spec.MaxRestarts)
	require.Empty(t, run.OwnerReferences)
	require.Empty(t, run.Finalizers)

	got := e.waitSchedule(s.Name, "fired", func(s *v1alpha1.Schedule) bool {
		return timeEq(s.Status.LastScheduleTime, m) && timeEq(s.Status.NextScheduleTime, m.Add(time.Minute))
	})
	require.NotNil(t, got.Status.LastRun)
	require.Equal(t, run.Name, got.Status.LastRun.Name)
	require.Nil(t, got.Status.LastSkipped)
	require.True(t, isScheduleReady(got, metav1.ConditionTrue, reasonScheduleReady))
	require.Equal(t, got.Generation, got.Status.ObservedGeneration)
	require.Eventually(t, func() bool { return e.eventCount("Normal Fired") == 1 }, waitTimeout, waitTick)

	e.runCountStays(s, 1, time.Second)
	require.Equal(t, 1, e.eventCount("Normal Fired"))

	// lastRun.phase follows the Run's.
	e.setPhase(run.Name, v1alpha1.RunRunning)
	e.waitSchedule(s.Name, "lastRun Running", func(s *v1alpha1.Schedule) bool {
		return s.Status.LastRun != nil && s.Status.LastRun.Phase == v1alpha1.RunRunning
	})
}

// TestScheduleRestartAfterCreate: the Run of m exists (an operator created
// it and stopped before writing the status): a restarted operator records
// the fire, makes no second Run and does not count that Run as previous.
func TestScheduleRestartAfterCreate(t *testing.T) {
	t.Parallel()
	e := newScheduleEnv(t)
	s := e.createSchedule("restart", func(spec *v1alpha1.ScheduleSpec) { spec.Overlap = v1alpha1.OverlapSkip })
	m := e.first(s)
	run := scheduleRun(s, m)
	require.NoError(t, e.c.Create(e.ctx, run))
	e.setPhase(run.Name, v1alpha1.RunRunning)

	e.clock.Set(m.Add(5 * time.Second))
	e.start()
	got := e.waitSchedule(s.Name, "fire of m recorded", func(s *v1alpha1.Schedule) bool {
		return timeEq(s.Status.LastScheduleTime, m)
	})
	require.Nil(t, got.Status.LastSkipped)
	require.NotNil(t, got.Status.LastRun)
	require.Equal(t, run.Name, got.Status.LastRun.Name)
	e.runCountStays(s, 1, time.Second)
	require.Nil(t, e.getSchedule(s.Name).Status.LastSkipped)
	require.Zero(t, e.eventCount("Normal PreviousRunning"))
}

func TestScheduleMissedDeadline(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("late", func(spec *v1alpha1.ScheduleSpec) {
		spec.Cron = "*/2 * * * *"
		spec.StartingDeadline = &metav1.Duration{Duration: time.Minute}
	})
	m := e.first(s)
	e.waitNext(s.Name, m)

	e.clock.Set(m.Add(time.Minute + time.Second))
	got := e.waitSchedule(s.Name, "m skipped", func(s *v1alpha1.Schedule) bool {
		return s.Status.LastSkipped != nil && s.Status.LastSkipped.Time.Time.Equal(m)
	})
	require.Equal(t, v1alpha1.SkipMissedDeadline, got.Status.LastSkipped.Reason)
	require.Equal(t, "missed by 1m1s (startingDeadline 1m0s)", got.Status.LastSkipped.Message)
	require.True(t, timeEq(got.Status.LastScheduleTime, m))
	require.True(t, isScheduleReady(got, metav1.ConditionTrue, reasonScheduleReady))
	require.Empty(t, e.scheduleRuns(s))
	require.Eventually(t, func() bool { return e.eventCount("Warning MissedDeadline") == 1 }, waitTimeout, waitTick)

	// Four more fire times pass (m+2m … m+8m), all missed: one skip, of
	// the latest, no catch-up.
	e.clock.Set(m.Add(9*time.Minute + 10*time.Second))
	got = e.waitSchedule(s.Name, "m+8m skipped", func(s *v1alpha1.Schedule) bool {
		return s.Status.LastSkipped != nil && s.Status.LastSkipped.Time.Time.Equal(m.Add(8*time.Minute))
	})
	require.True(t, timeEq(got.Status.LastScheduleTime, m.Add(8*time.Minute)))
	require.Equal(t, v1alpha1.SkipMissedDeadline, got.Status.LastSkipped.Reason)
	e.runCountStays(s, 0, time.Second)
	require.Equal(t, 2, e.eventCount("Warning MissedDeadline"))
}

func TestScheduleOverlap(t *testing.T) {
	t.Parallel()
	t.Run("Skip", func(t *testing.T) {
		t.Parallel()
		e := startScheduler(t)
		s := e.createSchedule("skip", func(spec *v1alpha1.ScheduleSpec) { spec.Overlap = v1alpha1.OverlapSkip })
		m := e.first(s)
		e.waitNext(s.Name, m)
		e.clock.Set(m)
		first := e.waitRunOf(s, m)
		e.setPhase(first.Name, v1alpha1.RunRunning)

		e.clock.Set(m.Add(time.Minute))
		got := e.waitSchedule(s.Name, "m+1m skipped", func(s *v1alpha1.Schedule) bool {
			return s.Status.LastSkipped != nil && s.Status.LastSkipped.Time.Time.Equal(m.Add(time.Minute))
		})
		require.Equal(t, v1alpha1.SkipPreviousRunning, got.Status.LastSkipped.Reason)
		require.Equal(t, "run "+first.Name+" has not ended", got.Status.LastSkipped.Message)
		require.True(t, timeEq(got.Status.LastScheduleTime, m.Add(time.Minute)))
		e.runCountStays(s, 1, 500*time.Millisecond)
		require.Equal(t, 1, e.eventCount("Normal PreviousRunning"))

		e.setPhase(first.Name, v1alpha1.RunSucceeded)
		e.clock.Set(m.Add(2 * time.Minute))
		e.waitRunOf(s, m.Add(2*time.Minute))
		require.Len(t, e.scheduleRuns(s), 2)
	})
	t.Run("Allow", func(t *testing.T) {
		t.Parallel()
		e := startScheduler(t)
		s := e.createSchedule("allow", func(spec *v1alpha1.ScheduleSpec) { spec.Overlap = v1alpha1.OverlapAllow })
		m := e.first(s)
		e.waitNext(s.Name, m)
		e.clock.Set(m)
		first := e.waitRunOf(s, m)
		e.setPhase(first.Name, v1alpha1.RunRunning)

		e.clock.Set(m.Add(time.Minute))
		e.waitRunOf(s, m.Add(time.Minute))
		require.Len(t, e.scheduleRuns(s), 2)
		require.Nil(t, e.getSchedule(s.Name).Status.LastSkipped)
	})
}

func TestScheduleSuspend(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("paused", func(spec *v1alpha1.ScheduleSpec) { spec.Suspend = true })
	m := e.first(s)
	got := e.waitSchedule(s.Name, "Ready, suspended", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionTrue, reasonScheduleReady) && s.Status.Anchor != nil && s.Status.Anchor.Suspended
	})
	require.Nil(t, got.Status.NextScheduleTime)
	for i := range 3 {
		e.clock.Set(m.Add(time.Duration(i) * time.Minute))
		e.runCountStays(s, 0, 300*time.Millisecond)
	}
	got = e.getSchedule(s.Name)
	require.Nil(t, got.Status.NextScheduleTime)
	require.Nil(t, got.Status.LastScheduleTime)
	require.True(t, isScheduleReady(got, metav1.ConditionTrue, reasonScheduleReady))
}

func TestScheduleResumeDoesNotCatchUp(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("resume", func(spec *v1alpha1.ScheduleSpec) { spec.Suspend = true })
	m := e.first(s)
	e.waitSchedule(s.Name, "suspended", func(s *v1alpha1.Schedule) bool {
		return s.Status.Anchor != nil && s.Status.Anchor.Suspended
	})
	e.clock.Set(m)
	e.runCountStays(s, 0, 300*time.Millisecond)

	resumed := m.Add(time.Minute + 20*time.Second)
	e.clock.Set(resumed)
	e.updateSchedule(s.Name, func(spec *v1alpha1.ScheduleSpec) { spec.Suspend = false })
	e.waitNext(s.Name, m.Add(2*time.Minute))
	got := e.getSchedule(s.Name)
	require.False(t, got.Status.Anchor.Suspended)
	require.True(t, got.Status.Anchor.Time.Time.Equal(resumed), "anchor %v", got.Status.Anchor.Time)
	e.noRunFor(s, m, 500*time.Millisecond)
	e.noRunFor(s, m.Add(time.Minute), 100*time.Millisecond)

	e.clock.Set(m.Add(2 * time.Minute))
	e.waitRunOf(s, m.Add(2*time.Minute))
	e.runCountStays(s, 1, 500*time.Millisecond)
}

// TestScheduleEditDoesNotFireThePast: an edit seen after a fire time not
// yet acted on does not fire it. The operator is stopped while the edit is
// made and the clock moved past f, so that no pass sees one without the
// other: the edit counts from when the operator sees it.
func TestScheduleEditDoesNotFireThePast(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		edit   func(*v1alpha1.ScheduleSpec)
		check  func(*v1alpha1.ScheduleAnchor) bool
		next   time.Duration // after f, the first fire time of the edited Schedule
		reason string
	}{
		{"cron", func(s *v1alpha1.ScheduleSpec) { s.Cron = "* * * * *" },
			func(a *v1alpha1.ScheduleAnchor) bool { return a.Cron == "* * * * *" }, time.Minute, "cron"},
		{"timeZone", func(s *v1alpha1.ScheduleSpec) { s.TimeZone = "Asia/Kolkata" },
			func(a *v1alpha1.ScheduleAnchor) bool { return a.TimeZone == "Asia/Kolkata" }, 2 * time.Minute, "zone"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newScheduleEnv(t)
			stop := e.start()
			s := e.createSchedule("edit-"+c.reason, func(spec *v1alpha1.ScheduleSpec) { spec.Cron = "*/2 * * * *" })
			f := e.first(s)
			e.waitNext(s.Name, f)

			stop()
			e.updateSchedule(s.Name, c.edit)
			e.clock.Set(f.Add(10 * time.Second))
			e.start()
			got := e.waitSchedule(s.Name, "anchor moved", func(s *v1alpha1.Schedule) bool {
				return s.Status.Anchor != nil && c.check(s.Status.Anchor)
			})
			require.False(t, got.Status.Anchor.Time.Time.Before(f), "anchor %v before f %v", got.Status.Anchor.Time, f)
			e.noRunFor(s, f, time.Second)

			e.clock.Set(f.Add(c.next))
			e.waitRunOf(s, f.Add(c.next))
			require.Len(t, e.scheduleRuns(s), 1)
		})
	}
}

// TestScheduleEditWhileRunning is TestScheduleEditDoesNotFireThePast with
// the operator running throughout: the Pipeline is deleted so that nothing
// fires while the clock passes f, the edit is seen (the anchor moves while
// the Schedule is not Ready), and the Pipeline comes back.
func TestScheduleEditWhileRunning(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		edit  func(*v1alpha1.ScheduleSpec)
		check func(*v1alpha1.ScheduleAnchor) bool
		next  time.Duration // after f, the first fire time of the edited Schedule
	}{
		{"cron", func(s *v1alpha1.ScheduleSpec) { s.Cron = "* * * * *" },
			func(a *v1alpha1.ScheduleAnchor) bool { return a.Cron == "* * * * *" }, time.Minute},
		{"timeZone", func(s *v1alpha1.ScheduleSpec) { s.TimeZone = "Asia/Kolkata" },
			func(a *v1alpha1.ScheduleAnchor) bool { return a.TimeZone == "Asia/Kolkata" }, 2 * time.Minute},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := startScheduler(t)
			s := e.createSchedule("live-"+strings.ToLower(c.name), func(spec *v1alpha1.ScheduleSpec) { spec.Cron = "*/2 * * * *" })
			f := e.first(s)
			e.waitNext(s.Name, f)

			require.NoError(t, e.c.Delete(e.ctx, &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: pipelineName, Namespace: e.ns}}))
			e.waitSchedule(s.Name, "NoPipeline", func(s *v1alpha1.Schedule) bool {
				return isScheduleReady(s, metav1.ConditionFalse, reasonNoPipeline)
			})
			e.clock.Set(f.Add(10 * time.Second))
			e.updateSchedule(s.Name, c.edit)
			got := e.waitSchedule(s.Name, "anchor moved", func(s *v1alpha1.Schedule) bool {
				return s.Status.Anchor != nil && c.check(s.Status.Anchor)
			})
			require.False(t, got.Status.Anchor.Time.Time.Before(f), "anchor %v before f %v", got.Status.Anchor.Time, f)
			require.True(t, isScheduleReady(got, metav1.ConditionFalse, reasonNoPipeline))

			e.createPipeline(schedulePipeline())
			e.waitNext(s.Name, f.Add(c.next))
			e.noRunFor(s, f, time.Second)
			require.Nil(t, e.getSchedule(s.Name).Status.LastScheduleTime)

			e.clock.Set(f.Add(c.next))
			e.waitRunOf(s, f.Add(c.next))
			e.runCountStays(s, 1, 500*time.Millisecond)
		})
	}
}

// conflictOnce wraps the test's API server client so that the first
// status update of a Schedule for which when holds fails with a Conflict,
// as a pass on a stale cached Schedule would.
func (e *scheduleEnv) conflictOnce(when func(*v1alpha1.Schedule) bool) (client.Client, func() bool) {
	e.t.Helper()
	ww, err := client.NewWithWatch(server.Config, client.Options{Scheme: envtest.Scheme})
	require.NoError(e.t, err)
	var mu sync.Mutex
	done := false
	c := interceptor.NewClient(ww, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if s, ok := obj.(*v1alpha1.Schedule); ok && sub == "status" {
				mu.Lock()
				hit := !done && when(s)
				done = done || hit
				mu.Unlock()
				if hit {
					return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("schedules").GroupResource(), s.Name,
						errors.New("the object has been modified"))
				}
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	return c, func() bool { mu.Lock(); defer mu.Unlock(); return done }
}

// handReconciler is a ScheduleReconciler on c, driven by hand.
func (e *scheduleEnv) handReconciler(c client.Client) *ScheduleReconciler {
	return &ScheduleReconciler{Client: c, Now: e.clock.Now, MaxWait: scheduleMaxWait, Recorder: e.events}
}

func (e *scheduleEnv) reconcileOnce(r *ScheduleReconciler, name string) ctrl.Result {
	e.t.Helper()
	res, err := r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key(name)})
	require.NoError(e.t, err)
	return res
}

// TestScheduleStatusConflictIsQuiet: the status write after a fire
// conflicts (the Run's create event started a pass on a cached Schedule
// without the new lastScheduleTime): the pass returns no error and asks
// for a requeue; the next pass finds the Run, makes no second one, and the
// Fired event is emitted once, after the write that records it.
func TestScheduleStatusConflictIsQuiet(t *testing.T) {
	t.Parallel()
	e := newScheduleEnv(t)
	c, hit := e.conflictOnce(func(s *v1alpha1.Schedule) bool { return s.Status.LastScheduleTime != nil })
	r := e.handReconciler(c)
	s := e.createSchedule("conflict")
	m := e.first(s)
	e.clock.Set(m)

	res := e.reconcileOnce(r, s.Name)
	require.True(t, hit())
	require.Positive(t, res.RequeueAfter)
	require.Len(t, e.scheduleRuns(s), 1)
	require.Zero(t, e.eventCount("Normal Fired"))
	require.Nil(t, e.getSchedule(s.Name).Status.LastScheduleTime)

	e.reconcileOnce(r, s.Name)
	got := e.getSchedule(s.Name)
	require.True(t, timeEq(got.Status.LastScheduleTime, m))
	require.Len(t, e.scheduleRuns(s), 1)
	require.Equal(t, 1, e.eventCount("Normal Fired"))

	e.reconcileOnce(r, s.Name)
	require.Len(t, e.scheduleRuns(s), 1)
	require.Equal(t, 1, e.eventCount("Normal Fired"))
}

// TestScheduleRunNameTakenAfterWrite: the RunNameTaken Warning is emitted
// only once its status write succeeds; a pass whose write conflicts emits
// nothing.
func TestScheduleRunNameTakenAfterWrite(t *testing.T) {
	t.Parallel()
	e := newScheduleEnv(t)
	c, hit := e.conflictOnce(func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionFalse, reasonRunNameTaken)
	})
	r := e.handReconciler(c)
	s := e.createSchedule("taken-write")
	m := e.first(s)
	foreign := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: schedule.RunName(s.Name, m), Namespace: e.ns,
		Labels: map[string]string{names.LabelScheduleUID: "other"}},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}}}
	require.NoError(t, e.c.Create(e.ctx, foreign))
	e.clock.Set(m.Add(5 * time.Second))

	res := e.reconcileOnce(r, s.Name)
	require.True(t, hit())
	require.Positive(t, res.RequeueAfter)
	require.Zero(t, e.eventCount("Warning RunNameTaken"))

	e.reconcileOnce(r, s.Name)
	require.True(t, isScheduleReady(e.getSchedule(s.Name), metav1.ConditionFalse, reasonRunNameTaken))
	require.Equal(t, 1, e.eventCount("Warning RunNameTaken"))
}

func TestScheduleNotReady(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("bad", func(spec *v1alpha1.ScheduleSpec) { spec.Cron = "@daily" })
	_, perr := schedule.Parse("@daily", "", e.clock.Now())
	require.Error(t, perr)
	got := e.waitSchedule(s.Name, "InvalidCron", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionFalse, reasonInvalidCron)
	})
	require.Equal(t, perr.Error(), scheduleReady(got).Message)
	require.Nil(t, got.Status.NextScheduleTime)

	e.updateSchedule(s.Name, func(spec *v1alpha1.ScheduleSpec) { spec.Cron = "* * * * *" })
	e.waitSchedule(s.Name, "Ready", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionTrue, reasonScheduleReady) && s.Status.NextScheduleTime != nil
	})

	e.updateSchedule(s.Name, func(spec *v1alpha1.ScheduleSpec) { spec.TimeZone = "Mars/Base" })
	got = e.waitSchedule(s.Name, "UnknownTimeZone", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionFalse, reasonUnknownTimeZone)
	})
	require.Equal(t, `unknown time zone "Mars/Base"`, scheduleReady(got).Message)
	require.Nil(t, got.Status.NextScheduleTime)

	e.updateSchedule(s.Name, func(spec *v1alpha1.ScheduleSpec) { spec.TimeZone = "Europe/Berlin" })
	e.waitSchedule(s.Name, "Ready again", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionTrue, reasonScheduleReady) && s.Status.NextScheduleTime != nil
	})
	require.Empty(t, e.scheduleRuns(s))
}

func TestSchedulePipelineDeleted(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("orphan", func(spec *v1alpha1.ScheduleSpec) {
		spec.Cron = "*/2 * * * *"
		spec.StartingDeadline = &metav1.Duration{Duration: time.Minute}
	})
	m := e.first(s)
	e.waitNext(s.Name, m)
	e.clock.Set(m)
	first := e.waitRunOf(s, m)
	e.setPhase(first.Name, v1alpha1.RunSucceeded)

	require.NoError(t, e.c.Delete(e.ctx, &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: pipelineName, Namespace: e.ns}}))
	got := e.waitSchedule(s.Name, "NoPipeline", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionFalse, reasonNoPipeline)
	})
	require.Equal(t, "pipeline "+pipelineName+" not found: nothing fires until it exists", scheduleReady(got).Message)
	require.Nil(t, got.Status.NextScheduleTime)
	e.clock.Set(m.Add(2 * time.Minute))
	e.noRunFor(s, m.Add(2*time.Minute), time.Second)

	// Back after two fire times (m+2m, m+4m), the clock past both and the
	// deadline: one skip at most, then the next fire time's Run.
	e.clock.Set(m.Add(5*time.Minute + 10*time.Second))
	e.createPipeline(schedulePipeline())
	got = e.waitSchedule(s.Name, "Ready", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionTrue, reasonScheduleReady) && timeEq(s.Status.NextScheduleTime, m.Add(6*time.Minute))
	})
	require.True(t, timeEq(got.Status.LastScheduleTime, m.Add(4*time.Minute)))
	// The Warning follows the status write just seen.
	require.Eventually(t, func() bool { return e.eventCount("Warning MissedDeadline") == 1 }, waitTimeout, waitTick)
	e.clock.Set(m.Add(6 * time.Minute))
	e.waitRunOf(s, m.Add(6*time.Minute))
	e.runCountStays(s, 2, 500*time.Millisecond)
	require.Equal(t, 1, e.eventCount("Warning MissedDeadline"))
}

func TestScheduleLongName(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule(strings.Repeat("a", 30) + "-" + strings.Repeat("b", 32))
	require.Len(t, s.Name, 63)
	m := e.first(s)
	e.waitNext(s.Name, m)
	e.clock.Set(m)
	run := e.waitRunOf(s, m)
	require.Len(t, run.Name, 72)
	require.Equal(t, s.Name, run.Labels[names.LabelSchedule])
}

func TestScheduleRunNameTaken(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("taken", func(spec *v1alpha1.ScheduleSpec) {
		spec.Cron = "*/2 * * * *"
		spec.StartingDeadline = &metav1.Duration{Duration: time.Minute}
	})
	m := e.first(s)
	e.waitNext(s.Name, m)
	foreign := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: schedule.RunName(s.Name, m), Namespace: e.ns,
		Labels: map[string]string{names.LabelSchedule: s.Name, names.LabelScheduleUID: "other"}},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "elsewhere"}}}
	require.NoError(t, e.c.Create(e.ctx, foreign))

	e.clock.Set(m.Add(5 * time.Second))
	got := e.waitSchedule(s.Name, "RunNameTaken", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionFalse, reasonRunNameTaken)
	})
	require.Contains(t, scheduleReady(got).Message, foreign.Name)
	require.Nil(t, got.Status.LastScheduleTime)
	require.Nil(t, got.Status.NextScheduleTime)
	// The Warning follows the status write just seen.
	require.Eventually(t, func() bool { return e.eventCount("Warning RunNameTaken") > 0 }, waitTimeout, waitTick)
	time.Sleep(300 * time.Millisecond)
	still := e.getRun(foreign.Name)
	require.Equal(t, foreign.Labels, still.Labels)
	require.Equal(t, "elsewhere", still.Spec.PipelineRef.Name)
	require.Nil(t, e.getSchedule(s.Name).Status.LastScheduleTime)

	e.clock.Set(m.Add(time.Minute + time.Second))
	got = e.waitSchedule(s.Name, "m skipped", func(s *v1alpha1.Schedule) bool {
		return s.Status.LastSkipped != nil && s.Status.LastSkipped.Time.Time.Equal(m)
	})
	require.Equal(t, v1alpha1.SkipMissedDeadline, got.Status.LastSkipped.Reason)

	e.clock.Set(m.Add(2 * time.Minute))
	e.waitRunOf(s, m.Add(2*time.Minute))
	e.waitSchedule(s.Name, "Ready", func(s *v1alpha1.Schedule) bool {
		return isScheduleReady(s, metav1.ConditionTrue, reasonScheduleReady)
	})
	still = e.getRun(foreign.Name)
	require.Equal(t, foreign.Labels, still.Labels)
}

func TestScheduleDeletedLeavesRuns(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("gone")
	m := e.first(s)
	e.waitNext(s.Name, m)
	e.clock.Set(m)
	run := e.waitRunOf(s, m)
	e.waitSchedule(s.Name, "fired", func(s *v1alpha1.Schedule) bool { return timeEq(s.Status.LastScheduleTime, m) })

	require.NoError(t, e.c.Delete(e.ctx, s))
	require.Eventually(t, func() bool {
		var got v1alpha1.Schedule
		return apierrors.IsNotFound(e.c.Get(e.ctx, e.key(s.Name), &got))
	}, waitTimeout, waitTick)
	e.clock.Set(m.Add(time.Minute))
	e.runCountStays(s, 1, time.Second)
	require.Equal(t, run.UID, e.getRun(run.Name).UID)
}

// viewedAs wraps the test's API server client so that every Schedule it
// reads is passed through view first, as a cache that has not seen the
// last write, or an object the CRD would refuse, would show it.
func (e *scheduleEnv) viewedAs(view func(*v1alpha1.Schedule)) client.Client {
	e.t.Helper()
	ww, err := client.NewWithWatch(server.Config, client.Options{Scheme: envtest.Scheme})
	require.NoError(e.t, err)
	return interceptor.NewClient(ww, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if s, ok := obj.(*v1alpha1.Schedule); ok {
				view(s)
			}
			return nil
		},
	})
}

// TestScheduleStaleCacheDoesNotRefire: the fire of m is recorded, its Run
// deleted, and a pass starts on a cached Schedule without lastScheduleTime
// (the Run's create event, say). The uncached Schedule shows the fire
// recorded: no second Run, a quiet requeue.
func TestScheduleStaleCacheDoesNotRefire(t *testing.T) {
	t.Parallel()
	e := newScheduleEnv(t)
	s := e.createSchedule("stale")
	m := e.first(s)
	e.reconcileOnce(e.handReconciler(e.c), s.Name) // anchor and Ready written
	got := e.getSchedule(s.Name)
	require.NotNil(t, got.Status.Anchor)
	got.Status.LastScheduleTime = &metav1.Time{Time: m}
	require.NoError(t, e.c.Status().Update(e.ctx, got))

	e.clock.Set(m.Add(5 * time.Second))
	r := e.handReconciler(e.viewedAs(func(s *v1alpha1.Schedule) { s.Status.LastScheduleTime = nil }))
	r.apiReader = e.c
	res := e.reconcileOnce(r, s.Name)
	require.Positive(t, res.RequeueAfter)
	require.Empty(t, e.scheduleRuns(s))
	require.Zero(t, e.eventCount("Normal Fired"))
	require.True(t, timeEq(e.getSchedule(s.Name).Status.LastScheduleTime, m))
}

// TestScheduleRunNameTakenWarnsOnce: the pending fire is retried while
// its name is taken; the Warning is emitted when the condition becomes
// RunNameTaken, not on every retry.
func TestScheduleRunNameTakenWarnsOnce(t *testing.T) {
	t.Parallel()
	e := newScheduleEnv(t)
	r := e.handReconciler(e.c)
	s := e.createSchedule("taken-once", func(spec *v1alpha1.ScheduleSpec) { spec.Cron = "*/10 * * * *" })
	m := e.first(s)
	foreign := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: schedule.RunName(s.Name, m), Namespace: e.ns},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}}}
	require.NoError(t, e.c.Create(e.ctx, foreign))
	e.clock.Set(m.Add(5 * time.Second))
	for range 4 {
		e.reconcileOnce(r, s.Name)
		require.True(t, isScheduleReady(e.getSchedule(s.Name), metav1.ConditionFalse, reasonRunNameTaken))
		e.clock.Advance(30 * time.Second)
	}
	require.Equal(t, 1, e.eventCount("Warning RunNameTaken"))
	require.Empty(t, e.scheduleRuns(s))
}

// TestScheduleDeletingRunHasEnded: a Run of the Schedule that is being
// deleted (held by a finalizer) counts as ended: overlap Skip fires.
func TestScheduleDeletingRunHasEnded(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s := e.createSchedule("deleting", func(spec *v1alpha1.ScheduleSpec) { spec.Overlap = v1alpha1.OverlapSkip })
	m := e.first(s)
	e.waitNext(s.Name, m)
	old := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "deleting-old", Namespace: e.ns,
		Labels:     map[string]string{names.LabelSchedule: s.Name, names.LabelScheduleUID: string(s.UID)},
		Finalizers: []string{"test.runnel.stream/hold"}},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}}}
	require.NoError(t, e.c.Create(e.ctx, old))
	e.setPhase(old.Name, v1alpha1.RunRunning)
	require.NoError(t, e.c.Delete(e.ctx, old))
	t.Cleanup(func() {
		run := e.getRun(old.Name)
		run.Finalizers = nil
		_ = e.c.Update(context.Background(), run)
	})
	e.waitRun(old.Name, "deletion", func(r *v1alpha1.Run) bool { return r.DeletionTimestamp != nil })

	e.clock.Set(m)
	e.waitRunOf(s, m)
	got := e.waitSchedule(s.Name, "fired", func(s *v1alpha1.Schedule) bool { return timeEq(s.Status.LastScheduleTime, m) })
	require.Nil(t, got.Status.LastSkipped)
	require.Zero(t, e.eventCount("Normal PreviousRunning"))
}

// TestScheduleDowntimeFiresLatestOnce: the operator is down across
// several fire times, the latest still within startingDeadline: one Run,
// for the latest; none for the earlier ones.
func TestScheduleDowntimeFiresLatestOnce(t *testing.T) {
	t.Parallel()
	e := newScheduleEnv(t)
	stop := e.start()
	s := e.createSchedule("downtime")
	m := e.first(s)
	e.waitNext(s.Name, m)
	stop()

	e.clock.Set(m.Add(3*time.Minute + 10*time.Second))
	e.start()
	e.waitRunOf(s, m.Add(3*time.Minute))
	got := e.waitSchedule(s.Name, "fired", func(s *v1alpha1.Schedule) bool {
		return timeEq(s.Status.LastScheduleTime, m.Add(3*time.Minute))
	})
	require.Nil(t, got.Status.LastSkipped)
	e.runCountStays(s, 1, time.Second)
	require.Equal(t, 1, e.eventCount("Normal Fired"))
	require.Zero(t, e.eventCount("Warning MissedDeadline"))
}

// TestScheduleDeadlineClamped: a startingDeadline outside 1m..24h (only
// possible past the CRD, so put in by the client's view) is clamped.
func TestScheduleDeadlineClamped(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		deadline time.Duration
		late     time.Duration
		fires    bool
	}{
		{"min", time.Second, 30 * time.Second, true},
		{"max", 48 * time.Hour, 25 * time.Hour, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newScheduleEnv(t)
			s := e.createSchedule("clamp-"+c.name, func(spec *v1alpha1.ScheduleSpec) { spec.Cron = "0 0 1 * *" })
			f := e.first(s)
			r := e.handReconciler(e.viewedAs(func(s *v1alpha1.Schedule) {
				s.Spec.StartingDeadline = &metav1.Duration{Duration: c.deadline}
			}))
			e.reconcileOnce(r, s.Name)
			e.clock.Set(f.Add(c.late))
			e.reconcileOnce(r, s.Name)
			got := e.getSchedule(s.Name)
			require.True(t, timeEq(got.Status.LastScheduleTime, f))
			if c.fires {
				require.Len(t, e.scheduleRuns(s), 1)
				require.Nil(t, got.Status.LastSkipped)
			} else {
				require.Empty(t, e.scheduleRuns(s))
				require.NotNil(t, got.Status.LastSkipped)
				require.Equal(t, v1alpha1.SkipMissedDeadline, got.Status.LastSkipped.Reason)
				require.Equal(t, "missed by 25h0m0s (startingDeadline 24h0m0s)", got.Status.LastSkipped.Message)
			}
		})
	}
}

// TestScheduleRecreated: a Schedule deleted and made again under its name
// is a new one: its predecessor's Run, still running, is not a previous
// Run of it, and holds no name it fires for.
func TestScheduleRecreated(t *testing.T) {
	t.Parallel()
	e := startScheduler(t)
	s1 := e.createSchedule("again", func(spec *v1alpha1.ScheduleSpec) { spec.Overlap = v1alpha1.OverlapSkip })
	// A Run the first Schedule made for a fire time before now.
	old := scheduleRun(s1, e.first(s1).Add(-time.Minute))
	require.NoError(t, e.c.Create(e.ctx, old))
	e.setPhase(old.Name, v1alpha1.RunRunning)
	require.NoError(t, e.c.Delete(e.ctx, s1))
	require.Eventually(t, func() bool {
		var got v1alpha1.Schedule
		return apierrors.IsNotFound(e.c.Get(e.ctx, e.key(s1.Name), &got))
	}, waitTimeout, waitTick)

	s2 := e.createSchedule("again", func(spec *v1alpha1.ScheduleSpec) { spec.Overlap = v1alpha1.OverlapSkip })
	require.NotEqual(t, s1.UID, s2.UID)
	m := e.first(s2)
	e.waitNext(s2.Name, m)
	e.clock.Set(m)
	e.waitRunOf(s2, m)
	got := e.waitSchedule(s2.Name, "fired", func(s *v1alpha1.Schedule) bool { return timeEq(s.Status.LastScheduleTime, m) })
	require.Nil(t, got.Status.LastSkipped)
	require.True(t, isScheduleReady(got, metav1.ConditionTrue, reasonScheduleReady))
	require.Zero(t, e.eventCount("Normal PreviousRunning"))
	require.Zero(t, e.eventCount("Warning RunNameTaken"))
	require.Equal(t, v1alpha1.RunRunning, e.getRun(old.Name).Status.Phase)
}

// TestScheduleRunFireParams: a Run gets its Schedule's fireParams for its
// fire time, dates in the Schedule's time zone, over the params of the
// same name; a Schedule without them passes its params on as written.
func TestScheduleRunFireParams(t *testing.T) {
	t.Parallel()
	// 23:30 UTC on 30 June is 01:30 on 1 July in Kyiv.
	fire := time.Date(2026, 6, 30, 23, 30, 0, 0, time.UTC)
	s := &v1alpha1.Schedule{Spec: v1alpha1.ScheduleSpec{
		PipelineRef: corev1.LocalObjectReference{Name: "p"},
		Params:      &apiextensionsv1.JSON{Raw: []byte(`{"table": "orders", "day": "old", "n": 3}`)},
	}}
	s.Name = "nightly"
	require.Equal(t, `{"table": "orders", "day": "old", "n": 3}`, string(scheduleRun(s, fire).Spec.Params.Raw))

	s.Spec.FireParams = map[string]v1alpha1.ScheduleFireValue{
		"at": v1alpha1.FireTime, "day": v1alpha1.FireDate, "before": v1alpha1.FirePreviousDate,
	}
	require.JSONEq(t, `{"table": "orders", "n": 3, "at": "2026-06-30T23:30:00Z", "day": "2026-06-30", "before": "2026-06-29"}`,
		string(scheduleRun(s, fire).Spec.Params.Raw))

	s.Spec.TimeZone = "Europe/Kyiv"
	require.JSONEq(t, `{"table": "orders", "n": 3, "at": "2026-06-30T23:30:00Z", "day": "2026-07-01", "before": "2026-06-30"}`,
		string(scheduleRun(s, fire).Spec.Params.Raw))
	// The same Run for the same fire, whenever it is made.
	require.Equal(t, scheduleRun(s, fire).Spec.Params.Raw, scheduleRun(s, fire).Spec.Params.Raw)

	s.Spec.Params = nil
	s.Spec.FireParams = map[string]v1alpha1.ScheduleFireValue{"day": v1alpha1.FireDate}
	require.JSONEq(t, `{"day": "2026-07-01"}`, string(scheduleRun(s, fire).Spec.Params.Raw))
}
