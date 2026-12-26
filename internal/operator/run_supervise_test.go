package operator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
)

// testClock is a clock the test moves by hand. It starts at the current
// second, so pod times set by the API server are near it.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock() *testClock { return &testClock{t: time.Now().Truncate(time.Second)} }

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// supEnv drives one Running run of inlineSpec (nodes src and dst) by
// calling Reconcile by hand, with a test clock, and plays kubelet by writing
// pod status.
type supEnv struct {
	*testEnv
	clock *testClock
	r     *RunReconciler
	run   *v1alpha1.Run
}

const (
	srcNode = "src"
	dstNode = "dst"
	runName = "r1"
	// pastBackoff is more than any backoff of a supEnv.
	pastBackoff = 10 * time.Second
)

func newSupEnv(t *testing.T, mutate ...func(*v1alpha1.Run)) *supEnv {
	t.Helper()
	return newSupEnvOf(t, inlineSpec(), "", nil, mutate...)
}

// newSupEnvOf is newSupEnv for a run of spec with params (JSON, empty:
// none); prepare, if not nil, scripts the fakes before the run starts.
func newSupEnvOf(t *testing.T, spec v1alpha1.PipelineSpec, params string, prepare func(*testEnv),
	mutate ...func(*v1alpha1.Run)) *supEnv {
	t.Helper()
	clock := newTestClock()
	e, _ := newTestEnv(t, func(c *Config) {
		c.Now = clock.Now
		c.BackoffMin, c.BackoffMax = time.Second, 8*time.Second
	})
	if prepare != nil {
		prepare(e)
	}
	e.createPipeline(spec)
	e.createRun(runName, params, mutate...)
	s := &supEnv{testEnv: e, clock: clock, r: e.reconciler()}
	s.r.jitter = noJitter
	// Start it, stopping before the first supervision pass.
	for range 3 {
		if s.run = e.getRun(runName); s.run.Status.Phase == v1alpha1.RunRunning {
			break
		}
		e.reconcileN(s.r, runName, 1)
	}
	require.Equal(t, v1alpha1.RunRunning, s.run.Status.Phase)
	require.Empty(t, s.pods())
	return s
}

func (s *supEnv) pass() (ctrl.Result, error) {
	res, err := s.r.Reconcile(s.ctx, ctrl.Request{NamespacedName: s.key(runName)})
	waitHistory(s.t, s.r)
	return res, err
}

// passOK runs one pass that must succeed.
func (s *supEnv) passOK() ctrl.Result {
	s.t.Helper()
	res, err := s.pass()
	require.NoError(s.t, err)
	return res
}

func (s *supEnv) node(id string) v1alpha1.NodeStatus {
	s.t.Helper()
	n := nodeOf(s.getRun(runName).Status, id)
	require.NotNil(s.t, n, "node %s", id)
	return *n
}

// pods lists the run's pods by name.
func (s *supEnv) pods() []corev1.Pod {
	s.t.Helper()
	var list corev1.PodList
	require.NoError(s.t, s.c.List(s.ctx, &list, client.InNamespace(s.ns),
		client.MatchingLabels{names.LabelRunUID: string(s.run.UID)}))
	slices.SortFunc(list.Items, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return list.Items
}

// pod returns the pod of a node attempt, nil when there is none.
func (s *supEnv) pod(node string, attempt int) *corev1.Pod {
	s.t.Helper()
	var p corev1.Pod
	err := s.c.Get(s.ctx, s.key(PodName(s.run, node, attempt)), &p)
	if apierrors.IsNotFound(err) {
		return nil
	}
	require.NoError(s.t, err)
	return &p
}

// setStatus replaces the status of a node attempt's pod.
func (s *supEnv) setStatus(node string, attempt int, st corev1.PodStatus) {
	s.t.Helper()
	p := s.pod(node, attempt)
	require.NotNil(s.t, p, "pod %s attempt %d", node, attempt)
	p.Status = st
	require.NoError(s.t, s.c.Status().Update(s.ctx, p))
}

// finish ends the node container of a node attempt with code, now.
func (s *supEnv) finish(node string, attempt int, code int32) {
	s.t.Helper()
	phase := corev1.PodFailed
	if code == 0 {
		phase = corev1.PodSucceeded
	}
	s.setStatus(node, attempt, corev1.PodStatus{Phase: phase, ContainerStatuses: []corev1.ContainerStatus{{
		Name: names.NodeContainer, Image: "busybox:1.36",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: code, FinishedAt: metav1.NewTime(s.clock.Now())}},
	}}})
}

// evict marks a node attempt's pod evicted by the kubelet.
func (s *supEnv) evict(node string, attempt int) {
	s.t.Helper()
	s.setStatus(node, attempt, corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted",
		Message: "The node was low on resource: memory."})
}

func (s *supEnv) deletePod(node string, attempt int) {
	s.t.Helper()
	p := s.pod(node, attempt)
	require.NotNil(s.t, p)
	require.NoError(s.t, s.c.Delete(s.ctx, p))
	require.Nil(s.t, s.pod(node, attempt), "envtest deletes an unscheduled pod at once")
}

// failAndRestart ends src's newest attempt with code, records it and starts
// the next attempt; it returns the attempt that failed.
func (s *supEnv) failAndRestart(code int32) int {
	s.t.Helper()
	attempt := int(s.node(srcNode).Attempt)
	s.finish(srcNode, attempt, code)
	s.passOK()
	s.clock.Advance(pastBackoff)
	s.passOK()
	return attempt
}

// coordHolds makes the fake coordinator hold src at attempt, disconnected,
// with released bytes.
func (s *supEnv) coordHolds(attempt int, connected bool, released uint64) {
	s.coord.SetStatus(s.ns, string(s.run.UID), coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		srcNode: {Attempt: attempt, Connected: connected, Ports: []coord.PortStatus{{Name: "output", Released: released}}},
	}})
}

// wakeUntil runs passes, moving the clock to each requested wake-up, until
// cond holds; it returns the time it held at. Progress reads wake a Running
// run every few seconds, so a supervision wake-up is reached in steps; the
// step that reaches it must land on it exactly.
func (s *supEnv) wakeUntil(cond func() bool) time.Time {
	s.t.Helper()
	for range 1000 {
		res := s.passOK()
		if cond() {
			return s.clock.Now()
		}
		require.Positive(s.t, res.RequeueAfter, "a Running run always asks to be woken")
		s.clock.Advance(res.RequeueAfter)
	}
	s.t.Fatal("cond never held")
	return time.Time{}
}

func (e *testEnv) countEvents(reason string) int {
	n := 0
	for _, ev := range e.events.List() {
		if strings.Fields(ev)[1] == reason {
			n++
		}
	}
	return n
}

func (e *testEnv) evictCalls() int {
	n := 0
	for _, c := range e.coord.Calls() {
		if c.Method == coordEvict {
			n++
		}
	}
	return n
}

func TestPodsCreated(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createPipeline(inlineSpec())
	run := e.createRun(runName, "")
	got := e.waitRun(runName, "both nodes at attempt 1", func(r *v1alpha1.Run) bool {
		return r.Status.Phase == v1alpha1.RunRunning && len(r.Status.Nodes) == 2 &&
			r.Status.Nodes[0].Attempt == 1 && r.Status.Nodes[1].Attempt == 1
	})
	for _, n := range got.Status.Nodes {
		require.Equal(t, v1alpha1.NodeRunning, n.Phase)
	}
	pods := e.waitPods(run, 2)
	for _, p := range pods {
		require.Equal(t, "1", p.Labels[names.LabelAttempt])
		require.Equal(t, string(run.UID), p.Labels[names.LabelRunUID])
		require.Equal(t, run.UID, metav1.GetControllerOf(&p).UID)
		require.Contains(t, []string{PodName(run, srcNode, 1), PodName(run, dstNode, 1)}, p.Name)
	}
}

func TestSuccess(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createPipeline(inlineSpec())
	run := e.createRun(runName, "")
	e.waitPods(run, 2)
	for _, node := range []string{srcNode, dstNode} {
		var p corev1.Pod
		require.NoError(t, e.c.Get(e.ctx, e.key(PodName(run, node, 1)), &p))
		p.Status = corev1.PodStatus{Phase: corev1.PodSucceeded, ContainerStatuses: []corev1.ContainerStatus{{
			Name: names.NodeContainer, Image: "busybox:1.36",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.Now()}},
		}}}
		require.NoError(t, e.c.Status().Update(e.ctx, &p))
	}
	got := e.waitRun(runName, "released", func(r *v1alpha1.Run) bool { return r.Status.CoordinatorReleased })
	require.Equal(t, v1alpha1.RunSucceeded, got.Status.Phase)
	require.NotNil(t, got.Status.CompletionTime)
	time.Sleep(300 * time.Millisecond)
	// A pass on a cache that has not seen coordinatorReleased yet evicts
	// again (Evict is idempotent): at least one eviction, after the one
	// final progress read.
	calls := e.coord.Calls()
	require.GreaterOrEqual(t, e.evictCalls(), 1)
	require.Equal(t, coordCall{coordRunStatus, e.ns, string(run.UID)}, calls[0], "the final progress read first")
	for _, c := range calls[1:] {
		require.Equal(t, coordCall{coordEvict, e.ns, string(run.UID)}, c, "then only evictions")
	}
	require.Equal(t, 1, e.countEvents(reasonRunSucceeded))
	require.Len(t, e.pods(run), 2, "finished pods are kept")
}

// waitPods waits until the run has n pods and returns them.
func (e *testEnv) waitPods(run *v1alpha1.Run, n int) []corev1.Pod {
	e.t.Helper()
	var pods []corev1.Pod
	require.Eventually(e.t, func() bool {
		pods = e.pods(run)
		return len(pods) == n
	}, waitTimeout, waitTick, "run %s: waiting for %d pods", run.Name, n)
	return pods
}

func (e *testEnv) pods(run *v1alpha1.Run) []corev1.Pod {
	e.t.Helper()
	var list corev1.PodList
	require.NoError(e.t, e.c.List(e.ctx, &list, client.InNamespace(e.ns),
		client.MatchingLabels{names.LabelRunUID: string(run.UID)}))
	return list.Items
}

func TestCountedFailuresFailRun(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(2)) })
	s.passOK()
	require.NotNil(t, s.pod(dstNode, 1))
	for attempt := 1; attempt <= 3; attempt++ {
		require.EqualValues(t, attempt, s.node(srcNode).Attempt)
		require.Equal(t, attempt, s.failAndRestart(3))
	}
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Contains(t, run.Status.Message, `"src"`)
	require.Contains(t, run.Status.Message, "3 attempts")
	require.Equal(t, v1alpha1.NodeFailed, s.node(srcNode).Phase)
	require.Nil(t, s.pod(dstNode, 1), "the other node's pod is deleted")
	require.Nil(t, s.pod(srcNode, 4))
	require.Equal(t, 3, s.countEvents(reasonNodeFailed))
	require.Equal(t, 1, s.countEvents(reasonRunFailed))
}

func TestProgressResetsCount(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(2)) })
	s.passOK()
	for i, progress := range []uint64{0, 0, 100, 100, 100} {
		require.Equal(t, v1alpha1.RunRunning, s.getRun(runName).Status.Phase, "failure %d", i+1)
		s.coordHolds(i+1, false, progress)
		s.failAndRestart(3)
	}
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Contains(t, run.Status.Message, "5 attempts (3 in a row without progress)")
}

func TestUncountedNeverFails(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(1)) })
	s.passOK()
	for attempt := 1; attempt <= 10; attempt++ {
		s.deletePod(srcNode, attempt)
		s.passOK()
		require.Equal(t, v1alpha1.NodeBackoff, s.node(srcNode).Phase)
		s.clock.Advance(pastBackoff)
		s.passOK()
	}
	n := s.node(srcNode)
	require.Equal(t, v1alpha1.RunRunning, s.getRun(runName).Status.Phase)
	require.EqualValues(t, 11, n.Attempt)
	require.Equal(t, v1alpha1.NodeRunning, n.Phase)
	require.EqualValues(t, 0, n.ConsecutiveFailures)
	require.EqualValues(t, 10, n.UncountedStreak)
	require.NotNil(t, s.pod(srcNode, 11))
}

func TestEvictedNotCounted(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(0)) })
	s.passOK()
	s.evict(srcNode, 1)
	s.passOK()
	n := s.node(srcNode)
	require.Equal(t, v1alpha1.NodeBackoff, n.Phase)
	require.False(t, n.LastFailure.Counted)
	require.Equal(t, "Evicted", n.LastFailure.Reason)
}

// TestLostWithRestartedNodeNotCounted: a pod whose node restarted within
// seconds, its node container reported Unknown with exit 255 and nothing
// else, was lost with the node: with maxRestarts 0 the run goes on to
// attempt 2.
func TestLostWithRestartedNodeNotCounted(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(0)) })
	s.passOK()
	s.setStatus(srcNode, 1, corev1.PodStatus{Phase: corev1.PodFailed,
		InitContainerStatuses: []corev1.ContainerStatus{{
			Name: names.ShimInitContainer, Image: "busybox:1.36",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 0, Reason: "Completed", FinishedAt: metav1.NewTime(s.clock.Now())}},
		}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: names.NodeContainer, Image: "busybox:1.36",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 255, Reason: "Unknown", FinishedAt: metav1.NewTime(s.clock.Now())}},
		}}})
	s.passOK()
	n := s.node(srcNode)
	require.Equal(t, v1alpha1.NodeBackoff, n.Phase)
	require.False(t, n.LastFailure.Counted)
	require.Equal(t, "Unknown", n.LastFailure.Reason)
	require.EqualValues(t, 0, n.ConsecutiveFailures)
	s.clock.Advance(pastBackoff)
	s.passOK()
	require.Equal(t, v1alpha1.RunRunning, s.getRun(runName).Status.Phase)
	require.EqualValues(t, 2, s.node(srcNode).Attempt)
	require.NotNil(t, s.pod(srcNode, 2))
}

func TestPermanentExit(t *testing.T) {
	t.Parallel()
	for code, word := range map[int32]string{86: "non-deterministic", 89: "fatal"} {
		t.Run(strconv.Itoa(int(code)), func(t *testing.T) {
			t.Parallel()
			s := newSupEnv(t)
			s.passOK()
			s.finish(srcNode, 1, code)
			s.passOK()
			run := s.getRun(runName)
			require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
			require.Contains(t, run.Status.Message, "attempt 1")
			require.Contains(t, run.Status.Message, word)
			require.EqualValues(t, 1, s.node(srcNode).Attempt)
			require.Empty(t, s.coord.Calls(), "a permanent failure needs no progress")
		})
	}
}

// TestOlderAttemptExitIgnored: once a newer attempt exists, whatever an
// older attempt's pod reports changes nothing.
func TestOlderAttemptExitIgnored(t *testing.T) {
	t.Parallel()
	for _, code := range []int32{3, 90, 137} {
		t.Run(strconv.Itoa(int(code)), func(t *testing.T) {
			t.Parallel()
			s := newSupEnv(t)
			c := s.withCountingClient()
			s.passOK()
			// A finalizer keeps attempt 1's pod while it is deleted below.
			pod1 := s.pod(srcNode, 1)
			pod1.Finalizers = []string{names.APIGroup + "/test"}
			require.NoError(t, s.c.Update(s.ctx, pod1))
			t.Cleanup(func() {
				if p := s.pod(srcNode, 1); p != nil {
					p.Finalizers = nil
					_ = s.c.Update(context.Background(), p)
				}
			})
			// A pod of attempt 2 appears while attempt 1 runs (a defence:
			// nothing in the operator creates such a pod).
			pod2, err := s.r.buildPod(s.getRun(runName), srcNode, 2)
			require.NoError(t, err)
			require.NoError(t, s.c.Create(s.ctx, pod2))
			s.passOK()
			require.EqualValues(t, 2, s.node(srcNode).Attempt)
			require.NotNil(t, s.pod(srcNode, 1).DeletionTimestamp, "the superseded attempt's pod is deleted")
			before := s.getRun(runName)

			s.finish(srcNode, 1, code)
			s.clock.Advance(pastBackoff)
			for range 3 {
				s.passOK()
			}
			after := s.getRun(runName)
			require.Equal(t, before.ResourceVersion, after.ResourceVersion)
			require.Equal(t, 1, s.runStatusCalls(), "only the progress read due after the clock moved")
			require.Equal(t, 1, c.creates[PodName(s.run, dstNode, 1)])
			require.Len(t, c.creates, 2, "no pod created besides the first ones")
		})
	}
}

func TestBackoffObserved(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.finish(srcNode, 1, 3)
	res := s.passOK()
	n := s.node(srcNode)
	require.Equal(t, v1alpha1.NodeBackoff, n.Phase)
	next := n.NextAttemptTime.Time
	require.False(t, next.Before(s.clock.Now().Add(time.Second)), "backoff of at least BackoffMin")
	require.Positive(t, res.RequeueAfter)
	require.LessOrEqual(t, res.RequeueAfter, next.Sub(s.clock.Now()))

	s.clock.Advance(next.Sub(s.clock.Now()) - time.Millisecond)
	s.passOK()
	require.Nil(t, s.pod(srcNode, 2))

	s.clock.Advance(time.Millisecond)
	s.passOK()
	require.NotNil(t, s.pod(srcNode, 2))
	n = s.node(srcNode)
	require.EqualValues(t, 2, n.Attempt)
	require.Equal(t, v1alpha1.NodeRunning, n.Phase)
}

// conflictOnce fails the first status update with a conflict.
type conflictOnce struct {
	client.Client
	n *atomic.Int32
}

func (c conflictOnce) Status() client.SubResourceWriter {
	return conflictWriter{c.Client.Status(), c.n}
}

type conflictWriter struct {
	client.SubResourceWriter
	n *atomic.Int32
}

func (w conflictWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if w.n.Add(1) == 1 {
		return apierrors.NewConflict(schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "runs"},
			obj.GetName(), errors.New("injected"))
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func TestFailureCountedOnce(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.finish(srcNode, 1, 3)
	s.r.Client = conflictOnce{Client: s.c, n: &atomic.Int32{}}
	_, err := s.pass()
	require.True(t, apierrors.IsConflict(err), "the injected conflict is returned: %v", err)
	require.Nil(t, s.node(srcNode).LastFailure)
	for range 20 {
		s.passOK()
	}
	n := s.node(srcNode)
	require.EqualValues(t, 1, n.ConsecutiveFailures)
	require.EqualValues(t, 1, n.LastFailure.Attempt)
	require.Equal(t, 1, s.countEvents(reasonNodeFailed))
	require.Nil(t, s.pod(srcNode, 2), "the clock has not moved")
}

// TestAttemptWithoutPodAfterCrash: the operator recorded attempt 2 and died
// before creating its pod. Attempt 2 is never created; its loss is an
// uncounted failure and attempt 3 follows the backoff.
func TestAttemptWithoutPodAfterCrash(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	c := s.withCountingClient()
	s.passOK()
	s.finish(srcNode, 1, 3)
	s.passOK()
	require.Equal(t, v1alpha1.NodeBackoff, s.node(srcNode).Phase)

	run := s.getRun(runName)
	n := nodeOf(run.Status, srcNode)
	markAttempt(n, 2)
	require.NoError(t, s.c.Status().Update(s.ctx, run))

	s.passOK()
	n2 := s.node(srcNode)
	require.EqualValues(t, 2, n2.LastFailure.Attempt)
	require.Equal(t, ReasonPodGone, n2.LastFailure.Reason)
	require.False(t, n2.LastFailure.Counted)
	require.EqualValues(t, 1, n2.ConsecutiveFailures)
	require.Equal(t, v1alpha1.NodeBackoff, n2.Phase)

	s.clock.Advance(pastBackoff)
	s.passOK()
	s.passOK()
	require.EqualValues(t, 3, s.node(srcNode).Attempt)
	require.Zero(t, c.creates[PodName(s.run, srcNode, 2)])
	require.Equal(t, 1, c.creates[PodName(s.run, srcNode, 3)])
}

// TestAdoptsNewerPod: a pod of this run with a higher attempt than status
// records makes the recorded attempt jump to it; nothing is created at or
// below it.
func TestAdoptsNewerPod(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	c := s.withCountingClient()
	s.passOK()
	s.finish(srcNode, 1, 3)
	s.passOK()
	pod, err := s.r.buildPod(s.getRun(runName), srcNode, 5)
	require.NoError(t, err)
	require.NoError(t, s.c.Create(s.ctx, pod))

	s.passOK()
	n := s.node(srcNode)
	require.EqualValues(t, 5, n.Attempt)
	require.Equal(t, v1alpha1.NodeRunning, n.Phase)
	s.clock.Advance(pastBackoff)
	s.passOK()
	require.Len(t, c.creates, 2, "only the first pods were created")
}

// TestForeignPodName: the name of a new attempt's pod is held by a pod this
// run does not control. The attempt is lost (uncounted, named in the
// message) and the next attempt, under another name, follows.
func TestForeignPodName(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	foreign, err := s.r.buildPod(s.run, srcNode, 1)
	require.NoError(t, err)
	foreign.OwnerReferences = nil
	require.NoError(t, s.c.Create(s.ctx, foreign))

	s.passOK()
	n := s.node(srcNode)
	require.EqualValues(t, 1, n.Attempt)
	require.Equal(t, v1alpha1.NodeBackoff, n.Phase)
	require.Contains(t, n.Message, foreign.Name)
	require.Contains(t, n.Message, "not controlled by this run")
	require.Equal(t, ReasonCreateFailed, n.LastFailure.Reason)
	require.False(t, n.LastFailure.Counted)
	require.EqualValues(t, 1, s.node(dstNode).Attempt, "the other node goes on")
	require.NotNil(t, s.pod(dstNode, 1))

	s.clock.Advance(pastBackoff)
	s.passOK()
	n = s.node(srcNode)
	require.EqualValues(t, 2, n.Attempt)
	require.Equal(t, s.run.UID, metav1.GetControllerOf(s.pod(srcNode, 2)).UID)
	require.Nil(t, metav1.GetControllerOf(s.pod(srcNode, 1)), "the foreign pod is left alone")
}

// TestInvalidPodFailsRun: a pod the API server refuses as invalid fails
// the node and the run, naming the rejected fields.
func TestInvalidPodFailsRun(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	e, _ := newTestEnv(t, func(c *Config) { c.Now = clock.Now })
	spec := inlineSpec()
	spec.Nodes[0].Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
	}
	e.createPipeline(spec)
	e.createRun(runName, "")
	r := e.reconciler()
	e.reconcileN(r, runName, 4)
	run := e.getRun(runName)
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Contains(t, run.Status.Message, `node "src" failed at attempt 1: the pod was refused as invalid: spec.containers[0].resources.requests`)
	require.Empty(t, e.pods(run), "the other node's pod is deleted")
}

// TestCancelWithCoordinatorDown: a pass that sees cancel does not wait for
// a failed attempt's progress, nor ask the coordinator.
func TestCancelWithCoordinatorDown(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.coord.FailStatus(fmt.Errorf("coordapi: GET: 503: %w", coord.ErrUnavailable))
	s.finish(srcNode, 1, 3)
	run := s.getRun(runName)
	run.Spec.Cancel = true
	require.NoError(t, s.c.Update(s.ctx, run))
	s.passOK()
	run = s.getRun(runName)
	require.Equal(t, v1alpha1.RunCancelled, run.Status.Phase)
	require.Nil(t, nodeOf(run.Status, srcNode).LastFailure)
	require.Empty(t, s.coord.Calls())
}

// TestStuckTerminatingWakeUp: a pod deleted on a lost node sends no more
// events; the pass asks to be woken when Classify gives up on it.
func TestStuckTerminatingWakeUp(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	p := s.pod(srcNode, 1)
	p.Finalizers = []string{names.APIGroup + "/test"}
	require.NoError(t, s.c.Update(s.ctx, p))
	require.NoError(t, s.c.Delete(s.ctx, p))
	p = s.pod(srcNode, 1)
	require.NotNil(t, p.DeletionTimestamp)
	t.Cleanup(func() {
		if p := s.pod(srcNode, 1); p != nil {
			p.Finalizers = nil
			_ = s.c.Update(context.Background(), p)
		}
	})

	s.clock.Set(p.DeletionTimestamp.Time)
	woken := s.wakeUntil(func() bool { return s.node(srcNode).LastFailure != nil })
	require.Equal(t, p.DeletionTimestamp.Add(stuckTerminating+time.Millisecond), woken)
	n := s.node(srcNode)
	require.Equal(t, ReasonPodStuckTerminating, n.LastFailure.Reason)
	require.Equal(t, v1alpha1.NodeBackoff, n.Phase)
}

func TestProgressWaitsForSettle(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()

	// Still connected: not recorded.
	s.coordHolds(1, true, 500)
	s.finish(srcNode, 1, 3)
	res := s.passOK()
	require.Nil(t, s.node(srcNode).LastFailure)
	require.Equal(t, time.Second, res.RequeueAfter)

	// Disconnected: recorded with that progress.
	s.coordHolds(1, false, 700)
	s.passOK()
	n := s.node(srcNode)
	require.EqualValues(t, 1, n.LastFailure.Attempt)
	require.EqualValues(t, 700, n.FailureProgress)

	// The coordinator down past ProgressSettle: the last known progress.
	s.clock.Advance(pastBackoff)
	s.passOK()
	s.finish(srcNode, 2, 3)
	s.coord.FailStatus(fmt.Errorf("coordapi: GET: 503: %w", coord.ErrUnavailable))
	res = s.passOK()
	require.EqualValues(t, 1, s.node(srcNode).LastFailure.Attempt)
	require.Equal(t, time.Second, res.RequeueAfter)
	s.clock.Advance(s.cfg.ProgressSettle + time.Second)
	s.passOK()
	n = s.node(srcNode)
	require.EqualValues(t, 2, n.LastFailure.Attempt)
	require.EqualValues(t, 700, n.FailureProgress)
	require.EqualValues(t, 2, n.ConsecutiveFailures)
}

func TestImagePullDeadline(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.setStatus(srcNode, 1, corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(s.clock.Now().Add(-20 * time.Minute))}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: names.NodeContainer, Image: "busybox:1.36",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}},
	})
	start := s.clock.Now()
	s.passOK()
	require.Equal(t, "ImagePullBackOff", s.node(srcNode).Message)
	woken := s.wakeUntil(func() bool { return s.getRun(runName).Status.Phase != v1alpha1.RunRunning })
	require.Equal(t, start.Add(s.cfg.PullDeadline+time.Millisecond), woken)
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Contains(t, run.Status.Message, "busybox:1.36")
}

// The time of the first failed pull is only what is stored: a pass whose
// status write conflicts records none, a later conflict does not move the
// one recorded, and a restarted operator goes on counting from it.
func TestPullFailingSinceSurvivesConflictAndRestart(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	failing := func(reason string) {
		s.setStatus(srcNode, 1, corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(s.clock.Now().Add(-20 * time.Minute))}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: names.NodeContainer, Image: "busybox:1.36",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}}},
		})
	}
	plain := s.r.Client
	conflict := func() {
		s.t.Helper()
		s.r.Client = conflictOnRunning{plain, new(atomic.Int32)}
		_, err := s.pass()
		require.True(t, apierrors.IsConflict(err), "%v", err)
		s.r.Client = plain
	}

	failing("ErrImagePull")
	conflict()
	require.Nil(t, s.node(srcNode).PullFailingSince)
	s.clock.Advance(10 * time.Second)
	s.passOK()
	since := s.clock.Now()
	require.NotNil(t, s.node(srcNode).PullFailingSince)
	require.True(t, since.Equal(s.node(srcNode).PullFailingSince.Time))

	s.clock.Advance(time.Minute)
	failing("ImagePullBackOff")
	conflict()
	s.r = s.reconciler()
	s.r.jitter = noJitter
	s.passOK()
	require.Equal(t, "ImagePullBackOff", s.node(srcNode).Message)
	require.True(t, since.Equal(s.node(srcNode).PullFailingSince.Time))
	woken := s.wakeUntil(func() bool { return s.getRun(runName).Status.Phase != v1alpha1.RunRunning })
	require.Equal(t, since.Add(s.cfg.PullDeadline+time.Millisecond), woken)
}

func TestCancel(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	require.Len(t, s.pods(), 2)
	run := s.getRun(runName)
	run.Spec.Cancel = true
	require.NoError(t, s.c.Update(s.ctx, run))
	s.passOK()
	run = s.getRun(runName)
	require.Equal(t, v1alpha1.RunCancelled, run.Status.Phase)
	require.NotNil(t, run.Status.CompletionTime)
	require.Empty(t, s.pods())
	require.Equal(t, 1, s.countEvents(reasonRunCancelled))
}

func TestFinishedPodsPruned(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	for i := 1; i <= 6; i++ {
		s.coordHolds(i, false, uint64(100*i))
		s.failAndRestart(3)
	}
	require.EqualValues(t, 7, s.node(srcNode).Attempt)
	var finished, running []string
	for _, p := range s.pods() {
		if p.Labels[names.LabelNode] != srcNode {
			continue
		}
		if p.Status.Phase == corev1.PodFailed {
			finished = append(finished, p.Labels[names.LabelAttempt])
		} else {
			running = append(running, p.Labels[names.LabelAttempt])
		}
	}
	require.ElementsMatch(t, []string{"4", "5", "6"}, finished)
	require.Equal(t, []string{"7"}, running)
}

func TestEvictRetried(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.coord.FailEvict(errors.New("connection refused"), errors.New("connection refused"))
	s.passOK()
	require.Equal(t, v1alpha1.RunSucceeded, s.getRun(runName).Status.Phase)

	for i := 1; i <= 2; i++ {
		_, err := s.pass()
		require.Error(t, err)
		require.False(t, s.getRun(runName).Status.CoordinatorReleased)
		require.Equal(t, i, s.evictCalls())
	}
	s.passOK()
	require.True(t, s.getRun(runName).Status.CoordinatorReleased)
	require.Equal(t, 3, s.evictCalls())
	s.passOK()
	require.Equal(t, 3, s.evictCalls())
}

func TestTerminalRunDeletesLeftoverPods(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	// A pass stored Failed and died before deleting.
	run := s.getRun(runName)
	run.Status.Phase = v1alpha1.RunFailed
	require.NoError(t, s.c.Status().Update(s.ctx, run))
	s.passOK()
	require.Empty(t, s.pods())
}

func TestDeletingRunUntouched(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Finalizers = []string{names.APIGroup + "/test"} })
	before := s.getRun(runName)
	require.NoError(t, s.c.Delete(s.ctx, before))
	s.passOK()
	after := s.getRun(runName)
	require.NotNil(t, after.DeletionTimestamp)
	require.True(t, after.Status.History.FinalRecorded, "only its final record is written")
	after.Status.History, before.Status.History = nil, nil
	require.Equal(t, before.Status, after.Status)
	require.Empty(t, s.pods())

	after.Finalizers = nil
	require.NoError(t, s.c.Update(s.ctx, after))
}

// staleRunClient serves Run reads from a fixed snapshot, as a lagging cache
// would, and counts pod creates by name.
type staleRunClient struct {
	client.Client
	snapshot *v1alpha1.Run
	creates  map[string]int
}

func (c *staleRunClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if run, ok := obj.(*v1alpha1.Run); ok && c.snapshot != nil {
		c.snapshot.DeepCopyInto(run)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *staleRunClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*corev1.Pod); ok {
		c.creates[obj.GetName()]++
	}
	return c.Client.Create(ctx, obj, opts...)
}

// withCountingClient makes s.r create pods through a staleRunClient (no
// snapshot yet) and returns it; uncached reads go to the API server.
func (s *supEnv) withCountingClient() *staleRunClient {
	c := &staleRunClient{Client: s.c, creates: map[string]int{}}
	s.r.Client = c
	s.r.apiReader = s.c
	return c
}

// TestStaleRunCannotReuseAttempt is the interleaving of review finding 1: a
// pass reading a Run one write behind must not create a second pod for an
// attempt number already used.
func TestStaleRunCannotReuseAttempt(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	c := s.withCountingClient()
	s.passOK()
	s.finish(srcNode, 1, 3)
	s.passOK()
	stale := s.getRun(runName) // attempt 1 failed, in backoff
	s.clock.Advance(pastBackoff)
	s.passOK()
	require.NotNil(t, s.pod(srcNode, 2))
	s.deletePod(srcNode, 2)

	c.snapshot = stale
	_, _ = s.pass()
	c.snapshot = nil
	require.Equal(t, 1, c.creates[PodName(s.run, srcNode, 2)], "attempt 2 got a second pod")
	require.Nil(t, s.pod(srcNode, 2))

	// The loss of attempt 2 is recorded as uncounted and attempt 3 follows.
	s.passOK()
	n := s.node(srcNode)
	require.EqualValues(t, 2, n.LastFailure.Attempt)
	require.False(t, n.LastFailure.Counted)
	s.clock.Advance(pastBackoff)
	s.passOK()
	require.Equal(t, 1, c.creates[PodName(s.run, srcNode, 3)])
}

// TestStaleRunCreatesNothingAfterTerminal: a pass reading a Run from before
// its terminal phase was stored creates no pod.
func TestStaleRunCreatesNothingAfterTerminal(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	c := s.withCountingClient()
	s.passOK()
	s.finish(srcNode, 1, 3)
	s.passOK()
	stale := s.getRun(runName)

	run := s.getRun(runName)
	run.Status.Phase = v1alpha1.RunFailed
	require.NoError(t, s.c.Status().Update(s.ctx, run))

	s.clock.Advance(pastBackoff)
	c.snapshot = stale
	_, _ = s.pass()
	c.snapshot = nil
	require.Zero(t, c.creates[PodName(s.run, srcNode, 2)])
	require.Nil(t, s.pod(srcNode, 2))
}

// TestSupersededPodDeleted: a pod of an attempt already recorded as lost
// that appears late (a slow create by a former leader) is deleted once a
// newer attempt is recorded.
func TestSupersededPodDeleted(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.deletePod(srcNode, 1)
	s.passOK()
	require.Equal(t, ReasonPodGone, s.node(srcNode).LastFailure.Reason)
	s.clock.Advance(pastBackoff)
	s.passOK()
	require.NotNil(t, s.pod(srcNode, 2))

	late, err := s.r.buildPod(s.getRun(runName), srcNode, 1)
	require.NoError(t, err)
	require.NoError(t, s.c.Create(s.ctx, late))
	s.passOK()
	require.Nil(t, s.pod(srcNode, 1), "the late pod of attempt 1 is deleted")
	require.NotNil(t, s.pod(srcNode, 2))
	require.EqualValues(t, 2, s.node(srcNode).Attempt)
}

// TestUnbuildablePodFailsRun: frozen params that cannot be decoded fail the
// node and the run with what is wrong, instead of being retried.
func TestUnbuildablePodFailsRun(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	run := s.getRun(runName)
	run.Status.Params = jsonValue(`[1]`)
	require.NoError(t, s.c.Status().Update(s.ctx, run))
	s.passOK()
	run = s.getRun(runName)
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Contains(t, run.Status.Message, `node "src" failed at attempt 1: the pod cannot be built:`)
	require.Contains(t, run.Status.Message, "frozen params")
	require.Empty(t, s.pods())
}

// noJitter makes a run's first progress read due a whole interval after
// the first pass.
func noJitter(time.Duration) time.Duration { return 0 }

// countingReader counts the calls made through a client.Reader.
type countingReader struct {
	client.Reader
	n atomic.Int64
}

func (c *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.n.Add(1)
	return c.Reader.Get(ctx, key, obj, opts...)
}

func (c *countingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.n.Add(1)
	return c.Reader.List(ctx, list, opts...)
}

// TestTerminalReleasedFastPath: a terminal run already released in the
// coordinator, whose cached pods need no deletion or pruning, is handled
// without any uncached read; one with a pod still running is wound down.
func TestTerminalReleasedFastPath(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	run := e.createRun("r1", "")
	now := metav1.Now()
	run.Status = v1alpha1.RunStatus{Phase: v1alpha1.RunSucceeded, StartTime: &now, CompletionTime: &now, CoordinatorReleased: true}
	require.NoError(t, e.c.Status().Update(e.ctx, run))

	direct := &countingReader{Reader: e.c}
	r := e.reconciler()
	r.apiReader = direct
	_, err := r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key("r1")})
	require.NoError(t, err)
	require.Zero(t, direct.n.Load(), "no uncached read")
	require.Empty(t, e.coord.Calls(), "no coordinator call")

	// A pod still running must be deleted: the full wind-down runs.
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: PodName(run, "a", 1), Namespace: e.ns,
		Labels:          map[string]string{names.LabelRunUID: string(run.UID), names.LabelNode: "a", names.LabelAttempt: "1"},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(run, v1alpha1.GroupVersion.WithKind("Run"))}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: names.NodeContainer, Image: "busybox:1.36"}}}}
	require.NoError(t, e.c.Create(e.ctx, pod))
	_, err = r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key("r1")})
	require.NoError(t, err)
	require.Positive(t, direct.n.Load(), "wound down with a fresh read")
	var got corev1.Pod
	err = e.c.Get(e.ctx, e.key(pod.Name), &got)
	require.True(t, apierrors.IsNotFound(err) || got.DeletionTimestamp != nil, "pod deleted: %v", err)
}
