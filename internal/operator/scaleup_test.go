package operator

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
)

// What the autoscaler and the scheduler wrote about a pod of a real run on
// GKE.
const (
	gkeFailed    = "Node scale up in zones europe-west2-b associated with this pod failed: GCE out of resources. Pod is at risk of not being scheduled."
	gkeNotTried  = "Pod didn't trigger scale-up: 2 in backoff after failed scale-up, 1 node(s) had untolerated taint(s), 3 node(s) didn't match Pod's node affinity/selector"
	gkeTriggered = "Pod triggered scale-up: [{https://www.googleapis.com/compute/v1/projects/p/zones/europe-west2-b/instanceGroups/gke-cluster-1-spot-gpu-d7f1a626-grp 0->1 (max: 1)}]"
	noNodes      = "0/10 nodes are available: 8 node(s) didn't match."

	saidFailed   = "the autoscaler could not add one: Node scale up in zones europe-west2-b associated with this pod failed: GCE out of resources. "
	saidNotTried = "the autoscaler is not adding one: 2 in backoff after failed scale-up, 1 node(s) had untolerated taint(s), 3 node(s) didn't match Pod's node affinity/selector; "
	saidAdding   = "the autoscaler is adding one; "
)

// unscheduledStatus is the status of a pod the scheduler found no node for.
func unscheduledStatus() corev1.PodStatus {
	return corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled,
		Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: noNodes}}}
}

func TestWaitingTextSaysWhatTheAutoscalerSaid(t *testing.T) {
	const sched = "Unschedulable: " + noNodes
	for name, c := range map[string]struct {
		said           scaleUp
		classed, plain string
	}{
		"failed": {scaleUp{reasonFailedScaleUp, gkeFailed},
			`waiting for a node (class "spot"): ` + saidFailed + sched, "waiting for a node: " + saidFailed + sched},
		"not triggered": {scaleUp{reasonNotTriggerScaleUp, gkeNotTried},
			`waiting for a node (class "spot"): ` + saidNotTried + sched, "waiting for a node: " + saidNotTried + sched},
		"triggered": {scaleUp{reasonTriggeredScaleUp, gkeTriggered},
			`waiting for a node (class "spot"): ` + saidAdding + sched, "waiting for a node: " + saidAdding + sched},
		"nothing": {scaleUp{}, `waiting for a node (class "spot"): ` + sched, sched},
		"another": {scaleUp{"ScaleDown", "x"}, `waiting for a node (class "spot"): ` + sched, sched},
		"no message": {scaleUp{reasonFailedScaleUp, ""},
			`waiting for a node (class "spot"): the autoscaler could not add one; ` + sched,
			"waiting for a node: the autoscaler could not add one; " + sched},
		"older wording, combined, many lines": {
			scaleUp{reasonNotTriggerScaleUp, "(combined from similar events): pod didn't trigger scale-up:\n 1 max\x1b node\tgroup size reached\r\n"},
			`waiting for a node (class "spot"): the autoscaler is not adding one: 1 max node group size reached; ` + sched,
			"waiting for a node: the autoscaler is not adding one: 1 max node group size reached; " + sched},
	} {
		t.Run(name, func(t *testing.T) {
			pod := podWith(corev1.PodPending, nil)
			pod.Status = unscheduledStatus()
			v := classifySaid(pod, 1, 1, t0.Add(time.Hour), pullDeadline, c.said)
			require.Equal(t, Running, v.Outcome)
			require.Equal(t, truncate(c.plain, maxWaiting), v.Waiting)
			pod.Labels = map[string]string{names.LabelNodeClass: "spot"}
			v = classifySaid(pod, 1, 1, t0.Add(time.Hour), pullDeadline, c.said)
			require.Equal(t, truncate(c.classed, maxWaiting), v.Waiting)
		})
	}
}

func TestWaitingTextIsCapped(t *testing.T) {
	pod := podWith(corev1.PodPending, nil)
	pod.Status = unscheduledStatus()
	v := classifySaid(pod, 1, 1, t0, pullDeadline, scaleUp{reasonFailedScaleUp, strings.Repeat("é\x00\n", 100<<10)})
	require.LessOrEqual(t, len(v.Waiting), maxWaiting)
	require.Greater(t, len(v.Waiting), maxWaiting-4)
	require.True(t, utf8.ValidString(v.Waiting))
	require.True(t, strings.HasPrefix(v.Waiting, "waiting for a node: the autoscaler could not add one: é é"), v.Waiting)
}

// Said of a pod that has its machine, it changes nothing.
func TestScheduledPodIgnoresTheAutoscaler(t *testing.T) {
	pod := podWith(corev1.PodPending, []corev1.ContainerStatus{shimDone()}, nodeWaiting("ContainerCreating"))
	said := scaleUp{reasonFailedScaleUp, gkeFailed}
	require.Equal(t, Classify(pod, 1, 1, t0, pullDeadline), classifySaid(pod, 1, 1, t0, pullDeadline, said))
}

func TestNewestScaleUp(t *testing.T) {
	ev := func(reason string, at time.Duration) corev1.Event {
		return corev1.Event{ObjectMeta: metav1.ObjectMeta{Name: reason}, Reason: reason, Message: reason,
			Source: corev1.EventSource{Component: autoscalerSource}, LastTimestamp: mt(at)}
	}
	failed, not, triggered := ev(reasonFailedScaleUp, time.Minute), ev(reasonNotTriggerScaleUp, 2*time.Minute), ev(reasonTriggeredScaleUp, 0)
	// "Not adding one" after a failure is the failure's backoff: the
	// failure, which has the cause, stays until a newer attempt starts.
	require.Equal(t, reasonFailedScaleUp, newestScaleUp([]corev1.Event{triggered, not, failed}).reason)
	require.Equal(t, reasonNotTriggerScaleUp, newestScaleUp([]corev1.Event{not}).reason)
	require.Equal(t, reasonNotTriggerScaleUp, newestScaleUp([]corev1.Event{failed, ev(reasonTriggeredScaleUp, 90*time.Second), not}).reason)
	require.Equal(t, reasonTriggeredScaleUp, newestScaleUp([]corev1.Event{failed, not, ev(reasonTriggeredScaleUp, 3*time.Minute)}).reason)
	require.Equal(t, reasonFailedScaleUp, newestScaleUp([]corev1.Event{triggered, failed}).reason)
	require.Zero(t, newestScaleUp(nil))

	other := ev("FailedScheduling", time.Hour)
	forged := ev(reasonTriggeredScaleUp, time.Hour)
	forged.Source.Component = "someone"
	require.Equal(t, reasonFailedScaleUp, newestScaleUp([]corev1.Event{other, failed, forged}).reason)

	// One second: the failure, in whatever order they are listed.
	not.LastTimestamp = failed.LastTimestamp
	require.Equal(t, reasonFailedScaleUp, newestScaleUp([]corev1.Event{failed, not}).reason)
	require.Equal(t, reasonFailedScaleUp, newestScaleUp([]corev1.Event{not, failed}).reason)

	// A repeat in a series, and an Event with an eventTime only.
	triggered.LastTimestamp = metav1.Time{}
	triggered.EventTime = metav1.NewMicroTime(t0)
	require.Equal(t, reasonFailedScaleUp, newestScaleUp([]corev1.Event{triggered, failed}).reason)
	triggered.Series = &corev1.EventSeries{Count: 2, LastObservedTime: metav1.NewMicroTime(t0.Add(time.Hour))}
	require.Equal(t, reasonTriggeredScaleUp, newestScaleUp([]corev1.Event{triggered, failed}).reason)
}

// The run's message names the first waiting node in the pipeline's order
// and counts the others; it goes when none waits, and an ended run has its
// own.
func TestRunMessageNamesTheWaitingNode(t *testing.T) {
	waiting := func(node string) *corev1.Pod {
		p := uPod(node, 1)
		p.UID = types.UID(node)
		p.Status = unscheduledStatus()
		return p
	}
	run := runningRun("z", "b", "a")
	for i := range run.Status.Nodes {
		run.Status.Nodes[i].Phase, run.Status.Nodes[i].Attempt = v1alpha1.NodeRunning, 1
	}
	said := map[types.UID]scaleUp{"b": {reasonTriggeredScaleUp, gkeTriggered}}
	decide := func(ps ...*corev1.Pod) decision {
		d := supervise(run, observation{now: sNow, pods: podsOf(ps...), scaleUps: said}, testLimits)
		run.Status = d.status
		return d
	}
	d := decide(uPod("z", 1), waiting("b"), uPod("a", 1))
	require.Equal(t, `node "b": waiting for a node: `+saidAdding+"Unschedulable: "+noNodes, d.status.Message)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
	d = decide(waiting("z"), waiting("b"), waiting("a"))
	require.Equal(t, `node "z" and 2 more: Unschedulable: `+noNodes, d.status.Message)
	d = decide(uPod("z", 1), uPod("b", 1), uPod("a", 1))
	require.Empty(t, d.status.Message)

	decide(waiting("z"), uPod("b", 1), uPod("a", 1))
	run.Spec.Cancel = true
	d = decide(waiting("z"), uPod("b", 1), uPod("a", 1))
	require.Equal(t, v1alpha1.RunCancelled, d.status.Phase)
	require.Equal(t, msgCancelled, d.status.Message)
}

// A parallel node waits when the replica its message is about does.
func TestRunMessageOfAParallelNode(t *testing.T) {
	run := parallelRun("a")
	markSlotAttempt(&run.Status.Nodes[0], 0, 1)
	markSlotAttempt(&run.Status.Nodes[0], 1, 1)
	run.Status.Nodes[0].Replicas = ptr(int32(2))
	first, second := uReplica("a", 0, 1), uReplica("a", 1, 1)
	first.UID, second.UID = "first", "second"
	first.Status = unscheduledStatus()
	obs := observation{now: sNow, pods: podsOf(first, second),
		scaleUps: map[types.UID]scaleUp{"first": {reasonTriggeredScaleUp, ""}}}
	d := supervise(run, obs, testLimits)
	require.Equal(t, `node "a": waiting for a node: `+saidAdding+"Unschedulable: "+noNodes, d.status.Message)
	require.Equal(t, "waiting for a node: "+saidAdding+"Unschedulable: "+noNodes, d.status.Nodes[0].Message)

	// The first runs, the second waits: the node works.
	first.Status, second.Status = second.Status, first.Status
	d = supervise(run, obs, testLimits)
	require.Empty(t, d.status.Message)
	require.NotEmpty(t, d.status.Nodes[0].Slots[1].Message)
}

// eventReader counts the lists of Events, and fails them with err if set.
type eventReader struct {
	client.Reader
	lists atomic.Int64
	err   error
}

func (r *eventReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.EventList); ok {
		r.lists.Add(1)
		if r.err != nil {
			return r.err
		}
	}
	return r.Reader.List(ctx, list, opts...)
}

// autoscalerEvent creates an Event about pod as the cluster autoscaler
// writes it.
func (e *testEnv) autoscalerEvent(pod *corev1.Pod, reason, message string, at time.Time) {
	e.t.Helper()
	require.NoError(e.t, e.c.Create(e.ctx, &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "ev-", Namespace: pod.Namespace},
		InvolvedObject: corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: pod.Namespace,
			Name: pod.Name, UID: pod.UID},
		Reason: reason, Message: message, Type: corev1.EventTypeNormal, Count: 1,
		Source:         corev1.EventSource{Component: autoscalerSource},
		FirstTimestamp: metav1.NewTime(at), LastTimestamp: metav1.NewTime(at)}))
}

func TestRunSaysWhatTheAutoscalerSaid(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	events := &eventReader{Reader: s.c}
	s.r.apiReader = events
	s.passOK()
	s.passOK()
	require.Zero(t, events.lists.Load(), "no pod is known to wait")

	s.setStatus(srcNode, 1, unscheduledStatus())
	s.autoscalerEvent(s.pod(srcNode, 1), reasonTriggeredScaleUp, gkeTriggered, s.clock.Now().Add(-time.Minute))
	s.autoscalerEvent(s.pod(srcNode, 1), reasonFailedScaleUp, gkeFailed, s.clock.Now())
	// Another pod's, newer: not src's.
	s.autoscalerEvent(s.pod(dstNode, 1), reasonNotTriggerScaleUp, gkeNotTried, s.clock.Now().Add(time.Minute))
	s.passOK()
	text := "waiting for a node: " + saidFailed + "Unschedulable: " + noNodes
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunRunning, run.Status.Phase)
	require.Equal(t, truncate(text, maxWaiting), s.node(srcNode).Message)
	require.Equal(t, `node "src": `+truncate(text, maxWaiting), run.Status.Message)
	require.EqualValues(t, 1, events.lists.Load())

	// Nothing changes: nothing is written, and the Events are read once
	// per scaleUpEvery.
	version := run.ResourceVersion
	for range 9 {
		s.clock.Advance(2 * time.Second)
		s.passOK()
	}
	require.EqualValues(t, 1, events.lists.Load())
	require.Equal(t, version, s.getRun(runName).ResourceVersion)
	s.clock.Advance(2 * time.Second)
	s.passOK()
	s.passOK()
	require.EqualValues(t, 2, events.lists.Load())
	require.Equal(t, version, s.getRun(runName).ResourceVersion)

	// It says something new: it asks again.
	s.autoscalerEvent(s.pod(srcNode, 1), reasonTriggeredScaleUp, "Pod triggered scale-up: [{grp 0->1 (max: 1)}]", s.clock.Now())
	s.clock.Advance(scaleUpEvery)
	s.passOK()
	require.Contains(t, s.getRun(runName).Status.Message, "the autoscaler is adding one")

	// The pod gets its machine: both messages go, and so does the memory.
	s.setStatus(srcNode, 1, corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}})
	s.passOK()
	require.Empty(t, s.getRun(runName).Status.Message)
	require.Empty(t, s.node(srcNode).Message)
	require.Empty(t, s.r.scaleUpReads.m)
	require.EqualValues(t, 3, events.lists.Load())
}

// A run that ends while a pod waits leaves nothing in memory.
func TestScaleUpMemoryGoesWithTheRun(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.setStatus(srcNode, 1, unscheduledStatus())
	s.passOK()
	require.Len(t, s.r.scaleUpReads.m, 1)
	run := s.getRun(runName)
	run.Spec.Cancel = true
	require.NoError(t, s.c.Update(s.ctx, run))
	s.passOK()
	s.passOK()
	require.Equal(t, v1alpha1.RunCancelled, s.getRun(runName).Status.Phase)
	require.Empty(t, s.r.scaleUpReads.m)
}

// A read that fails leaves the scheduler's text and is not tried again at
// once; the run goes on.
func TestFailedEventReadKeepsTheSchedulersText(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	events := &eventReader{Reader: s.c, err: context.DeadlineExceeded}
	s.r.apiReader = events
	s.passOK()
	s.setStatus(srcNode, 1, unscheduledStatus())
	s.setStatus(dstNode, 1, unscheduledStatus())
	s.autoscalerEvent(s.pod(srcNode, 1), reasonFailedScaleUp, gkeFailed, s.clock.Now())
	s.passOK()
	s.passOK()
	require.EqualValues(t, 1, events.lists.Load())
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunRunning, run.Status.Phase)
	require.Equal(t, `node "src" and 1 more: Unschedulable: `+noNodes, run.Status.Message)
	require.Equal(t, "Unschedulable: "+noNodes, s.node(srcNode).Message)

	events.err = nil
	s.clock.Advance(scaleUpEvery)
	s.passOK()
	require.Contains(t, s.getRun(runName).Status.Message, "GCE out of resources")
}

// The reads of one pass are bounded, and the pods left out come next.
func TestScaleUpReadsArePerPassBounded(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	events := &eventReader{Reader: e.c}
	r := e.reconciler()
	r.apiReader = events
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "many", Namespace: e.ns}}
	w := &apiWorld{r: r, run: run}
	var pods []*corev1.Pod
	for i := range maxScaleUpReads + 3 {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: fmt.Sprintf("p%d", i),
			UID: types.UID(fmt.Sprintf("u%d", i))}})
	}
	require.Len(t, w.scaleUps(e.ctx, pods, sNow), maxScaleUpReads)
	require.Len(t, w.scaleUps(e.ctx, pods, sNow.Add(time.Second)), len(pods))
	require.EqualValues(t, len(pods), events.lists.Load())
	w.scaleUps(e.ctx, pods, sNow.Add(2*time.Second))
	require.EqualValues(t, len(pods), events.lists.Load())
	// Pods that wait no more are forgotten.
	require.Len(t, w.scaleUps(e.ctx, pods[:1], sNow.Add(3*time.Second)), 1)
	require.Len(t, r.scaleUpReads.get(client.ObjectKeyFromObject(run)).pods, 1)
}

// An installation whose environment role does not grant list on events yet
// works as before; once it does, the text follows without a restart. The
// operator acts as its service account, under the rendered roles.
func TestWaitingRunWithoutTheEventsRight(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	var role rbacv1.ClusterRole
	require.NoError(t, r.c.Get(r.ctx, client.ObjectKey{Name: names.EnvironmentOperatorRole}, &role))
	granted := role.DeepCopy().Rules
	role.Rules = nil
	for _, rule := range granted {
		if len(rule.Resources) == 1 && rule.Resources[0] == "events" && len(rule.Verbs) == 1 && rule.Verbs[0] == "list" {
			continue
		}
		role.Rules = append(role.Rules, rule)
	}
	require.Len(t, role.Rules, len(granted)-1)
	require.NoError(t, r.c.Update(r.ctx, &role))
	canList := func() bool {
		return r.op.List(r.ctx, &corev1.EventList{}, client.InNamespace(r.ns)) == nil
	}
	require.Eventually(t, func() bool { return !canList() }, waitTimeout, waitTick)

	clock := newTestClock()
	r.testEnv.cfg.Now = clock.Now
	rec := &RunReconciler{Client: r.op, Cfg: r.testEnv.cfg, Recorder: r.events}
	rec.jitter = noJitter
	run := r.startRun()
	pass := func() {
		t.Helper()
		_, err := rec.Reconcile(r.ctx, ctrl.Request{NamespacedName: r.key(runName)})
		require.NoError(t, err)
		waitHistory(t, rec)
	}
	for range 4 {
		pass()
	}
	var pod corev1.Pod
	require.NoError(t, r.c.Get(r.ctx, r.key(PodName(run, srcNode, 1)), &pod))
	pod.Status = unscheduledStatus()
	require.NoError(t, r.c.Status().Update(r.ctx, &pod))
	r.autoscalerEvent(&pod, reasonFailedScaleUp, gkeFailed, clock.Now())
	pass()
	pass()
	got := r.getRun(runName)
	require.Equal(t, v1alpha1.RunRunning, got.Status.Phase)
	require.Equal(t, "Unschedulable: "+noNodes, nodeOf(got.Status, srcNode).Message)
	require.Equal(t, `node "src": Unschedulable: `+noNodes, got.Status.Message)
	require.True(t, apierrors.IsForbidden(r.op.List(r.ctx, &corev1.EventList{}, client.InNamespace(r.ns))))

	require.NoError(t, r.c.Get(r.ctx, client.ObjectKeyFromObject(&role), &role))
	role.Rules = granted
	require.NoError(t, r.c.Update(r.ctx, &role))
	require.Eventually(t, canList, waitTimeout, waitTick)
	clock.Advance(scaleUpEvery)
	pass()
	require.Contains(t, r.getRun(runName).Status.Message, "GCE out of resources")
}

// TestRunWaitsForRoomOnTheCoordinator: what the coordinator says of a run it
// has no room for is the message of the run and of its running nodes, stays
// between two readings without a write, counts as no failure, and goes once
// the run is loaded.
func TestRunWaitsForRoomOnTheCoordinator(t *testing.T) {
	t.Parallel()
	s := newExampleSupEnv(t)
	why := coord.WaitingForRoom + ": this run reserves 84 MiB"
	s.coord.SetStatus(s.ns, string(s.run.UID), coordapi.RunStatus{Waiting: why})
	s.passOK()
	require.Empty(t, s.getRun(runName).Status.Message, "not read yet")

	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	run := s.getRun(runName)
	require.Equal(t, why, run.Status.Message)
	for _, n := range run.Status.Nodes {
		require.Equal(t, v1alpha1.NodeRunning, n.Phase)
		require.Equal(t, why, n.Message, n.ID)
	}
	for range 3 {
		s.clock.Advance(time.Second)
		s.passOK()
	}
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	require.Equal(t, 2, s.runStatusCalls())
	require.Equal(t, run.ResourceVersion, s.getRun(runName).ResourceVersion, "nothing new, nothing written")
	require.Len(t, s.pods(), 3)
	require.Zero(t, s.node("fetch").ConsecutiveFailures)

	s.coord.SetStatus(s.ns, string(s.run.UID), exampleCoord())
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	run = s.getRun(runName)
	require.Empty(t, run.Status.Message)
	for _, n := range run.Status.Nodes {
		require.Empty(t, n.Message, n.ID)
	}
	require.NotNil(t, s.node("fetch").Ports)
}
