package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/test/envtest"
)

// The calls of a fakeQueues, as FailNext and DropAnswer name them.
const (
	callLease   = "lease"
	callFinish  = "finish"
	callRunning = "running"
	callStats   = "stats"
)

// fakeQueues is a coordapi.QueueClient over a real bucket.Store on an
// in-memory object store, so that the dispatcher is tested against the
// storage's own rules. It maps the storage's errors as the real client
// would and can fail calls before they reach the store (FailNext) or lose
// their answers after (DropAnswer).
type fakeQueues struct {
	store *bucket.Store

	mu   sync.Mutex
	fail map[string]int // call → how many more fail before the store
	// answers are what the next calls answer without reaching the store.
	answers map[string][]error
	drop    map[string]int    // call → how many more lose their answer
	seen    map[string]string // ns/name → the UID the "coordinator" sees; absent: any
	// unknown holds the ns/name the "coordinator" has not seen yet: every
	// call answers queueapi.ErrNoQueue.
	unknown map[string]bool
	// notServed: every call answers as a coordinator without the dispatch
	// routes (a 404 without a reason).
	notServed bool
	// onLease, if set, runs at the start of every Lease call.
	onLease func()
	calls   map[string]int
	// leases are the answers of the Lease calls that reached the store.
	leases [][]queue.Attempt
	// finishes are the Finish calls that reached the store.
	finishes []queue.Finish
}

var _ coordapi.QueueClient = (*fakeQueues)(nil)

func newFakeQueues(t *testing.T) *fakeQueues {
	t.Helper()
	// The counts are not reused: the tests read what the store holds.
	st, err := bucket.New(objstore.NewMem(), "test", bucket.Options{StatsTTL: time.Nanosecond, FinishedTTL: time.Nanosecond})
	require.NoError(t, err)
	return &fakeQueues{store: st, fail: map[string]int{}, drop: map[string]int{}, seen: map[string]string{},
		unknown: map[string]bool{}, calls: map[string]int{}}
}

// AnswerNext makes the next call of call answer err without reaching the
// store.
func (f *fakeQueues) AnswerNext(call string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.answers == nil {
		f.answers = map[string][]error{}
	}
	f.answers[call] = append(f.answers[call], err)
}

// FailNext makes the next n calls of call return coord.ErrUnavailable
// without reaching the store.
func (f *fakeQueues) FailNext(call string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[call] += n
}

// DropAnswer makes the next n calls of call reach the store and then
// answer an error, as a connection lost after the request was served.
func (f *fakeQueues) DropAnswer(call string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drop[call] += n
}

// See makes the "coordinator" see uid under ns/name: a call naming
// another UID answers coordapi.ErrQueueChanged.
func (f *fakeQueues) See(ns, name, uid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen[ns+"/"+name] = uid
}

// Unknown makes the "coordinator" not know ns/name (true) or know it
// again (false): calls answer queueapi.ErrNoQueue meanwhile.
func (f *fakeQueues) Unknown(ns, name string, on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unknown[ns+"/"+name] = on
}

// NotServed makes the "coordinator" serve no dispatch route (true) or
// serve them again (false).
func (f *fakeQueues) NotServed(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notServed = on
}

// OnLease makes every later Lease call run hook first; nil clears it.
func (f *fakeQueues) OnLease(hook func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onLease = hook
}

// Calls counts the calls of call so far, failed ones included.
func (f *fakeQueues) Calls(call string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[call]
}

// Leased returns every attempt a Lease call started so far.
func (f *fakeQueues) Leased() []queue.Attempt {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []queue.Attempt
	for _, l := range f.leases {
		out = append(out, l...)
	}
	return out
}

// Finishes returns the Finish calls that reached the store so far.
func (f *fakeQueues) Finishes() []queue.Finish {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]queue.Finish(nil), f.finishes...)
}

var errAnswerLost = errors.New("fake: connection reset by peer after the request was sent")

// before counts a call and says whether it fails before the store.
func (f *fakeQueues) before(call, ns, name, uid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[call]++
	if a := f.answers[call]; len(a) > 0 {
		f.answers[call] = a[1:]
		return a[0]
	}
	if f.fail[call] > 0 {
		f.fail[call]--
		return fmt.Errorf("fake: %s: 503: %w", call, coord.ErrUnavailable)
	}
	if f.notServed {
		return fmt.Errorf("fake: %s: 404 Not Found: 404 page not found: %w: %w", call, coordapi.ErrRejected, coordapi.ErrNotServed)
	}
	if f.unknown[ns+"/"+name] {
		return fmt.Errorf("fake: %s: 404 no_queue: %w", call, queueapi.ErrNoQueue)
	}
	if want, ok := f.seen[ns+"/"+name]; ok && want != uid {
		return fmt.Errorf("fake: %s: 412: %w", call, coordapi.ErrQueueChanged)
	}
	return nil
}

// after maps the store's answer err as the real client would, or loses it.
func (f *fakeQueues) after(call string, err error) error {
	f.mu.Lock()
	lost := f.drop[call] > 0
	if lost {
		f.drop[call]--
	}
	f.mu.Unlock()
	switch {
	case lost:
		return errAnswerLost
	case err == nil, errors.Is(err, queue.ErrConflict), errors.Is(err, queue.ErrNoItem):
		return err
	case errors.Is(err, queue.ErrBusy):
		return fmt.Errorf("fake: %s: 503: %w", call, coord.ErrUnavailable)
	}
	return fmt.Errorf("fake: %s: 500 internal error: %v", call, err)
}

func ref(ns, name, uid string) queue.Ref { return queue.Ref{Namespace: ns, UID: uid, Name: name} }

func (f *fakeQueues) Lease(ctx context.Context, ns, name, uid string, maxConcurrent, limit int) (coordapi.LeaseAnswer, error) {
	f.mu.Lock()
	hook := f.onLease
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	if err := f.before(callLease, ns, name, uid); err != nil {
		return coordapi.LeaseAnswer{}, err
	}
	if maxConcurrent < 0 || maxConcurrent > 1000 || limit < 1 || limit > 100 {
		return coordapi.LeaseAnswer{}, fmt.Errorf("fake: lease maxConcurrent %d limit %d: %w", maxConcurrent, limit, coordapi.ErrRejected)
	}
	leased, running, err := f.store.Lease(ctx, ref(ns, name, uid), maxConcurrent, limit)
	if err == nil {
		f.mu.Lock()
		f.leases = append(f.leases, leased)
		f.mu.Unlock()
	}
	return coordapi.LeaseAnswer{Leased: leased, Running: running}, f.after(callLease, err)
}

func (f *fakeQueues) Finish(ctx context.Context, ns, name, uid string, fin queue.Finish) error {
	if err := f.before(callFinish, ns, name, uid); err != nil {
		return err
	}
	if !queue.ValidID(fin.ID) || !queue.ValidLife(fin.Life) || fin.Attempt < 1 || fin.RetryAfter < 0 || fin.Keep < 0 {
		return fmt.Errorf("fake: finish %+v: %w", fin, coordapi.ErrRejected)
	}
	err := f.store.Finish(ctx, ref(ns, name, uid), fin)
	if err == nil {
		f.mu.Lock()
		f.finishes = append(f.finishes, fin)
		f.mu.Unlock()
	}
	return f.after(callFinish, err)
}

func (f *fakeQueues) Running(ctx context.Context, ns, name, uid, after string) (coordapi.RunningAnswer, error) {
	if err := f.before(callRunning, ns, name, uid); err != nil {
		return coordapi.RunningAnswer{}, err
	}
	page, next, err := f.store.Running(ctx, ref(ns, name, uid), after, 100)
	return coordapi.RunningAnswer{Attempts: page, Next: next}, f.after(callRunning, err)
}

func (f *fakeQueues) Stats(ctx context.Context, ns, name, uid string) (queue.Stats, error) {
	if err := f.before(callStats, ns, name, uid); err != nil {
		return queue.Stats{}, err
	}
	s, err := f.store.Stats(ctx, ref(ns, name, uid))
	return s, f.after(callStats, err)
}

// queueEnv is one test's dispatcher: a manager watching the test's
// namespace with a QueueReconciler (and no Run controller: tests end Runs
// by writing their status) over a fakeQueues.
type queueEnv struct {
	*testEnv
	queues *fakeQueues
	r      *QueueReconciler
	// clock is the dispatcher's clock: real time plus what Advance added.
	clock *queueClock
	// metrics collects what the dispatcher's Metrics hold.
	metrics func() metricdata.ResourceMetrics
	om      *Metrics
}

// queuePoll is the dispatcher's poll interval in tests.
const queuePoll = 50 * time.Millisecond

// queueClock is real time shifted by what Advance added.
type queueClock struct{ offset atomic.Int64 }

func (c *queueClock) Now() time.Time          { return time.Now().Add(time.Duration(c.offset.Load())) }
func (c *queueClock) Advance(d time.Duration) { c.offset.Add(int64(d)) }

// startDispatcher starts a QueueReconciler for a new enrolled namespace;
// wrap, if not nil, wraps its client. labelled false leaves the namespace
// unenrolled.
func startDispatcher(t *testing.T, labelled bool, wrap func(client.Client) client.Client) *queueEnv {
	t.Helper()
	e, cancel := newTestEnvOn(t, server.Client, labelled)
	qe := &queueEnv{testEnv: e, queues: newFakeQueues(t), clock: &queueClock{}}
	qe.om, qe.metrics = testOperatorMetrics(t)
	qe.r = qe.newManager(e.ctx, cancel, wrap)
	return qe
}

// newManager starts another manager with a QueueReconciler on the same
// namespace, fake store, clock and metrics; it runs until ctx ends (cancel
// is called at the end of the test).
func (e *queueEnv) newManager(ctx context.Context, cancel context.CancelFunc, wrap func(client.Client) client.Client) *QueueReconciler {
	e.t.Helper()
	mgr := newTestManager(e.t, server.Config, e.ns)
	c := mgr.GetClient()
	if wrap != nil {
		c = wrap(c)
	}
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(e.t, p.SetupWithManager(mgr))
	r := &QueueReconciler{Client: c, Queues: e.queues, Projects: p, Poll: queuePoll, Now: e.clock.Now, Recorder: e.events, Metrics: e.om}
	require.NoError(e.t, r.SetupWithManager(mgr, 2))
	runManager(e.t, mgr, ctx, cancel)
	return r
}

// restartableManager starts a manager that stop stops, waiting for it to end.
func (e *queueEnv) restartableManager() (*QueueReconciler, func()) {
	e.t.Helper()
	ctx, cancel := context.WithCancel(e.ctx)
	mgr := newTestManager(e.t, server.Config, e.ns)
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(e.t, p.SetupWithManager(mgr))
	r := &QueueReconciler{Client: mgr.GetClient(), Queues: e.queues, Projects: p, Poll: queuePoll, Now: e.clock.Now, Recorder: e.events, Metrics: e.om}
	require.NoError(e.t, r.SetupWithManager(mgr, 2))
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				e.t.Errorf("manager: %v", err)
			}
		})
	}
	e.t.Cleanup(stop)
	return r, stop
}

// createQueue creates a Queue named name of pipelineName; mutate adjusts
// its spec first.
func (e *queueEnv) createQueue(name string, mutate ...func(*v1alpha1.QueueSpec)) *v1alpha1.Queue {
	e.t.Helper()
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns},
		Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: pipelineName}}}
	for _, m := range mutate {
		m(&q.Spec)
	}
	require.NoError(e.t, e.c.Create(e.ctx, q))
	return q
}

func (e *queueEnv) getQueue(name string) *v1alpha1.Queue {
	e.t.Helper()
	var q v1alpha1.Queue
	require.NoError(e.t, e.c.Get(e.ctx, e.key(name), &q))
	return &q
}

// push pushes items with the given keys and params (JSON objects) straight
// into the store and returns their ids.
func (e *queueEnv) push(q *v1alpha1.Queue, items ...queue.PushItem) []string {
	e.t.Helper()
	res, err := e.queues.store.Push(e.ctx, ref(q.Namespace, q.Name, string(q.UID)), items)
	require.NoError(e.t, err)
	ids := make([]string, len(res))
	for i, r := range res {
		require.Equal(e.t, "created", r.Result, "%+v", r)
		ids[i] = r.ID
	}
	return ids
}

// item is a keyed push item with params.
func item(key, params string) queue.PushItem {
	return queue.PushItem{Key: key, Params: json.RawMessage(params)}
}

// view reads an item from the store.
func (e *queueEnv) view(q *v1alpha1.Queue, id string) queue.View {
	e.t.Helper()
	v, err := e.queues.store.Get(e.ctx, ref(q.Namespace, q.Name, string(q.UID)), id)
	require.NoError(e.t, err)
	return v
}

// waitItem waits until the item's state is st and returns its view.
func (e *queueEnv) waitItem(q *v1alpha1.Queue, id string, st queue.State) queue.View {
	e.t.Helper()
	var v queue.View
	require.Eventually(e.t, func() bool {
		v = e.view(q, id)
		return v.State == st
	}, waitTimeout, waitTick, "item %s: want %s", id, st)
	return v
}

// queueRuns lists the Runs of a queue straight from the API server.
func (e *queueEnv) queueRuns(q *v1alpha1.Queue) []v1alpha1.Run {
	e.t.Helper()
	var list v1alpha1.RunList
	require.NoError(e.t, e.c.List(e.ctx, &list, client.InNamespace(e.ns), client.MatchingLabels{names.LabelQueueUID: string(q.UID)}))
	return list.Items
}

// waitRunCount waits until the queue has n Runs and returns them.
func (e *queueEnv) waitRunCount(q *v1alpha1.Queue, n int) []v1alpha1.Run {
	e.t.Helper()
	var runs []v1alpha1.Run
	require.Eventually(e.t, func() bool {
		runs = e.queueRuns(q)
		return len(runs) == n
	}, waitTimeout, waitTick, "want %d runs", n)
	return runs
}

// waitExists waits until the Run name exists and returns it.
func (e *queueEnv) waitExists(name string) *v1alpha1.Run {
	e.t.Helper()
	return e.waitRun(name, "existence", func(*v1alpha1.Run) bool { return true })
}

// waitGone waits until the Run name no longer exists.
func (e *queueEnv) waitGone(name string) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		var run v1alpha1.Run
		return apierrors.IsNotFound(e.c.Get(e.ctx, e.key(name), &run))
	}, waitTimeout, waitTick, "run %s still exists", name)
}

// endRun writes a final phase into the Run's status, its final record
// stored, as the Run controller would.
func (e *queueEnv) endRun(name string, phase v1alpha1.RunPhase, msg string, atStart bool) {
	e.t.Helper()
	e.endRunWith(name, phase, msg, atStart, &v1alpha1.HistoryStatus{FinalRecorded: true})
}

// endRunUnrecorded is endRun without the final record stored.
func (e *queueEnv) endRunUnrecorded(name string, phase v1alpha1.RunPhase) {
	e.t.Helper()
	e.endRunWith(name, phase, "", false, nil)
}

func (e *queueEnv) endRunWith(name string, phase v1alpha1.RunPhase, msg string, atStart bool, h *v1alpha1.HistoryStatus) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		run := e.getRun(name)
		now := metav1.Now()
		run.Status.Phase, run.Status.Message, run.Status.FailedAtStart, run.Status.CompletionTime = phase, msg, atStart, &now
		run.Status.History = h
		err := e.c.Status().Update(e.ctx, run)
		require.True(e.t, err == nil || apierrors.IsConflict(err), "%v", err)
		return err == nil
	}, waitTimeout, waitTick)
}

// waitReady waits until the Queue's Ready condition has status and reason.
func (e *queueEnv) waitReady(name string, status metav1.ConditionStatus, reason string) metav1.Condition {
	e.t.Helper()
	var last metav1.Condition
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		var q v1alpha1.Queue
		if err := e.c.Get(e.ctx, e.key(name), &q); err == nil {
			if c := meta.FindStatusCondition(q.Status.Conditions, v1alpha1.ConditionReady); c != nil {
				last = *c
				if c.Status == status && c.Reason == reason {
					return last
				}
			}
		}
		time.Sleep(waitTick)
	}
	e.t.Fatalf("queue %s: want Ready %s %s; last %+v", name, status, reason, last)
	return last
}

// runCreateFailer is a client whose Run creates answer err while it is set.
type runCreateFailer struct {
	client.Client
	mu  sync.Mutex
	err func() error
	n   int // creates still to fail; negative: all
}

func (c *runCreateFailer) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*v1alpha1.Run); ok {
		c.mu.Lock()
		fail := c.n != 0
		if c.n > 0 {
			c.n--
		}
		c.mu.Unlock()
		if fail {
			return c.err()
		}
	}
	return c.Client.Create(ctx, obj, opts...)
}

// runDeleteFailer is a client whose next n Run deletes answer an internal
// error without reaching the API server.
type runDeleteFailer struct {
	client.Client
	mu sync.Mutex
	n  int
}

func (c *runDeleteFailer) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*v1alpha1.Run); ok {
		c.mu.Lock()
		fail := c.n > 0
		if fail {
			c.n--
		}
		c.mu.Unlock()
		if fail {
			return apierrors.NewInternalError(errors.New("fake: delete failed"))
		}
	}
	return c.Client.Delete(ctx, obj, opts...)
}

// runWrites is a client that records every Run as the API server answered
// a patch or an update of it, and answers Conflict to the next conflicts
// patches of a Run that set spec.cancel.
type runWrites struct {
	client.Client
	mu        sync.Mutex
	conflicts int
	seen      []v1alpha1.Run
}

func (c *runWrites) record(obj client.Object) {
	if run, ok := obj.(*v1alpha1.Run); ok {
		c.mu.Lock()
		c.seen = append(c.seen, *run.DeepCopy())
		c.mu.Unlock()
	}
}

func (c *runWrites) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if run, ok := obj.(*v1alpha1.Run); ok && run.Spec.Cancel {
		c.mu.Lock()
		fail := c.conflicts > 0
		if fail {
			c.conflicts--
		}
		c.mu.Unlock()
		if fail {
			return apierrors.NewConflict(schema.GroupResource{Group: names.APIGroup, Resource: "runs"}, run.Name, errors.New("fake: the object has been modified"))
		}
	}
	err := c.Client.Patch(ctx, obj, patch, opts...)
	if err == nil {
		c.record(obj)
	}
	return err
}

func (c *runWrites) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	err := c.Client.Update(ctx, obj, opts...)
	if err == nil {
		c.record(obj)
	}
	return err
}

// Seen returns the recorded versions of the Run name, in order.
func (c *runWrites) Seen(name string) []v1alpha1.Run {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []v1alpha1.Run
	for _, r := range c.seen {
		if r.Name == name {
			out = append(out, r)
		}
	}
	return out
}

// forbidRuns answers Forbidden to every Run create.
func forbidRuns() error {
	return apierrors.NewForbidden(schema.GroupResource{Group: names.APIGroup, Resource: "runs"}, "", errors.New("RBAC: access denied"))
}
