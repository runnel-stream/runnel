package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/operator"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/test/envtest"
)

const (
	// storePrefix is where the stores keep their queues in the Mem.
	storePrefix = "runnel"
	// pipelineName is the Pipeline every Queue of these tests names.
	pipelineName = "p"
	// dispatchPoll is the dispatcher's poll interval.
	dispatchPoll = 50 * time.Millisecond
	// pollTick is how often the tests look again while they wait.
	pollTick = 25 * time.Millisecond
)

// world is one test's queue below kind: one Mem; n "coordinators", each an
// httptest server with its own bucket.Store over that Mem (through the
// fault-injecting faultStore) serving both the queue API and the dispatch
// routes; a router in front of them that the dispatcher's client talks
// to; a manager running the QueueReconciler, which can be stopped and a
// new one started; a stand-in Run controller in a manager of its own; and
// a recorder of every Run and pod of the namespace.
type world struct {
	t   *testing.T
	ctx context.Context
	c   client.Client // uncached, straight to the API server
	ns  string

	mem    *objstore.Mem
	faults *faultStore
	// truth reads the Mem without faults, for the assertions.
	truth *bucket.Store
	book  *queueBook

	coords []*httptest.Server
	router *router
	queues coordapi.QueueClient
	events *eventLog

	rec   *recorder
	stand *standIn

	mu   sync.Mutex
	disp *dispatcherHandle
	// dispatchers counts the dispatcher managers started.
	dispatchers int
}

// newWorld starts a world with n coordinators in a new enrolled namespace.
func newWorld(t *testing.T, n int) *world {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "queue-",
		Labels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}}}
	require.NoError(t, server.Client.Create(ctx, ns))

	w := &world{t: t, ctx: ctx, c: server.Client, ns: ns.Name, mem: objstore.NewMem(), book: &queueBook{m: map[string]queueapi.QueueInfo{}},
		events: &eventLog{}}
	w.faults = &faultStore{mem: w.mem, armed: map[string]int{}, injected: map[string]int{}}
	var err error
	// The counts are not reused: every Stats reads what the store holds.
	w.truth, err = bucket.New(w.mem, storePrefix, bucket.Options{StatsTTL: time.Nanosecond, FinishedTTL: time.Nanosecond})
	require.NoError(t, err)

	for range n {
		st, err := bucket.New(w.faults, storePrefix, bucket.Options{StatsTTL: time.Nanosecond, FinishedTTL: time.Nanosecond})
		require.NoError(t, err)
		mux := http.NewServeMux()
		allow := func(context.Context, string, string, string, string) error { return nil }
		mux.Handle(names.QueueAPIPrefix+"/", queueapi.NewHandler(st, w.book, allow, queueapi.Options{}))
		// Served bare on loopback: the operator's authentication is not
		// what these tests are about.
		mux.Handle(names.DispatchAPIPrefix+"/", coordapi.NewDispatchHandler(st, w.book, nil, nil))
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		w.coords = append(w.coords, srv)
	}
	w.router = newRouter(w.coords)
	rs := httptest.NewServer(w.router)
	t.Cleanup(rs.Close)
	w.queues = coordapi.NewQueueClient(rs.URL, func() (string, error) { return "", nil }, nil)

	// The recorder first, so that it sees everything from the start.
	w.rec = startRecorder(t, ctx, ns.Name)
	w.stand = startStandIn(t, ctx, ns.Name)
	require.NoError(t, w.c.Create(ctx, &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: pipelineName, Namespace: ns.Name}, Spec: pipelineSpec()}))
	w.startDispatcher()
	t.Cleanup(w.stopDispatcher)
	return w
}

// pipelineSpec is a valid two-node pipeline; no pod of it ever runs.
func pipelineSpec() v1alpha1.PipelineSpec {
	node := func(id string) v1alpha1.Node {
		return v1alpha1.Node{ID: id, Image: "busybox:1.36", Command: []string{"cat"},
			Recovery: v1alpha1.RecoveryReplay, Outputs: []v1alpha1.Output{{Name: "output"}}}
	}
	src, dst := node("src"), node("dst")
	dst.Input = &v1alpha1.PortSpec{}
	return v1alpha1.PipelineSpec{
		Nodes: []v1alpha1.Node{src, dst},
		Edges: []v1alpha1.Edge{{From: "src", Port: "output", To: "dst"}},
	}
}

// newManager is a manager whose cache holds the objects of namespace ns.
func newManager(t *testing.T, ns string) ctrl.Manager {
	t.Helper()
	skip := true
	mgr, err := ctrl.NewManager(server.Config, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{&corev1.Namespace{}: {
				Label: labels.SelectorFromSet(labels.Set{names.LabelEnvironment: names.EnvironmentEnabled}),
				Field: fields.OneTermEqualSelector("metadata.name", ns),
			}},
		},
		Controller: config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	return mgr
}

// dispatcherHandle is a running dispatcher manager.
type dispatcherHandle struct {
	cancel context.CancelFunc
	done   chan error
}

// startDispatcher starts a manager with a new QueueReconciler (and the
// Projects it needs) on the world's namespace, its queue client the
// router's. The previous one must be stopped: two dispatchers at once are
// not what these tests are about.
func (w *world) startDispatcher() {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	require.Nil(w.t, w.disp, "a dispatcher is running")
	mgr := newManager(w.t, w.ns)
	p := &operator.Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(w.t, p.SetupWithManager(mgr))
	r := &operator.QueueReconciler{Client: mgr.GetClient(), Queues: w.queues, Projects: p, Poll: dispatchPoll, Recorder: w.events}
	require.NoError(w.t, r.SetupWithManager(mgr, 2))
	ctx, cancel := context.WithCancel(w.ctx)
	h := &dispatcherHandle{cancel: cancel, done: make(chan error, 1)}
	go func() { h.done <- mgr.Start(ctx) }()
	w.disp = h
	w.dispatchers++
}

// stopDispatcher stops the running dispatcher, if any, and waits for it to
// end.
func (w *world) stopDispatcher() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.disp == nil {
		return
	}
	w.disp.cancel()
	if err := <-w.disp.done; err != nil {
		w.t.Errorf("dispatcher manager: %v", err)
	}
	w.disp = nil
}

// queueSpec adjusts a QueueSpec.
type queueSpec func(*v1alpha1.QueueSpec)

func maxConcurrent(n int32) queueSpec {
	return func(s *v1alpha1.QueueSpec) { s.MaxConcurrent = &n }
}

func maxAttempts(n int32) queueSpec {
	return func(s *v1alpha1.QueueSpec) { s.MaxAttempts = &n }
}

func backoff(lo, hi time.Duration) queueSpec {
	return func(s *v1alpha1.QueueSpec) {
		s.RetryBackoff = &v1alpha1.RetryBackoff{Min: &metav1.Duration{Duration: lo}, Max: &metav1.Duration{Duration: hi}}
	}
}

func itemTimeout(d time.Duration) queueSpec {
	return func(s *v1alpha1.QueueSpec) { s.ItemTimeout = &metav1.Duration{Duration: d} }
}

// createQueue creates a Queue of the world's pipeline, remembered 30 days
// after it finished (nothing expires in these tests), and makes the
// coordinators know it.
func (w *world) createQueue(name string, mutate ...queueSpec) *v1alpha1.Queue {
	w.t.Helper()
	keep := metav1.Duration{Duration: 720 * time.Hour}
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.ns},
		Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: pipelineName}, KeepFinished: &keep}}
	for _, m := range mutate {
		m(&q.Spec)
	}
	require.NoError(w.t, w.c.Create(w.ctx, q))
	w.book.add(w.ns, name, queueapi.QueueInfo{UID: string(q.UID), KeepFinished: keep.Duration})
	return q
}

func ref(q *v1alpha1.Queue) queue.Ref {
	return queue.Ref{Namespace: q.Namespace, UID: string(q.UID), Name: q.Name}
}

// client returns a queue API client of q at coordinator i.
func (w *world) client(q *v1alpha1.Queue, i int) *queueapi.Client {
	return queueapi.NewClient(w.coords[i].URL, w.ns, q.Name, func() (string, error) { return "test", nil }, nil)
}

// view reads item id of q from the store, without faults.
func (w *world) view(q *v1alpha1.Queue, id string) queue.View {
	w.t.Helper()
	v, err := w.truth.Get(w.ctx, ref(q), id)
	require.NoError(w.t, err, "item %s", id)
	return v
}

// waitStates waits until every item of ids is in the state want[id].
func (w *world) waitStates(q *v1alpha1.Queue, want map[string]queue.State, timeout time.Duration) {
	w.t.Helper()
	pending := map[string]queue.State{}
	for id, st := range want {
		pending[id] = st
	}
	deadline := time.Now().Add(timeout)
	for len(pending) > 0 {
		for id, st := range pending {
			v, err := w.truth.Get(w.ctx, ref(q), id)
			if err == nil && v.State == st {
				delete(pending, id)
			}
		}
		if len(pending) == 0 {
			return
		}
		if time.Now().After(deadline) {
			var sample []string
			for id, st := range pending {
				v, err := w.truth.Get(w.ctx, ref(q), id)
				sample = append(sample, fmt.Sprintf("%s: want %s, have %s (%v)", id, st, v.State, err))
				if len(sample) == 10 {
					break
				}
			}
			w.t.Fatalf("%d items not in their final state after %s, e.g.:\n%s", len(pending), timeout, strings.Join(sample, "\n"))
		}
		time.Sleep(pollTick * 4)
	}
}

// eventually polls cond until it holds or timeout passes.
func eventually(t *testing.T, timeout time.Duration, cond func() bool, format string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("after %s: "+format, append([]any{timeout}, args...)...)
		}
		time.Sleep(pollTick)
	}
}

// queueRuns lists the Runs of q straight from the API server.
func (w *world) queueRuns(q *v1alpha1.Queue) []v1alpha1.Run {
	w.t.Helper()
	var list v1alpha1.RunList
	require.NoError(w.t, w.c.List(w.ctx, &list, client.InNamespace(w.ns), client.MatchingLabels{names.LabelQueueUID: string(q.UID)}))
	return list.Items
}

// heldRuns are the Runs of q that still carry the dispatcher's finalizer.
func (w *world) heldRuns(q *v1alpha1.Queue) []string {
	var held []string
	for _, run := range w.queueRuns(q) {
		if slices.Contains(run.Finalizers, names.QueueFinalizer) {
			held = append(held, run.Name)
		}
	}
	return held
}

// params is the params of an item that the stand-in ends by rule.
func params(rule string, n int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"rule":%q,"n":%d}`, rule, n))
}

// queueBook is the coordinators' knowledge of the Queues: what a
// coordinator's informer would hold.
type queueBook struct {
	mu sync.Mutex
	m  map[string]queueapi.QueueInfo
}

var _ queueapi.Queues = (*queueBook)(nil)

func (b *queueBook) add(ns, name string, info queueapi.QueueInfo) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.m[ns+"/"+name] = info
}

func (b *queueBook) Lookup(_ context.Context, ns, name string) (queueapi.QueueInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	info, ok := b.m[ns+"/"+name]
	if !ok {
		return queueapi.QueueInfo{}, queueapi.ErrNoQueue
	}
	return info, nil
}

// eventLog is the dispatcher's EventRecorder: it keeps every Event.
type eventLog struct {
	mu   sync.Mutex
	list []string
}

var _ events.EventRecorder = (*eventLog)(nil)

func (e *eventLog) Eventf(_, _ runtime.Object, eventtype, reason, _, note string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, eventtype+" "+reason+" "+fmt.Sprintf(note, args...))
}

func (e *eventLog) List() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.list)
}

// errInjected is the error of an injected store fault.
var errInjected = errors.New("test: injected object store fault")

// faultStore is the coordinators' object store: the world's Mem, with
// faults armed by count. An armed fault is taken by the next call of its
// kind, whichever coordinator makes it: "put", "get", "head", "list",
// "delete" fail before the Mem (as Mem.FailNext), "put_report" lets the
// put land and then answers an error (as Mem.PutSucceedsButReportsError).
// The faults are kept here, not armed on the Mem, so that the assertions'
// reads of the Mem (world.truth) never meet one, whatever is still armed.
type faultStore struct {
	mem *objstore.Mem

	mu       sync.Mutex
	armed    map[string]int
	injected map[string]int
	// overrun counts the faults after which a lease may have started an
	// attempt without its running/ entry: a started event (history/, kind
	// started) that landed but was answered with an error, or a failed
	// running/ put. Each can let the store run one attempt more than
	// maxConcurrent until the stale ready/ entry is met and repaired
	// (bucket.Lease). No other fault can.
	overrun int
}

var _ objstore.Store = (*faultStore)(nil)

// faultKinds are the kinds of fault Arm takes.
var faultKinds = []string{"put", "put_report", "get", "head", "list", "delete"}

// Arm arms n faults of kind.
func (f *faultStore) Arm(kind string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed[kind] += n
}

// Disarm drops every armed fault.
func (f *faultStore) Disarm() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.armed)
}

// Injected returns the faults injected so far, by kind, and the overrun
// count.
func (f *faultStore) Injected() (map[string]int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int{}
	for k, v := range f.injected {
		out[k] = v
	}
	return out, f.overrun
}

func (f *faultStore) take(kind string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.armed[kind] == 0 {
		return false
	}
	f.armed[kind]--
	f.injected[kind]++
	return true
}

func (f *faultStore) noteOverrun() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.overrun++
}

func (f *faultStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if f.take("put") {
		if strings.Contains(key, "/running/") {
			f.noteOverrun()
		}
		return fmt.Errorf("put %s: %w", key, errInjected)
	}
	if f.take("put_report") {
		err := f.mem.PutIfAbsent(ctx, key, data, crc)
		if err != nil {
			return err
		}
		if strings.Contains(key, "/history/") && bytes.Contains(data, []byte(`"kind":"started"`)) {
			f.noteOverrun()
		}
		return fmt.Errorf("put %s landed, answer lost: %w", key, errInjected)
	}
	return f.mem.PutIfAbsent(ctx, key, data, crc)
}

func (f *faultStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if f.take("get") {
		return nil, 0, fmt.Errorf("get %s: %w", key, errInjected)
	}
	return f.mem.Get(ctx, key)
}

func (f *faultStore) Head(ctx context.Context, key string) (int64, uint32, error) {
	if f.take("head") {
		return 0, 0, fmt.Errorf("head %s: %w", key, errInjected)
	}
	return f.mem.Head(ctx, key)
}

func (f *faultStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if f.take("list") {
		return nil, fmt.Errorf("list %s: %w", prefix, errInjected)
	}
	return f.mem.List(ctx, prefix)
}

func (f *faultStore) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	if f.take("list") {
		return fmt.Errorf("list %s: %w", prefix, errInjected)
	}
	return f.mem.ListPages(ctx, prefix, after, fn)
}

func (f *faultStore) Delete(ctx context.Context, key string) error {
	if f.take("delete") {
		return fmt.Errorf("delete %s: %w", key, errInjected)
	}
	return f.mem.Delete(ctx, key)
}

func (f *faultStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	if f.take("list") {
		return nil, fmt.Errorf("list %s: %w", prefix, errInjected)
	}
	return f.mem.ListDirs(ctx, prefix)
}

func (f *faultStore) DeleteMany(ctx context.Context, keys []string) error {
	if f.take("delete") {
		return fmt.Errorf("delete many: %w", errInjected)
	}
	return f.mem.DeleteMany(ctx, keys)
}

// router is what the dispatcher's queue client talks to: it forwards
// every request to the coordinator Use chose, and can lose the answer of
// a dispatch call after the coordinator served it (DropNext): the
// connection is cut, so the client sees an error, as when a coordinator
// dies after its store work.
type router struct {
	targets []string
	hc      *http.Client

	mu      sync.Mutex
	cur     int
	drop    map[string]int // call (lease, finish, running, stats) → answers still to lose
	dropped []string
	lost    map[string]int // call → answers lost
	// switches counts the calls of Use.
	switches int
}

func newRouter(coords []*httptest.Server) *router {
	r := &router{hc: &http.Client{}, drop: map[string]int{}, lost: map[string]int{}}
	for _, c := range coords {
		r.targets = append(r.targets, c.URL)
	}
	return r
}

// Use makes the router forward to coordinator i.
func (r *router) Use(i int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cur = i
	r.switches++
}

// Lost returns the answers lost so far, by call, and the switches made.
func (r *router) Lost() (map[string]int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int{}
	for k, v := range r.lost {
		out[k] = v
	}
	return out, r.switches
}

// DropNext makes the next n calls of call lose their answers; of lease,
// only answers that leased at least one attempt.
func (r *router) DropNext(call string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.drop[call] += n
}

// Disarm drops every armed loss.
func (r *router) Disarm() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.drop)
}

// Dropped lists the answers lost so far.
func (r *router) Dropped() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.dropped)
}

func (r *router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	target := r.targets[r.cur]
	r.mu.Unlock()
	body, err := io.ReadAll(req.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	out, err := http.NewRequestWithContext(req.Context(), req.Method, target+req.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	out.Header = req.Header.Clone()
	resp, err := r.hc.Do(out)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	ans, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	call := path.Base(req.URL.Path)
	r.mu.Lock()
	lose := r.drop[call] > 0
	if lose && call == "lease" {
		// Only a lease that leased something is worth losing: its attempts
		// are then in flight with nobody knowing them.
		var la coordapi.LeaseAnswer
		lose = resp.StatusCode == http.StatusOK && json.Unmarshal(ans, &la) == nil && len(la.Leased) > 0
	}
	if lose {
		r.drop[call]--
		r.dropped = append(r.dropped, fmt.Sprintf("%s answered %d", call, resp.StatusCode))
		r.lost[call]++
	}
	r.mu.Unlock()
	if lose {
		panic(http.ErrAbortHandler) // the connection is cut without an answer
	}
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(ans)
}
