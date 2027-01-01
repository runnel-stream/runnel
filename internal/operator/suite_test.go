package operator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
	"runnel.stream/runnel/test/envtest"
)

// server is the one API server of this test binary; every test that needs
// it works in a namespace of its own.
var server *envtest.Server

func TestMain(m *testing.M) {
	log.SetLogger(logr.Discard())
	s, err := envtest.StartServer()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		os.Exit(1)
	}
	server = s
	code := m.Run()
	if err := s.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

const (
	waitTimeout = 20 * time.Second
	waitTick    = 20 * time.Millisecond
	// pipelineName is the Pipeline a test creates with createPipeline.
	pipelineName = "p"
)

// testEnv is one test's operator: a manager watching the test's namespace,
// with its own fake registry and coordinator.
type testEnv struct {
	t      *testing.T
	ctx    context.Context
	c      client.Client // uncached, straight to the API server
	ns     string
	images *fakeResolver
	coord  *fakeCoord
	events *fakeEvents
	cfg    Config
}

// newTestEnv creates an enrolled namespace, fakes and a Config, without
// starting an operator; opts adjust the Config. The context ends with
// cancel.
func newTestEnv(t *testing.T, opts ...func(*Config)) (*testEnv, context.CancelFunc) {
	t.Helper()
	return newTestEnvOn(t, server.Client, true, opts...)
}

// newTestEnvOn is newTestEnv on the API server of c, with the namespace
// labelled as a project or not.
func newTestEnvOn(t *testing.T, c client.Client, labelled bool, opts ...func(*Config)) (*testEnv, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}
	if labelled {
		ns.Labels = map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}
	}
	require.NoError(t, c.Create(ctx, ns))

	e := &testEnv{t: t, ctx: ctx, c: c, ns: ns.Name, images: newFakeResolver(), coord: newFakeCoord(),
		events: &fakeEvents{}}
	e.cfg = Config{
		ShimImage:        "registry.test/shim:1",
		CoordinatorAddr:  "coordinator.test:8040",
		Coord:            e.coord,
		Images:           e.images,
		BackoffMin:       10 * time.Millisecond,
		BackoffMax:       200 * time.Millisecond,
		ProgressSettle:   30 * time.Second,
		ProgressTimeout:  200 * time.Millisecond,
		PullDeadline:     5 * time.Minute,
		KeepFinishedPods: 3,
		Now:              time.Now,
	}
	for _, o := range opts {
		o(&e.cfg)
	}
	return e, cancel
}

// startOperator creates a namespace and runs a RunReconciler for it until
// the test ends. opts adjust the Config before the reconciler starts.
func startOperator(t *testing.T, opts ...func(*Config)) *testEnv {
	t.Helper()
	return startOperatorWrapped(t, nil, opts...)
}

// startOperatorWrapped is startOperator with the reconciler's client
// wrapped by wrap (nil: not wrapped).
func startOperatorWrapped(t *testing.T, wrap func(client.Client) client.Client, opts ...func(*Config)) *testEnv {
	t.Helper()
	e, cancel := newTestEnv(t, opts...)
	e.startOn(cancel, wrap)
	return e
}

// startOn runs a RunReconciler for the test's namespace until the test
// ends, its client wrapped by wrap (nil: not wrapped); cancel ends e's
// context.
func (e *testEnv) startOn(cancel context.CancelFunc, wrap func(client.Client) client.Client) {
	t := e.t
	t.Helper()
	mgr := newTestManager(t, server.Config, e.ns)
	c := mgr.GetClient()
	if wrap != nil {
		c = wrap(c)
	}
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(),
		Mapper: mgr.GetRESTMapper(), Denied: e.cfg.DeniedNamespaces}
	require.NoError(t, p.SetupWithManager(mgr))
	r := &RunReconciler{Client: c, Cfg: e.cfg, Recorder: e.events, Projects: p}
	require.NoError(t, r.SetupWithManager(mgr, 4))
	runManager(t, mgr, e.ctx, cancel)
}

// newTestManager builds a manager for cfg whose cache holds the objects of
// namespace ns and, of all Namespaces, only ns and only while it is
// labelled as a project. Many tests share one API server: a test's
// Projects is told about its own namespace and no other test's.
func newTestManager(t *testing.T, cfg *rest.Config, ns string) ctrl.Manager {
	t.Helper()
	skip := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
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

// runManager starts mgr until ctx ends; at the end of the test it calls
// cancel and waits for the manager to stop.
func runManager(t *testing.T, mgr ctrl.Manager, ctx context.Context, cancel context.CancelFunc) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
}

// reconciler is a RunReconciler that talks straight to the API server, for
// tests that drive Reconcile by hand in a namespace no operator watches.
func (e *testEnv) reconciler() *RunReconciler {
	return &RunReconciler{Client: e.c, Cfg: e.cfg, Recorder: e.events}
}

// reconcileN calls Reconcile on the run n times, ignoring the errors that
// ask for a retry.
func (e *testEnv) reconcileN(r *RunReconciler, name string, n int) {
	e.t.Helper()
	for range n {
		_, _ = r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key(name)})
		waitHistory(e.t, r)
	}
}

// waitHistory waits until r has sent every record it queued, so that a
// test driving Reconcile by hand sees them and their status writes.
func waitHistory(t *testing.T, r *RunReconciler) {
	t.Helper()
	require.Eventually(t, r.history.idle, waitTimeout, time.Millisecond, "run history senders busy")
}

// changingError has a different text every time it is printed, like a
// transport error naming an ephemeral port.
type changingError struct{ n atomic.Int64 }

func (c *changingError) Error() string {
	return fmt.Sprintf("dial tcp 10.0.0.1:443: connect from 10.0.0.2:%d: connection refused", 40000+c.n.Add(1))
}

func (e *testEnv) key(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: e.ns, Name: name}
}

// createPipeline creates the Pipeline pipelineName.
func (e *testEnv) createPipeline(spec v1alpha1.PipelineSpec) *v1alpha1.Pipeline {
	e.t.Helper()
	p := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: pipelineName, Namespace: e.ns}, Spec: spec}
	require.NoError(e.t, e.c.Create(e.ctx, p))
	return p
}

// createRun creates a Run of pipelineName with params given as JSON (empty:
// none); mutate, if given, adjusts it before it is created.
func (e *testEnv) createRun(name, params string, mutate ...func(*v1alpha1.Run)) *v1alpha1.Run {
	e.t.Helper()
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns},
		Spec:       v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}},
	}
	if params != "" {
		run.Spec.Params = jsonValue(params)
	}
	for _, m := range mutate {
		m(run)
	}
	require.NoError(e.t, e.c.Create(e.ctx, run))
	return run
}

func (e *testEnv) getRun(name string) *v1alpha1.Run {
	e.t.Helper()
	var run v1alpha1.Run
	require.NoError(e.t, e.c.Get(e.ctx, e.key(name), &run))
	return &run
}

// waitRun polls the Run until cond holds and returns it.
func (e *testEnv) waitRun(name string, what string, cond func(*v1alpha1.Run) bool) *v1alpha1.Run {
	e.t.Helper()
	var last v1alpha1.Run
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		if err := e.c.Get(e.ctx, e.key(name), &last); err == nil && cond(&last) {
			return &last
		}
		time.Sleep(waitTick)
	}
	e.t.Fatalf("run %s: timed out waiting for %s; status: %+v", name, what, last.Status)
	return nil
}

// waitPhase waits for the Run to reach phase.
func (e *testEnv) waitPhase(name string, phase v1alpha1.RunPhase) *v1alpha1.Run {
	e.t.Helper()
	return e.waitRun(name, "phase "+string(phase), func(r *v1alpha1.Run) bool { return r.Status.Phase == phase })
}

// configMaps lists the ConfigMaps of the test's namespace that a run owns.
func (e *testEnv) configMaps() []corev1.ConfigMap {
	e.t.Helper()
	var list corev1.ConfigMapList
	require.NoError(e.t, e.c.List(e.ctx, &list, client.InNamespace(e.ns)))
	var out []corev1.ConfigMap
	for _, cm := range list.Items {
		if metav1.GetControllerOf(&cm) != nil {
			out = append(out, cm)
		}
	}
	return out
}

// fakeResolver is a scriptable registry.Resolver: per-image results or
// errors, an error for every call, and a log of calls.
type fakeResolver struct {
	mu      sync.Mutex
	images  map[string]*pipeline.ImageInfo
	errs    map[string]error
	failAll error
	hang    map[string]bool
	calls   []resolveCall
}

type resolveCall struct {
	Ref         string
	PullSecrets [][]byte
}

var _ registry.Resolver = (*fakeResolver)(nil)

func newFakeResolver() *fakeResolver {
	return &fakeResolver{images: map[string]*pipeline.ImageInfo{}, errs: map[string]error{}}
}

// Set makes Resolve(ref) return info.
func (f *fakeResolver) Set(ref string, info *pipeline.ImageInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.images[ref] = info
	delete(f.errs, ref)
}

// Fail makes Resolve(ref) return err; nil clears it.
func (f *fakeResolver) Fail(ref string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.errs, ref)
		return
	}
	f.errs[ref] = err
}

// FailAll makes every call return err; nil clears it.
func (f *fakeResolver) FailAll(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAll = err
}

// Hang makes Resolve(ref) block until its context ends, as a registry that
// accepts the request and never answers; false clears it.
func (f *fakeResolver) Hang(ref string, on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hang == nil {
		f.hang = map[string]bool{}
	}
	f.hang[ref] = on
}

// Ended returns the body of each Evict call so far.
func (f *fakeCoord) Ended() []*coord.Ended {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.ended)
}

// OnEvict makes every later Evict call run hook first.
func (f *fakeCoord) OnEvict(hook func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onEvict = hook
}

// Calls returns the calls made so far.
func (f *fakeResolver) Calls() []resolveCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// Repositories and Tags are not used by the operator.
func (f *fakeResolver) Repositories(context.Context, string, []byte) ([]string, error) {
	return nil, errors.New("fakeResolver: Repositories not supported")
}

func (f *fakeResolver) Tags(context.Context, string, []byte) ([]string, error) {
	return nil, errors.New("fakeResolver: Tags not supported")
}

func (f *fakeResolver) Resolve(ctx context.Context, ref string, pullSecrets [][]byte) (*pipeline.ImageInfo, error) {
	f.mu.Lock()
	f.calls = append(f.calls, resolveCall{Ref: ref, PullSecrets: pullSecrets})
	if f.hang[ref] {
		f.mu.Unlock()
		<-ctx.Done()
		return nil, fmt.Errorf("image %s: %w", ref, ctx.Err())
	}
	defer f.mu.Unlock()
	if f.failAll != nil {
		return nil, f.failAll
	}
	if err, ok := f.errs[ref]; ok {
		return nil, err
	}
	info, ok := f.images[ref]
	if !ok {
		return nil, fmt.Errorf("fake registry has no %s: %w", ref, registry.ErrNotFound)
	}
	cp := *info
	cp.Entrypoint = slices.Clone(info.Entrypoint)
	cp.Cmd = slices.Clone(info.Cmd)
	return &cp, nil
}

// fakeCoord is a scriptable coordapi.Client: per-run statuses, an error for
// RunStatus, a queue of errors for Evict, and a log of calls.
type fakeCoord struct {
	mu        sync.Mutex
	statuses  map[string]coordapi.RunStatus
	statusErr error
	block     bool          // RunStatus waits until its context ends
	delay     time.Duration // RunStatus answers after this long
	evictErrs []error
	calls     []coordCall
	// ended is the body of each Evict call, in order (nil: none).
	ended []*coord.Ended
	// onEvict, if set, runs at the start of every Evict call.
	onEvict func()
	// failures are the ReplicaFailed calls, in order; none is charged.
	failures []coordapi.ReplicaFailure
	// records are the run records accepted, in order; recordErr, when
	// set, fails every RecordRun call, counted in recordFails.
	records     []history.Record
	recordErr   error
	recordFails int
	// refused are the records recordErr failed, in order.
	refused []history.Record
	// recordHang, when not nil, makes RecordRun wait until it is closed
	// or its context ends.
	recordHang chan struct{}
}

type coordCall struct {
	Method, Namespace, RunUID string
}

const (
	coordRunStatus = "RunStatus"
	coordEvict     = "Evict"
)

var _ coordapi.Client = (*fakeCoord)(nil)

// ReplicaFailed records the report and charges nothing.
func (f *fakeCoord) ReplicaFailed(_ context.Context, _, _, _ string, slot, attempt, exitCode int, message string, start bool) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = append(f.failures, coordapi.ReplicaFailure{Slot: slot, Attempt: attempt, ExitCode: exitCode, Message: message, Start: start})
	return false, nil
}

// RecordRun keeps the record, or fails as FailRecord made it.
func (f *fakeCoord) RecordRun(ctx context.Context, rec history.Record) error {
	f.mu.Lock()
	if hang := f.recordHang; hang != nil {
		f.mu.Unlock()
		select {
		case <-hang:
		case <-ctx.Done():
			f.mu.Lock()
			f.recordFails++
			f.mu.Unlock()
			return ctx.Err()
		}
		f.mu.Lock()
	}
	defer f.mu.Unlock()
	if f.recordErr != nil {
		f.recordFails++
		f.refused = append(f.refused, rec)
		return f.recordErr
	}
	f.records = append(f.records, rec)
	return nil
}

// FailRecord makes every RecordRun call return err; nil clears it.
func (f *fakeCoord) FailRecord(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordErr = err
}

// HangRecord makes every RecordRun call wait until its context ends, as a
// coordinator that never answers; false lets the waiting calls through.
func (f *fakeCoord) HangRecord(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case on && f.recordHang == nil:
		f.recordHang = make(chan struct{})
	case !on && f.recordHang != nil:
		close(f.recordHang)
		f.recordHang = nil
	}
}

// Records returns the run records accepted so far.
func (f *fakeCoord) Records() []history.Record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.records)
}

// Refused returns the records FailRecord's error failed so far.
func (f *fakeCoord) Refused() []history.Record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.refused)
}

// RecordFails returns how many RecordRun calls failed.
func (f *fakeCoord) RecordFails() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.recordFails
}

// RecordMints accepts every mint audit and keeps none.
func (f *fakeCoord) RecordMints(context.Context, []history.Mint) error { return nil }

// RecordCost accepts every cost point and keeps none.
func (f *fakeCoord) RecordCost(context.Context, []history.CostPoint) error { return nil }

// replicaFailures returns the ReplicaFailed calls so far.
func (f *fakeCoord) replicaFailures() []coordapi.ReplicaFailure {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.failures)
}

func newFakeCoord() *fakeCoord {
	return &fakeCoord{statuses: map[string]coordapi.RunStatus{}}
}

func coordKey(namespace, runUID string) string { return namespace + "/" + runUID }

// SetStatus makes RunStatus of the run return st, found.
func (f *fakeCoord) SetStatus(namespace, runUID string, st coordapi.RunStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses[coordKey(namespace, runUID)] = st
}

// DropStatus makes RunStatus of the run report it not held.
func (f *fakeCoord) DropStatus(namespace, runUID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.statuses, coordKey(namespace, runUID))
}

// FailStatus makes every RunStatus call return err; nil clears it.
func (f *fakeCoord) FailStatus(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusErr = err
}

// BlockStatus makes every RunStatus call wait until its context ends, as a
// coordinator that never answers; false clears it.
func (f *fakeCoord) BlockStatus(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.block = on
}

// SlowStatus makes every RunStatus call answer after d (or fail when its
// context ends first), as a coordinator that works but is slow.
func (f *fakeCoord) SlowStatus(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay = d
}

// FailEvict makes the next len(errs) Evict calls return errs in order.
func (f *fakeCoord) FailEvict(errs ...error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.evictErrs = append(f.evictErrs, errs...)
}

// Calls returns the calls made so far.
func (f *fakeCoord) Calls() []coordCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeCoord) RunStatus(ctx context.Context, namespace, runUID string) (coordapi.RunStatus, bool, error) {
	f.mu.Lock()
	f.calls = append(f.calls, coordCall{Method: coordRunStatus, Namespace: namespace, RunUID: runUID})
	if f.block {
		f.mu.Unlock()
		<-ctx.Done()
		return coordapi.RunStatus{}, false, ctx.Err()
	}
	if d := f.delay; d > 0 {
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return coordapi.RunStatus{}, false, ctx.Err()
		case <-time.After(d):
		}
		f.mu.Lock()
	}
	defer f.mu.Unlock()
	if f.statusErr != nil {
		return coordapi.RunStatus{}, false, f.statusErr
	}
	st, ok := f.statuses[coordKey(namespace, runUID)]
	return st, ok && st.Waiting == "", nil // a waiting run is not held
}

func (f *fakeCoord) Evict(_ context.Context, namespace, runUID string, e *coord.Ended) error {
	f.mu.Lock()
	hook := f.onEvict
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, coordCall{Method: coordEvict, Namespace: namespace, RunUID: runUID})
	f.ended = append(f.ended, e)
	if len(f.evictErrs) > 0 {
		err := f.evictErrs[0]
		f.evictErrs = f.evictErrs[1:]
		return err
	}
	return nil
}

// fakeEvents is an events.EventRecorder that keeps "<type> <reason> <note>"
// of every Event.
type fakeEvents struct {
	mu   sync.Mutex
	list []string
}

var _ events.EventRecorder = (*fakeEvents)(nil)

func (f *fakeEvents) Eventf(_, _ runtime.Object, eventtype, reason, _, note string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.list = append(f.list, eventtype+" "+reason+" "+fmt.Sprintf(note, args...))
}

// List returns the Events so far.
func (f *fakeEvents) List() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.list)
}

// errRegistryDown is a transient registry failure.
var errRegistryDown = errors.New("dial tcp registry.test:443: connection refused")
