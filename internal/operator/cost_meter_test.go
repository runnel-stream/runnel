package operator

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/rand"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/cost"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// The meter's tests are not parallel: Nodes, NodeClasses and the one
// PriceList are cluster-scoped, and every meter sees all of them. Each test
// gives its machines a label value of its own and removes what it made.

// meterMinuteAt is the minute the envtest tests meter, well in the past.
var meterMinuteAt = time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)

// costCoord is a fake coordinator's cost API: it keeps every batch posted,
// with the meter's clock at the time, and fails a batch as fail says.
type costCoord struct {
	mu      sync.Mutex
	batches [][]history.CostPoint
	at      []time.Time
	clock   func() time.Time
	fail    func([]history.CostPoint) error
}

func (c *costCoord) RecordCost(_ context.Context, points []history.CostPoint) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batches = append(c.batches, points)
	if c.clock != nil {
		c.at = append(c.at, c.clock())
	}
	if c.fail != nil {
		return c.fail(points)
	}
	return nil
}

// posted returns the batches and the times they were posted at.
func (c *costCoord) posted() ([][]history.CostPoint, []time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.batches), slices.Clone(c.at)
}

// meterEnv is an environment namespace with owner labels, a system
// namespace, and a meter reading them through a manager's cache and a
// Projects.
type meterEnv struct {
	t      *testing.T
	ctx    context.Context
	c      client.Client // straight to the API server
	ns     string        // the environment
	sys    string        // the meter's SystemNamespace
	pool   string        // a label value of this test's own
	meter  *CostMeter
	coord  *costCoord
	cancel context.CancelFunc
}

const meterPoolLabel = "test.runnel.stream/pool"

// newMeterEnv starts a manager and Projects for a new environment
// namespace of project "proj", environment "dev", and builds a meter on
// them.
func newMeterEnv(t *testing.T) *meterEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := server.Client
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-", Labels: map[string]string{
		names.LabelEnvironment: names.EnvironmentEnabled, names.LabelOwnerProject: "proj", names.LabelOwnerEnvironment: "dev",
	}}}
	require.NoError(t, c.Create(ctx, ns))
	sys := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-sys-"}}
	require.NoError(t, c.Create(ctx, sys))

	skip := true
	mgr, err := ctrl.NewManager(server.Config, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{ns.Name: {}, sys.Name: {}},
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Namespace{}: {
					Label: labels.SelectorFromSet(labels.Set{names.LabelEnvironment: names.EnvironmentEnabled}),
					Field: fields.OneTermEqualSelector("metadata.name", ns.Name),
				},
				&corev1.Pod{}: {Namespaces: map[string]cache.Config{sys.Name: {}}},
			},
		},
		Controller: config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(t, p.SetupWithManager(mgr))
	runManager(t, mgr, ctx, cancel)
	require.Eventually(t, func() bool { return p.State(ns.Name) == ProjectReady }, waitTimeout, waitTick)

	coord := &costCoord{}
	e := &meterEnv{t: t, ctx: ctx, c: c, ns: ns.Name, sys: sys.Name, pool: rand.String(8), coord: coord, cancel: cancel}
	e.meter = &CostMeter{Client: mgr.GetClient(), Projects: p, Coord: coord, SystemNamespace: sys.Name, Now: time.Now}
	return e
}

// node creates a Node with the labels and allocatable CPU and memory,
// removed at the end of the test.
func (e *meterEnv) node(lbls map[string]string, cpu, mem string) *corev1.Node {
	e.t.Helper()
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-" + rand.String(8), Labels: lbls}}
	require.NoError(e.t, e.c.Create(e.ctx, n))
	e.t.Cleanup(func() { _ = e.c.Delete(context.Background(), n) })
	n.Status.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}
	require.NoError(e.t, e.c.Status().Update(e.ctx, n))
	return n
}

// nodeClass creates a NodeClass selecting sel, removed at the end of the
// test.
func (e *meterEnv) nodeClass(sel map[string]string) {
	e.t.Helper()
	nc := &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: "nc-" + rand.String(8)}, Spec: v1alpha1.NodeClassSpec{NodeSelector: sel}}
	require.NoError(e.t, e.c.Create(e.ctx, nc))
	e.t.Cleanup(func() { _ = e.c.Delete(context.Background(), nc) })
}

// priceList creates the PriceList, removed at the end of the test.
func (e *meterEnv) priceList(spec v1alpha1.PriceListSpec) {
	e.t.Helper()
	pl := &v1alpha1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: names.PriceListName}, Spec: spec}
	require.NoError(e.t, e.c.Create(e.ctx, pl))
	e.t.Cleanup(func() { _ = e.c.Delete(context.Background(), pl) })
}

// run creates a Run of pipeline "p" started by queue "q".
func (e *meterEnv) run(name string) *v1alpha1.Run {
	e.t.Helper()
	r := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns, Labels: map[string]string{names.LabelQueue: "q"}},
		Spec:       v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"}},
	}
	require.NoError(e.t, e.c.Create(e.ctx, r))
	return r
}

// pod creates a pod in namespace ns bound to node, with the labels, owner
// and requests, scheduled at scheduled.
func (e *meterEnv) pod(ns, node string, lbls map[string]string, owner *v1alpha1.Run, cpu, mem string, scheduled time.Time) *corev1.Pod {
	e.t.Helper()
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "pod-", Namespace: ns, Labels: lbls},
		Spec: corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "c", Image: "img",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}}}},
	}
	if owner != nil {
		p.OwnerReferences = []metav1.OwnerReference{ownerRef(owner)}
	}
	require.NoError(e.t, e.c.Create(e.ctx, p))
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(scheduled)}}
	require.NoError(e.t, e.c.Status().Update(e.ctx, p))
	return p
}

// runPod creates a pod of run on node, scheduled at scheduled.
func (e *meterEnv) runPod(run *v1alpha1.Run, node, cpu, mem string, scheduled time.Time) *corev1.Pod {
	e.t.Helper()
	return e.pod(e.ns, node, map[string]string{names.LabelRunUID: string(run.UID), names.LabelRun: names.RunLabel(run.Name)},
		run, cpu, mem, scheduled)
}

// requirePoints waits until the meter's points of minute on machine are
// want (the cache catches up), checking that each reading ends with the
// minute's tick.
func (e *meterEnv) requirePoints(minute time.Time, machine string, want []history.CostPoint, msg ...any) {
	e.t.Helper()
	var got []history.CostPoint
	var err error
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		var all []history.CostPoint
		all, err = e.meter.points(e.ctx, minute)
		if err == nil {
			require.Equal(e.t, history.CostPoint{V: cost.SchemaVersion, TS: minute, Line: cost.LineTick}, all[len(all)-1])
			got = nil
			for _, p := range all {
				if p.Machine == machine {
					got = append(got, p)
				}
			}
			if reflect.DeepEqual(got, want) {
				return
			}
		}
		time.Sleep(waitTick)
	}
	require.NoError(e.t, err)
	require.Equal(e.t, want, got, msg...)
}

func micros(n int64) *int64 { return &n }

// TestMeterRecordsRunPod: a Run's pod alone on a kept, priced machine gets
// the machine's whole minute at its full price, on the Run's line (its
// project, environment, pipeline, queue and UID); a pod of the system
// namespace on an unpriced machine gets the system line, without an
// amount; the posted batch ends with the minute's tick.
func TestMeterRecordsRunPod(t *testing.T) {
	e := newMeterEnv(t)
	sel := map[string]string{meterPoolLabel: e.pool}
	nodeA := e.node(sel, "2", "8Gi")
	nodeB := e.node(map[string]string{meterPoolLabel: e.pool + "-b"}, "2", "8Gi")
	e.nodeClass(sel)
	e.priceList(v1alpha1.PriceListSpec{Currency: "EUR", Machines: []v1alpha1.MachinePrice{
		{Name: "grp", NodeSelector: sel, PerHour: "0.06"}, // 1000 micros a minute
	}})
	run := e.run("r1")
	e.runPod(run, nodeA.Name, "1", "1Gi", meterMinuteAt.Add(-30*time.Second))
	e.pod(e.sys, nodeB.Name, map[string]string{names.LabelAppName: names.OperatorName}, nil, "100m", "64Mi",
		meterMinuteAt.Add(-time.Hour))

	e.requirePoints(meterMinuteAt, nodeA.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineProject,
		Project: "proj", Environment: "dev", Pipeline: "p", Queue: "q", Run: string(run.UID),
		Machine: nodeA.Name, MachineGroup: "grp", MachineSeconds: 60, AmountMicros: micros(1000), Currency: "EUR",
	}})
	e.requirePoints(meterMinuteAt, nodeB.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineSystem, Machine: nodeB.Name, MachineSeconds: 60,
	}})

	require.True(t, e.meter.meterMinute(e.ctx, meterMinuteAt))
	batches, _ := e.coord.posted()
	require.Len(t, batches, 1)
	last := batches[0][len(batches[0])-1]
	require.Equal(t, cost.LineTick, last.Line)
	require.Equal(t, meterMinuteAt, last.TS)
	var onA []history.CostPoint
	for _, p := range batches[0] {
		if p.Machine == nodeA.Name {
			onA = append(onA, p)
		}
	}
	require.Len(t, onA, 1)
	require.Equal(t, string(run.UID), onA[0].Run)
}

// TestMeterWithoutPriceList: with no PriceList the minute is recorded in
// seconds and without amounts or currency; a kept machine with no Runnel
// pod is idle; a pod whose Run is gone keeps its line without pipeline and
// queue; a pod that ended within the minute counts up to its end.
func TestMeterWithoutPriceList(t *testing.T) {
	e := newMeterEnv(t)
	sel := map[string]string{meterPoolLabel: e.pool}
	nodeA := e.node(sel, "2", "8Gi")
	nodeIdle := e.node(sel, "2", "8Gi")
	e.node(map[string]string{meterPoolLabel: e.pool + "-other"}, "2", "8Gi") // neither kept nor used: not recorded
	e.nodeClass(sel)
	run := e.run("r1")
	e.runPod(run, nodeA.Name, "1", "1Gi", meterMinuteAt.Add(-time.Minute))

	e.requirePoints(meterMinuteAt, nodeA.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineProject,
		Project: "proj", Environment: "dev", Pipeline: "p", Queue: "q", Run: string(run.UID),
		Machine: nodeA.Name, MachineSeconds: 60,
	}})
	e.requirePoints(meterMinuteAt, nodeIdle.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineIdle, Machine: nodeIdle.Name, MachineSeconds: 60,
	}})

	// The Run goes; its pod, ended 20 s into the minute, stays.
	gone := e.run("r2")
	p := e.runPod(gone, nodeIdle.Name, "1", "1Gi", meterMinuteAt.Add(-time.Minute))
	p.Status.Phase = corev1.PodSucceeded
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "c", State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(meterMinuteAt.Add(20 * time.Second))}}}}
	require.NoError(t, e.c.Status().Update(e.ctx, p))
	require.NoError(t, e.c.Delete(e.ctx, gone))
	e.requirePoints(meterMinuteAt, nodeIdle.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineProject,
		Project: "proj", Environment: "dev", Run: string(gone.UID), Machine: nodeIdle.Name, MachineSeconds: 60,
	}}, "the pod alone on a machine kept for Runnel takes the whole minute")

	// A pod that ended before the minute is not there.
	early := e.run("r3")
	q := e.runPod(early, nodeA.Name, "1", "1Gi", meterMinuteAt.Add(-time.Hour))
	q.Status.Phase = corev1.PodFailed
	q.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "c", State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(meterMinuteAt.Add(-time.Second))}}}}
	require.NoError(t, e.c.Status().Update(e.ctx, q))
	e.requirePoints(meterMinuteAt, nodeA.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineProject,
		Project: "proj", Environment: "dev", Pipeline: "p", Queue: "q", Run: string(run.UID),
		Machine: nodeA.Name, MachineSeconds: 60,
	}})
}

// fakeMeterClock is the meter's clock in the loop tests: sleeping moves
// it on at once, until it would pass stop; then the sleep lasts until the
// test ends.
type fakeMeterClock struct {
	mu   sync.Mutex
	now  time.Time
	stop time.Time
}

func (c *fakeMeterClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeMeterClock) sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	if c.now.Add(d).After(c.stop) {
		c.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	c.now = c.now.Add(d)
	c.mu.Unlock()
	return ctx.Err()
}

// loopMeter is a meter on the API server directly, its clock starting at
// start and stopping at stop, posting to a coordinator that fails as fail
// says; the meter runs until the clock stops.
func loopMeter(t *testing.T, start, stop time.Time, fail func([]history.CostPoint) error) (*costCoord, func() []int64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	sys := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-sys-"}}
	require.NoError(t, server.Client.Create(ctx, sys))
	clock := &fakeMeterClock{now: start, stop: stop}
	coord := &costCoord{clock: clock.Now, fail: fail}
	metrics, collect := testOperatorMetrics(t)
	m := &CostMeter{Client: server.Client, Coord: coord, SystemNamespace: sys.Name, Now: clock.Now, Metrics: metrics,
		sleep: clock.sleep}
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	return coord, func() []int64 {
		rm := collect()
		rec, _ := intValue(rm, names.CostMinutesMetric, names.MetricLabelOutcome, costRecorded)
		drop, _ := intValue(rm, names.CostMinutesMetric, names.MetricLabelOutcome, costDropped)
		return []int64{rec, drop}
	}
}

// minutesOf returns the minute of each batch.
func minutesOf(batches [][]history.CostPoint) []time.Time {
	var out []time.Time
	for _, b := range batches {
		out = append(out, b[len(b)-1].TS)
	}
	return out
}

// TestMeterDropsMinuteAfterRetries: a minute the coordinator does not take
// is posted again every 10 seconds, the same points each time, until the
// next minute's wake; then it is dropped (counted), never sent again, and
// the next minute is recorded.
func TestMeterDropsMinuteAfterRetries(t *testing.T) {
	m0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	m1 := m0.Add(time.Minute)
	coord, counts := loopMeter(t, m0, m1.Add(time.Minute+costWakeDelay+time.Second), func(p []history.CostPoint) error {
		if p[len(p)-1].TS.Equal(m0) {
			return errors.New("coordinator down")
		}
		return nil
	})
	require.Eventually(t, func() bool {
		b, _ := coord.posted()
		return len(b) == 7
	}, waitTimeout, waitTick)
	batches, at := coord.posted()
	require.Equal(t, []time.Time{m0, m0, m0, m0, m0, m0, m1}, minutesOf(batches))
	var want []time.Time
	for i := range 6 {
		want = append(want, m1.Add(costWakeDelay+time.Duration(i)*costRetryEvery))
	}
	want = append(want, m1.Add(time.Minute+costWakeDelay))
	require.Equal(t, want, at)
	for _, b := range batches[1:6] {
		require.Equal(t, batches[0], b, "a minute's points are computed once")
	}
	require.Eventually(t, func() bool { return slices.Equal([]int64{1, 1}, counts()) }, waitTimeout, waitTick)
}

// TestMeterSkipsPartialFirstMinute: a meter that becomes leader 30 s into
// a minute meters from the next whole minute, after it closes.
func TestMeterSkipsPartialFirstMinute(t *testing.T) {
	m0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	coord, counts := loopMeter(t, m0.Add(30*time.Second), m0.Add(3*time.Minute+costWakeDelay+time.Second), nil)
	require.Eventually(t, func() bool {
		b, _ := coord.posted()
		return len(b) == 2
	}, waitTimeout, waitTick)
	batches, at := coord.posted()
	require.Equal(t, []time.Time{m0.Add(time.Minute), m0.Add(2 * time.Minute)}, minutesOf(batches))
	require.Equal(t, []time.Time{m0.Add(2*time.Minute + costWakeDelay), m0.Add(3*time.Minute + costWakeDelay)}, at)
	require.Eventually(t, func() bool { return slices.Equal([]int64{2, 0}, counts()) }, waitTimeout, waitTick)
}

// TestMeterNeedsLeader: only the leader meters.
func TestMeterNeedsLeader(t *testing.T) {
	var r manager.LeaderElectionRunnable = &CostMeter{}
	require.True(t, r.NeedLeaderElection())
	var _ manager.Runnable = &CostMeter{}
}

// failingReader is a client.Reader whose reads fail as fail says (nil:
// read through).
type failingReader struct {
	client.Reader
	fail func(obj runtime.Object) error
}

func (r failingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.fail(obj); err != nil {
		return err
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r failingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.fail(list); err != nil {
		return err
	}
	return r.Reader.List(ctx, list, opts...)
}

// failTimes fails reads of objects of obj's type, the first n of them.
func failTimes(obj runtime.Object, n int) func(runtime.Object) error {
	var mu sync.Mutex
	return func(o runtime.Object) error {
		mu.Lock()
		defer mu.Unlock()
		if reflect.TypeOf(o) != reflect.TypeOf(obj) || n == 0 {
			return nil
		}
		n--
		return errors.New("etcd is away")
	}
}

// TestMeterNamespaceReadFails: when a Run pod's namespace cannot be read,
// the minute fails: its points are not recorded without project and
// environment.
func TestMeterNamespaceReadFails(t *testing.T) {
	e := newMeterEnv(t)
	sel := map[string]string{meterPoolLabel: e.pool}
	nodeA := e.node(sel, "2", "8Gi")
	run := e.run("r1")
	e.runPod(run, nodeA.Name, "1", "1Gi", meterMinuteAt.Add(-time.Minute))
	e.requirePoints(meterMinuteAt, nodeA.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineProject,
		Project: "proj", Environment: "dev", Pipeline: "p", Queue: "q", Run: string(run.UID),
		Machine: nodeA.Name, MachineSeconds: 60,
	}})
	e.meter.Client = failingReader{Reader: e.meter.Client, fail: failTimes(&corev1.Namespace{}, 1)}
	_, err := e.meter.points(e.ctx, meterMinuteAt)
	require.ErrorContains(t, err, "etcd is away")
}

// TestMeterLeavesOutOtherPods: a pod of a namespace that is not enrolled
// (not Ready), and a pod of an environment that is not a Run's (an
// applier's), are not charged; the minute is recorded all the same.
func TestMeterLeavesOutOtherPods(t *testing.T) {
	e := newMeterEnv(t)
	nodeA := e.node(map[string]string{meterPoolLabel: e.pool}, "2", "8Gi")
	other := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-other-", Labels: map[string]string{
		names.LabelEnvironment: names.EnvironmentEnabled}}}
	require.NoError(t, e.c.Create(e.ctx, other))
	e.pod(other.Name, nodeA.Name, map[string]string{names.LabelRunUID: "elsewhere"}, nil, "1", "1Gi", meterMinuteAt.Add(-time.Hour))
	e.pod(e.ns, nodeA.Name, map[string]string{names.LabelPartOf: names.Product, names.LabelAppName: names.ApplierName}, nil,
		"10m", "32Mi", meterMinuteAt.Add(-time.Hour))
	run := e.run("r1")
	e.runPod(run, nodeA.Name, "1", "1Gi", meterMinuteAt.Add(-time.Minute))
	e.requirePoints(meterMinuteAt, nodeA.Name, []history.CostPoint{{
		V: cost.SchemaVersion, TS: meterMinuteAt, Line: cost.LineProject,
		Project: "proj", Environment: "dev", Pipeline: "p", Queue: "q", Run: string(run.UID),
		Machine: nodeA.Name, MachineSeconds: 60,
	}})
	require.NotContains(t, e.meter.Projects.Ready(), other.Name)
	require.True(t, e.meter.meterMinute(e.ctx, meterMinuteAt))
}

// TestMeterRetriesFailedReads: a PriceList or NodeClass read that fails
// fails the attempt, not the minute: it is computed again 10 s later and
// recorded.
func TestMeterRetriesFailedReads(t *testing.T) {
	for _, obj := range []runtime.Object{&v1alpha1.PriceList{}, &v1alpha1.NodeClassList{}} {
		t.Run(reflect.TypeOf(obj).Elem().Name(), func(t *testing.T) {
			m0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
			clock := &fakeMeterClock{now: m0.Add(time.Minute + costWakeDelay), stop: m0.Add(time.Hour)}
			coord := &costCoord{clock: clock.Now}
			m := &CostMeter{Client: failingReader{Reader: server.Client, fail: failTimes(obj, 1)}, Coord: coord,
				Now: clock.Now, sleep: clock.sleep}
			require.True(t, m.meterMinute(t.Context(), m0))
			_, at := coord.posted()
			require.Equal(t, []time.Time{m0.Add(time.Minute + costWakeDelay + costRetryEvery)}, at)
		})
	}
}

// TestMeterLogsDroppedMinute: a dropped minute is logged as
// "cost: minute <ts> not recorded: <err>".
func TestMeterLogsDroppedMinute(t *testing.T) {
	m0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := &fakeMeterClock{now: m0.Add(time.Minute + costWakeDelay), stop: m0.Add(time.Hour)}
	coord := &costCoord{fail: func([]history.CostPoint) error { return errors.New("coordinator down") }}
	m := &CostMeter{Client: server.Client, Coord: coord, Now: clock.Now, sleep: clock.sleep}
	var mu sync.Mutex
	var lines []string
	logger := funcr.New(func(prefix, args string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, args)
	}, funcr.Options{})
	require.False(t, m.meterMinute(log.IntoContext(t.Context(), logger), m0))
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], `"msg"="cost: minute 2026-12-20T12:00:00Z not recorded: coordinator down"`)
}

// TestMeterStartFailsOnFirstRead: a meter whose first read fails (an
// informer that cannot sync) ends its Start with the error, so that its
// starter removes its informers and checks again.
func TestMeterStartFailsOnFirstRead(t *testing.T) {
	m := &CostMeter{Client: failingReader{Reader: server.Client, fail: failTimes(&corev1.NodeList{}, 1)},
		Coord: &costCoord{}, Now: time.Now}
	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()
	require.ErrorContains(t, m.Start(ctx), "etcd is away")
}

// TestMeterStarterRemovesInformers: a failed start of the meter removes
// the informers of Nodes, PriceLists and pods that it made, and the line
// says when it starts again in the meter's own words.
func TestMeterStarterRemovesInformers(t *testing.T) {
	mgr := &starterManager{cache: &removalCache{}}
	m := &CostMeter{SystemNamespace: "sys"}
	s := m.starter(mgr, nil)
	s.servable = func(context.Context) string { return "" }
	s.start = func(context.Context) error { return errors.New("no sync") }
	s.every = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Start(ctx) }()
	require.Eventually(t, func() bool { return s.failed.Load() >= 1 }, waitTimeout, waitTick)
	cancel()
	<-done
	mgr.cache.mu.Lock()
	var kinds []string
	for _, o := range mgr.cache.removed {
		kinds = append(kinds, reflect.TypeOf(o).Elem().Name())
	}
	mgr.cache.mu.Unlock()
	require.ElementsMatch(t, []string{"Node", "PriceList", "Pod"}, kinds)
	require.Contains(t, mgr.log(), "the cost meter did not start; it starts again once the cost meter may read nodes, pricelists and the pods of sys")
	require.NotContains(t, mgr.log(), "cost meters are servable")
}
