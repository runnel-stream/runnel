package operator

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/internal/telemetry"
	"runnel.stream/runnel/test/envtest"
)

// testOperatorMetrics returns Metrics on a manual reader, and a func that
// collects what it holds.
func testOperatorMetrics(t *testing.T) (*Metrics, func() metricdata.ResourceMetrics) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	m, err := NewMetrics(mp)
	require.NoError(t, err)
	return m, func() metricdata.ResourceMetrics {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		return rm
	}
}

// attrsMatch reports whether set holds every key/value of kv (pairs).
func attrsMatch(set attribute.Set, kv []string) bool {
	for i := 0; i+1 < len(kv); i += 2 {
		v, ok := set.Value(attribute.Key(kv[i]))
		if !ok || v.AsString() != kv[i+1] {
			return false
		}
	}
	return true
}

// intValue is the sum of the int64 sum or gauge points of name, in every
// scope, whose attributes match kv; ok false when there is none.
func intValue(rm metricdata.ResourceMetrics, name string, kv ...string) (int64, bool) {
	var sum int64
	found := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			var pts []metricdata.DataPoint[int64]
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				pts = d.DataPoints
			case metricdata.Gauge[int64]:
				pts = d.DataPoints
			default:
				panic(fmt.Sprintf("%s: %T", name, m.Data))
			}
			for _, p := range pts {
				if attrsMatch(p.Attributes, kv) {
					sum += p.Value
					found = true
				}
			}
		}
	}
	return sum, found
}

// series is the number of int64 points of name, in every scope, whose
// attributes match kv.
func series(rm metricdata.ResourceMetrics, name string, kv ...string) int {
	n := 0
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					if attrsMatch(p.Attributes, kv) {
						n++
					}
				}
			case metricdata.Gauge[int64]:
				for _, p := range d.DataPoints {
					if attrsMatch(p.Attributes, kv) {
						n++
					}
				}
			}
		}
	}
	return n
}

// histCount is the number of observations of histogram name whose
// attributes match kv.
func histCount(rm metricdata.ResourceMetrics, name string, kv ...string) uint64 {
	var n uint64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				for _, p := range m.Data.(metricdata.Histogram[float64]).DataPoints {
					if attrsMatch(p.Attributes, kv) {
						n += p.Count
					}
				}
			}
		}
	}
	return n
}

// intervalValue is the value of the status interval gauge.
func intervalValue(t *testing.T, rm metricdata.ResourceMetrics) float64 {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == names.StatusIntervalMetric {
				pts := m.Data.(metricdata.Gauge[float64]).DataPoints
				require.Len(t, pts, 1)
				return pts[0].Value
			}
		}
	}
	t.Fatal("no status interval")
	return 0
}

// setRunPhase writes phase into the status of the Run name.
func (e *testEnv) setRunPhase(name string, phase v1alpha1.RunPhase) {
	e.t.Helper()
	run := e.getRun(name)
	run.Status.Phase = phase
	require.NoError(e.t, e.c.Status().Update(e.ctx, run))
}

// TestRunsGaugeFollowsPhases: runnel_runs counts the Runs of a namespace by
// phase, from a reading of the Runs alone: a second Metrics reading the
// same Runs (an operator after a restart) reports the same at once. A
// namespace without Runs has no series.
func TestRunsGaugeFollowsPhases(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	for _, name := range []string{"a", "b", "c", "d"} {
		e.createRun(name, "")
	}
	e.setRunPhase("b", v1alpha1.RunRunning)
	e.setRunPhase("c", v1alpha1.RunRunning)
	e.setRunPhase("d", v1alpha1.RunFailed)
	reader := client.NewNamespacedClient(e.c, e.ns)

	m, collect := testOperatorMetrics(t)
	counter := &runningCounter{reader: reader, metrics: m}
	phases := func(rm metricdata.ResourceMetrics) map[string]int64 {
		out := map[string]int64{}
		for _, p := range runPhases {
			v, ok := intValue(rm, names.RunsMetric, names.MetricLabelNamespace, e.ns, names.MetricLabelPhase, string(p))
			require.True(t, ok, "phase %s has a series, 0 included", p)
			out[string(p)] = v
		}
		return out
	}
	require.Zero(t, series(collect(), names.RunsMetric), "nothing before the first reading")
	require.Equal(t, 5.0, intervalValue(t, collect()), "the interval of no runs")

	require.NoError(t, counter.recount(e.ctx))
	rm := collect()
	require.Equal(t, map[string]int64{"Pending": 1, "Running": 2, "Succeeded": 0, "Failed": 1, "Cancelled": 0}, phases(rm),
		"a Run without a phase is Pending")
	require.Equal(t, 2, counter.Load())
	require.Equal(t, ProgressInterval(2).Seconds(), intervalValue(t, rm))

	e.setRunPhase("b", v1alpha1.RunSucceeded)
	require.NoError(t, e.c.Delete(e.ctx, e.getRun("d")))
	require.NoError(t, counter.recount(e.ctx))
	want := map[string]int64{"Pending": 1, "Running": 1, "Succeeded": 1, "Failed": 0, "Cancelled": 0}
	require.Equal(t, want, phases(collect()))

	// An operator after a restart: a new Metrics, one reading.
	m2, collect2 := testOperatorMetrics(t)
	require.NoError(t, (&runningCounter{reader: reader, metrics: m2}).recount(e.ctx))
	require.Equal(t, want, phases(collect2()))

	for _, name := range []string{"a", "b", "c"} {
		require.NoError(t, e.c.Delete(e.ctx, e.getRun(name)))
	}
	require.NoError(t, counter.recount(e.ctx))
	require.Zero(t, series(collect(), names.RunsMetric, names.MetricLabelNamespace, e.ns))
}

// TestRestartCounterReasons: a pod that exits 1, one deleted and one
// OOM-killed are three restarts, counted, not counted and counted, each
// counted once: passes after the ending, and a reconciler that starts
// afresh (an operator restart), find it in status and count nothing more.
func TestRestartCounterReasons(t *testing.T) {
	t.Parallel()
	m, collect := testOperatorMetrics(t)
	s := newSupEnvOf(t, inlineSpec(), "", func(e *testEnv) { e.cfg.Metrics = m })
	restarts := func(counted, reason string) int64 {
		v, _ := intValue(collect(), names.NodeRestartsMetric, names.MetricLabelNamespace, s.ns,
			names.MetricLabelPipeline, pipelineName, names.MetricLabelNode, srcNode,
			names.MetricLabelCounted, counted, names.MetricLabelReason, reason)
		return v
	}
	s.passOK()
	s.passOK()

	s.finish(srcNode, 1, 1)
	s.passOK()
	require.True(t, recorded(ptr(s.node(srcNode)), 1))
	require.EqualValues(t, 1, restarts("true", RestartExit))
	s.passOK()
	s.r = s.reconciler() // an operator restart: no memory of the pass
	s.r.jitter = noJitter
	s.passOK()
	require.EqualValues(t, 1, restarts("true", RestartExit), "an ending in status is not counted again")

	s.clock.Advance(pastBackoff)
	s.passOK()
	require.NotNil(t, s.pod(srcNode, 2))
	s.deletePod(srcNode, 2)
	s.passOK()
	require.True(t, recorded(ptr(s.node(srcNode)), 2))
	require.EqualValues(t, 1, restarts("false", RestartDeleted))

	s.clock.Advance(pastBackoff)
	s.passOK()
	s.setStatus(srcNode, 3, corev1.PodStatus{Phase: corev1.PodFailed, ContainerStatuses: []corev1.ContainerStatus{{
		Name: names.NodeContainer, Image: "busybox:1.36",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, Reason: "OOMKilled", FinishedAt: metav1.NewTime(s.clock.Now())}},
	}}})
	s.passOK()
	require.True(t, recorded(ptr(s.node(srcNode)), 3))
	require.EqualValues(t, 1, restarts("true", RestartOOM))
	require.Equal(t, 3, series(collect(), names.NodeRestartsMetric), "three series, one each")
	require.Equal(t, v1alpha1.RunRunning, s.getRun(runName).Status.Phase)
}

// newScaledParallel is a supEnv whose node dst is parallel (at most 4
// replicas) and has scaled to 3 live replicas on a reading of its backlog;
// it returns the reading's ParallelStatus, which the coordinator keeps
// reporting.
func newScaledParallel(t *testing.T, m *Metrics) (*supEnv, coord.ParallelStatus) {
	t.Helper()
	spec := inlineSpec()
	dst := &spec.Nodes[1]
	dst.Recovery = ""
	dst.Parallel = &v1alpha1.Parallel{MaxReplicas: 4}
	s := newSupEnvOf(t, spec, "", func(e *testEnv) { e.cfg.Metrics = m })
	s.passOK()
	s.passOK()
	sab := parallelOf(s.getRun(runName).Status, dstNode).ScaleAtBacklog
	p := coord.ParallelStatus{Backlog: uint64(2*sab + 1)}
	s.coordParallel(p)
	s.wakeUntil(func() bool {
		n := s.node(dstNode)
		return n.Replicas != nil && *n.Replicas == 3 && liveSlots(&n) == 3 && len(s.pods()) == 4
	})
	return s, p
}

// coordParallel makes the fake coordinator hold dst as a parallel node
// with p.
func (s *supEnv) coordParallel(p coord.ParallelStatus) {
	s.coord.SetStatus(s.ns, string(s.run.UID), coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		dstNode: {Attempt: 1, Connected: true, Parallel: &p},
	}})
}

// finishReplica ends the node container of dst's replica slot attempt with
// code, now.
func (s *supEnv) finishReplica(slot, attempt int, code int32) {
	s.t.Helper()
	var p corev1.Pod
	require.NoError(s.t, s.c.Get(s.ctx, s.key(ReplicaPodName(s.run, dstNode, slot, attempt)), &p))
	p.Status = corev1.PodStatus{Phase: corev1.PodFailed, ContainerStatuses: []corev1.ContainerStatus{{
		Name: names.NodeContainer, Image: "busybox:1.36",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: code, FinishedAt: metav1.NewTime(s.clock.Now())}},
	}}}
	require.NoError(s.t, s.c.Status().Update(s.ctx, &p))
}

// TestReplicasGauge: runnel_replicas shows a parallel node's replicas wanted
// and live, read from status: 3 and 3 once it scaled, 3 and 2 while a slot
// waits for its backoff after a counted failure, which is a restart.
func TestReplicasGauge(t *testing.T) {
	t.Parallel()
	m, collect := testOperatorMetrics(t)
	s, _ := newScaledParallel(t, m)
	counter := &runningCounter{reader: client.NewNamespacedClient(s.c, s.ns), metrics: m}
	replicas := func(state string) int64 {
		v, ok := intValue(collect(), names.ReplicasMetric, names.MetricLabelNamespace, s.ns,
			names.MetricLabelPipeline, pipelineName, names.MetricLabelNode, dstNode, names.MetricLabelState, state)
		require.True(t, ok, state)
		return v
	}
	require.NoError(t, counter.recount(s.ctx))
	require.EqualValues(t, 3, replicas(replicasWanted))
	require.EqualValues(t, 3, replicas(replicasLive))
	require.Equal(t, 2, series(collect(), names.ReplicasMetric), "only the parallel node")

	s.finishReplica(2, 1, 1)
	s.wakeUntil(func() bool {
		n := s.node(dstNode)
		return slotRecorded(&n.Slots[2], 1)
	})
	require.True(t, s.node(dstNode).Slots[2].LastFailure.Counted)
	require.NoError(t, counter.recount(s.ctx))
	require.EqualValues(t, 3, replicas(replicasWanted))
	require.EqualValues(t, 2, replicas(replicasLive))
	v, _ := intValue(collect(), names.NodeRestartsMetric, names.MetricLabelNode, dstNode,
		names.MetricLabelCounted, "true", names.MetricLabelReason, RestartExit)
	require.EqualValues(t, 1, v)

	// The run ends: no replicas of it any more.
	run := s.getRun(runName)
	run.Spec.Cancel = true
	require.NoError(t, s.c.Update(s.ctx, run))
	s.wakeUntil(func() bool { return s.getRun(runName).Status.Phase == v1alpha1.RunCancelled })
	require.NoError(t, counter.recount(s.ctx))
	require.Zero(t, series(collect(), names.ReplicasMetric))
}

// TestBusySlotsInStatus: a reading with slots 0 and 2 busy shows in
// status.nodes[].slots[] at the next progress write; once the pod of slot
// 2 ended, slot 2 is not busy, whatever the coordinator still says.
func TestBusySlotsInStatus(t *testing.T) {
	t.Parallel()
	s, p := newScaledParallel(t, nil)
	busy := func() []bool {
		var out []bool
		for _, sl := range s.node(dstNode).Slots {
			out = append(out, sl.Busy)
		}
		return out
	}
	require.Equal(t, []bool{false, false, false}, busy())

	p.Busy = []int{0, 2}
	s.coordParallel(p)
	s.wakeUntil(func() bool { return s.node(dstNode).Slots[0].Busy })
	require.Equal(t, []bool{true, false, true}, busy())

	s.finishReplica(2, 1, 1)
	s.wakeUntil(func() bool {
		n := s.node(dstNode)
		return slotRecorded(&n.Slots[2], 1)
	})
	require.Equal(t, []bool{true, false, false}, busy())
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	require.Equal(t, []bool{true, false, false}, busy(), "a slot without a live pod is not busy")
}

// TestCoordinatorRequestMetrics: every call of the coordinator's API is
// counted and timed by call and outcome.
func TestCoordinatorRequestMetrics(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/replica-failures"):
			w.WriteHeader(http.StatusConflict)
		case strings.HasSuffix(r.URL.Path, "/held") && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/held"):
			_, _ = io.WriteString(w, `{"nodes":{}}`)
		case strings.HasSuffix(r.URL.Path, "/down"):
			w.WriteHeader(http.StatusServiceUnavailable)
		case strings.HasSuffix(r.URL.Path, "/slow"):
			<-r.Context().Done()
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	m, collect := testOperatorMetrics(t)
	c := coordapi.NewClient(srv.URL, func() (string, error) { return "t", nil }, nil,
		coordapi.WithObserver(m.ObserveCoordinator))
	ctx := context.Background()

	_, found, err := c.RunStatus(ctx, "ns", "held")
	require.NoError(t, err)
	require.True(t, found)
	_, found, err = c.RunStatus(ctx, "ns", "absent")
	require.NoError(t, err)
	require.False(t, found)
	_, _, err = c.RunStatus(ctx, "ns", "down")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, _, err = c.RunStatus(short, "ns", "slow")
	require.Error(t, err)
	require.NoError(t, c.Evict(ctx, "ns", "held", nil))
	_, err = c.ReplicaFailed(ctx, "ns", "held", "n", 0, 1, 3, "exit 3", false)
	require.ErrorIs(t, err, coord.ErrReplicaConnected)

	rm := collect()
	for _, want := range []struct {
		call, outcome string
	}{
		{coordapi.CallRunStatus, coordapi.OutcomeOK},
		{coordapi.CallRunStatus, coordapi.OutcomeNotFound},
		{coordapi.CallRunStatus, coordapi.OutcomeUnavailable},
		{coordapi.CallRunStatus, coordapi.OutcomeTimeout},
		{coordapi.CallEvict, coordapi.OutcomeOK},
		{coordapi.CallReplicaFailed, coordapi.OutcomeConflict},
	} {
		kv := []string{names.MetricLabelCall, want.call, names.MetricLabelOutcome, want.outcome}
		v, _ := intValue(rm, names.CoordinatorRequestsMetric, kv...)
		require.EqualValues(t, 1, v, "%v", want)
		require.EqualValues(t, 1, histCount(rm, names.CoordinatorRequestMetric, kv...), "%v", want)
	}
	require.Equal(t, 6, series(rm, names.CoordinatorRequestsMetric))
}

// TestOneScrapeHasBoth: with the telemetry on controller-runtime's
// registry, one scrape of it returns controller-runtime's series and
// Runnel's.
func TestOneScrapeHasBoth(t *testing.T) {
	t.Parallel()
	p, err := telemetry.Setup(context.Background(), telemetry.Options{Service: names.OperatorService,
		Registerer: ctrlmetrics.Registry})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	m, err := NewMetrics(p.MeterProvider)
	require.NoError(t, err)

	e, cancel := newTestEnv(t, func(c *Config) { c.Metrics = m })
	mgr := newTestManager(t, server.Config, e.ns)
	pr := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(),
		Mapper: mgr.GetRESTMapper(), Denied: e.cfg.DeniedNamespaces}
	require.NoError(t, pr.SetupWithManager(mgr))
	r := &RunReconciler{Client: mgr.GetClient(), Cfg: e.cfg, Recorder: e.events, Projects: pr, countEvery: 50 * time.Millisecond}
	require.NoError(t, r.SetupWithManager(mgr, 1))
	runManager(t, mgr, e.ctx, cancel)
	e.createRun("r1", "") // no Pipeline: it stays Pending

	handler := promhttp.HandlerFor(ctrlmetrics.Registry, promhttp.HandlerOpts{})
	var body string
	require.Eventually(t, func() bool {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, names.MetricsPath, nil))
		body = rec.Body.String()
		return strings.Contains(body, "controller_runtime_reconcile_total") && hasRunsSeries(body, e.ns)
	}, waitTimeout, waitTick)
	require.Contains(t, body, "runnel_operator_status_interval_seconds")
}

// hasRunsSeries reports whether the scrape body has a runnel_runs series of
// namespace ns, whatever other labels (otel_scope_name, ...) it carries.
func hasRunsSeries(body, ns string) bool {
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, names.RunsMetric+"{") && strings.Contains(line, `namespace="`+ns+`"`) {
			return true
		}
	}
	return false
}

// TestRestartsOnlyWhenRestarted: an ending is a restart only when a new
// attempt answers it: not the failure that makes a node give up, not a
// replica ending that is not replaced, not a permanent failure, and no
// ending of a pass that concludes the run (no attempt follows).
func TestRestartsOnlyWhenRestarted(t *testing.T) {
	// A node that would restart, and one that gives up: the run fails in
	// this pass, so nothing restarts.
	run := runningRun("a", "b")
	run.Status.Nodes[0].Attempt = 1
	b := &run.Status.Nodes[1]
	b.Attempt, b.ConsecutiveFailures = 3, 2
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 3, sNow), uExited("b", 3, 3, sNow)),
		coord: coordEmpty}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Empty(t, d.creates)
	require.Empty(t, d.restarts, "the run concluded: no restart")

	// The same with a failed create that fails the run.
	run = runningRun("a", "b")
	for i := range run.Status.Nodes {
		markAttempt(&run.Status.Nodes[i], 1)
	}
	d = afterCreates(run, []createFailure{{ref: podRef{"a", 1}, reason: "the API server answered Forbidden"},
		{ref: podRef{"b", 1}, invalid: []string{"spec.a"}}}, observation{now: sNow}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Empty(t, d.restarts, "the run concluded: no restart")

	// The node configs' ConfigMap is missing: the run fails, and a node
	// in backoff (recorded, not created in this pass) restarts neither.
	d = withoutConfigMap(run, decision{status: *run.Status.DeepCopy(), restarts: []restartRecord{{node: "b", reason: RestartDeleted}},
		creates: []podRef{{"a", 2}}}, observation{now: sNow}, "cfg", testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Empty(t, d.restarts, "the run concluded: no restart")

	// A node that restarts.
	run = runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d = supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 3, sNow)), coord: coordEmpty}, testLimits)
	require.Equal(t, []restartRecord{{node: "a", counted: true, reason: RestartExit}}, d.restarts)

	// A permanent failure.
	run = runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d = supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, shim.ExitFatal, sNow)), coord: coordEmpty}, testLimits)
	require.Equal(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase)
	require.Empty(t, d.restarts)

	// Two replicas wanted, three live: slot 2's uncounted ending is not
	// replaced; slot 0's replaced one is a restart.
	run = parallelRun("a")
	slotsRunning(run, 2, 1, 1, 1)
	pods := podsOf(uReplicaExited("a", 2, 1, shim.ExitReplace, sNow), uReplica("a", 0, 1), uReplica("a", 1, 1))
	d = supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0)}, testLimits)
	require.True(t, slotRecorded(ptr(slotOf(d.status, 2)), 1))
	require.Empty(t, d.restarts)
	slotsRunning(run, 2, 1, 1)
	pods = podsOf(uReplicaExited("a", 0, 1, shim.ExitReplace, sNow), uReplica("a", 1, 1))
	d = supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0)}, testLimits)
	require.Equal(t, []restartRecord{{node: "a", reason: RestartReplace}}, d.restarts)
}
