package operator

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/nsmeter"
)

// The operator's metrics (names in internal/names):
//
//   - runnel_runs (gauge; namespace, phase): the Runs of each namespace by
//     phase, every phase of a namespace that has a Run, 0 included;
//   - runnel_node_restarts_total (namespace, pipeline, node, counted,
//     reason): the endings of node attempts and replica slot attempts that
//     the restart rule answered with a new attempt, counted once, by the
//     pass whose status write recorded the ending;
//   - runnel_replicas (gauge; namespace, pipeline, node, state wanted or
//     live): the replica pods of the active parallel nodes of the Running
//     runs, summed over the runs of the pipeline;
//   - runnel_operator_coordinator_requests_total and
//     runnel_operator_coordinator_request_duration_seconds (call, outcome):
//     the calls of the coordinator's API (coordapi.Observer);
//   - runnel_operator_status_interval_seconds (gauge): the rationed interval
//     of progress reads and writes (ProgressInterval);
//   - runnel_operator_queue_leases_total (namespace, queue): the dispatcher's
//     lease calls that reached the coordinator and were answered;
//   - runnel_operator_queue_runs_created_total (namespace, queue): the Runs
//     the dispatcher created (not a create answered AlreadyExists).
//   - runnel_history_lost_total: the Runs whose history finalizer was
//     dropped without their final record stored (historyGiveUp);
//   - runnel_operator_cost_minutes_total (outcome): the minutes the cost
//     meter posted, recorded or dropped (CostMeter).
//
// The gauges are derived from the Runs in the operator's cache, which the
// runningCounter reads every countEvery: they are right after an operator
// restart without any event since. A callback only copies what the last
// reading published and never does I/O.

// Restart reasons: the label reason of runnel_node_restarts_total, the
// Cause of a Verdict.
const (
	// RestartExit: the node's process ended with a failure, or a replica
	// exited 0 before its node was done.
	RestartExit = "exit"
	// RestartOOM: the node container was killed for exceeding its memory
	// limit.
	RestartOOM = "oom"
	// RestartDeleted: the pod was deleted, evicted, preempted, lost with
	// its node, or could not be created; it is gone.
	RestartDeleted = "deleted"
	// RestartStop: the shim was told to stop (exit 91).
	RestartStop = "stop"
	// RestartReplace: a replica ended to be replaced without counting
	// (exit 92).
	RestartReplace = "replace"
	// RestartStart: a replica's worker failed before it was ready (exit
	// 93); counted against the node, never against a batch.
	RestartStart = "start"
	// RestartInit: an init container of the pod failed.
	RestartInit = "init"
)

// The states of runnel_replicas.
const (
	replicasWanted = "wanted"
	replicasLive   = "live"
)

// coordinatorBuckets are the boundaries of the coordinator call duration in
// seconds, up to the client's 10 s bound of a request.
var coordinatorBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// runPhases are the phases runnel_runs reports for a namespace.
var runPhases = []v1alpha1.RunPhase{v1alpha1.RunPending, v1alpha1.RunRunning, v1alpha1.RunSucceeded,
	v1alpha1.RunFailed, v1alpha1.RunCancelled}

// Metrics holds the operator's instruments; a nil *Metrics records nothing.
type Metrics struct {
	requests metric.Int64Counter
	duration metric.Float64Histogram
	lost     metric.Int64Counter
	costMins metric.Int64Counter

	// The instruments labelled with a namespace, a set per namespace on that
	// namespace's meter.
	meters *nsmeter.Meters
	nsMu   sync.Mutex
	ns     map[string]*nsInstruments

	// view is the last reading of the Runs (runningCounter); nil before the
	// first.
	view atomic.Pointer[runsView]
}

// nsInstruments are the instruments of one namespace, on its own meter
// (nsmeter), so that the metrics SDK's series limit per instrument is that
// namespace's budget. They are created when the namespace is first seen and
// never removed: the set of namespaces is the cluster administrator's.
type nsInstruments struct {
	restarts       metric.Int64Counter
	queueLeases    metric.Int64Counter
	queueRuns      metric.Int64Counter
	runs, replicas metric.Int64ObservableGauge
	// phases are the label sets of runnel_runs, in the order of runPhases.
	phases []metric.ObserveOption
}

// NewMetrics creates the operator's instruments on meters of mp: the
// process's own on the scope names.MeterScopeProcess, and those labelled
// with a namespace on a meter per namespace (nsmeter).
func NewMetrics(mp metric.MeterProvider) (*Metrics, error) {
	m := mp.Meter(names.MeterScopeProcess)
	x := &Metrics{meters: nsmeter.New(mp), ns: map[string]*nsInstruments{}}
	var errs []error
	var err error
	x.requests, err = m.Int64Counter(names.CoordinatorRequestsMetric,
		metric.WithDescription("calls of the coordinator's API, by call and outcome"))
	errs = append(errs, err)
	x.duration, err = m.Float64Histogram(names.CoordinatorRequestMetric, metric.WithUnit("s"),
		metric.WithDescription("duration of the calls of the coordinator's API, by call and outcome"),
		metric.WithExplicitBucketBoundaries(coordinatorBuckets...))
	errs = append(errs, err)
	x.lost, err = m.Int64Counter(names.HistoryLostMetric,
		metric.WithDescription("Runs whose history finalizer was dropped without their final record stored"))
	errs = append(errs, err)
	x.costMins, err = m.Int64Counter(names.CostMinutesMetric,
		metric.WithDescription("minutes the cost meter posted, by outcome: recorded, or dropped after its retries"))
	errs = append(errs, err)
	interval, err := m.Float64ObservableGauge(names.StatusIntervalMetric, metric.WithUnit("s"),
		metric.WithDescription("how often the progress of each Running run is read and written to its status"))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		running := 0
		if v := x.view.Load(); v != nil {
			running = v.running
		}
		o.ObserveFloat64(interval, ProgressInterval(running).Seconds())
		return nil
	}, interval)
	if err != nil {
		return nil, err
	}
	return x, nil
}

// newNamespace creates namespace ns's instruments on its meter; its gauges
// observe the namespace's part of the last reading, in a callback of that
// meter's own.
func (x *Metrics) newNamespace(ns string) (*nsInstruments, error) {
	m := x.meters.For(ns)
	n := &nsInstruments{}
	var errs []error
	var err error
	n.restarts, err = m.Int64Counter(names.NodeRestartsMetric,
		metric.WithDescription("endings of node attempts answered with a new attempt, by whether they counted and why"))
	errs = append(errs, err)
	n.queueLeases, err = m.Int64Counter(names.QueueLeasesMetric,
		metric.WithDescription("lease calls of the queue dispatcher that the coordinator answered, by queue"))
	errs = append(errs, err)
	n.queueRuns, err = m.Int64Counter(names.QueueRunsCreatedMetric,
		metric.WithDescription("Runs the queue dispatcher created, by queue"))
	errs = append(errs, err)
	n.runs, err = m.Int64ObservableGauge(names.RunsMetric, metric.WithDescription("Runs by phase"))
	errs = append(errs, err)
	n.replicas, err = m.Int64ObservableGauge(names.ReplicasMetric,
		metric.WithDescription("replica pods of the parallel nodes of Running runs, wanted and live"))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	for _, p := range runPhases {
		n.phases = append(n.phases, metric.WithAttributes(
			attribute.String(names.MetricLabelNamespace, ns), attribute.String(names.MetricLabelPhase, string(p))))
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		v := x.view.Load()
		if v == nil {
			return nil
		}
		r := v.ns[ns]
		if r == nil {
			// No Run of the namespace any more: its series go.
			return nil
		}
		for i, p := range runPhases {
			o.ObserveInt64(n.runs, r.phases[p], n.phases[i])
		}
		for _, s := range r.replicas {
			o.ObserveInt64(n.replicas, s.wanted, s.wantedOpt)
			o.ObserveInt64(n.replicas, s.live, s.liveOpt)
		}
		return nil
	}, n.runs, n.replicas)
	if err != nil {
		return nil, err
	}
	return n, nil
}

// forNamespace returns namespace ns's instruments, creating them at the
// first call; nil when they cannot be created (the namespace records
// nothing).
func (x *Metrics) forNamespace(ns string) *nsInstruments {
	x.nsMu.Lock()
	defer x.nsMu.Unlock()
	if n, ok := x.ns[ns]; ok {
		return n
	}
	n, err := x.newNamespace(ns)
	if err != nil {
		n = nil // remembered: the same names fail again
	}
	x.ns[ns] = n
	return n
}

// historyLost counts a Run whose final record was given up on. Safe on a
// nil *Metrics.
func (x *Metrics) historyLost(ctx context.Context) {
	if x == nil {
		return
	}
	x.lost.Add(ctx, 1)
}

// costMinute counts a minute of the cost meter with outcome costRecorded
// or costDropped. Safe on a nil *Metrics.
func (x *Metrics) costMinute(ctx context.Context, outcome string) {
	if x == nil {
		return
	}
	x.costMins.Add(ctx, 1, metric.WithAttributes(attribute.String(names.MetricLabelOutcome, outcome)))
}

// Namespace creates namespace ns's instruments now, as the first reading
// that shows a Run of ns does, so that a listing of every instrument the
// operator creates (the operations guide's test) sees them. Safe on a nil
// *Metrics.
func (x *Metrics) Namespace(ns string) {
	if x == nil {
		return
	}
	x.forNamespace(ns)
}

// ObserveCoordinator records one call of the coordinator's API
// (coordapi.Observer).
func (x *Metrics) ObserveCoordinator(call, outcome string, d time.Duration) {
	if x == nil {
		return
	}
	attrs := metric.WithAttributeSet(attribute.NewSet(
		attribute.String(names.MetricLabelCall, call), attribute.String(names.MetricLabelOutcome, outcome)))
	x.requests.Add(context.Background(), 1, attrs)
	x.duration.Record(context.Background(), d.Seconds(), attrs)
}

// restartRecord is an ending of a node attempt or a replica slot attempt
// that a decision records and answers with a new attempt.
type restartRecord struct {
	node    string
	counted bool
	reason  string // a Restart* constant
}

// restarted counts the restarts of a run of pipeline in namespace, once its
// status records them.
func (x *Metrics) restarted(namespace, pipeline string, rs []restartRecord) {
	if x == nil || len(rs) == 0 {
		return
	}
	n := x.forNamespace(namespace)
	if n == nil {
		return
	}
	for _, r := range rs {
		n.restarts.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String(names.MetricLabelNamespace, namespace),
			attribute.String(names.MetricLabelPipeline, pipeline),
			attribute.String(names.MetricLabelNode, r.node),
			attribute.String(names.MetricLabelCounted, strconv.FormatBool(r.counted)),
			attribute.String(names.MetricLabelReason, r.reason)))
	}
}

// queueLeased counts one answered lease call of queue in namespace.
func (x *Metrics) queueLeased(namespace, queue string) {
	x.queueAdd(namespace, queue, func(n *nsInstruments) metric.Int64Counter { return n.queueLeases })
}

// queueRunCreated counts one Run the dispatcher created for queue.
func (x *Metrics) queueRunCreated(namespace, queue string) {
	x.queueAdd(namespace, queue, func(n *nsInstruments) metric.Int64Counter { return n.queueRuns })
}

func (x *Metrics) queueAdd(namespace, queue string, which func(*nsInstruments) metric.Int64Counter) {
	if x == nil {
		return
	}
	n := x.forNamespace(namespace)
	if n == nil {
		return
	}
	which(n).Add(context.Background(), 1, metric.WithAttributes(
		attribute.String(names.MetricLabelNamespace, namespace), attribute.String(names.MetricLabelQueue, queue)))
}

// publish makes v the reading the gauges observe, creating the instruments
// of the namespaces it shows first.
func (x *Metrics) publish(v *runsView) {
	if x == nil {
		return
	}
	for ns := range v.ns {
		x.forNamespace(ns)
	}
	x.view.Store(v)
}

// runsView is one reading of the Runs in the cache: how many are Running
// and, when read for metrics, each namespace's part. It is not changed once
// published.
type runsView struct {
	running int
	ns      map[string]*nsRuns
}

// nsRuns is a namespace's part of a runsView.
type nsRuns struct {
	phases   map[v1alpha1.RunPhase]int64
	replicas []replicaSeries
}

// replicaSeries are the replicas of one parallel node of a pipeline, summed
// over its Running runs, with their label sets.
type replicaSeries struct {
	wanted, live       int64
	wantedOpt, liveOpt metric.ObserveOption
}

// readRuns reads the Runs r lists: the Running count, and with detail each
// namespace's runs by phase (no phase yet counts as Pending) and the
// replicas of the active parallel nodes of its Running runs. The runs are
// only read, so a cache need not copy them.
func readRuns(ctx context.Context, r client.Reader, detail bool, opts ...client.ListOption) (runsView, error) {
	var list v1alpha1.RunList
	if err := r.List(ctx, &list, append(opts, client.UnsafeDisableDeepCopy)...); err != nil {
		return runsView{}, err
	}
	type nodeKey struct{ ns, pipeline, node string }
	v := runsView{}
	replicas := map[nodeKey]*replicaSeries{}
	if detail {
		v.ns = map[string]*nsRuns{}
	}
	for i := range list.Items {
		run := &list.Items[i]
		phase := run.Status.Phase
		if phase == "" {
			phase = v1alpha1.RunPending
		}
		if phase == v1alpha1.RunRunning {
			v.running++
		}
		if !detail {
			continue
		}
		nr := v.ns[run.Namespace]
		if nr == nil {
			nr = &nsRuns{phases: map[v1alpha1.RunPhase]int64{}}
			v.ns[run.Namespace] = nr
		}
		nr.phases[phase]++
		if phase != v1alpha1.RunRunning {
			continue
		}
		for j := range run.Status.Nodes {
			ns := &run.Status.Nodes[j]
			if ns.Phase == v1alpha1.NodeSucceeded || ns.Phase == v1alpha1.NodeFailed || parallelOf(run.Status, ns.ID) == nil {
				continue
			}
			k := nodeKey{run.Namespace, run.Spec.PipelineRef.Name, ns.ID}
			s := replicas[k]
			if s == nil {
				s = &replicaSeries{}
				replicas[k] = s
			}
			wanted := int64(1) // a parallel node starts with one replica
			if ns.Replicas != nil {
				wanted = int64(*ns.Replicas)
			}
			s.wanted += wanted
			s.live += int64(liveSlots(ns))
		}
	}
	keys := make([]nodeKey, 0, len(replicas))
	for k := range replicas {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.ns != b.ns {
			return a.ns < b.ns
		}
		if a.pipeline != b.pipeline {
			return a.pipeline < b.pipeline
		}
		return a.node < b.node
	})
	for _, k := range keys {
		s := replicas[k]
		base := []attribute.KeyValue{attribute.String(names.MetricLabelNamespace, k.ns),
			attribute.String(names.MetricLabelPipeline, k.pipeline), attribute.String(names.MetricLabelNode, k.node)}
		s.wantedOpt = metric.WithAttributes(append(base, attribute.String(names.MetricLabelState, replicasWanted))...)
		s.liveOpt = metric.WithAttributes(append(base, attribute.String(names.MetricLabelState, replicasLive))...)
		nr := v.ns[k.ns]
		nr.replicas = append(nr.replicas, *s)
	}
	return v, nil
}
