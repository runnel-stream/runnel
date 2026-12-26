package coord

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// The series of the runs held in memory: per stream, per node and per
// parallel node. These are the OpenTelemetry names; the Prometheus endpoint
// adds the unit and _total suffixes (runnel_stream_received_bytes_total,
// runnel_node_checkpoint_age_seconds, runnel_batches_running, ...).
//
// They are labelled namespace, pipeline and node, plus port, consumer or
// reason where named, and run only with --metrics-run-label: the runs of a
// pipeline share their series. A counter is added to where its event
// happens, so it keeps what an evicted run counted; a gauge is observed at
// collection from the runs in memory, the largest value among the runs
// with the same labels (node sessions: their sum), and has no series for a
// run once it is evicted.
const (
	// Counters.
	metricStreamReceived     = names.Product + "_stream_received"     // bytes accepted from the producer, by port
	metricStreamReleased     = names.Product + "_stream_released"     // bytes made readable to consumers, by port
	metricStreamDelivered    = names.Product + "_stream_delivered"    // bytes sent to a consumer's shim, by port and consumer
	metricStreamBackpressure = names.Product + "_stream_backpressure" // seconds the producer had no credit, by port and reason (a parallel node's port: durability only)
	metricHelloRefused       = names.Product + "_node_hello_refused"  // HELLOs refused for good
	metricBatchesCommitted   = names.Product + "_batches_committed"   // batches committed by an execution leased here
	metricBatchFailures      = names.Product + "_batch_failures"      // executions charged a failure
	metricLeasesLapsed       = names.Product + "_batch_leases_lapsed" // leases ended by their grace after the session ended
	metricBatchesGivenBack   = names.Product + "_batches_given_back"  // leases a replica gave back (GIVE_BACK)

	// Gauges.
	metricStreamLag      = names.Product + "_stream_lag"           // released minus the consumer's position, by port and consumer
	metricStreamStored   = names.Product + "_stream_stored"        // durable length, by port
	metricStreamTrimmed  = names.Product + "_stream_trimmed"       // the trim point, by port; ordinary streams
	metricCheckpointAge  = names.Product + "_node_checkpoint_age"  // seconds since the last stored checkpoint; checkpoint mode
	metricNodeSessions   = names.Product + "_node_sessions"        // live sessions
	metricBatchBacklog   = names.Product + "_batch_backlog"        // released input no committed batch covers
	metricBatchesRunning = names.Product + "_batches_running"      // leases
	metricBatchOldest    = names.Product + "_batch_oldest_running" // seconds since the oldest lease was granted

	// Histogram (seconds): a batch from its lease to its stored commit.
	metricBatchDuration = names.Product + "_batch_duration"
)

// The series of queues, labelled namespace and queue (metrics.go records
// them): pushes by result (created, exists), attempts ended by outcome,
// the time from a push to the item's first start, requests of the queue
// API refused as busy, and items by state (a gauge fed by QueueItems).
const (
	metricQueuePushes     = names.Product + "_queue_pushes"
	metricQueueAttempts   = names.Product + "_queue_attempts"
	metricQueueStartDelay = names.Product + "_queue_start_delay"
	metricQueueRefused    = names.Product + "_queue_refused"
	metricQueueItems      = names.Product + "_queue_items"
)

// Label keys and the reasons of backpressure.
const (
	attrNamespace = "namespace"
	attrPipeline  = "pipeline"
	attrNode      = "node"
	attrPort      = "port"
	attrConsumer  = "consumer"
	attrRun       = "run"
	attrQueue     = "queue"
	attrState     = "state"

	// reasonLag: a consumer is further behind than its lag limit, so the
	// coordinator holds the producer's window back. reasonDurability: the
	// producer's window is used up by bytes not yet durable. A parallel
	// node's port shows durability only: a replica's part window is raised
	// only as parts become durable, and the lag limit of a downstream edge
	// holds back new leases, not the window (outputThrottledLocked).
	reasonLag        = "lag"
	reasonDurability = "durability"
)

// startDelayBuckets are the boundaries of a queue's start delay in
// seconds, from a second to a week: an item may wait days behind a long
// queue.
var startDelayBuckets = []float64{1, 5, 15, 60, 300, 900, 3600, 6 * 3600, 86400, 7 * 86400}

// batchBuckets are the boundaries of the batch duration in seconds, up to
// an hour.
var batchBuckets = []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600}

// runInstruments are the counters and the histogram of the run series.
type runInstruments struct {
	received, released, delivered     metric.Int64Counter
	backpressure                      metric.Float64Counter
	helloRefused, committed, failures metric.Int64Counter
	lapsed, givenBack                 metric.Int64Counter
	duration                          metric.Float64Histogram
}

// runGauges are the gauges of the run series.
type runGauges struct {
	lag, stored, trimmed, sessions, backlog, running metric.Int64ObservableGauge
	checkpointAge, oldest                            metric.Float64ObservableGauge
	ext                                              metric.Float64ObservableGauge // extension gauges (stats.go)
}

// nsInstruments are the instruments of one namespace, on its own meter
// (nsmeter): every instrument labelled with a namespace, so that the
// metrics SDK's series limit per instrument is that namespace's budget. A
// namespace's instruments are created the first time a run of it is held
// and never removed: the set of namespaces is the cluster administrator's.
type nsInstruments struct {
	run    runInstruments
	gauges *runGauges
	// Extension metrics (stats.go).
	replayed               metric.Int64Counter
	extCounter, extDropped metric.Float64Counter
	queue                  *queueInstruments
}

// queueStale is how long the items gauge keeps reporting a queue that
// QueueItems has not fed since. The dispatcher reads a queue's stats every
// few seconds to a minute for as long as its Queue exists, and nothing in
// the coordinator learns the name of a queue that is gone (the sweeps know
// UIDs), so a queue not fed for 10 minutes, ten times the slowest reading,
// is taken to be gone or no longer dispatched (by this replica) and its
// series is dropped; a later QueueItems brings it back.
const queueStale = 10 * time.Minute

// queueStats is what QueueItems last reported of a queue, and when.
type queueStats struct {
	stats queue.Stats
	fed   time.Time
}

// queueInstruments are the queue series of one namespace. The items gauge
// shows, for each queue, the stats QueueItems last reported, until
// QueueGone forgets the queue or it is not fed for queueStale.
type queueInstruments struct {
	pushes, attempts, refused metric.Int64Counter
	startDelay                metric.Float64Histogram
	items                     metric.Int64ObservableGauge

	mu    sync.Mutex
	stats map[string]queueStats // by queue name
}

// observe observes the items gauge for every queue reported within
// queueStale of now, and forgets the others.
func (q *queueInstruments) observe(o metric.Observer, ns string, now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for name, e := range q.stats {
		if now.Sub(e.fed) > queueStale {
			delete(q.stats, name)
			continue
		}
		st := e.stats
		for _, c := range []struct {
			state queue.State
			n     int64
		}{
			{queue.StateWaiting, st.Waiting}, {queue.StateRetrying, st.Retrying}, {queue.StateRunning, st.Running},
			{queue.StateDone, st.Done}, {queue.StateFailed, st.Failed}, {queue.StateDropped, st.Dropped},
		} {
			o.ObserveInt64(q.items, c.n, metric.WithAttributes(attribute.String(attrNamespace, ns),
				attribute.String(attrQueue, name), attribute.String(attrState, string(c.state))))
		}
	}
}

// newNamespace creates namespace ns's instruments on its meter; their
// gauges read the runs of ns of the Server x is attached to, in a callback
// of that meter's own.
func (x *Metrics) newNamespace(ns string) (*nsInstruments, error) {
	m := x.meters.For(ns)
	var errs []error
	counter := func(name, unit, desc string) metric.Int64Counter {
		c, err := m.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(desc))
		errs = append(errs, err)
		return c
	}
	fcounter := func(name, unit, desc string) metric.Float64Counter {
		c, err := m.Float64Counter(name, metric.WithUnit(unit), metric.WithDescription(desc))
		errs = append(errs, err)
		return c
	}
	igauge := func(name, unit, desc string) metric.Int64ObservableGauge {
		g, err := m.Int64ObservableGauge(name, metric.WithUnit(unit), metric.WithDescription(desc))
		errs = append(errs, err)
		return g
	}
	fgauge := func(name, unit, desc string) metric.Float64ObservableGauge {
		g, err := m.Float64ObservableGauge(name, metric.WithUnit(unit), metric.WithDescription(desc))
		errs = append(errs, err)
		return g
	}
	n := &nsInstruments{}
	i := &n.run
	i.received = counter(metricStreamReceived, unitBytes, "bytes accepted from a stream's producer")
	i.released = counter(metricStreamReleased, unitBytes, "bytes of a stream made readable to its consumers")
	i.delivered = counter(metricStreamDelivered, unitBytes, "bytes of a stream sent to a consumer's shim")
	i.backpressure = fcounter(metricStreamBackpressure, unitSeconds, "time a stream's producer had no credit, by reason (lag, durability)")
	i.helloRefused = counter(metricHelloRefused, "", "HELLOs of a node refused for good")
	i.committed = counter(metricBatchesCommitted, "", "batches of a parallel node committed")
	i.failures = counter(metricBatchFailures, "", "failures charged to batches of a parallel node")
	i.lapsed = counter(metricLeasesLapsed, "", "leases of a parallel node ended by their grace after their session ended")
	i.givenBack = counter(metricBatchesGivenBack, "", "leases of a parallel node a replica gave back, leased again at once")
	h, err := m.Float64Histogram(metricBatchDuration, metric.WithUnit(unitSeconds),
		metric.WithDescription("time from a batch's lease to its stored commit"),
		metric.WithExplicitBucketBoundaries(batchBuckets...))
	errs = append(errs, err)
	i.duration = h
	n.replayed = counter(metricNodeReplayed, unitBytes, "bytes a replay node's shims discarded while regenerating released output")
	n.extCounter = fcounter(names.ExtCounterMetric, "", "extensions' counters, by node and name")
	n.extDropped = fcounter(names.ExtDroppedMetric, "",
		"extension metric values not kept: a name beyond the node's limit, or an unusable kind, value or name")
	g := &runGauges{
		lag:           igauge(metricStreamLag, unitBytes, "released bytes of a stream a consumer has not consumed"),
		stored:        igauge(metricStreamStored, unitBytes, "durable length of a stream"),
		trimmed:       igauge(metricStreamTrimmed, unitBytes, "trim point of a stream: where it now begins, its consumed bytes below deleted"),
		sessions:      igauge(metricNodeSessions, "", "live sessions of a node"),
		backlog:       igauge(metricBatchBacklog, unitBytes, "released input of a parallel node no committed batch covers"),
		running:       igauge(metricBatchesRunning, "", "batches of a parallel node leased"),
		checkpointAge: fgauge(metricCheckpointAge, unitSeconds, "time since a checkpoint-mode node's last stored checkpoint"),
		oldest:        fgauge(metricBatchOldest, unitSeconds, "time since a parallel node's oldest running batch was leased"),
		ext:           fgauge(names.ExtGaugeMetric, "", "extensions' gauges, by node and name: the last value reported"),
	}
	n.gauges = g
	qi := &queueInstruments{
		pushes:   counter(metricQueuePushes, "", "items pushed to a queue, by result (created, exists)"),
		attempts: counter(metricQueueAttempts, "", "attempts of a queue's items ended, by outcome"),
		refused:  counter(metricQueueRefused, "", "requests of a queue's API refused as busy"),
		items:    igauge(metricQueueItems, "", "items of a queue by state, as last counted"),
		stats:    map[string]queueStats{},
	}
	qh, err := m.Float64Histogram(metricQueueStartDelay, metric.WithUnit(unitSeconds),
		metric.WithDescription("time from an item's push to its first start"),
		metric.WithExplicitBucketBoundaries(startDelayBuckets...))
	errs = append(errs, err)
	qi.startDelay = qh
	n.queue = qi
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	if _, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		qi.observe(o, ns, x.now())
		return nil
	}, qi.items); err != nil {
		return nil, err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		if s := x.srv.Load(); s != nil {
			s.observeRuns(o, g, ns)
		}
		return nil
	}, g.lag, g.stored, g.trimmed, g.sessions, g.backlog, g.running, g.checkpointAge, g.oldest, g.ext)
	if err != nil {
		return nil, err
	}
	return n, nil
}

// forNamespace returns namespace ns's instruments, creating them at the
// first call; nil when they cannot be created (its runs record nothing).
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

// Namespace creates namespace ns's instruments now, as holding the first
// run of ns does, so that a listing of every instrument the coordinator
// creates (the operations guide's test) sees them. Safe on a nil *Metrics.
func (x *Metrics) Namespace(ns string) {
	if x == nil {
		return
	}
	x.forNamespace(ns)
}

// runMx holds the label values of a run, from which the label sets of its
// streams, consumers and nodes are built once, when the run is loaded, so
// that recording costs no allocation. A nil *runMx (the server records no
// metrics) builds nil ones, whose methods do nothing.
type runMx struct {
	m                   *Metrics
	i                   *nsInstruments       // of the run's namespace
	base                []attribute.KeyValue // namespace, pipeline[, run]
	namespace, pipeline string
}

// forRun returns the label values of t's run; nil on a nil *Metrics.
func (m *Metrics) forRun(t RunTopology) *runMx {
	if m == nil {
		return nil
	}
	i := m.forNamespace(t.Namespace)
	if i == nil {
		return nil
	}
	base := []attribute.KeyValue{attribute.String(attrNamespace, t.Namespace), attribute.String(attrPipeline, t.Pipeline)}
	if m.runLabel {
		base = append(base, attribute.String(attrRun, t.Run))
	}
	return &runMx{m: m, i: i, base: base, namespace: t.Namespace, pipeline: t.Pipeline}
}

func (x *runMx) set(kv ...attribute.KeyValue) attribute.Set {
	all := make([]attribute.KeyValue, 0, len(x.base)+len(kv))
	return attribute.NewSet(append(append(all, x.base...), kv...)...)
}

// addOpts is the measurement option of set, as the variadic slice the
// instruments take, built once.
func addOpts(set attribute.Set) []metric.AddOption {
	return []metric.AddOption{metric.WithAttributeSet(set)}
}

// streamMx is the label sets of one output port's stream.
type streamMx struct {
	i               *nsInstruments
	m               *Metrics
	set             attribute.Set // namespace, pipeline, node, port[, run]
	add             []metric.AddOption
	lag, durability []metric.AddOption // with the reason
}

func (x *runMx) stream(node, port string) *streamMx {
	if x == nil {
		return nil
	}
	n, p := attribute.String(attrNode, node), attribute.String(attrPort, port)
	set := x.set(n, p)
	return &streamMx{m: x.m, i: x.i, set: set, add: addOpts(set),
		lag:        addOpts(x.set(n, p, attribute.String(attrReason, reasonLag))),
		durability: addOpts(x.set(n, p, attribute.String(attrReason, reasonDurability)))}
}

// received counts n bytes accepted from the producer.
func (x *streamMx) received(n uint64) {
	if x == nil || n == 0 {
		return
	}
	x.i.run.received.Add(context.Background(), int64(n), x.add...)
}

// released counts n bytes made readable to the consumers.
func (x *streamMx) released(n uint64) {
	if x == nil || n == 0 {
		return
	}
	x.i.run.released.Add(context.Background(), int64(n), x.add...)
}

// onRelease is released as a stream.Options.OnRelease; nil without metrics.
func (x *streamMx) onRelease() func(uint64) {
	if x == nil {
		return nil
	}
	return x.released
}

// backpressure counts d during which the producer had no credit for reason.
func (x *streamMx) backpressure(reason string, d time.Duration) {
	if x == nil || d <= 0 {
		return
	}
	opts := x.durability
	if reason == reasonLag {
		opts = x.lag
	}
	x.i.run.backpressure.Add(context.Background(), d.Seconds(), opts...)
}

// consumerMx is the label set of a node reading a stream.
type consumerMx struct {
	i   *nsInstruments
	m   *Metrics
	set attribute.Set // namespace, pipeline, node, port, consumer[, run]
	add []metric.AddOption
}

func (x *runMx) consumer(node, port, consumer string) *consumerMx {
	if x == nil {
		return nil
	}
	set := x.set(attribute.String(attrNode, node), attribute.String(attrPort, port), attribute.String(attrConsumer, consumer))
	return &consumerMx{m: x.m, i: x.i, set: set, add: addOpts(set)}
}

// delivered counts n bytes sent to the consumer's shim.
func (x *consumerMx) delivered(n int) {
	if x == nil || n == 0 {
		return
	}
	x.i.run.delivered.Add(context.Background(), int64(n), x.add...)
}

// nodeMx is the label set of a node.
type nodeMx struct {
	i   *nsInstruments
	m   *Metrics
	set attribute.Set // namespace, pipeline, node[, run]
	add []metric.AddOption
	rec []metric.RecordOption
	ext *nodeExt // the node's extension metric names (stats.go)
}

func (x *runMx) node(node string) *nodeMx {
	if x == nil {
		return nil
	}
	set := x.set(attribute.String(attrNode, node))
	return &nodeMx{m: x.m, i: x.i, set: set, add: addOpts(set), rec: []metric.RecordOption{metric.WithAttributeSet(set)},
		ext: &nodeExt{key: extNodeKey{x.namespace, x.pipeline, node}}}
}

// helloRefused counts the node's HELLO answered emsg if that refuses it for
// good; nil (accepted) or a retryable error counts nothing.
func (x *nodeMx) helloRefused(emsg *wire.ErrorMsg) {
	if x == nil || emsg == nil || !refusedForGood(emsg.Kind) {
		return
	}
	x.i.run.helloRefused.Add(context.Background(), 1, x.add...)
}

// batchCommitted counts a batch committed d after its lease was granted.
func (x *nodeMx) batchCommitted(d time.Duration) {
	if x == nil {
		return
	}
	x.i.run.committed.Add(context.Background(), 1, x.add...)
	x.i.run.duration.Record(context.Background(), max(d, 0).Seconds(), x.rec...)
}

// batchFailed counts a failure charged to a batch.
func (x *nodeMx) batchFailed() {
	if x == nil {
		return
	}
	x.i.run.failures.Add(context.Background(), 1, x.add...)
}

// leaseLapsed counts a lease ended by its grace.
func (x *nodeMx) leaseLapsed() {
	if x == nil {
		return
	}
	x.i.run.lapsed.Add(context.Background(), 1, x.add...)
}

// batchGivenBack counts a lease a replica gave back.
func (x *nodeMx) batchGivenBack() {
	if x == nil {
		return
	}
	x.i.run.givenBack.Add(context.Background(), 1, x.add...)
}

// pressureLocked is why the producer of st has no credit, with next the
// next offset it may send and limit its window: "" while next is below the
// limit; reasonLag while a consumer holds the window back; otherwise
// reasonDurability. The caller holds runState.mu.
func (st *streamState) pressureLocked(next, released, limit uint64) string {
	switch {
	case next < limit:
		return ""
	case st.throttledLocked(released):
		return reasonLag
	default:
		return reasonDurability
	}
}

// pressLocked records that from now on the producer of st has no credit
// for reason ("": it has), counting the time of the state it leaves. The
// caller holds runState.mu.
func (st *streamState) pressLocked(reason string, now time.Time) {
	if st.mx == nil || reason == st.pressReason {
		return
	}
	st.accrueLocked(now)
	st.pressReason, st.pressSince = reason, now
}

// accrueLocked counts the time st's producer has had no credit so far, up
// to now. The caller holds runState.mu.
func (st *streamState) accrueLocked(now time.Time) {
	if st.pressReason == "" {
		return
	}
	if now.After(st.pressSince) {
		st.mx.backpressure(st.pressReason, now.Sub(st.pressSince))
		st.pressSince = now
	}
}

// point is a gauge's value for one label set.
type point[T int64 | float64] struct {
	set attribute.Set
	v   T
}

// points are a gauge's values by label set.
type points[T int64 | float64] map[attribute.Distinct]*point[T]

// max keeps the largest value observed for set.
func (p *points[T]) max(set attribute.Set, v T) {
	if q := p.get(set); q != nil {
		q.v = max(q.v, v)
		return
	}
	(*p)[set.Equivalent()] = &point[T]{set: set, v: v}
}

// sum adds v to the value of set.
func (p *points[T]) sum(set attribute.Set, v T) {
	if q := p.get(set); q != nil {
		q.v += v
		return
	}
	(*p)[set.Equivalent()] = &point[T]{set: set, v: v}
}

func (p *points[T]) get(set attribute.Set) *point[T] {
	if *p == nil {
		*p = points[T]{}
	}
	return (*p)[set.Equivalent()]
}

// runPoints are the run gauges' values of one collection.
type runPoints struct {
	lag, stored, trimmed, sessions, backlog, running points[int64]
	checkpointAge, oldest                            points[float64]
	ext                                              latestPoints
}

// observeRuns observes the run gauges g of namespace ns, from its runs held
// in memory. Server.mu is held only to list the runs; each run is then read
// under its own lock (see runState.observe). It never waits on the store or
// a session.
func (s *Server) observeRuns(o metric.Observer, g *runGauges, ns string) {
	now := s.cfg.Segment.Now()
	s.mu.Lock()
	runs := make([]*runState, 0, len(s.runs))
	for k, r := range s.runs {
		if k.ns == ns {
			runs = append(runs, r)
		}
	}
	s.mu.Unlock()
	var p runPoints
	for _, r := range runs {
		r.observe(now, &p)
	}
	observeInt(o, g.lag, p.lag)
	observeInt(o, g.stored, p.stored)
	observeInt(o, g.trimmed, p.trimmed)
	observeInt(o, g.sessions, p.sessions)
	observeInt(o, g.backlog, p.backlog)
	observeInt(o, g.running, p.running)
	observeFloat(o, g.checkpointAge, p.checkpointAge)
	observeFloat(o, g.oldest, p.oldest)
	for _, q := range p.ext {
		o.ObserveFloat64(g.ext, q.v, metric.WithAttributeSet(q.set))
	}
}

func observeInt(o metric.Observer, g metric.Int64ObservableGauge, p points[int64]) {
	for _, q := range p {
		o.ObserveInt64(g, q.v, metric.WithAttributeSet(q.set))
	}
}

func observeFloat(o metric.Observer, g metric.Float64ObservableGauge, p points[float64]) {
	for _, q := range p {
		o.ObserveFloat64(g, q.v, metric.WithAttributeSet(q.set))
	}
}

// observe adds the run's gauges at now to p, and counts the backpressure
// time of its streams so far, so that a long state shows before it ends.
// It copies what it needs under runState.mu and releases it before it
// reads any log, output or input, each under its own lock; none of these
// locks is held across a store call. A dropped run (evicted, fenced or
// shut down) shows nothing.
func (r *runState) observe(now time.Time, p *runPoints) {
	type consumerRead struct {
		mx       *consumerMx
		position uint64
		finished bool
	}
	type streamRead struct {
		mx   *streamMx
		log  *stream.Log   // an ordinary node's port, or
		out  *batch.Output // a parallel node's
		cons []consumerRead
	}
	type checkpointRead struct {
		mx       *nodeMx
		last     time.Time
		logs     []*stream.Log // nil: not open
		finished bool          // its input consumed, or it has none
	}
	type parallelRead struct {
		mx        *nodeMx
		input     stream.Source
		committed uint64
		running   int64
		oldest    time.Time
	}
	var (
		streams []streamRead
		ckpts   []checkpointRead
		pars    []parallelRead
		execs   []*execution // running executions of parallel nodes
		nodeMxs []*nodeMx
	)
	r.mu.Lock()
	if r.dropped || r.mx == nil {
		r.mu.Unlock()
		return
	}
	for _, n := range r.nodes {
		sessions := 0
		par := n.par
		switch {
		case par != nil:
			sessions = len(par.sessions)
		case n.sess != nil:
			sessions = 1
		}
		p.sessions.sum(n.mx.set, int64(sessions))
		nodeMxs = append(nodeMxs, n.mx)
		if n.spec.Mode == stream.ModeCheckpoint && n.attempt > 0 {
			ck := checkpointRead{mx: n.mx, last: n.lastCkpt, finished: n.cons == nil || n.cons.finished}
			if ck.last.IsZero() {
				ck.last = r.loadedAt
			}
			for _, st := range n.outputs {
				ck.logs = append(ck.logs, st.log)
			}
			ckpts = append(ckpts, ck)
		}
		if par != nil && par.loaded {
			pr := parallelRead{mx: n.mx, input: par.input, committed: par.committedBytes, running: int64(len(par.leases))}
			for l := range par.leases {
				if pr.oldest.IsZero() || l.since.Before(pr.oldest) {
					pr.oldest = l.since
				}
			}
			pars = append(pars, pr)
			for _, set := range par.flushers {
				for ex := range set {
					execs = append(execs, ex)
				}
			}
		}
		for i, st := range n.outputs {
			st.accrueLocked(now)
			sr := streamRead{mx: st.mx}
			switch {
			case par != nil && par.loaded:
				sr.out = par.outputs[i]
			case par == nil && st.log != nil:
				sr.log = st.log
			default:
				continue // not open: nothing to show
			}
			for _, c := range st.consumers {
				sr.cons = append(sr.cons, consumerRead{mx: c.mx, position: c.position, finished: c.finished})
			}
			streams = append(streams, sr)
		}
	}
	r.mu.Unlock()

	for _, mx := range nodeMxs {
		mx.observeExt(&p.ext)
	}
	for _, ex := range execs {
		ex.accrue(now)
	}
	for _, sr := range streams {
		var released, stored uint64
		if sr.log != nil {
			released, stored = sr.log.Released(), sr.log.Durable()
			p.trimmed.max(sr.mx.set, int64(sr.log.TrimPoint()))
		} else {
			stored = sr.out.End()
			released = stored
		}
		p.stored.max(sr.mx.set, int64(stored))
		for _, c := range sr.cons {
			var lag uint64
			if !c.finished && released > c.position {
				lag = released - c.position
			}
			p.lag.max(c.mx.set, int64(lag))
		}
	}
	for _, ck := range ckpts {
		done := ck.finished
		for _, l := range ck.logs {
			sealed := false
			if l != nil {
				sealed, _ = l.Sealed()
			}
			done = done && sealed
		}
		if !done {
			p.checkpointAge.max(ck.mx.set, max(now.Sub(ck.last), 0).Seconds())
		}
	}
	for _, pr := range pars {
		var backlog uint64
		if rel := pr.input.Released(); rel > pr.committed {
			backlog = rel - pr.committed
		}
		p.backlog.max(pr.mx.set, int64(backlog))
		p.running.max(pr.mx.set, pr.running)
		var oldest time.Duration
		if !pr.oldest.IsZero() {
			oldest = max(now.Sub(pr.oldest), 0)
		}
		p.oldest.max(pr.mx.set, oldest.Seconds())
	}
}
