package coord

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/nsmeter"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// The coordinator's process instruments (no pipeline labels). These are the
// OpenTelemetry names; the Prometheus endpoint adds the unit and _total
// suffixes (runnel_coordinator_buffered_bytes, runnel_coordinator_hellos_total,
// runnel_store_request_duration_seconds_bucket, ...).
const (
	coordPrefix = names.Product + "_coordinator_"

	// Gauges.
	metricRuns     = coordPrefix + "runs"     // runs held in memory
	metricSessions = coordPrefix + "sessions" // live shim sessions
	metricBuffered = coordPrefix + "buffered" // bytes received, not yet durable
	metricMembers  = coordPrefix + "members"  // coordinator replicas in the membership
	// The memory budget (budget.go): what the runs may reserve, what they
	// do, and the runs that wait for room.
	metricBudget      = coordPrefix + "run_memory_budget"
	metricReserved    = coordPrefix + "run_memory_reserved"
	metricLent        = coordPrefix + "run_memory_lent"
	metricRunsWaiting = coordPrefix + "runs_waiting"
	// metricCacheBytes is the size of the objects the segment cache keeps.
	metricCacheBytes = coordPrefix + "segment_cache"

	// Counters.
	metricHellos         = coordPrefix + "hellos"          // by outcome
	metricRedirects      = coordPrefix + "redirects"       // HELLOs answered REDIRECT
	metricDeletedObjects = coordPrefix + "deleted_objects" // by reason
	metricDeletedBytes   = coordPrefix + "deleted"         // bytes, by reason
	// metricDeletionsDropped counts the deletion jobs dropped, by reason:
	// because the deleter's queue was full, or because the job's guard
	// refused it when it ran (the condition it was decided under, such as
	// the trim gate, no longer held).
	metricDeletionsDropped = coordPrefix + "deletions_dropped"
	// metricCacheRequests counts the segment cache's Gets by result: hit
	// (served without a fetch of its own) or miss (it fetched from the
	// store).
	metricCacheRequests = coordPrefix + "segment_cache_requests"
	// metricRetentionRuns counts the runs the retention sweeps acted on, by
	// result: deleted, refused (due, and not deleted because its Run is
	// not terminal or this process holds it), adopted or error.
	metricRetentionRuns = coordPrefix + "retention_runs"

	// Histograms (seconds). The store histogram counts every call of the
	// object store by op and outcome. A listing is counted once per page
	// plus once for the whole: under objstore.Bounded each page is its own
	// inner call, and the observer sits inside the bound (a ListDirs is
	// counted once per page only). A DeleteMany is counted once per
	// request of at most 1000 keys, as op "delete_many"; on a store without
	// bulk deletion (the client's single-delete fallback) each key is one
	// request, counted as op "delete". The write
	// histograms time a segment of a stream or a part of a parallel node's
	// batch from the first attempt to durable, retries included.
	metricStoreRequests = names.Product + "_store_request_duration"
	metricSegmentWrite  = coordPrefix + "segment_write_duration"
	metricPartWrite     = coordPrefix + "part_write_duration"
)

// Attribute keys and values.
const (
	attrOp      = "op"
	attrOutcome = "outcome"
	attrReason  = "reason"
	attrResult  = "result"

	// Results of the retention sweeps for a run.
	retentionDeleted = "deleted"
	retentionRefused = "refused"
	retentionAdopted = "adopted"
	retentionKept    = "kept"
	retentionError   = "error"

	// Results of a segment cache request.
	resultHit  = "hit"
	resultMiss = "miss"

	// Outcomes of a HELLO: a session was established; answered REDIRECT;
	// answered with an error the shim retries; refused for good.
	helloAccepted   = "accepted"
	helloRedirected = "redirected"
	helloRetry      = "retry"
	helloRefused    = "refused"

	// Outcomes of a store call.
	outcomeOK       = "ok"
	outcomeNotFound = "not_found"
	outcomeExists   = "exists"
	outcomeTimeout  = "timeout"
	outcomeError    = "error"

	// Reasons objects are deleted: the parts of a losing execution of a
	// parallel node's batch; segments of dead epochs; old checkpoints;
	// consumed input trimmed; the objects of a run whose retention has
	// passed; log chunks of the run history once merged.
	reasonLoser      = "loser"
	reasonEpoch      = "epoch"
	reasonCheckpoint = "checkpoint"
	reasonTrim       = "trim"
	reasonRetention  = "retention"
	reasonHistory    = "history"

	// ReasonQueue is the reason of the objects of a queue whose Queue is
	// gone, which the queue sweeps delete through DeleteGuarded.
	ReasonQueue = "queue"
)

const (
	unitSeconds = "s"
	unitBytes   = "By"
)

// durationBuckets are the histogram boundaries in seconds, from a fast
// store call to the 60 s bound of a whole one.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

// Metrics holds the coordinator's instruments; a nil *Metrics records
// nothing. Its gauges read the Server it is given in Config (New attaches
// it) and the membership size ObserveMembers registers; a scrape takes the
// server's locks only briefly and never waits on the store or a session.
// The series of streams, nodes and parallel nodes are in metrics_run.go.
type Metrics struct {
	// runLabel adds the label run to the series of streams, nodes and
	// parallel nodes (--metrics-run-label); process series never carry it.
	runLabel bool

	hellos, redirects            metric.Int64Counter
	deletedObjects, deletedBytes metric.Int64Counter
	deletionsDropped             metric.Int64Counter
	cacheRequests                metric.Int64Counter
	retentionRuns                metric.Int64Counter
	historyDropped               metric.Int64Counter
	cacheBytes                   atomic.Int64 // as the segment cache last reported
	store, segment, part         metric.Float64Histogram

	// The instruments labelled with a namespace, a set per namespace on
	// that namespace's meter (metrics_run.go).
	meters *nsmeter.Meters
	nsMu   sync.Mutex
	ns     map[string]*nsInstruments
	ext    *extMetrics // extension metric names of each node (stats.go)

	srv     atomic.Pointer[Server]
	members atomic.Pointer[func() int]

	// now is the clock of the items gauge's staleness (queueStale); tests
	// replace it before the first QueueItems.
	now func() time.Time
}

// NewMetrics creates the coordinator's instruments on meters of mp: the
// process's own on the scope names.MeterScopeProcess, and those labelled
// with a namespace on a meter per namespace (nsmeter), when a run of the
// namespace is first held.
func NewMetrics(mp metric.MeterProvider, runLabel bool) (*Metrics, error) {
	m := mp.Meter(names.MeterScopeProcess)
	x := &Metrics{runLabel: runLabel, meters: nsmeter.New(mp), ns: map[string]*nsInstruments{}, ext: newExtMetrics(),
		now: time.Now}
	var errs []error
	counter := func(name, unit, desc string) metric.Int64Counter {
		c, err := m.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(desc))
		errs = append(errs, err)
		return c
	}
	histogram := func(name, desc string) metric.Float64Histogram {
		h, err := m.Float64Histogram(name, metric.WithUnit(unitSeconds), metric.WithDescription(desc),
			metric.WithExplicitBucketBoundaries(durationBuckets...))
		errs = append(errs, err)
		return h
	}
	gauge := func(name, unit, desc string) metric.Int64ObservableGauge {
		g, err := m.Int64ObservableGauge(name, metric.WithUnit(unit), metric.WithDescription(desc))
		errs = append(errs, err)
		return g
	}
	x.hellos = counter(metricHellos, "", "HELLOs answered, by outcome (accepted, redirected, retry, refused)")
	x.redirects = counter(metricRedirects, "", "HELLOs answered REDIRECT to the replica that owns the run")
	x.deletedObjects = counter(metricDeletedObjects, "", "objects deleted from the object store, by reason")
	x.deletedBytes = counter(metricDeletedBytes, unitBytes, "bytes of the objects deleted from the object store, by reason")
	x.deletionsDropped = counter(metricDeletionsDropped, "", "deletion jobs dropped because the deleter's queue was full or because the condition they were decided under no longer held when they ran, by reason; what they would have deleted is found again by the next pass")
	x.cacheRequests = counter(metricCacheRequests, "", "segment cache requests by result: hit (served without a fetch of its own) or miss (fetched from the object store)")
	x.retentionRuns = counter(metricRetentionRuns, "", "runs the retention sweeps acted on, by result: deleted (every object of the run), refused (due, and kept because its Run is not in a terminal phase or this coordinator holds it) adopted (a run directory nobody reported got its ended object), kept (an ended object that does not say its spec set afterEnd, written before that was recorded, was filed under the kept hour; or an explicit one whose terminal Run records no deleteAfter) or error (a run whose ended object could not be read or whose objects could not be deleted; the next pass tries again)")
	x.historyDropped = counter(names.HistoryDroppedMetric, "", "log and sample chunks of the run history dropped, by kind (log, sample): the coordinator's history queue was full, the chunk was invalid, or its write failed after its retries")
	x.store = histogram(metricStoreRequests, "object store calls by op and outcome; a listing counts once per page plus once; a bulk deletion of up to 1000 keys is one delete_many, and on a store without bulk deletion each key is one delete")
	x.segment = histogram(metricSegmentWrite, "time to make a stream segment durable, retries included")
	x.part = histogram(metricPartWrite, "time to make a part of a parallel node's batch output durable, retries included")
	runs := gauge(metricRuns, "", "runs held in memory")
	sessions := gauge(metricSessions, "", "live shim sessions")
	buffered := gauge(metricBuffered, unitBytes, "bytes received from producers and not yet durable")
	members := gauge(metricMembers, "", "coordinator replicas in this replica's view of the membership")
	budget := gauge(metricBudget, unitBytes, "memory the runs held at once may reserve; 0 without a --memory-limit")
	reserved := gauge(metricReserved, unitBytes, "memory the runs held in memory reserve; above the budget only for one run larger than it, held alone")
	lent := gauge(metricLent, unitBytes, "memory of the budget that no run reserves and busy streams and readers use now; they give it back when a run or a replica waits for it")
	waiting := gauge(metricRunsWaiting, "", "runs not loaded because the memory budget has no room for them")
	cacheBytes := gauge(metricCacheBytes, unitBytes, "bytes of the objects the segment cache keeps; the newest segment of each stream, and the segment or part each reader reads, are kept even when they have left the cache, and are then not counted")
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	_, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		if s := x.srv.Load(); s != nil {
			g := s.gauges()
			o.ObserveInt64(runs, int64(g.runs))
			o.ObserveInt64(sessions, int64(g.sessions))
			o.ObserveInt64(buffered, g.buffered)
			o.ObserveInt64(budget, g.budget)
			o.ObserveInt64(reserved, g.reserved)
			o.ObserveInt64(lent, g.lent)
			o.ObserveInt64(waiting, int64(g.waiting))
		}
		if f := x.members.Load(); f != nil {
			o.ObserveInt64(members, int64((*f)()))
		}
		o.ObserveInt64(cacheBytes, x.cacheBytes.Load())
		return nil
	}, runs, sessions, buffered, members, budget, reserved, lent, waiting, cacheBytes)
	if err != nil {
		return nil, err
	}
	return x, nil
}

// ObserveMembers makes the membership gauge report f, which is called at
// every collection and must not block.
func (m *Metrics) ObserveMembers(f func() int) {
	if m == nil || f == nil {
		return
	}
	m.members.Store(&f)
}

// attach makes the gauges read s.
func (m *Metrics) attach(s *Server) {
	if m == nil || s == nil {
		return
	}
	m.srv.Store(s)
}

// CacheHit counts a segment cache request served without a fetch of its
// own (segcache.Observer).
func (m *Metrics) CacheHit() { m.cacheRequest(resultHit) }

// CacheMiss counts a segment cache request that fetched from the store.
func (m *Metrics) CacheMiss() { m.cacheRequest(resultMiss) }

// CacheBytes makes the segment cache gauge report n.
func (m *Metrics) CacheBytes(n int64) {
	if m == nil {
		return
	}
	m.cacheBytes.Store(n)
}

func (m *Metrics) cacheRequest(result string) {
	if m == nil {
		return
	}
	m.cacheRequests.Add(context.Background(), 1, metric.WithAttributes(attribute.String(attrResult, result)))
}

// The results of a push that QueuePush counts.
const (
	pushCreated = "created"
	pushExists  = "exists"
)

// queueOpts is the measurement option of namespace and queue, plus kv.
func queueOpts(namespace, q string, kv ...attribute.KeyValue) metric.MeasurementOption {
	all := append([]attribute.KeyValue{attribute.String(attrNamespace, namespace), attribute.String(attrQueue, q)}, kv...)
	return metric.WithAttributes(all...)
}

// forQueue returns the queue instruments of namespace; nil on a nil
// *Metrics or when they cannot be created.
func (m *Metrics) forQueue(namespace string) *queueInstruments {
	if m == nil {
		return nil
	}
	if n := m.forNamespace(namespace); n != nil {
		return n.queue
	}
	return nil
}

// QueuePush counts n items of a push to queue q of namespace answered
// result; only created and exists are counted.
func (m *Metrics) QueuePush(namespace, q, result string, n int) {
	if n <= 0 || (result != pushCreated && result != pushExists) {
		return
	}
	if i := m.forQueue(namespace); i != nil {
		i.pushes.Add(context.Background(), int64(n), queueOpts(namespace, q, attribute.String(attrResult, result)))
	}
}

// QueueRefused counts a request of the queue API refused as busy.
func (m *Metrics) QueueRefused(namespace, q string) {
	if i := m.forQueue(namespace); i != nil {
		i.refused.Add(context.Background(), 1, queueOpts(namespace, q))
	}
}

// QueueAttempt counts an attempt of an item of q that ended with o.
func (m *Metrics) QueueAttempt(namespace, q string, o queue.Outcome) {
	if i := m.forQueue(namespace); i != nil {
		i.attempts.Add(context.Background(), 1, queueOpts(namespace, q, attribute.String(attrOutcome, string(o))))
	}
}

// QueueStarted records d, the time from an item's push to its first start.
func (m *Metrics) QueueStarted(namespace, q string, d time.Duration) {
	if i := m.forQueue(namespace); i != nil {
		i.startDelay.Record(context.Background(), max(d, 0).Seconds(), queueOpts(namespace, q))
	}
}

// QueueItems makes the items gauge of q report s, until the next call,
// QueueGone, or queueStale without another call.
func (m *Metrics) QueueItems(namespace, q string, s queue.Stats) {
	if i := m.forQueue(namespace); i != nil {
		i.mu.Lock()
		i.stats[q] = queueStats{stats: s, fed: m.now()}
		i.mu.Unlock()
	}
}

// QueueGone forgets q: its items gauge has no series any more. It creates
// no instruments for a namespace that has none.
func (m *Metrics) QueueGone(namespace, q string) {
	if m == nil {
		return
	}
	m.nsMu.Lock()
	n := m.ns[namespace]
	m.nsMu.Unlock()
	if n != nil && n.queue != nil {
		i := n.queue
		i.mu.Lock()
		delete(i.stats, q)
		i.mu.Unlock()
	}
}

// ObserveStore records one object store call (objstore.Observer).
func (m *Metrics) ObserveStore(op string, d time.Duration, err error) {
	if m == nil {
		return
	}
	m.store.Record(context.Background(), d.Seconds(),
		metric.WithAttributes(attribute.String(attrOp, op), attribute.String(attrOutcome, storeOutcome(err))))
}

func storeOutcome(err error) string {
	switch {
	case err == nil:
		return outcomeOK
	case errors.Is(err, objstore.ErrNotFound):
		return outcomeNotFound
	case errors.Is(err, objstore.ErrExists):
		return outcomeExists
	case errors.Is(err, objstore.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		// The observer sits inside objstore.Bounded, so a call its bound cut
		// short ends with the context's deadline, not yet ErrTimeout.
		return outcomeTimeout
	default:
		return outcomeError
	}
}

// hello records how a HELLO was answered: nil (or a nil *wire.ErrorMsg)
// when a session was established, a *wire.Redirect, or a *wire.ErrorMsg.
func (m *Metrics) hello(answer any) {
	if m == nil {
		return
	}
	outcome := helloAccepted
	switch a := answer.(type) {
	case *wire.Redirect:
		outcome = helloRedirected
		m.redirects.Add(context.Background(), 1)
	case *wire.ErrorMsg:
		switch {
		case a == nil:
		case refusedForGood(a.Kind):
			outcome = helloRefused
		default:
			outcome = helloRetry
		}
	}
	m.hellos.Add(context.Background(), 1, metric.WithAttributes(attribute.String(attrOutcome, outcome)))
}

// refusedForGood reports whether an ERROR of kind makes the shim exit
// rather than reconnect.
func refusedForGood(kind string) bool {
	switch kind {
	case wire.KindAuth, wire.KindProtocol, wire.KindBadControl, wire.KindSuperseded, wire.KindLost:
		return true
	}
	return false
}

// segmentWritten records the write of a stream segment
// (stream.Options.SegmentWritten).
func (m *Metrics) segmentWritten(d time.Duration) {
	if m == nil {
		return
	}
	m.segment.Record(context.Background(), d.Seconds())
}

// partWritten records the write of a part of a parallel node's output.
func (m *Metrics) partWritten(d time.Duration) {
	if m == nil {
		return
	}
	m.part.Record(context.Background(), d.Seconds())
}

// deleted records objects deleted for reason, of size bytes in all.
func (m *Metrics) deleted(reason string, objects, bytes int64) {
	if m == nil {
		return
	}
	attrs := metric.WithAttributes(attribute.String(attrReason, reason))
	m.deletedObjects.Add(context.Background(), objects, attrs)
	m.deletedBytes.Add(context.Background(), bytes, attrs)
}

// retentionRun counts a run the retention sweeps acted on, by result.
func (m *Metrics) retentionRun(result string) {
	if m == nil {
		return
	}
	m.retentionRuns.Add(context.Background(), 1, metric.WithAttributes(attribute.String(attrResult, result)))
}

// deletionDropped counts a deletion job for reason dropped by the deleter.
func (m *Metrics) deletionDropped(reason string) {
	if m == nil {
		return
	}
	m.deletionsDropped.Add(context.Background(), 1, metric.WithAttributes(attribute.String(attrReason, reason)))
}

// historyDroppedChunk counts a history chunk of kind (log, sample) dropped.
func (m *Metrics) historyDroppedChunk(kind string) {
	if m == nil {
		return
	}
	m.historyDropped.Add(context.Background(), 1, metric.WithAttributes(attribute.String(names.MetricLabelKind, kind)))
}

// processGauges are the values of the gauges that read the server.
type processGauges struct {
	runs, sessions, waiting          int
	buffered, budget, reserved, lent int64
}

// gauges reads the server's gauges. Server.mu, each runState.mu and each
// log's or execution's lock are taken one at a time and briefly; none is
// held across a store call.
func (s *Server) gauges() processGauges {
	s.mu.Lock()
	g := processGauges{runs: len(s.runs), sessions: len(s.sessions), budget: s.budget.total}
	g.reserved, g.waiting = s.budget.read(s.cfg.Segment.Now())
	g.lent = s.budget.lentNow()
	runs := make([]*runState, 0, len(s.runs))
	for _, r := range s.runs {
		runs = append(runs, r)
	}
	s.mu.Unlock()
	for _, r := range runs {
		g.buffered += r.buffered()
	}
	return g
}

// buffered is the bytes the run's producers have sent that are not durable
// yet: buffered in its logs and in its parallel nodes' executions.
func (r *runState) buffered() int64 {
	var (
		logs []*stream.Log
		exs  []*execution
	)
	r.mu.Lock()
	for _, n := range r.nodes {
		for _, st := range n.outputs {
			if st.log != nil {
				logs = append(logs, st.log)
			}
		}
		if p := n.par; p != nil {
			for _, set := range p.flushers {
				for ex := range set {
					exs = append(exs, ex)
				}
			}
		}
	}
	r.mu.Unlock()
	var n int64
	for _, l := range logs {
		n += int64(l.Buffered())
	}
	for _, ex := range exs {
		ex.mu.Lock()
		for _, pb := range ex.ports {
			n += int64(len(pb.buf))
		}
		ex.mu.Unlock()
	}
	return n
}

// countDeletes is a Store that records every successful Delete, and every
// key of a successful request of a DeleteMany, as deleted for reason, with the size the
// listings before it gave the key (0 bytes when none did).
type countDeletes struct {
	objstore.Store
	m      *Metrics
	reason string

	mu    sync.Mutex
	sizes map[string]int64
}

func (c *countDeletes) note(objs []objstore.ObjectInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sizes == nil {
		c.sizes = map[string]int64{}
	}
	for _, o := range objs {
		c.sizes[o.Key] = o.Size
	}
}

func (c *countDeletes) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	objs, err := c.Store.List(ctx, prefix)
	c.note(objs)
	return objs, err
}

func (c *countDeletes) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	return c.Store.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		c.note(page)
		return fn(page)
	})
}

func (c *countDeletes) Delete(ctx context.Context, key string) error {
	if err := c.Store.Delete(ctx, key); err != nil {
		return err
	}
	c.mu.Lock()
	size := c.sizes[key]
	delete(c.sizes, key)
	c.mu.Unlock()
	c.m.deleted(c.reason, 1, size)
	return nil
}

// DeleteMany makes one request of the store per group of at most
// objstore.DeleteManyBatch keys, so that each group that succeeds is
// counted even when a later one fails. Not counted: the keys a failed
// group did delete before its error (a partial failure inside one
// request, or the keys deleted one by one before a single delete failed).
func (c *countDeletes) DeleteMany(ctx context.Context, keys []string) error {
	for len(keys) > 0 {
		group := keys[:min(len(keys), objstore.DeleteManyBatch)]
		keys = keys[len(group):]
		if err := c.Store.DeleteMany(ctx, group); err != nil {
			return err
		}
		c.mu.Lock()
		var size int64
		for _, k := range group {
			size += c.sizes[k]
			delete(c.sizes, k)
		}
		c.mu.Unlock()
		c.m.deleted(c.reason, int64(len(group)), size)
	}
	return nil
}
