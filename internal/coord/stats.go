package coord

import (
	"context"
	"math"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// A shim whose HELLO_ACK lists names.FeatureStats reports in STATS frames
// what only it knows: the bytes it discarded while replaying, and its
// program's metric messages (extension metrics). A STATS is accepted in
// every state of every session, a replica's included, and never touches a
// stream or a lease: it only adds to the node's series.
//
// No instrument is named after what a pod sends. Extension counters add to
// names.ExtCounterMetric, gauges set names.ExtGaugeMetric, each with the
// node's labels plus names.LabelExtName (the reduced name); values that
// cannot be kept add to names.ExtDroppedMetric. A tenant's input can thus
// only touch its own nodes' series: a name's kind in one node means nothing
// to another, and the only bound is each node's names.MaxExtMetricNames.

const (
	// maxStatsBytes bounds a STATS frame's payload; a larger one is a
	// protocol error.
	maxStatsBytes = 64 << 10
	// More than maxStatsInWindow STATS of one session within statsWindow is
	// a protocol error (the shim sends one every 10 s at most, and one more
	// when its session ends).
	maxStatsInWindow = 5
	statsWindow      = 10 * time.Second

	// metricNodeReplayed counts the bytes a replay node's shims discarded
	// while regenerating released output (runnel_node_replayed_bytes_total).
	metricNodeReplayed = names.Product + "_node_replayed"
)

// statsRate is the arrival times of a session's latest STATS frames.
// Reader goroutine only.
type statsRate struct {
	at [maxStatsInWindow]time.Time
	n  int // frames seen
}

// allow records a STATS at now and reports whether no more than
// maxStatsInWindow arrived within statsWindow up to it.
func (r *statsRate) allow(now time.Time) bool {
	i := r.n % maxStatsInWindow
	oldest := r.at[i] // the frame maxStatsInWindow before this one
	r.at[i] = now
	r.n++
	return r.n <= maxStatsInWindow || now.Sub(oldest) >= statsWindow
}

// onStats acts on a STATS frame of the session.
func (s *session) onStats(f wire.Frame) *wire.ErrorMsg {
	if len(f.Payload) > maxStatsBytes {
		return errMsg(wire.KindProtocol, "STATS of %d bytes; at most %d", len(f.Payload), maxStatsBytes)
	}
	if !s.statsRate.allow(s.srv.cfg.Segment.Now()) {
		return errMsg(wire.KindProtocol, "more than %d STATS within %v", maxStatsInWindow, statsWindow)
	}
	m, err := wire.Decode(f)
	if err != nil {
		return errMsg(wire.KindProtocol, "%v", err)
	}
	st := m.(*wire.Stats)
	s.node.mx.stats(st)
	s.srv.programStats(s.run.key, s.node.spec.ID, st)
	return nil
}

// extMetrics holds the names each node uses, which only serve its bound;
// the instruments are its namespace's (nsInstruments).
type extMetrics struct {
	mu sync.Mutex
	// nodes is the names of each (namespace, pipeline, node) of the runs
	// held in memory that has reported a metric; an entry goes when no run
	// holding it is left. A counter is added to at its event, so forgetting
	// a name never lowers it.
	nodes map[extNodeKey]*extNode
	// seq orders gauge values: the last one reported is the one shown.
	seq uint64
}

type extNodeKey struct{ namespace, pipeline, node string }

// extNode is the names of one node, shared by the runs of its pipeline
// held in memory (refs). A counter and a gauge of a name are one name.
type extNode struct {
	refs  int
	names map[string]bool
}

func newExtMetrics() *extMetrics {
	return &extMetrics{nodes: map[extNodeKey]*extNode{}}
}

// nodeExt is one run's node's hold on its entry of extMetrics.nodes, taken
// at its first metric and given up when the run is dropped, and the names
// the run's node has reported. Guarded by extMetrics.mu.
type nodeExt struct {
	key      extNodeKey
	held     *extNode
	released bool
	names    map[string]*extName
}

// extName is one name of a run's node: its label set, and its gauge.
type extName struct {
	set      attribute.Set
	add      []metric.AddOption
	gauge    float64
	gaugeSeq uint64 // 0: no gauge reported
}

// namesLocked returns the names of the node, taking a hold on them at the
// first call; nil once the run was dropped. x.mu is held.
func (x *extMetrics) namesLocked(e *nodeExt) *extNode {
	if e.held != nil || e.released {
		return e.held
	}
	n := x.nodes[e.key]
	if n == nil {
		n = &extNode{names: map[string]bool{}}
		x.nodes[e.key] = n
	}
	n.refs++
	e.held = n
	return n
}

// release gives up e's hold; the node's names are forgotten when no run
// holds them.
func (x *extMetrics) release(e *nodeExt) {
	x.mu.Lock()
	defer x.mu.Unlock()
	e.released = true
	if n := e.held; n != nil {
		e.held = nil
		if n.refs--; n.refs == 0 {
			delete(x.nodes, e.key)
		}
	}
}

// nameLocked returns the run's node's entry for name, taking one of the
// node's names if it has fewer than names.MaxExtMetricNames; nil when the
// value is to be dropped. After the run was dropped only names it already
// has are kept. x.mu is held.
func (x *extMetrics) nameLocked(nx *nodeMx, name string) *extName {
	e := nx.ext
	if en := e.names[name]; en != nil {
		return en
	}
	n := x.namesLocked(e)
	if n == nil {
		return nil
	}
	if !n.names[name] {
		if len(n.names) >= names.MaxExtMetricNames {
			return nil
		}
		n.names[name] = true
	}
	kv := append(nx.set.ToSlice(), attribute.String(names.LabelExtName, name))
	set := attribute.NewSet(kv...)
	en := &extName{set: set, add: addOpts(set)}
	if e.names == nil {
		e.names = map[string]*extName{}
	}
	e.names[name] = en
	return en
}

// stats adds what a STATS reports to the node's series. extMetrics.mu is
// taken once for the frame.
func (x *nodeMx) stats(st *wire.Stats) {
	if x == nil {
		return
	}
	ext := x.m.ext
	ctx := context.Background()
	if st.Replayed > 0 {
		x.i.replayed.Add(ctx, int64(min(st.Replayed, math.MaxInt64)), x.add...)
	}
	type add struct {
		en *extName
		v  float64
	}
	var (
		dropped float64
		adds    []add
	)
	ext.mu.Lock()
	for _, m := range st.Metrics {
		v := m.Value
		name := wire.ExtName(m.Name)
		switch {
		case math.IsNaN(v) || math.IsInf(v, 0) || name == "":
			dropped++
			continue
		case m.Kind == names.ExtCounter && v < 0:
			dropped++
			continue
		case m.Kind == names.ExtCounter && name == names.ExtDroppedName:
			dropped += v // what the shim dropped itself
			continue
		case m.Kind != names.ExtCounter && m.Kind != names.ExtGauge:
			dropped++
			continue
		}
		en := ext.nameLocked(x, name)
		switch {
		case en == nil:
			dropped++
		case m.Kind == names.ExtGauge:
			ext.seq++
			en.gauge, en.gaugeSeq = v, ext.seq
		default:
			adds = append(adds, add{en, v})
		}
	}
	ext.mu.Unlock()
	for _, a := range adds {
		x.i.extCounter.Add(ctx, a.v, a.en.add...)
	}
	if dropped > 0 {
		x.i.extDropped.Add(ctx, dropped, x.add...)
	}
}

// releaseExt gives up the node's hold on its extension metric names; the
// run is dropped.
func (x *nodeMx) releaseExt() {
	if x == nil {
		return
	}
	x.m.ext.release(x.ext)
}

// latestPoint is a gauge's value for one label set and when it was
// reported.
type latestPoint struct {
	set attribute.Set
	v   float64
	seq uint64
}

// latestPoints are a gauge's values by label set, the last reported.
type latestPoints map[attribute.Distinct]*latestPoint

func (p *latestPoints) latest(set attribute.Set, v float64, seq uint64) {
	if *p == nil {
		*p = latestPoints{}
	}
	if q := (*p)[set.Equivalent()]; q != nil {
		if seq > q.seq {
			q.v, q.seq = v, seq
		}
		return
	}
	(*p)[set.Equivalent()] = &latestPoint{set: set, v: v, seq: seq}
}

// observeExt adds the gauges the run's node has reported to p.
func (x *nodeMx) observeExt(p *latestPoints) {
	if x == nil {
		return
	}
	x.m.ext.mu.Lock()
	defer x.m.ext.mu.Unlock()
	for _, en := range x.ext.names {
		if en.gaugeSeq != 0 {
			p.latest(en.set, en.gauge, en.gaugeSeq)
		}
	}
}
