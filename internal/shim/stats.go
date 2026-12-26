package shim

import (
	"math"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// What only the shim knows reaches the coordinator in STATS frames, sent
// only to a coordinator whose HELLO_ACK lists names.FeatureStats: the bytes
// a replay node discarded while regenerating its released output, and the
// program's metric control messages, counters summed and gauges at their
// last value. A STATS is sent at most every statsInterval while there is
// something to report, and once when the session ends in order: before the
// EOSes of an ordinary node, before the closing ERROR of an attempt that
// stops or fails once its output is delivered, and before a replica closes
// its session (FINISH, a stop, ExitReplace). A shim killed outright sends
// nothing more: what it gathered since its last STATS is lost.

const (
	// statsInterval is the least time between two STATS of the timer.
	statsInterval = 10 * time.Second
	// maxStatsNames bounds the names the aggregate holds between two STATS;
	// the messages of further names are dropped and counted.
	maxStatsNames = 256
)

// statsAgg is what the shim has gathered since its last STATS. It is owned
// by the event loop.
type statsAgg struct {
	idx     map[string]int // reduced name → index in metrics
	metrics []wire.ExtMetric
	// dropped counts the metric messages not kept: no usable name, kind or
	// value, a negative counter, a counter whose sum would overflow, a name
	// of the other kind, or a name beyond maxStatsNames. It is reported as the counter names.ExtDroppedName.
	dropped uint64
	// replayed is the replayed bytes reported so far.
	replayed uint64
}

// add takes one metric control message.
func (a *statsAgg) add(c Control) {
	m := c.metric
	if !m.ok || (m.kind == names.ExtCounter && m.value < 0) {
		a.dropped++
		return
	}
	i, ok := a.idx[string(m.name)] // a name as written is usually its reduced name
	if !ok {
		name := wire.ExtName(string(m.name))
		if name == "" || name == names.ExtDroppedName {
			a.dropped++
			return
		}
		if i, ok = a.idx[name]; !ok {
			if len(a.metrics) >= maxStatsNames {
				a.dropped++
				return
			}
			if a.idx == nil {
				a.idx = map[string]int{}
			}
			a.idx[name] = len(a.metrics)
			a.metrics = append(a.metrics, wire.ExtMetric{Name: name, Kind: m.kind, Value: m.value})
			return
		}
	}
	e := &a.metrics[i]
	switch {
	case e.Kind != m.kind:
		a.dropped++
	case m.kind == names.ExtCounter:
		// Two finite values can sum to +Inf, which no frame can carry: such
		// a message is dropped and counted, and the sum so far is kept.
		if v := e.Value + m.value; !math.IsInf(v, 0) && !math.IsNaN(v) {
			e.Value = v
		} else {
			a.dropped++
		}
	default:
		e.Value = m.value
	}
}

// take returns what is to be reported, given the replayed bytes so far, and
// starts afresh; nil when there is nothing to report.
func (a *statsAgg) take(replayed uint64) *wire.Stats {
	st := &wire.Stats{Metrics: a.metrics}
	if replayed > a.replayed {
		st.Replayed = replayed - a.replayed
	}
	if a.dropped > 0 {
		st.Metrics = append(st.Metrics, wire.ExtMetric{Name: names.ExtDroppedName, Kind: names.ExtCounter, Value: float64(a.dropped)})
	}
	if st.Replayed == 0 && len(st.Metrics) == 0 {
		return nil
	}
	a.replayed = max(a.replayed, replayed)
	a.metrics, a.idx, a.dropped = nil, nil, 0
	return st
}

// onMetric adds a metric control message to the aggregate.
func (s *shim) onMetric(ev stderrLine) {
	if ev.isCtl && ev.ctl.Kind == KindMetric {
		s.stats.add(ev.ctl)
	}
}

// replayedTotal is the bytes the node's ports have discarded while
// replaying (replay mode; a replica never replays).
func (s *shim) replayedTotal() uint64 {
	var n uint64
	for _, p := range s.ports {
		if p.sup != nil {
			n += p.sup.Suppressed()
		}
	}
	return n
}

// statsTick sends a STATS once statsInterval has passed since the last one
// (or since the first connection) and there is something to report.
func (s *shim) statsTick() {
	if s.o.now().Sub(s.statsLast) >= statsInterval {
		s.sendStats()
	}
}

// sendStats sends a STATS on the live connection if its coordinator
// listed names.FeatureStats and there is something to report.
func (s *shim) sendStats() {
	if s.conn == nil || !s.statsOn {
		return
	}
	s.statsLast = s.o.now()
	if st := s.stats.take(s.replayedTotal()); st != nil {
		s.conn.send(st)
	}
}
