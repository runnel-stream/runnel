package coord

import (
	"maps"
	"math"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// The program metrics of a run (the metric messages its nodes' programs
// write, carried in STATS) are also kept per run and node for the run
// history: counters summed over the node's attempts and replicas, gauges
// their last value, at most names.MaxExtMetricNames names per node, with
// the rules of the extension metrics (stats.go). They are kept by the
// Server, not the runState, so that a run evicted from memory (idle, or
// moved away and back) keeps them when it is loaded again; Release drops
// them, and so does Reassign for a run another replica owns. RunStatus
// reports them in NodeStatus.Metrics. They live in memory only: a
// coordinator that restarts starts them again from zero.

// programNodes is the program metrics of one run: by node, by reduced
// name.
type programNodes map[string]map[string]float64

// programStats adds the metric messages of st, sent by a session of node
// of run k, to the run's program metrics. A run released moments ago is
// left alone: nothing would drop its entry again.
func (s *Server) programStats(k runKey, node string, st *wire.Stats) {
	if len(st.Metrics) == 0 {
		return
	}
	// Checked under progMu: Release marks the run released before it
	// drops the entry, so an entry made here is dropped after.
	s.progMu.Lock()
	defer s.progMu.Unlock()
	s.mu.Lock()
	_, released := s.released[k]
	s.mu.Unlock()
	if released {
		return
	}
	run := s.progs[k]
	if run == nil {
		run = programNodes{}
		s.progs[k] = run
	}
	ms := run[node]
	for _, m := range st.Metrics {
		v, name := m.Value, wire.ExtName(m.Name)
		switch {
		case math.IsNaN(v) || math.IsInf(v, 0) || name == "" || name == names.ExtDroppedName:
			continue
		case m.Kind == names.ExtCounter && v < 0:
			continue
		case m.Kind != names.ExtCounter && m.Kind != names.ExtGauge:
			continue
		}
		if _, ok := ms[name]; !ok && len(ms) >= names.MaxExtMetricNames {
			continue
		}
		if ms == nil {
			ms = map[string]float64{}
			run[node] = ms
		}
		if m.Kind == names.ExtCounter {
			// A name reported as both kinds keeps one value: a counter
			// adds to it, a gauge sets it.
			if sum := ms[name] + v; !math.IsInf(sum, 0) {
				ms[name] = sum
			}
		} else {
			ms[name] = v
		}
	}
}

// programMetrics is a copy of the program metrics of node of run k; nil
// when it has none.
func (s *Server) programMetrics(k runKey, node string) map[string]float64 {
	s.progMu.Lock()
	defer s.progMu.Unlock()
	if ms := s.progs[k][node]; len(ms) > 0 {
		return maps.Clone(ms)
	}
	return nil
}

// dropProgram forgets the program metrics of run k.
func (s *Server) dropProgram(k runKey) {
	s.progMu.Lock()
	defer s.progMu.Unlock()
	delete(s.progs, k)
}

// dropForeignPrograms forgets the program metrics of every run that
// another replica owns (own reports the owner of a run; ok false: not
// known, kept).
func (s *Server) dropForeignPrograms(own func(ns, uid string) (self, ok bool)) {
	s.progMu.Lock()
	defer s.progMu.Unlock()
	for k := range s.progs {
		if self, ok := own(k.ns, k.uid); ok && !self {
			delete(s.progs, k)
		}
	}
}
