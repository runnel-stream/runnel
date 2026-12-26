package operator

import (
	"sync"

	"k8s.io/apimachinery/pkg/types"
)

// nsSlots bounds the sends in flight per namespace, so that one tenant
// whose receivers never answer cannot hold the sends of others. Taking
// slots never waits. A caller that gets fewer than it wants may park
// itself (acquireOrPark): it is woken, one per freed slot and in the
// order parked, by release or next, which the caller then requeues. The
// taking, the parking and the waking happen under one lock, so a slot
// freed between a failed take and the park cannot be missed.
type nsSlots struct {
	mu sync.Mutex
	ns map[string]*nsState
}

// nsState is one namespace's slots taken and callers parked; dropped
// when both are empty.
type nsState struct {
	used int
	// order holds the parked callers in order; parked says who is parked
	// now (order may hold callers that left, skipped when popped).
	order  []types.NamespacedName
	parked map[types.NamespacedName]bool
}

func (s *nsSlots) state(namespace string) *nsState {
	if s.ns == nil {
		s.ns = map[string]*nsState{}
	}
	st := s.ns[namespace]
	if st == nil {
		st = &nsState{parked: map[types.NamespacedName]bool{}}
		s.ns[namespace] = st
	}
	return st
}

// tidy drops namespace's state when nothing is held or parked, and
// compacts order when it is mostly callers that left.
func (s *nsSlots) tidy(namespace string) {
	st := s.ns[namespace]
	if st == nil {
		return
	}
	if st.used <= 0 && len(st.parked) == 0 {
		delete(s.ns, namespace)
		return
	}
	if len(st.order) > 2*len(st.parked)+16 {
		kept := st.order[:0]
		seen := map[types.NamespacedName]bool{}
		for _, w := range st.order {
			if st.parked[w] && !seen[w] {
				kept = append(kept, w)
				seen[w] = true
			}
		}
		st.order = kept
	}
}

// acquire takes up to want of namespace's limit slots and says how many it
// took (0 to want).
func (s *nsSlots) acquire(namespace string, want, limit int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.take(namespace, want, limit)
	s.tidy(namespace)
	return n
}

func (s *nsSlots) take(namespace string, want, limit int) int {
	st := s.state(namespace)
	n := min(want, limit-st.used)
	if n <= 0 {
		return 0
	}
	st.used += n
	return n
}

// acquireOrPark is acquire; when it takes fewer than want, w is parked
// (once: a caller parked already keeps its place), and when it takes all
// it wants, w leaves the list.
func (s *nsSlots) acquireOrPark(namespace string, want, limit int, w types.NamespacedName) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.take(namespace, want, limit)
	st := s.ns[namespace]
	switch {
	case n < want && !st.parked[w]:
		st.parked[w] = true
		st.order = append(st.order, w)
	case n == want:
		delete(st.parked, w)
	}
	s.tidy(namespace)
	return n
}

// release gives back n slots of namespace and pops the first parked
// caller, if any, for the caller to requeue.
func (s *nsSlots) release(namespace string, n int) (types.NamespacedName, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.state(namespace)
	st.used = max(st.used-n, 0)
	w, ok := s.pop(st)
	s.tidy(namespace)
	return w, ok
}

// next pops the first parked caller of namespace while one of its limit
// slots is free: a pass that took fewer slots than were free (it had
// fewer due entries, or its Run is gone) hands the wake on.
func (s *nsSlots) next(namespace string, limit int) (types.NamespacedName, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.ns[namespace]
	if st == nil || st.used >= limit {
		return types.NamespacedName{}, false
	}
	w, ok := s.pop(st)
	s.tidy(namespace)
	return w, ok
}

func (s *nsSlots) pop(st *nsState) (types.NamespacedName, bool) {
	for len(st.order) > 0 {
		w := st.order[0]
		st.order = st.order[1:]
		if st.parked[w] {
			delete(st.parked, w)
			return w, true
		}
	}
	return types.NamespacedName{}, false
}

// inFlight is how many slots of namespace are taken.
func (s *nsSlots) inFlight(namespace string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.ns[namespace]; st != nil {
		return st.used
	}
	return 0
}

// parkedCount is how many callers of namespace are parked.
func (s *nsSlots) parkedCount(namespace string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.ns[namespace]; st != nil {
		return len(st.parked)
	}
	return 0
}
