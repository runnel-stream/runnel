package bucket

import (
	"context"
	"sync"
	"time"

	"runnel.stream/runnel/internal/queue"
)

const (
	defaultStatsTTL    = 10 * time.Second
	defaultFinishedTTL = 5 * time.Minute
)

// statsMemo keeps the latest counts of each queue, by UID. There is no
// singleflight: callers that miss at once all list, and a slower one may
// write back an older memo; the entries of deleted queues stay until the
// process ends. All accepted at this scale: the counts are hints.
type statsMemo struct {
	mu     sync.Mutex
	queues map[string]*queueCounts
}

// queueCounts are the counts of one queue: the active ones (waiting,
// retrying, running, the oldest waiting) and the finished ones (done,
// failed, dropped), each with when it was counted.
type queueCounts struct {
	active, finished     queue.Stats
	activeAt, finishedAt time.Time
	hasActive, hasFinish bool
}

// Stats counts a queue's items by listing its index directories, loading
// no item: ready/ split by kind (OldestWaiting is the time of its first
// waiting entry), running/ (distinct ids), done/, failed/, dropped/. The
// entries are hints, so a stale one may make a count slightly off. The
// counts are reused for Options.StatsTTL (the active ones) and
// Options.FinishedTTL (the finished ones).
func (s *Store) Stats(ctx context.Context, q queue.Ref) (queue.Stats, error) {
	now := s.o.Now()
	s.stats.mu.Lock()
	var memo queueCounts
	if c := s.stats.queues[q.UID]; c != nil {
		memo = *c
	}
	s.stats.mu.Unlock()

	needActive := !memo.hasActive || now.Sub(memo.activeAt) >= s.o.StatsTTL
	needFinished := !memo.hasFinish || now.Sub(memo.finishedAt) >= s.o.FinishedTTL
	k := s.keys(q)
	if needActive {
		a, err := s.countActive(ctx, k)
		if err != nil {
			return queue.Stats{}, err
		}
		memo.active, memo.activeAt, memo.hasActive = a, now, true
	}
	if needFinished {
		f, err := s.countFinished(ctx, k)
		if err != nil {
			return queue.Stats{}, err
		}
		memo.finished, memo.finishedAt, memo.hasFinish = f, now, true
	}
	if needActive || needFinished {
		s.stats.mu.Lock()
		if s.stats.queues == nil {
			s.stats.queues = map[string]*queueCounts{}
		}
		s.stats.queues[q.UID] = &memo
		s.stats.mu.Unlock()
	}
	st := memo.active
	st.Done, st.Failed, st.Dropped = memo.finished.Done, memo.finished.Failed, memo.finished.Dropped
	return st, nil
}

// countActive counts the entries of ready/, by kind, and the distinct ids
// of running/.
func (s *Store) countActive(ctx context.Context, k queue.Keys) (queue.Stats, error) {
	var st queue.Stats
	objs, err := s.s.List(ctx, k.ReadyDir())
	if err != nil {
		return queue.Stats{}, err
	}
	last := ""
	for _, o := range objs {
		if o.Key == last {
			continue // a listing may show a key twice
		}
		last = o.Key
		at, retry, _, _, _, ok := k.ParseReady(o.Key)
		switch {
		case !ok:
		case retry:
			st.Retrying++
		default:
			if st.Waiting == 0 {
				st.OldestWaiting = at.UTC()
			}
			st.Waiting++
		}
	}
	objs, err = s.s.List(ctx, k.RunningDir())
	if err != nil {
		return queue.Stats{}, err
	}
	ids := map[string]bool{}
	for _, o := range objs {
		if id, _, _, ok := k.ParseRunning(o.Key); ok {
			ids[id] = true
		}
	}
	st.Running = int64(len(ids))
	return st, nil
}

// countFinished counts the entries of done/, failed/ and dropped/.
func (s *Store) countFinished(ctx context.Context, k queue.Keys) (queue.Stats, error) {
	var st queue.Stats
	for _, c := range []struct {
		state queue.State
		n     *int64
	}{{queue.StateDone, &st.Done}, {queue.StateFailed, &st.Failed}, {queue.StateDropped, &st.Dropped}} {
		objs, err := s.s.List(ctx, k.FinalDir(c.state))
		if err != nil {
			return queue.Stats{}, err
		}
		last := ""
		for _, o := range objs {
			if o.Key == last {
				continue
			}
			last = o.Key
			if got, _, _, _, _, ok := k.ParseFinal(o.Key); ok && got == c.state {
				*c.n++
			}
		}
	}
	return st, nil
}
