package bucket

import (
	"context"
	"errors"
	"fmt"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

// maxLease is the most items one Lease starts.
const maxLease = 100

var errNoQueueName = errors.New("queue: a lease needs the queue's name")

// errWalkDone stops the walk of ready/.
var errWalkDone = errors.New("bucket: walk done")

// Lease starts up to limit (at most maxLease) due items, never more than
// maxConcurrent in flight, and reports how many are in flight after it.
// maxConcurrent 0 pauses the queue.
//
// It counts the items in flight from one listing of running/, once per id
// (see inFlight). It then walks ready/ in key order up to the first entry
// not yet due. An entry whose item is not in the state the entry names is
// repaired and skipped; an item found running there (its lease died before
// its running/ entry) takes its slot. A due item is started by the
// conditional create of its next history event: whoever creates it has
// started the attempt, a loser skips the item and counts it in flight; so
// does a create that failed otherwise, as its event may have landed.
// Then the running/ entry is added, and only then the ready/ entry
// deleted.
//
// One item that cannot be read or started is logged and skipped; only the
// listings and the context end the call with an error, and an error after
// some items were started ends the walk without one, so that the attempts
// started are returned (they are in flight either way, and Running lists
// them).
func (s *Store) Lease(ctx context.Context, q queue.Ref, maxConcurrent, limit int) ([]queue.Attempt, int, error) {
	if q.Name == "" {
		return nil, 0, errNoQueueName
	}
	limit = min(limit, maxLease)
	k := s.keys(q)
	inFlight, err := s.inFlight(ctx, k)
	if err != nil {
		return nil, 0, err
	}
	var leased []queue.Attempt
	full := func() bool { return len(leased) >= limit || len(inFlight) >= maxConcurrent }
	if full() {
		return nil, len(inFlight), nil
	}

	now := s.o.Now().UTC()
	dir := k.ReadyDir()
	last := ""
	err = s.s.ListPages(ctx, dir, dir, func(objs []objstore.ObjectInfo) error {
		for _, o := range objs {
			if o.Key <= last {
				continue // a listing may show a key twice
			}
			last = o.Key
			at, _, id, _, _, ok := k.ParseReady(o.Key)
			if !ok {
				continue
			}
			if at.After(now) {
				return errWalkDone
			}
			if a := s.leaseOne(ctx, k, q.Name, id, o.Key, now, inFlight); a != nil {
				leased = append(leased, *a)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if full() {
				return errWalkDone
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, errWalkDone) {
		if len(leased) == 0 {
			return nil, 0, err
		}
		s.o.Logf("queue: lease: walk ended early: %v", err)
	}
	return leased, len(inFlight), nil
}

// inFlight counts the items in flight from one listing of running/: the
// distinct ids of its entries. An entry that outlived its attempt counts
// until someone repairs it (Running, a repeated Finish), which errs on the
// safe side. Only an id with two or more entries (a stale entry beside a
// newer one) is loaded: its entries are repaired, and it stays counted
// unless its history shows it is not running.
func (s *Store) inFlight(ctx context.Context, k queue.Keys) (map[string]bool, error) {
	objs, err := s.s.List(ctx, k.RunningDir())
	if err != nil {
		return nil, err
	}
	entries := map[string][]string{} // id -> its entries
	var order []string               // the ids in key order, so that a walk repeats
	for _, o := range objs {
		id, _, _, ok := k.ParseRunning(o.Key)
		if !ok {
			continue
		}
		if es := entries[id]; len(es) > 0 && es[len(es)-1] == o.Key {
			continue // a listing may show a key twice
		}
		if len(entries[id]) == 0 {
			order = append(order, id)
		}
		entries[id] = append(entries[id], o.Key)
	}

	inFlight := make(map[string]bool, len(entries))
	for _, id := range order {
		es := entries[id]
		inFlight[id] = true
		if len(es) < 2 {
			continue
		}
		if err := s.repairRunning(ctx, k, id, es, inFlight); err != nil {
			return nil, err
		}
	}
	return inFlight, nil
}

// repairRunning loads item id, which has the running/ entries es, in one
// round, repairs those its history does not call for, and leaves it in
// inFlight unless it is not running. Only the context's end is an error.
func (s *Store) repairRunning(ctx context.Context, k queue.Keys, id string, es []string, inFlight map[string]bool) error {
	rctx, cancel := s.round(ctx)
	defer cancel()
	item, events, err := s.load(rctx, k, id)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.o.Logf("queue: lease: item %s: %v", id, err)
		return nil
	}
	st, entry := queue.StateOf(item, events)
	if st != queue.StateRunning {
		delete(inFlight, id)
	}
	for _, met := range es {
		if met == k.Root()+entry {
			continue
		}
		if err := s.repair(rctx, k, item, events, met); err != nil {
			s.o.Logf("queue: item %s: repair: %v", id, err)
		}
	}
	return nil
}

// leaseOne starts item id, met at the ready/ entry met, when it is in the
// state that entry names: nil when it is not, when another writer acted
// first (the item is then counted in flight), or when the item cannot be
// read or started (logged). An item found running is added to inFlight.
func (s *Store) leaseOne(ctx context.Context, k queue.Keys, name, id, met string, now time.Time, inFlight map[string]bool) *queue.Attempt {
	ctx, cancel := s.round(ctx)
	defer cancel()
	item, events, err := s.load(ctx, k, id)
	if errors.Is(err, queue.ErrNoItem) {
		return nil // left behind by a sweep; sweeps clean it up
	}
	if err != nil {
		s.o.Logf("queue: lease: item %s skipped: %v", id, err)
		return nil
	}
	st, entry := queue.StateOf(item, events)
	if (st != queue.StateWaiting && st != queue.StateRetrying) || k.Root()+entry != met {
		if st == queue.StateRunning {
			inFlight[id] = true
		}
		if err := s.repair(ctx, k, item, events, met); err != nil {
			s.o.Logf("queue: item %s: repair: %v", id, err)
		}
		return nil
	}

	e := started(item, events, name, now)
	switch err := s.put(ctx, k.History(id, item.Life, e.Seq), e); {
	case errors.Is(err, objstore.ErrExists):
		// Someone acted: another lease, a requeue, or this one's own write
		// that landed and was retried. In flight is the safe guess.
		inFlight[id] = true
		return nil
	case err != nil:
		// The event may have landed; if so the item is running, and
		// whoever meets its ready/ entry repairs it. In flight is the safe
		// guess for this call.
		inFlight[id] = true
		s.o.Logf("queue: lease: item %s: start: %v", id, err)
		return nil
	}
	if err := s.alive(ctx, k, id, item.Life); errors.Is(err, queue.ErrNoItem) {
		// The event landed in the history of an item a sweep deleted
		// after the load above: nothing to start. (Any other failure of
		// the check leaves the attempt ours, as a live item's would be.)
		s.o.Logf("queue: lease: item %s: %v", id, err)
		return nil
	}
	inFlight[id] = true

	// The event is written: the attempt is ours, whatever follows.
	_, next := queue.StateOf(item, append(events, e))
	if err := s.putEntry(ctx, k.Root()+next); err != nil {
		// The ready/ entry stays; whoever meets it repairs.
		s.o.Logf("queue: item %s: running entry: %v", id, err)
	} else if err := s.del(ctx, met); err != nil {
		s.o.Logf("queue: item %s: ready entry %s not deleted: %v", id, met, err)
	}
	return &queue.Attempt{
		ID: id, Life: item.Life, Attempt: e.Attempt, Try: e.Try, Run: e.Run,
		Params: item.Params, PushedAt: item.PushedAt, StartedAt: e.At,
	}
}

// started is the started event that follows events, with its Seq: the
// attempt is the count of started events plus one, the try the count of
// started events since the last requeue plus one.
func started(item queue.Item, events []queue.Event, name string, now time.Time) queue.Event {
	attempt, try := 1, 1
	for _, e := range events {
		switch e.Kind {
		case queue.EventStarted:
			attempt++
			try++
		case queue.EventRequeued:
			try = 1
		}
	}
	return queue.Event{
		Seq: nextSeq(events), Kind: queue.EventStarted, At: now,
		Attempt: attempt, Try: try, Run: queue.RunName(name, item.ID, attempt),
	}
}

// nextSeq is the sequence number of the event that follows events.
func nextSeq(events []queue.Event) int {
	if len(events) == 0 {
		return 1
	}
	return events[len(events)-1].Seq + 1
}

// Running walks running/ in key order, after the token after, and returns
// up to limit attempts in flight and the token of the next page ("" at the
// end). An entry that is not the one its item's history calls for is
// repaired and skipped: the entry its item's true state calls for is
// added (a ready/ entry of a retry, a final entry), then the stale one
// deleted. This is the safety net for a Finish that died before its index
// work and was never repeated. An item that cannot be read is logged and
// skipped.
func (s *Store) Running(ctx context.Context, q queue.Ref, after string, limit int) ([]queue.Attempt, string, error) {
	if limit <= 0 {
		return nil, "", fmt.Errorf("queue: running limit %d is not positive", limit)
	}
	k := s.keys(q)
	dir := k.RunningDir()
	var (
		page []queue.Attempt
		next string
		last = dir + after
	)
	err := s.s.ListPages(ctx, dir, dir+after, func(objs []objstore.ObjectInfo) error {
		for _, o := range objs {
			if o.Key <= last {
				continue // a listing may show a key twice
			}
			last = o.Key
			id, _, _, ok := k.ParseRunning(o.Key)
			if !ok {
				continue
			}
			a, ok, err := s.runningOne(ctx, k, id, o.Key)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			page = append(page, a)
			if len(page) == limit {
				next = o.Key[len(dir):]
				return errPageFull
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, errPageFull) {
		return nil, "", err
	}
	return page, next, nil
}

// runningOne loads item id, met at its running/ entry met, in one round:
// its attempt in flight when the entry is the one its history calls for;
// otherwise the entry is repaired, and ok is false. An item that cannot
// be read is logged and skipped; only the context's end is an error.
func (s *Store) runningOne(ctx context.Context, k queue.Keys, id, met string) (queue.Attempt, bool, error) {
	rctx, cancel := s.round(ctx)
	defer cancel()
	item, events, err := s.load(rctx, k, id)
	if errors.Is(err, queue.ErrNoItem) {
		return queue.Attempt{}, false, nil // left behind by a sweep; sweeps clean it up
	}
	if err != nil {
		if ctx.Err() != nil {
			return queue.Attempt{}, false, ctx.Err()
		}
		s.o.Logf("queue: running: item %s skipped: %v", id, err)
		return queue.Attempt{}, false, nil
	}
	st, entry := queue.StateOf(item, events)
	if st != queue.StateRunning || k.Root()+entry != met {
		if err := s.repair(rctx, k, item, events, met); err != nil {
			s.o.Logf("queue: item %s: repair: %v", id, err)
		}
		return queue.Attempt{}, false, nil
	}
	return attemptOf(item, events), true, nil
}

// attemptOf is the attempt in flight of an item whose state is running.
func attemptOf(item queue.Item, events []queue.Event) queue.Attempt {
	v := queue.ViewOf(item, events)
	a := queue.Attempt{ID: item.ID, Life: item.Life, Attempt: v.Attempt, Try: v.Try, Run: v.Run, Params: item.Params, PushedAt: item.PushedAt}
	for _, e := range events {
		if e.Kind == queue.EventStarted {
			a.StartedAt = e.At
		}
	}
	return a
}

// Extend keeps a claim alive. The built-in storage's claims do not expire
// (the Run is the claim), so it does nothing.
func (s *Store) Extend(ctx context.Context, q queue.Ref, a queue.Attempt) error { return nil }
