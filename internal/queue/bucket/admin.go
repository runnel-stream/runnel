package bucket

import (
	"context"
	"errors"
	"fmt"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

var errDropKeep = errors.New("queue: drop needs a positive keep")

// Requeue queues a failed or dropped item again, with a fresh allowance of
// tries: it writes a requeued event, adds the item's new ready/ entry,
// and only then deletes its failed/ or dropped/ entry. An item whose last
// event is a requeue is a repeat: it completes the index work and answers
// nil. Any other state is queue.ErrWrongState; an unknown id
// queue.ErrNoItem.
func (s *Store) Requeue(ctx context.Context, q queue.Ref, id string) error {
	return s.administer(ctx, q, id, queue.EventRequeued, "requeue", func(st queue.State) bool {
		return st == queue.StateFailed || st == queue.StateDropped
	}, func(now time.Time) queue.Event {
		return queue.Event{Kind: queue.EventRequeued, At: now}
	})
}

// Drop removes an item that is not running: it writes a dropped event
// whose record may be deleted keep from now, adds the item's dropped/
// entry, and only then deletes the entry it had. An item already dropped
// is a repeat: it completes the index work and answers nil (its keep is
// ignored). A running item is queue.ErrWrongState; an unknown id
// queue.ErrNoItem; a keep that is not positive an error, before any write.
func (s *Store) Drop(ctx context.Context, q queue.Ref, id string, keep time.Duration) error {
	if keep <= 0 {
		return errDropKeep
	}
	return s.administer(ctx, q, id, queue.EventDropped, "drop", func(st queue.State) bool {
		return st != queue.StateRunning
	}, func(now time.Time) queue.Event {
		t := now.Add(keep)
		return queue.Event{Kind: queue.EventDropped, At: now, DeleteAfter: &t}
	})
}

// administer is the writer of Requeue and Drop. An expired item (a sweep
// is deleting it) is queue.ErrNoItem; an item while a marker of its key
// stands is queue.ErrBusy. An item whose last event
// is of kind is a repeat (its index work is completed); otherwise, when
// allowed accepts its state, the event made by ev is the conditional
// create of the next sequence number, and a lost race reloads once and
// judges again; losing twice is queue.ErrConflict, and the caller may
// repeat. After its event is written it checks that items/<id> still
// holds the item's life (Store.alive): the sweep's expired event takes
// the same sequence number, so a sweep and this writer cannot both win
// it, except when the sweep ended the life and deleted its history
// between this writer's load and its write; the event is then garbage in
// the dead life's directory, and the answer is queue.ErrNoItem.
func (s *Store) administer(ctx context.Context, q queue.Ref, id, kind, what string,
	allowed func(queue.State) bool, ev func(time.Time) queue.Event) error {
	if !queue.ValidID(id) {
		return fmt.Errorf("%w: %q", queue.ErrNoItem, id)
	}
	k := s.keys(q)
	ctx, cancel := s.round(ctx)
	defer cancel()
	for round := 0; ; round++ {
		item, events, err := s.load(ctx, k, id)
		if err != nil {
			return err
		}
		st, _ := queue.StateOf(item, events)
		if st == queue.StateExpired {
			return fmt.Errorf("%w: %s (being deleted by a sweep)", queue.ErrNoItem, id)
		}
		// While a marker of the key stands no person acts on its item:
		// one of another life means the item was created while that
		// life's deletion ran, and waits until the marker is gone (see
		// Sweeper).
		switch lives, err := s.markers(ctx, k, id); {
		case err != nil:
			return err
		case len(lives) > 0:
			return fmt.Errorf("%w: item %s: a life of its key is being deleted", queue.ErrBusy, id)
		}
		if n := len(events); n > 0 && events[n-1].Kind == kind {
			return s.moveIndex(ctx, k, item, events, what)
		}
		if !allowed(st) {
			return fmt.Errorf("%w: item %s is %s, no %s", queue.ErrWrongState, id, st, what)
		}
		e := ev(s.o.Now().UTC())
		e.Seq = nextSeq(events)
		err = s.put(ctx, k.History(id, item.Life, e.Seq), e)
		if errors.Is(err, objstore.ErrExists) {
			if round == 0 {
				continue // another writer acted: judge again
			}
			return fmt.Errorf("%w: item %s", queue.ErrConflict, id)
		}
		if err != nil {
			return fmt.Errorf("queue: item %s: %s: %w", id, what, err)
		}
		if err := s.alive(ctx, k, id, item.Life); err != nil {
			return err
		}
		return s.moveIndex(ctx, k, item, append(events, e), what)
	}
}
