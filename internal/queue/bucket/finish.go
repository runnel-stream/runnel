package bucket

import (
	"context"
	"errors"
	"fmt"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

// Finish records how attempt f.Attempt of item f.ID ended. The caller has
// decided what follows: with f.Final, or a success, the item is done
// (succeeded) or failed (anything else) and its record kept f.Keep;
// otherwise a retry is due f.RetryAfter from now.
//
// The item's last event decides: the ended event of the same attempt makes
// this a repeat, answered nil (the first answer stands); anything but the
// started event of that attempt is queue.ErrConflict. The ended event is
// the conditional create of the next sequence number; a lost race reloads
// once and judges again. Then the entry of the new state is added, and
// only then running/<id>-<attempt> deleted.
//
// The index work is part of the call: when it fails, Finish returns an
// error, although the ended event is durable. The caller retries a failed
// Finish, and the repeat completes the index work, answering nil only once
// it succeeded. Running is the safety net for a Finish never repeated.
//
// A repeat that arrives after the next attempt was started (the first
// call's entry of a retry was added, its running entry not deleted, and a
// lease started the retry) gets queue.ErrConflict, although the end it
// reports was recorded: the caller treats ErrConflict as "nothing to
// report any more".
func (s *Store) Finish(ctx context.Context, q queue.Ref, f queue.Finish) error {
	if !knownOutcome(f.Outcome) {
		return errUnknownOutcome
	}
	if !queue.ValidLife(f.Life) {
		return fmt.Errorf("queue: finish of item %s: life %q is not a life", f.ID, f.Life)
	}
	if !queue.ValidID(f.ID) {
		return fmt.Errorf("%w: %q", queue.ErrNoItem, f.ID)
	}
	k := s.keys(q)
	ctx, cancel := s.round(ctx)
	defer cancel()
	for round := 0; ; round++ {
		item, events, err := s.load(ctx, k, f.ID)
		if err != nil {
			return err
		}
		if f.Life != item.Life {
			// An attempt of an earlier life of the key: that life has
			// ended, and this item's attempt of the same number is not it.
			return fmt.Errorf("%w: item %s: attempt %d of life %s, the item is in life %s", queue.ErrConflict, f.ID, f.Attempt, f.Life, item.Life)
		}
		var last queue.Event
		if len(events) > 0 {
			last = events[len(events)-1]
		}
		switch {
		case last.Kind == queue.EventEnded && last.Attempt == f.Attempt:
			return s.finishIndex(ctx, k, item, events, f.Attempt)
		case last.Kind != queue.EventStarted || last.Attempt != f.Attempt:
			return fmt.Errorf("%w: item %s is not running attempt %d", queue.ErrConflict, f.ID, f.Attempt)
		}

		e := ended(last, f, s.o.Now().UTC())
		err = s.put(ctx, k.History(f.ID, item.Life, e.Seq), e)
		if errors.Is(err, objstore.ErrExists) {
			if round == 0 {
				continue // another writer acted: judge again
			}
			return fmt.Errorf("%w: item %s", queue.ErrConflict, f.ID)
		}
		if err != nil {
			return fmt.Errorf("queue: item %s: finish: %w", f.ID, err)
		}
		// No check that the item still exists: an ended event can land
		// after the item's expiry only if a duplicate Finish of the same
		// attempt ended it first (expiry needs it final), and then nil
		// is right: the attempt's end is recorded.
		return s.finishIndex(ctx, k, item, append(events, e), f.Attempt)
	}
}

// ended is the ended event that follows the started event last.
func ended(last queue.Event, f queue.Finish, now time.Time) queue.Event {
	e := queue.Event{
		Seq: last.Seq + 1, Kind: queue.EventEnded, At: now,
		Attempt: f.Attempt, Try: last.Try, Run: last.Run,
		Outcome: f.Outcome, Message: queue.Truncate(f.Message),
	}
	if f.Final || f.Outcome == queue.OutcomeSucceeded {
		t := now.Add(f.Keep)
		e.DeleteAfter = &t
	} else {
		t := now.Add(max(f.RetryAfter, 0))
		e.RetryAt = &t
	}
	return e
}

// finishIndex moves the index of an item whose last event ended attempt.
func (s *Store) finishIndex(ctx context.Context, k queue.Keys, item queue.Item, events []queue.Event, attempt int) error {
	return s.moveIndex(ctx, k, item, events, fmt.Sprintf("attempt %d ended", attempt))
}

// moveIndex does the index work of the writer of the item's last event,
// what it did: it adds the entry the history calls for, then deletes the
// entry of the state before that event (for an ended event, the running
// entry of its attempt); the old entry stays until the new one exists.
// Its errors say that the event is recorded. Both steps are safe to
// repeat: a repeat of the writer's call completes them.
func (s *Store) moveIndex(ctx context.Context, k queue.Keys, item queue.Item, events []queue.Event, what string) error {
	_, entry := queue.StateOf(item, events)
	_, old := queue.StateOf(item, events[:len(events)-1])
	if err := s.putEntry(ctx, k.Root()+entry); err != nil {
		return fmt.Errorf("queue: item %s: %s (recorded), but its index entry was not added; repeat the call: %w", item.ID, what, err)
	}
	if old == entry {
		return nil
	}
	if err := s.del(ctx, k.Root()+old); err != nil {
		return fmt.Errorf("queue: item %s: %s (recorded), but the entry it superseded was not deleted; repeat the call: %w", item.ID, what, err)
	}
	return nil
}

var errUnknownOutcome = errors.New("queue: unknown outcome")

func knownOutcome(o queue.Outcome) bool {
	switch o {
	case queue.OutcomeSucceeded, queue.OutcomeFailed, queue.OutcomeStartFailed,
		queue.OutcomeCancelled, queue.OutcomeDeleted, queue.OutcomeTimeout:
		return true
	}
	return false
}
