package bucket

import (
	"context"
	"errors"
	"fmt"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

// Get is item id with its history; queue.ErrNoItem when there is none, or
// when a sweep is deleting it.
func (s *Store) Get(ctx context.Context, q queue.Ref, id string) (queue.View, error) {
	if !queue.ValidID(id) {
		return queue.View{}, fmt.Errorf("%w: %q", queue.ErrNoItem, id)
	}
	item, events, err := s.load(ctx, s.keys(q), id)
	if err != nil {
		return queue.View{}, err
	}
	v := queue.ViewOf(item, events)
	if v.State == queue.StateExpired {
		return queue.View{}, fmt.Errorf("%w: %s (being deleted by a sweep)", queue.ErrNoItem, id)
	}
	return v, nil
}

// errPageFull stops the listing of a full page.
var errPageFull = errors.New("bucket: page full")

// List walks the index directory of state st in key order, after the
// token after, and returns up to limit items in that state, without their
// events, and the token of the next page ("" at the end). An entry whose
// item is in another state, or calls for another entry, is skipped and
// repaired; an entry whose item is gone is skipped.
func (s *Store) List(ctx context.Context, q queue.Ref, st queue.State, after string, limit int) ([]queue.View, string, error) {
	if limit <= 0 {
		return nil, "", fmt.Errorf("queue: list limit %d is not positive", limit)
	}
	k := s.keys(q)
	var dir string
	switch st {
	case queue.StateWaiting, queue.StateRetrying:
		dir = k.ReadyDir()
	case queue.StateRunning:
		dir = k.RunningDir()
	case queue.StateDone, queue.StateFailed, queue.StateDropped:
		dir = k.FinalDir(st)
	default:
		return nil, "", fmt.Errorf("queue: no state %q", st)
	}

	var (
		page []queue.View
		next string
		last = dir + after
	)
	err := s.s.ListPages(ctx, dir, dir+after, func(objs []objstore.ObjectInfo) error {
		for _, o := range objs {
			if o.Key <= last {
				continue // a listing may show a key twice
			}
			last = o.Key
			id, ok := entryID(k, st, o.Key)
			if !ok {
				continue
			}
			v, ok, err := s.listOne(ctx, k, st, id, o.Key)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			page = append(page, v)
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

// listOne loads item id, met at its entry met of state st's directory,
// in one round: the item without its events when the entry is the one
// its history calls for; otherwise the entry is repaired, and ok is false
// (also for an item gone or undecodable).
func (s *Store) listOne(ctx context.Context, k queue.Keys, st queue.State, id, met string) (queue.View, bool, error) {
	rctx, cancel := s.round(ctx)
	defer cancel()
	item, events, err := s.load(rctx, k, id)
	if errors.Is(err, queue.ErrNoItem) {
		return queue.View{}, false, nil // left behind by a sweep; sweeps clean it up
	}
	if errors.Is(err, errUndecodable) {
		s.o.Logf("queue: list %s: %v", st, err)
		return queue.View{}, false, nil
	}
	if err != nil {
		return queue.View{}, false, err
	}
	got, entry := queue.StateOf(item, events)
	if got != st || k.Root()+entry != met {
		if err := s.repair(rctx, k, item, events, met); err != nil {
			s.o.Logf("queue: item %s: repair: %v", id, err)
		}
		return queue.View{}, false, nil
	}
	v := queue.ViewOf(item, events)
	v.Events = nil
	return v, true, nil
}

// entryID is the item id of the index entry key of state st's directory,
// false when key is not such an entry (a waiting entry for retrying, a
// retry entry for waiting, a stray key).
func entryID(k queue.Keys, st queue.State, key string) (string, bool) {
	switch st {
	case queue.StateWaiting, queue.StateRetrying:
		_, retry, id, _, _, ok := k.ParseReady(key)
		return id, ok && retry == (st == queue.StateRetrying)
	case queue.StateRunning:
		id, _, _, ok := k.ParseRunning(key)
		return id, ok
	default:
		got, _, id, _, _, ok := k.ParseFinal(key)
		return id, ok && got == st
	}
}
