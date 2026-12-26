// Package bucket is the built-in queue.Storage: a queue kept on the object
// store in the layout of queue.Keys.
//
// Its promises: no acknowledged item is lost, and no item has two runs in
// progress at once. It is built from conditional creates only: every write
// is a PutIfAbsent, no object is ever replaced, objects may be deleted. An
// item's history is the truth; the index entries (ready/, running/, done/,
// failed/, dropped/) are hints that may be missing or stale after a crash,
// and whoever meets one that disagrees with the history repairs it.
package bucket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/wire"
)

// Options tune a Store.
type Options struct {
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// ExpireGap is how long, at least, a swept life's marker holds back a
	// new life of its key after items/<id> was found gone; zero means
	// 2 min.
	//
	// Every round of work on one item (a push of it, its start by a lease,
	// a finish, requeue or drop, a repair, a sweep's work on it) runs
	// under a deadline of ExpireGap/2 from its start, and writes or
	// deletes nothing once that deadline has passed (checked immediately
	// before each write). A request already sent may still land up to
	// CallBound later. So everything a round does lands within
	// ExpireGap/2 + CallBound of its start, which must be less than
	// ExpireGap: ExpireGap must exceed 2 × CallBound. That is what lets a
	// marker guarantee that no delete of items/<id> made for the old life
	// lands on a new one (see Sweeper); every other name carries its life.
	ExpireGap time.Duration
	// newLife names a new life; nil means queue.RandomLife. Tests that
	// replay set it.
	newLife func() string
	// CallBound is the most one store call can take, retries included
	// (the per-call deadline the caller gives its store); zero means
	// unknown, and New does not check ExpireGap against it.
	CallBound time.Duration
	// Logf reports what the Store repairs or fails to; nil is silent.
	Logf func(string, ...any)
	// StatsTTL is how long Stats reuses its counts of waiting, retrying
	// and running items; zero means 10 s.
	StatsTTL time.Duration
	// FinishedTTL is how long Stats reuses its counts of done, failed and
	// dropped items; zero means 5 min.
	FinishedTTL time.Duration
}

// Store is the built-in queue.Storage on an object store.
type Store struct {
	s      objstore.Store
	prefix string
	o      Options
	stats  statsMemo
}

var _ queue.Storage = (*Store)(nil)

// New returns the Store keeping its queues in s under prefix. It refuses
// an ExpireGap that does not exceed 2 × CallBound (see ExpireGap).
//
// An empty prefix needs a bucket of its own: the sweeps take every
// <dir>/queues/<uid>/ at the top of the bucket for a queue.
func New(s objstore.Store, prefix string, o Options) (*Store, error) {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	if o.StatsTTL == 0 {
		o.StatsTTL = defaultStatsTTL
	}
	if o.FinishedTTL == 0 {
		o.FinishedTTL = defaultFinishedTTL
	}
	if o.ExpireGap <= 0 {
		o.ExpireGap = defaultExpireGap
	}
	if o.newLife == nil {
		o.newLife = queue.RandomLife
	}
	if o.CallBound < 0 || (o.CallBound > 0 && o.ExpireGap <= 2*o.CallBound) {
		return nil, fmt.Errorf("queue: ExpireGap %v must exceed twice the store's call bound %v", o.ExpireGap, o.CallBound)
	}
	return &Store{s: s, prefix: prefix, o: o}, nil
}

// errRoundOver is what a write answers once the round it belongs to
// outlived its deadline (see Options.ExpireGap).
var errRoundOver = errors.New("queue: the work on this item outlived its time bound; nothing more is written")

// round is the context of one round of work on one item: a deadline of
// ExpireGap/2 from now.
func (s *Store) round(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.o.ExpireGap/2)
}

// inTime refuses a write once the round's context has ended. A process
// paused between this check and its request is the CallBound part of the
// argument (see Options.ExpireGap).
func inTime(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", errRoundOver, err)
	}
	return nil
}

// putRaw creates key with b, in time.
func (s *Store) putRaw(ctx context.Context, key string, b []byte) error {
	if err := inTime(ctx); err != nil {
		return err
	}
	return s.s.PutIfAbsent(ctx, key, b, wire.CRC32C(b))
}

// del deletes key, in time.
func (s *Store) del(ctx context.Context, key string) error {
	if err := inTime(ctx); err != nil {
		return err
	}
	return s.s.Delete(ctx, key)
}

func (s *Store) keys(q queue.Ref) queue.Keys {
	return queue.Keys{Prefix: s.prefix, Namespace: q.Namespace, QueueUID: q.UID}
}

// put creates key with the JSON of v.
func (s *Store) put(ctx context.Context, key string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.putRaw(ctx, key, b)
}

// putEntry creates the index entry key; an entry already there is not an
// error.
func (s *Store) putEntry(ctx context.Context, key string) error {
	err := s.putRaw(ctx, key, nil)
	if errors.Is(err, objstore.ErrExists) {
		return nil
	}
	return err
}

// errUndecodable is wrapped by load's error when items/<id> is not the
// JSON of an item.
var errUndecodable = errors.New("queue: undecodable object")

// getItem reads items/<id>: queue.ErrNoItem when it is absent, an error
// wrapping errUndecodable when it is not an item with a valid life.
func (s *Store) getItem(ctx context.Context, k queue.Keys, id string) (queue.Item, error) {
	b, _, err := s.s.Get(ctx, k.Item(id))
	if errors.Is(err, objstore.ErrNotFound) {
		return queue.Item{}, fmt.Errorf("%w: %s", queue.ErrNoItem, id)
	}
	if err != nil {
		return queue.Item{}, err
	}
	var item queue.Item
	if err := json.Unmarshal(b, &item); err != nil {
		return queue.Item{}, fmt.Errorf("%w: item %s: %w", errUndecodable, id, err)
	}
	if item.ID != id || !queue.ValidLife(item.Life) {
		return queue.Item{}, fmt.Errorf("%w: item %s: id %q, life %q", errUndecodable, id, item.ID, item.Life)
	}
	return item, nil
}

// load reads item id and the history of its life, sorted by Seq. An
// absent item is queue.ErrNoItem. A history event that cannot be decoded
// fails the load: a state guessed without it would be worse than none.
//
// It reads items/<id> (its life L), then L's history, then items/<id>
// again: when that is absent or of another life, L ended while it read
// (its history may have been deleted under it), and the load is tried
// once more, then queue.ErrNoItem. So a load never mixes lives and never
// returns a life that had died before it began.
func (s *Store) load(ctx context.Context, k queue.Keys, id string) (queue.Item, []queue.Event, error) {
	for try := 0; ; try++ {
		item, err := s.getItem(ctx, k, id)
		if err != nil {
			return queue.Item{}, nil, err
		}
		events, herr := s.history(ctx, k, id, item.Life)
		again, err := s.getItem(ctx, k, id)
		if err != nil {
			return queue.Item{}, nil, err
		}
		if again.Life != item.Life {
			if try == 0 {
				continue
			}
			return queue.Item{}, nil, fmt.Errorf("%w: %s (its life ended while it was read)", queue.ErrNoItem, id)
		}
		if herr != nil {
			return queue.Item{}, nil, herr
		}
		return item, events, nil
	}
}

// history reads the events of life life of item id, sorted by Seq.
func (s *Store) history(ctx context.Context, k queue.Keys, id, life string) ([]queue.Event, error) {
	dir := k.HistoryDir(id, life)
	objs, err := s.s.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	events := make([]queue.Event, 0, len(objs))
	for i, o := range objs {
		if i > 0 && o.Key == objs[i-1].Key {
			continue // a listing may show a key twice
		}
		name := strings.TrimPrefix(o.Key, dir)
		seq, err := strconv.Atoi(name)
		if err != nil || seq <= 0 || k.History(id, life, seq) != o.Key {
			s.o.Logf("queue: item %s: history key %q skipped", id, o.Key)
			continue
		}
		b, _, err := s.s.Get(ctx, o.Key)
		if err != nil {
			return nil, err
		}
		var e queue.Event
		if err := json.Unmarshal(b, &e); err != nil {
			return nil, fmt.Errorf("queue: %s: %w", o.Key, err)
		}
		e.Seq = seq
		events = append(events, e)
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].Seq < events[j].Seq })
	return events, nil
}

// alive checks, after a writer created an event of life life of item id,
// that items/<id> still holds that life: queue.ErrNoItem when it does
// not. The event then landed in the history of a life a sweep ended after
// the writer's load: garbage in that life's own directory, which nothing
// reads; the writer must not report it done.
func (s *Store) alive(ctx context.Context, k queue.Keys, id, life string) error {
	item, err := s.getItem(ctx, k, id)
	switch {
	case errors.Is(err, queue.ErrNoItem):
		return fmt.Errorf("%w: %s (deleted by a sweep)", queue.ErrNoItem, id)
	case err != nil:
		return fmt.Errorf("queue: item %s: event recorded, but whether the item is still there is unknown; repeat the call: %w", id, err)
	case item.Life != life:
		return fmt.Errorf("%w: %s (its life ended)", queue.ErrNoItem, id)
	}
	return nil
}

// repair adds the index entry the item's history calls for when it is
// absent (an expired item calls for none), then, when met is an entry of
// this item the caller listed and it disagrees with the history, deletes
// it. met is a full key, or "" when the caller met none.
//
// A listed entry was written after the event it stands for, and so before
// the history load reads; an entry that disagrees with that history is an
// older one.
//
// An entry met of another life than the item's is only deleted: meeting
// a dead life's entry says nothing about the item now in items/<id>,
// which may be one made under a marker that must get no entry while the
// marker stands (see Sweeper).
func (s *Store) repair(ctx context.Context, k queue.Keys, item queue.Item, events []queue.Event, met string) error {
	if met != "" {
		if life, ok := entryLife(k, met); !ok || life != item.Life {
			if err := s.del(ctx, met); err != nil {
				return err
			}
			s.o.Logf("queue: item %s: entry %s of another life deleted", item.ID, met)
			return nil
		}
	}
	_, entry := queue.StateOf(item, events)
	want := ""
	if entry != "" {
		want = k.Root() + entry
		switch _, _, err := s.s.Head(ctx, want); {
		case errors.Is(err, objstore.ErrNotFound):
			if err := s.putEntry(ctx, want); err != nil {
				return err
			}
			s.o.Logf("queue: item %s: index entry %s added", item.ID, want)
		case err != nil:
			return err
		}
	}
	if met != "" && met != want {
		if err := s.del(ctx, met); err != nil {
			return err
		}
		s.o.Logf("queue: item %s: stale index entry %s deleted", item.ID, met)
	}
	return nil
}

// entryLife is the life named by key, an entry of ready/, running/,
// done/, failed/ or dropped/.
func entryLife(k queue.Keys, key string) (string, bool) {
	if _, _, _, life, _, ok := k.ParseReady(key); ok {
		return life, true
	}
	if _, life, _, ok := k.ParseRunning(key); ok {
		return life, true
	}
	if _, _, _, life, _, ok := k.ParseFinal(key); ok {
		return life, true
	}
	return "", false
}
