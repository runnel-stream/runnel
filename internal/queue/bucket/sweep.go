package bucket

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

const (
	defaultExpireGap = 2 * time.Minute
	defaultAbsentGap = time.Minute
	defaultOrphanAge = 10 * time.Minute
	defaultClockTol  = 5 * time.Second
)

// Queues tells the sweep which queues exist.
type Queues interface {
	// Known reports whether the Queue of uid exists in namespace, from a
	// complete view, or an error.
	Known(ctx context.Context, namespace, uid string) (exists bool, err error)
	// ConfirmAbsent reports, from an uncached read, that no Queue of uid
	// exists in namespace.
	ConfirmAbsent(ctx context.Context, namespace, uid string) (absent bool, err error)
}

// Deleter deletes objs, checking guard immediately before each of its
// requests and stopping with an error once guard is false.
type Deleter func(ctx context.Context, objs []objstore.ObjectInfo, guard func() bool) error

// SweepOptions tune a Sweeper.
type SweepOptions struct {
	// Owns says whether this sweeper sweeps namespace; nil means every
	// namespace.
	Owns func(namespace string) bool
	// AbsentGap is how long a queue whose Queue is absent stays so before
	// its objects are deleted; zero means 1 min. The caller passes at
	// least its interval.
	AbsentGap time.Duration
	// OrphanAge is how old (by push time) an item must be before Orphans
	// gives it its missing index entry; zero means 10 min.
	OrphanAge time.Duration
	// ClockTolerance is how much later than its delete time (by this
	// coordinator's clock) a final item is expired, so that it is kept
	// at least its keep under clock skew; zero means 5 s.
	ClockTolerance time.Duration
}

// SweepCounts count what a Sweeper did since it was made.
type SweepCounts struct {
	Expired        int // items whose record a sweep of this Sweeper deleted
	Abandoned      int // expiries given up: the item changed first
	MarkersRemoved int
	EntriesDeleted int // index entries of items that no longer exist
	QueuesDeleted  int
	Errors         int // items or queues one pass failed on (logged)
}

// Sweeper runs the sweeps of a Store: Expire deletes the record of final
// items whose time has come, Orphans repairs the index and deletes what
// dead lives left, Deleted deletes the storage of queues whose Queue is
// gone. Each pass goes on past one item's or queue's failure (logged and
// counted) and returns an error only when a listing of a directory failed
// or its context ended. Several Sweepers, on several coordinators, may
// run the same passes at once.
//
// Expiring life L of item K, in one round (see Options.ExpireGap): the
// conditional create of an expired event in L's history (the same number
// a requeue or drop of the final item would write: exactly one wins; an
// expired life is dead to every verb), then the marker expiring/K/L, then
// items/K, then L's entries and history. Every name but items/K carries
// L, so nothing L's rounds write or delete late can touch another life:
// the one fence needed is for items/K.
//
// Only a life's own expiry deletes items/K. items/K is deleted only by
// expirers of a life X that reached a final, due state and has its
// expired event (expireEntry, the marker pass's resume, Orphans' resume).
// Every such round loaded items/K holding X, so it started before X's
// first delete landed (d) and its delete lands before d + ExpireGap/2 +
// CallBound. Marker X is put before any delete of X (finishExpiry), so it
// first lands at M < d; every later put of it comes from such a round and
// lands before d + ExpireGap/2 + CallBound, while it still stands. The
// marker pass records a for (K, X) after a look that found items/K absent
// or of another life, so a >= d, and deletes the marker only in a round
// that starts at s >= a + ExpireGap. Since ExpireGap/2 + CallBound <
// ExpireGap, every delete of items/K and every put of the marker issued
// for X has landed by s: marker X stands exactly once, from M to its
// removal x. Its own delete may land late; it removes only expiring/K/X,
// a name nothing reuses.
//
// An item made under a marker waits. An item of another life present
// while marker X stands was created after d > M: its push's first
// listing came before M (or it would not have created), so its round
// ends before M + ExpireGap/2 + CallBound < x, and its second listing saw
// the marker (busy) or its round ran out (an error): it is not
// acknowledged. While any marker of K stands nothing acts on it: a push
// answers busy, Requeue and Drop answer ErrBusy, Orphans gives it no
// entry, and an entry of another life met by Lease, List or Running is
// only deleted (Store.repair), so it has no entry, cannot be leased, and
// cannot reach a final state. A late delete of X may delete it: nothing
// was acknowledged. Once the last marker is gone it is an ordinary item:
// a repeated push answers exists (and gives it its ready entry), or
// Orphans gives it its entry after OrphanAge. So busy, like a lost
// answer, does not promise the item was not created: a push answered
// busy may be run later (at least once, for an unacknowledged push).
//
// An acknowledged item (created, or exists) saw no marker of its key at a
// listing made after items/K held its life. No marker of an older life
// can stand afterwards (each stands once, and was gone at that listing),
// so no delete of an older life lands on it, and it is deleted only by
// its own expiry.
type Sweeper struct {
	st  *Store
	qs  Queues
	del Deleter
	o   SweepOptions

	mu     sync.Mutex
	absent map[string]time.Time // queue root -> first found absent
	// found holds, by marker key, when its life's item was first found
	// absent or of another life (this Sweeper's clock, after the look).
	found map[string]time.Time
	// verified holds the entries Orphans found to be of their item's
	// current life (and, for failed/ and dropped/, the ones its history
	// calls for). An entry name belongs to one event of one life.
	verified map[string]bool
	counts   SweepCounts
}

// NewSweeper returns the Sweeper of st.
func NewSweeper(st *Store, qs Queues, del Deleter, o SweepOptions) *Sweeper {
	if o.AbsentGap <= 0 {
		o.AbsentGap = defaultAbsentGap
	}
	if o.OrphanAge <= 0 {
		o.OrphanAge = defaultOrphanAge
	}
	// An item younger than ExpireGap/2 + CallBound may be one whose push
	// is still in its round; ExpireGap exceeds that bound (New checks it).
	if least := st.o.ExpireGap/2 + st.o.CallBound; o.OrphanAge <= least {
		st.o.Logf("queue: sweep: OrphanAge %v must exceed ExpireGap/2 + CallBound (%v); %v is used", o.OrphanAge, least, st.o.ExpireGap)
		o.OrphanAge = st.o.ExpireGap
	}
	if o.ClockTolerance <= 0 {
		o.ClockTolerance = defaultClockTol
	}
	return &Sweeper{st: st, qs: qs, del: del, o: o,
		absent: map[string]time.Time{}, found: map[string]time.Time{}, verified: map[string]bool{}}
}

// Counts is what the Sweeper did since it was made.
func (w *Sweeper) Counts() SweepCounts {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.counts
}

func (w *Sweeper) count(f func(c *SweepCounts)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f(&w.counts)
}

func (w *Sweeper) gap() time.Duration { return w.st.o.ExpireGap }

func (w *Sweeper) logf(format string, args ...any) { w.st.o.Logf(format, args...) }

// failed logs and counts the failure of one item or queue.
func (w *Sweeper) failed(format string, args ...any) {
	w.logf(format, args...)
	w.count(func(c *SweepCounts) { c.Errors++ })
}

// queues lists the queue directories of the namespaces this Sweeper owns.
// A namespace whose listing failed is skipped and its error returned with
// the rest.
func (w *Sweeper) queues(ctx context.Context) ([]queue.Keys, error) {
	prefix := w.st.prefix
	nss, err := w.st.s.ListDirs(ctx, queue.NamespacesDir(prefix))
	if err != nil {
		return nil, fmt.Errorf("queue: sweep: listing the namespaces: %w", err)
	}
	var out []queue.Keys
	var errs []error
	for _, ns := range nss {
		if w.o.Owns != nil && !w.o.Owns(ns) {
			continue
		}
		uids, err := w.st.s.ListDirs(ctx, queue.QueuesDir(prefix, ns))
		if err != nil {
			errs = append(errs, fmt.Errorf("queue: sweep: listing the queues of %s: %w", ns, err))
			if ctx.Err() != nil {
				break
			}
			continue
		}
		for _, uid := range uids {
			out = append(out, queue.Keys{Prefix: prefix, Namespace: ns, QueueUID: uid})
		}
	}
	return out, errors.Join(errs...)
}

// eachQueue runs pass on every queue this Sweeper owns and joins the
// errors of the listings and of the context.
func (w *Sweeper) eachQueue(ctx context.Context, pass func(ctx context.Context, k queue.Keys) error) error {
	qs, err := w.queues(ctx)
	errs := []error{err}
	for _, q := range qs {
		if ctx.Err() != nil {
			break
		}
		errs = append(errs, pass(ctx, q))
	}
	if err := ctx.Err(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// walk calls fn with every key under dir in key order, once each; fn's
// errWalkDone ends the walk without an error.
func (w *Sweeper) walk(ctx context.Context, dir string, fn func(key string) error) error {
	last := ""
	err := w.st.s.ListPages(ctx, dir, "", func(objs []objstore.ObjectInfo) error {
		for _, o := range objs {
			if o.Key <= last {
				continue // a listing may show a key twice
			}
			last = o.Key
			if err := fn(o.Key); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, errWalkDone) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("queue: sweep: walking %s: %w", dir, err)
	}
	return nil
}

// itemCtx bounds the work on one item to ExpireGap/2 (see Sweeper).
func (w *Sweeper) itemCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return w.st.round(ctx)
}

// Expire deletes the record of every final item whose time has come, in
// the queues of the namespaces this Sweeper owns: it walks done/,
// failed/ and dropped/ up to now, less ClockTolerance. Then it walks
// expiring/ (see marker).
func (w *Sweeper) Expire(ctx context.Context) error {
	return w.eachQueue(ctx, func(ctx context.Context, k queue.Keys) error {
		var errs []error
		for _, st := range []queue.State{queue.StateDone, queue.StateFailed, queue.StateDropped} {
			errs = append(errs, w.expireDir(ctx, k, st))
			if ctx.Err() != nil {
				return errors.Join(errs...)
			}
		}
		errs = append(errs, w.markers(ctx, k))
		return errors.Join(errs...)
	})
}

// expireDir walks the index directory of final state st up to now, less
// ClockTolerance.
func (w *Sweeper) expireDir(ctx context.Context, k queue.Keys, st queue.State) error {
	now := w.st.o.Now().Add(-w.o.ClockTolerance)
	return w.walk(ctx, k.FinalDir(st), func(key string) error {
		_, at, id, life, _, ok := k.ParseFinal(key)
		if !ok {
			return nil
		}
		if at.After(now) {
			return errWalkDone
		}
		if err := w.expireEntry(ctx, k, key, id, life); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.failed("queue: sweep: item %s: %v", id, err)
		}
		return nil
	})
}

// expireEntry expires life life of item id, met at its due final entry
// met, when its history still names exactly that entry.
func (w *Sweeper) expireEntry(ctx context.Context, k queue.Keys, met, id, life string) error {
	ctx, cancel := w.itemCtx(ctx)
	defer cancel()
	item, events, err := w.st.load(ctx, k, id)
	if errors.Is(err, queue.ErrNoItem) || (err == nil && item.Life != life) {
		// The entry of a life that is gone: its name is that life's.
		if err := w.st.del(ctx, met); err != nil {
			return err
		}
		w.count(func(c *SweepCounts) { c.EntriesDeleted++ })
		return nil
	}
	if err != nil {
		return err
	}
	st, entry := queue.StateOf(item, events)
	if st == queue.StateExpired {
		return w.finishExpiry(ctx, k, id, life, met) // a sweep left it midway
	}
	if k.Root()+entry != met {
		// A stale entry: the item moved on (a requeue, a drop).
		return w.st.repair(ctx, k, item, events, met)
	}
	expired, err := w.writeExpired(ctx, k, item, events)
	if err != nil || !expired {
		return err
	}
	return w.finishExpiry(ctx, k, id, life, met)
}

// writeExpired writes the expired event that follows events in item's
// life, by the conditional create of its sequence number. When another
// writer took the number it reloads: expired reports whether the life is
// expired now (another sweep won), false (and nil) when a requeue, drop
// or anything else won, or the life is gone.
func (w *Sweeper) writeExpired(ctx context.Context, k queue.Keys, item queue.Item, events []queue.Event) (expired bool, err error) {
	e := queue.Event{Seq: nextSeq(events), Kind: queue.EventExpired, At: w.st.o.Now().UTC()}
	switch err := w.st.put(ctx, k.History(item.ID, item.Life, e.Seq), e); {
	case errors.Is(err, objstore.ErrExists):
		again, events, err := w.st.load(ctx, k, item.ID)
		if errors.Is(err, queue.ErrNoItem) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if st, _ := queue.StateOf(again, events); again.Life != item.Life || st != queue.StateExpired {
			w.count(func(c *SweepCounts) { c.Abandoned++ })
			w.logf("queue: sweep: item %s changed before it expired; left", item.ID)
			return false, nil
		}
		return true, nil
	case err != nil:
		// The event may have landed; the next pass finds out.
		return false, fmt.Errorf("expired event: %w", err)
	}
	return true, nil
}

// finishExpiry deletes the record of life life of item id, whose last
// event is expired: the marker first, then items/<id> (in this round's
// time: see Sweeper), then the life's entries and history, and the entry
// met (when not "").
func (w *Sweeper) finishExpiry(ctx context.Context, k queue.Keys, id, life, met string) error {
	if err := w.putMarker(ctx, k, id, life); err != nil {
		return err
	}
	if err := w.st.del(ctx, k.Item(id)); err != nil {
		return fmt.Errorf("deleting the item: %w", err)
	}
	if err := w.clearLife(ctx, k, id, life, met); err != nil {
		return err
	}
	w.count(func(c *SweepCounts) { c.Expired++ })
	w.logf("queue: sweep: item %s, life %s, expired", id, life)
	return nil
}

// putMarker creates expiring/<id>/<life> with the time (for people to
// read); one already there is fine.
func (w *Sweeper) putMarker(ctx context.Context, k queue.Keys, id, life string) error {
	b := []byte(w.st.o.Now().UTC().Format(time.RFC3339Nano))
	err := w.st.putRaw(ctx, k.Expiring(id, life), b)
	if err != nil && !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("marker: %w", err)
	}
	return nil
}

// clearLife deletes the running/ entries and the history of life life of
// item id, and extra: names of that life only, so at any time.
func (w *Sweeper) clearLife(ctx context.Context, k queue.Keys, id, life string, extra ...string) error {
	var keys []string
	for _, dir := range []string{k.RunningPrefix(id, life), k.HistoryDir(id, life)} {
		objs, err := w.st.s.List(ctx, dir)
		if err != nil {
			return err
		}
		for _, o := range objs {
			if len(keys) == 0 || keys[len(keys)-1] != o.Key {
				keys = append(keys, o.Key)
			}
		}
	}
	for _, key := range append(keys, extra...) {
		if key == "" {
			continue
		}
		if err := w.st.del(ctx, key); err != nil {
			return fmt.Errorf("deleting %s: %w", key, err)
		}
	}
	return nil
}

// markers walks expiring/ (see marker).
func (w *Sweeper) markers(ctx context.Context, k queue.Keys) error {
	seen := map[string]bool{}
	err := w.walk(ctx, k.ExpiringRoot(), func(key string) error {
		id, life, ok := k.ParseExpiring(key)
		if !ok {
			return nil
		}
		seen[key] = true
		if err := w.marker(ctx, k, key, id, life); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.failed("queue: sweep: marker of item %s, life %s: %v", id, life, err)
		}
		return nil
	})
	if err == nil {
		// Forget the markers that are gone (removed by another sweeper).
		w.mu.Lock()
		for key := range w.found {
			if strings.HasPrefix(key, k.ExpiringRoot()) && !seen[key] {
				delete(w.found, key)
			}
		}
		w.mu.Unlock()
	}
	return err
}

// marker looks at the marker key of life life of item id, in one round
// that starts at s. A marker no longer listed (another sweeper removed it
// since this pass listed expiring/) is forgotten and nothing is done.
// Otherwise, by what items/<id> holds:
//
//   - life, expired: a sweep died before deleting it; the expiry is
//     finished.
//   - life, not expired: cannot come about (a marker is put only after
//     the expired event); logged and left alone.
//   - absent or another life: the first time, a is recorded (the clock
//     after the look). The life's remains are deleted. When
//     s >= a + ExpireGap, the marker is deleted (see Sweeper). An item of
//     another life is left alone: it was made under this marker and waits
//     (see Sweeper).
func (w *Sweeper) marker(ctx context.Context, k queue.Keys, key, id, life string) error {
	ctx, cancel := w.itemCtx(ctx)
	defer cancel()
	s := w.st.o.Now() // the round's start
	switch lives, err := w.st.markers(ctx, k, id); {
	case err != nil:
		return err
	case !lives[life]:
		w.forget(key)
		return nil
	}
	item, err := w.st.getItem(ctx, k, id)
	switch {
	case err == nil && item.Life == life:
		w.forget(key)
		again, events, err := w.st.load(ctx, k, id)
		if errors.Is(err, queue.ErrNoItem) {
			return nil // gone meanwhile; the next pass looks again
		}
		if err != nil {
			return err
		}
		if st, _ := queue.StateOf(again, events); again.Life == life && st == queue.StateExpired {
			return w.finishExpiry(ctx, k, id, life, "")
		}
		w.logf("queue: sweep: CHECK: marker %s of a life that is not expired; left alone", key)
		return nil
	case err != nil && !errors.Is(err, queue.ErrNoItem):
		return err
	}
	a := w.st.o.Now() // after the look
	if err := w.clearLife(ctx, k, id, life); err != nil {
		return err
	}
	w.mu.Lock()
	first, ok := w.found[key]
	if !ok {
		w.found[key] = a
	}
	w.mu.Unlock()
	if !ok || s.Sub(first) < w.gap() {
		return nil
	}
	if err := w.st.del(ctx, key); err != nil {
		return err
	}
	w.forget(key)
	w.count(func(c *SweepCounts) { c.MarkersRemoved++ })
	return nil
}

func (w *Sweeper) forget(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.found, key)
}

// Orphans repairs the index of the queues of the namespaces this Sweeper
// owns and deletes the entries dead lives left, from listings: it lists
// expiring/, the index directories, then items/.
//
//   - An entry whose item was absent from the items/ listing (taken after
//     the index listings) is of a dead life: deleted. So is an entry whose
//     life is not the life in items/<id> read after the listing (a life
//     never returns, and a new life's names are new, so a stale listing
//     cannot condemn a new life's entries).
//   - An item of age OrphanAge or more with no entry of its life gets the
//     one StateOf names (a push, drop, requeue or finish that died after
//     its first write left it without); one that is expired has its
//     expiry finished.
//   - An item whose only entries of its life are in failed/ or dropped/ is
//     loaded and repaired (a requeue that died after its event).
//
// Items with a marker are left to the marker pass. Each entry found right
// is remembered, so that a pass reads only the items whose entries
// changed since the last.
func (w *Sweeper) Orphans(ctx context.Context) error {
	return w.eachQueue(ctx, func(ctx context.Context, k queue.Keys) error {
		marked := map[string]bool{}
		err := w.walk(ctx, k.ExpiringRoot(), func(key string) error {
			if id, _, ok := k.ParseExpiring(key); ok {
				marked[id] = true
			}
			return nil
		})
		if err != nil {
			return err
		}
		type indexDir struct {
			dir   string
			parse func(string) (id, life string, ok bool)
			aside bool
		}
		final := func(key string) (string, string, bool) {
			_, _, id, life, _, ok := k.ParseFinal(key)
			return id, life, ok
		}
		dirs := []indexDir{
			{k.ReadyDir(), func(key string) (string, string, bool) {
				_, _, id, life, _, ok := k.ParseReady(key)
				return id, life, ok
			}, false},
			{k.RunningDir(), func(key string) (string, string, bool) {
				id, life, _, ok := k.ParseRunning(key)
				return id, life, ok
			}, false},
			{k.FinalDir(queue.StateDone), final, false},
			{k.FinalDir(queue.StateFailed), final, true},
			{k.FinalDir(queue.StateDropped), final, true},
		}
		byID := map[string][]indexEntry{}
		seen := map[string]bool{}
		for _, d := range dirs {
			err := w.walk(ctx, d.dir, func(key string) error {
				if id, life, ok := d.parse(key); ok {
					byID[id] = append(byID[id], indexEntry{key, life, d.aside})
					seen[key] = true
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		items := map[string]bool{}
		var ids []string
		err = w.walk(ctx, k.ItemsDir(), func(key string) error {
			if id, ok := k.ParseItem(key); ok {
				items[id] = true
				ids = append(ids, id)
			}
			return nil
		})
		if err != nil {
			return err
		}
		w.mu.Lock()
		for key := range w.verified {
			if strings.HasPrefix(key, k.Root()) && !seen[key] {
				delete(w.verified, key)
			}
		}
		w.mu.Unlock()

		// The entries of items gone at the items/ listing: dead lives.
		for _, id := range sortedIDs(byID) {
			if items[id] {
				continue
			}
			for _, e := range byID[id] {
				if err := w.deadEntry(ctx, e.key); err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					w.failed("queue: sweep: orphans: entry %s: %v", e.key, err)
				}
			}
		}
		for _, id := range ids {
			if marked[id] || w.allVerified(byID[id]) {
				continue
			}
			if err := w.orphanItem(ctx, k, id, byID[id]); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				w.failed("queue: sweep: orphans: item %s: %v", id, err)
			}
		}
		return nil
	})
}

// indexEntry is an index entry Orphans listed.
type indexEntry struct {
	key, life string
	aside     bool // in failed/ or dropped/
}

func sortedIDs(m map[string][]indexEntry) []string {
	out := make([]string, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func (w *Sweeper) allVerified(es []indexEntry) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range es {
		if !w.verified[e.key] {
			return false
		}
	}
	return len(es) > 0
}

func (w *Sweeper) verify(keys ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, key := range keys {
		w.verified[key] = true
	}
}

// deadEntry deletes key, an entry of a dead life.
func (w *Sweeper) deadEntry(ctx context.Context, key string) error {
	ctx, cancel := w.itemCtx(ctx)
	defer cancel()
	if err := w.st.del(ctx, key); err != nil {
		return err
	}
	w.count(func(c *SweepCounts) { c.EntriesDeleted++ })
	w.logf("queue: sweep: entry %s of a dead life deleted", key)
	return nil
}

// orphanItem looks at item id, listed with the entries es (see Orphans).
func (w *Sweeper) orphanItem(ctx context.Context, k queue.Keys, id string, es []indexEntry) error {
	ctx, cancel := w.itemCtx(ctx)
	defer cancel()
	item, err := w.st.getItem(ctx, k, id)
	if errors.Is(err, queue.ErrNoItem) {
		for _, e := range es {
			if err := w.deadEntry(ctx, e.key); err != nil {
				return err
			}
		}
		return nil
	}
	if err != nil {
		return err
	}
	var live []indexEntry
	aside := true
	for _, e := range es {
		if e.life != item.Life {
			if err := w.deadEntry(ctx, e.key); err != nil {
				return err
			}
			continue
		}
		live = append(live, e)
		aside = aside && e.aside
	}
	if len(live) > 0 && !aside {
		// An entry of its life in ready/, running/ or done/: whoever
		// walks that directory repairs a stale one.
		for _, e := range live {
			w.verify(e.key)
		}
		return nil
	}
	item, events, err := w.st.load(ctx, k, id)
	switch {
	case errors.Is(err, queue.ErrNoItem):
		return nil
	case err != nil:
		return err
	}
	st, entry := queue.StateOf(item, events)
	if st == queue.StateExpired {
		// Its sweep died between its expired event and its marker, and
		// its final entry may be gone: nothing else finds it.
		return w.finishExpiry(ctx, k, id, item.Life, "")
	}
	// The pass listed expiring/ at its start; a marker put since (a long
	// pass) must hold this item back too: an item made under a marker gets
	// no entry while any marker of its key stands (see Sweeper).
	switch lives, err := w.st.markers(ctx, k, id); {
	case err != nil:
		return err
	case len(lives) > 0:
		return nil
	}
	if len(live) == 0 {
		if w.st.o.Now().Sub(item.PushedAt) < w.o.OrphanAge {
			return nil
		}
		return w.st.repair(ctx, k, item, events, "")
	}
	// Only failed/ or dropped/ entries of its life: right, or left
	// behind by a requeue that died after its event.
	for _, e := range live {
		if k.Root()+entry == e.key {
			w.verify(e.key)
			continue
		}
		if e.life != item.Life {
			continue
		}
		if err := w.st.repair(ctx, k, item, events, e.key); err != nil {
			return err
		}
	}
	return nil
}

// Deleted deletes the storage of the queues, in the namespaces this
// Sweeper owns, whose Queue is gone, with the care retention takes for
// runs: a queue Known reports absent is remembered; on a later pass, at
// least AbsentGap after, ConfirmAbsent (an uncached read) must agree, and
// then the objects under its directory go to the Deleter page by page,
// with a guard that asks Known again before each request. A Known that fails skips the
// queue for this pass and forgets nothing; a ConfirmAbsent that says the
// Queue exists forgets it. What is remembered lives in this Sweeper only.
func (w *Sweeper) Deleted(ctx context.Context) error {
	seen := map[string]bool{}
	err := w.eachQueue(ctx, func(ctx context.Context, k queue.Keys) error {
		root := k.Root()
		seen[root] = true
		if err := w.deletedQueue(ctx, k); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.failed("queue: sweep: queue %s/%s: %v", k.Namespace, k.QueueUID, err)
		}
		return nil
	})
	if err == nil {
		w.mu.Lock()
		for root := range w.absent {
			if !seen[root] {
				delete(w.absent, root)
			}
		}
		w.mu.Unlock()
	}
	return err
}

func (w *Sweeper) deletedQueue(ctx context.Context, k queue.Keys) error {
	root := k.Root()
	exists, err := w.qs.Known(ctx, k.Namespace, k.QueueUID)
	if err != nil {
		return fmt.Errorf("is the Queue known: %w", err)
	}
	now := w.st.o.Now()
	w.mu.Lock()
	first, remembered := w.absent[root]
	switch {
	case exists:
		delete(w.absent, root)
		w.mu.Unlock()
		return nil
	case !remembered:
		w.absent[root] = now
		w.mu.Unlock()
		w.logf("queue: sweep: queue %s/%s has no Queue; its storage is deleted once that is confirmed", k.Namespace, k.QueueUID)
		return nil
	}
	w.mu.Unlock()
	if now.Sub(first) < w.o.AbsentGap {
		return nil
	}
	absent, err := w.qs.ConfirmAbsent(ctx, k.Namespace, k.QueueUID)
	if err != nil {
		return fmt.Errorf("confirming the Queue is absent: %w", err)
	}
	if !absent {
		w.mu.Lock()
		delete(w.absent, root)
		w.mu.Unlock()
		return nil
	}
	guard := func() bool {
		exists, err := w.qs.Known(ctx, k.Namespace, k.QueueUID)
		return err == nil && !exists
	}
	n := 0
	err = w.st.s.ListPages(ctx, root, "", func(objs []objstore.ObjectInfo) error {
		n += len(objs)
		return w.del(ctx, objs, guard)
	})
	if err != nil {
		return fmt.Errorf("deleting its objects (%d so far): %w", n, err)
	}
	w.mu.Lock()
	delete(w.absent, root)
	w.mu.Unlock()
	w.count(func(c *SweepCounts) { c.QueuesDeleted++ })
	w.logf("queue: sweep: queue %s/%s: %d objects deleted", k.Namespace, k.QueueUID, n)
	return nil
}
