package bucket

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

// pushParallel is how many items of one push are worked on at a time.
const pushParallel = 16

// The results of a pushed item.
const (
	resultCreated = "created"
	resultExists  = "exists"
	resultBusy    = "busy"
	resultError   = "error"
)

// Push creates the items whose keys are new and reports the state of those
// that exist. Its results keep the order of items. When its context ends
// it returns the results so far, the items it did not finish answered
// error, with the context's error; nothing it answered created is lost.
func (s *Store) Push(ctx context.Context, q queue.Ref, items []queue.PushItem) ([]queue.PushResult, error) {
	k := s.keys(q)
	results := make([]queue.PushResult, len(items))
	for i, it := range items {
		results[i] = queue.PushResult{Result: resultError, Error: "queue: push cancelled"}
		if it.Key != "" {
			results[i].ID = queue.ItemID(it.Key)
		}
	}
	sem := make(chan struct{}, pushParallel)
	var wg sync.WaitGroup
loop:
	for i, it := range items {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break loop
		}
		if ctx.Err() != nil {
			<-sem
			break
		}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			results[i] = s.pushOne(ctx, k, it)
		}()
	}
	wg.Wait()
	return results, ctx.Err()
}

// pushOne pushes one item, in one round (see Options.ExpireGap). It lists
// the item's markers (expiring/<id>/): any marker means a life of the key
// is being, or was lately, deleted, so no new item is created, and an
// existing one is answered for by pushExisting. Otherwise it creates
// items/<id> with a new life; the creation decides whether the item is
// new. It lists the markers again: a marker now means the item it just
// created may be built while an old life's deletion runs; that item was
// made under a marker and waits (it gets no entry and the push answers
// busy; once every marker of the key is gone it is an ordinary item: a
// repeated push answers exists, or Orphans gives it its entry; see
// Sweeper). Otherwise the item gets its ready/ entry and the push answers
// created. So busy does not promise that no item was created.
func (s *Store) pushOne(ctx context.Context, k queue.Keys, it queue.PushItem) queue.PushResult {
	ctx, cancel := s.round(ctx)
	defer cancel()
	id := queue.RandomID()
	if it.Key != "" {
		id = queue.ItemID(it.Key)
	}
	fail := func(err error) queue.PushResult {
		return queue.PushResult{ID: id, Result: resultError, Error: err.Error()}
	}
	if err := queue.ValidatePush(it.Key, it.Params); err != nil {
		return fail(err)
	}

	switch lives, err := s.markers(ctx, k, id); {
	case err != nil:
		return fail(err)
	case len(lives) > 0:
		if it.Key == "" {
			return queue.PushResult{ID: id, Result: resultBusy}
		}
		return s.pushExisting(ctx, k, id, it.Key)
	}

	item := queue.Item{ID: id, Life: s.o.newLife(), Key: it.Key, Params: it.Params, PushedAt: s.o.Now().UTC()}
	switch err := s.put(ctx, k.Item(id), item); {
	case errors.Is(err, objstore.ErrExists):
		return s.pushExisting(ctx, k, id, it.Key)
	case err != nil:
		s.o.Logf("queue: push %s: %v", id, err)
		return fail(err)
	}
	switch lives, err := s.markers(ctx, k, id); {
	case err != nil:
		return fail(err)
	case len(lives) > 0:
		s.o.Logf("queue: push %s: created during a sweep of its key; answered busy", id)
		return queue.PushResult{ID: id, Result: resultBusy}
	}
	// The entry of a new item, as StateOf names it: from the stored push
	// time, its life and seq 0, so that a repeat after a failure here
	// (pushExisting's repair) names the same entry.
	_, entry := queue.StateOf(item, nil)
	if err := s.putEntry(ctx, k.Root()+entry); err != nil {
		s.o.Logf("queue: push %s: ready entry: %v", id, err)
		return fail(err)
	}
	return queue.PushResult{ID: id, Result: resultCreated}
}

// markers lists the lives of item id that have a marker.
func (s *Store) markers(ctx context.Context, k queue.Keys, id string) (map[string]bool, error) {
	objs, err := s.s.List(ctx, k.ExpiringDir(id))
	if err != nil {
		return nil, err
	}
	lives := map[string]bool{}
	for _, o := range objs {
		if gotID, life, ok := k.ParseExpiring(o.Key); ok && gotID == id {
			lives[life] = true
		}
	}
	return lives, nil
}

// pushExisting answers the push of an item whose items/<id> exists, or
// may (a push that met a marker): the same key reports its state, after
// repairing its index entry (a push that failed after creating the item
// left none); another key, or no key at all (a random id met twice), is
// an error. It answers busy when there is no item, when the item is
// expired, and while any marker of the key stands: one of its own life
// means it is being deleted; one of another life means it was created
// while that life's deletion ran, and waits until the marker is gone (see
// pushOne and Sweeper). An item a push acknowledged as created saw no
// marker after its creation, and no marker of an older life can appear
// after that (see Sweeper), so no acknowledged item is refused here for
// another life's marker.
func (s *Store) pushExisting(ctx context.Context, k queue.Keys, id, key string) queue.PushResult {
	fail := func(err error) queue.PushResult {
		return queue.PushResult{ID: id, Result: resultError, Error: err.Error()}
	}
	busy := queue.PushResult{ID: id, Result: resultBusy}
	if key == "" {
		return fail(fmt.Errorf("queue: random item id %s already taken", id))
	}
	item, events, err := s.load(ctx, k, id)
	if errors.Is(err, queue.ErrNoItem) {
		return busy // met a marker, or the item went meanwhile
	}
	if err != nil {
		return fail(err)
	}
	if item.Key != key {
		return fail(fmt.Errorf("queue: item id %s already names another key", id))
	}
	st, _ := queue.StateOf(item, events)
	if st == queue.StateExpired {
		return busy // a sweep is deleting it
	}
	lives, err := s.markers(ctx, k, id)
	if err != nil {
		return fail(err)
	}
	if len(lives) > 0 {
		return busy
	}
	if err := s.repair(ctx, k, item, events, ""); err != nil {
		return fail(err)
	}
	switch err := s.alive(ctx, k, id, item.Life); {
	case errors.Is(err, queue.ErrNoItem):
		return busy
	case err != nil:
		return fail(err)
	}
	return queue.PushResult{ID: id, Result: resultExists, State: st}
}
