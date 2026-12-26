package coord

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
)

const (
	// deleterRate is the most delete requests the deleter makes per second;
	// a request carries up to objstore.DeleteManyBatch keys.
	deleterRate = 100
	// deleterQueue is the most jobs waiting for the deleter; enqueue drops
	// a job beyond it.
	deleterQueue = 1024
)

// errDeleterStopped is returned by the deleter's waited forms once the
// server has shut it down.
var errDeleterStopped = errors.New("coord: the deleter is stopped")

// errGuardFailed is what a job ends with when its guard no longer holds
// before a request: it is dropped, and counted as dropped.
var errGuardFailed = errors.New("coord: the deletion's guard no longer holds")

// errDeletionDropped is what enqueueThen's after is told of a job a full
// queue dropped.
var errDeletionDropped = errors.New("coord: the deleter's queue is full")

// deleteJob is one job of the deleter: objects to delete for reason, or,
// with none, a marker that flush waits for. done, when set, is told how the
// job ended; ctx, when set, ends the job before its next request; after,
// when set, is called once the job has ended (nil: every object is gone) or
// was dropped.
type deleteJob struct {
	reason string
	objs   []objstore.ObjectInfo
	ctx    context.Context
	done   chan error
	after  func(err error)
	// guard, when set, must hold immediately before each request of the
	// job; when it does not, the job ends with errGuardFailed (the objects
	// left are not deleted). A deletion decided under a condition that may
	// stop holding while the job waits in the queue carries it.
	guard func() bool
}

// deleter is the process's one queue of deletions: every object the
// coordinator deletes goes through it, at most deleterRate requests per
// second, each a DeleteMany of up to objstore.DeleteManyBatch keys,
// counted by reason (countDeletes) and forgotten by the segment cache.
// Jobs are done one at a time in the order they came; a job stops at its
// first failed request. It decides nothing: what a job deletes was decided
// by its caller, from a listing of the store taken for that decision, and
// the caller's comment says why no live run can need it. A job lost (a
// full queue, a failure, a shutdown) is derived again from the store by the
// next pass of whoever queued it.
//
// The deleter calls the store as the coordinator composed it
// (objstore.Bounded over objstore.Observed), wrapped only from above, so
// that the store client's fallback to one key per request stays visible
// to the bound and the observer.
type deleter struct {
	store objstore.Store
	m     *Metrics
	cache *segcache.Cache // nil: none
	logf  func(format string, args ...any)
	// now and sleep pace the requests; tests replace them before start.
	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error

	q      chan deleteJob
	ctx    context.Context // ends at stop
	cancel context.CancelFunc
	done   chan struct{} // closed when the goroutine has returned
	once   sync.Once

	next time.Time // when the next request may start; the goroutine's

	// held holds the keys of the jobs enqueueOnce queued that have not
	// ended: at most the keys of deleterQueue jobs and the one running.
	heldMu sync.Mutex
	held   map[string]bool
}

// newDeleter returns a deleter of s, not yet started.
func newDeleter(s objstore.Store, m *Metrics, cache *segcache.Cache, logf func(string, ...any)) *deleter {
	ctx, cancel := context.WithCancel(context.Background())
	return &deleter{store: s, m: m, cache: cache, logf: logf, now: time.Now, sleep: sleepCtx,
		q: make(chan deleteJob, deleterQueue), ctx: ctx, cancel: cancel, done: make(chan struct{}),
		held: map[string]bool{}}
}

// start runs the deleter's goroutine.
func (d *deleter) start() { go d.loop() }

// stop ends the deleter and waits for its goroutine: a request in flight
// is cancelled, and jobs still queued are not done (each is derived again
// from the store at the next open). It may be called more than once.
func (d *deleter) stop() {
	d.once.Do(d.cancel)
	<-d.done
}

// enqueue queues the deletion of objs for reason and returns at once; it
// never blocks. A full queue drops the job and counts it
// (runnel_coordinator_deletions_dropped_total). Failures are logged.
func (d *deleter) enqueue(reason string, objs []objstore.ObjectInfo) {
	d.enqueueThen(reason, objs, nil)
}

// enqueueThen is enqueue that calls after (when not nil) once the job has
// ended (nil), failed or was dropped (an error); never when the deleter
// stops first. after must not block.
func (d *deleter) enqueueThen(reason string, objs []objstore.ObjectInfo, after func(err error)) {
	d.enqueueGuarded(reason, objs, nil, after)
}

// enqueueGuarded is enqueueThen whose job checks guard (when not nil)
// immediately before each of its requests: once guard is false the job is
// dropped there, counted as dropped, and after is told errGuardFailed.
func (d *deleter) enqueueGuarded(reason string, objs []objstore.ObjectInfo, guard func() bool, after func(err error)) {
	if len(objs) == 0 || d.ctx.Err() != nil {
		return
	}
	select {
	case d.q <- deleteJob{reason: reason, objs: objs, after: after, guard: guard}:
	default:
		d.m.deletionDropped(reason)
		if after != nil {
			after(errDeletionDropped)
		}
	}
}

// enqueueOnce is enqueueGuarded of those of objs that no job it queued
// still holds: a key is in at most one of its jobs until that job has
// ended, failed or was dropped, whoever queued it. The janitors' passes use
// it: a run evicted or handed over and loaded again has a new janitor,
// whose first pass lists keys an old job still holds, and each object is
// then deleted, and counted, once. after (when not nil) is called as for
// enqueueGuarded, and not at all when every key is held already.
func (d *deleter) enqueueOnce(reason string, objs []objstore.ObjectInfo, guard func() bool, after func(err error)) {
	var fresh []objstore.ObjectInfo
	d.heldMu.Lock()
	for _, o := range objs {
		if !d.held[o.Key] {
			d.held[o.Key] = true
			fresh = append(fresh, o)
		}
	}
	d.heldMu.Unlock()
	if len(fresh) == 0 {
		return
	}
	d.enqueueGuarded(reason, fresh, guard, func(err error) {
		d.heldMu.Lock()
		for _, o := range fresh {
			delete(d.held, o.Key)
		}
		d.heldMu.Unlock()
		if after != nil {
			after(err)
		}
	})
}

// run deletes objs for reason at the deleter's pace and through its
// accounting, and returns once every one is gone, or with the first error
// (the objects after it are left), or when ctx ends.
func (d *deleter) run(ctx context.Context, reason string, objs []objstore.ObjectInfo) error {
	return d.runGuarded(ctx, reason, objs, nil)
}

// runGuarded is run whose job checks guard (when not nil) immediately
// before each of its requests: once guard is false the job ends there with
// errGuardFailed, counted as dropped, the objects left not deleted.
func (d *deleter) runGuarded(ctx context.Context, reason string, objs []objstore.ObjectInfo, guard func() bool) error {
	if len(objs) == 0 {
		return nil
	}
	return d.wait(ctx, deleteJob{reason: reason, objs: objs, ctx: ctx, done: make(chan error, 1), guard: guard})
}

// DeleteGuarded deletes objs for reason through the server's one queue of
// deletions, at its pace and in its accounting, checking guard (when not
// nil) immediately before each request, and returns once every object is
// gone, or with the first error (the objects after it are left), or with
// an error once guard is false (counted as dropped), or when ctx ends. It
// is how what lives outside the server (the queue sweeps, ReasonQueue)
// deletes: the caller decided, from a listing of the store, that nothing
// needs objs.
func (s *Server) DeleteGuarded(ctx context.Context, reason string, objs []objstore.ObjectInfo, guard func() bool) error {
	return s.deleter.runGuarded(ctx, reason, objs, guard)
}

// flush returns once every job queued before it is done (tests).
func (d *deleter) flush(ctx context.Context) error {
	return d.wait(ctx, deleteJob{ctx: ctx, done: make(chan error, 1)})
}

// wait queues j, waiting for room, and waits for it to be done.
func (d *deleter) wait(ctx context.Context, j deleteJob) error {
	if d.ctx.Err() != nil {
		return errDeleterStopped
	}
	select {
	case d.q <- j:
	case <-ctx.Done():
		return ctx.Err()
	case <-d.ctx.Done():
		return errDeleterStopped
	}
	select {
	case err := <-j.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-d.done:
		return errDeleterStopped
	}
}

func (d *deleter) loop() {
	defer close(d.done)
	for {
		select {
		case <-d.ctx.Done():
			return
		case j := <-d.q:
			err := d.do(j)
			if j.after != nil {
				j.after(err)
			}
			if j.done != nil {
				j.done <- err
			} else if err != nil && d.ctx.Err() == nil && !errors.Is(err, errGuardFailed) {
				d.logf("deleting %d objects (%s): %v; they are derived again from the store at the next pass", len(j.objs), j.reason, err)
			}
		}
	}
}

// do deletes j's objects, one paced request per group of at most
// objstore.DeleteManyBatch, and stops at the first failure.
func (d *deleter) do(j deleteJob) error {
	ctx := d.ctx
	if j.ctx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(j.ctx, cancel)()
	}
	for objs := j.objs; len(objs) > 0; {
		group := objs[:min(len(objs), objstore.DeleteManyBatch)]
		objs = objs[len(group):]
		if err := d.pace(ctx); err != nil {
			return err
		}
		if j.guard != nil && !j.guard() {
			d.m.deletionDropped(j.reason)
			return errGuardFailed
		}
		if err := d.request(ctx, j.reason, group); err != nil {
			return err
		}
	}
	return nil
}

// pace waits until the next request may start, at most deleterRate per
// second.
func (d *deleter) pace(ctx context.Context) error {
	if w := d.next.Sub(d.now()); w > 0 {
		if err := d.sleep(ctx, w); err != nil {
			return err
		}
	}
	now := d.now()
	if d.next.Before(now) {
		d.next = now
	}
	d.next = d.next.Add(time.Second / deleterRate)
	return nil
}

// request deletes group in one DeleteMany, counting each key of it for
// reason with the size its listing gave, and drops every key of it from
// the segment cache, also when the request failed (some keys may be gone;
// dropping an entry is always safe).
func (d *deleter) request(ctx context.Context, reason string, group []objstore.ObjectInfo) error {
	keys := make([]string, len(group))
	for i, o := range group {
		keys[i] = o.Key
	}
	var s objstore.Store = d.store
	if d.m != nil {
		c := &countDeletes{Store: d.store, m: d.m, reason: reason}
		c.note(group)
		s = c
	}
	err := s.DeleteMany(ctx, keys)
	if d.cache != nil {
		for _, k := range keys {
			d.cache.Forget(k)
		}
	}
	if err != nil {
		return fmt.Errorf("deleting %d objects: %w", len(keys), err)
	}
	return nil
}

// sleepCtx waits d or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
