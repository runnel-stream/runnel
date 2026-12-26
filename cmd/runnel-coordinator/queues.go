package main

import (
	"context"
	"time"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue/bucket"
)

const (
	// defaultQueueSweep, defaultQueueRequests and
	// defaultQueueRequestsNamespace are the defaults of --queue-sweep,
	// --queue-requests and --queue-requests-namespace.
	defaultQueueSweep             = 10 * time.Minute
	defaultQueueRequests          = 32
	defaultQueueRequestsNamespace = 8
	// queueFullSweepEvery: the first pass of the queue sweeps, and every
	// queueFullSweepEvery-th after it, also repairs the index (Orphans) and
	// deletes the storage of gone Queues (Deleted); the others only expire.
	queueFullSweepEvery = 6
	// minQueueExpireGap is the least ExpireGap of the queue storage (its
	// own default), and queueExpireMargin what is added to twice the call
	// bound above it.
	minQueueExpireGap = 2 * time.Minute
	queueExpireMargin = 30 * time.Second
)

// minQueueAbsentGap is the least time between the two passes of Deleted
// that must find a Queue absent (bucket.SweepOptions.AbsentGap, at least
// the sweep interval); tests lower it.
var minQueueAbsentGap = time.Minute

// queueCallBound is the most one call of the coordinator's store can take,
// retries included (bucket.Options.CallBound): the deadline boundStore
// gives every call, objstore.Bounded's twice --store-timeout (60 s by
// default). The S3 client tries a call up to three times, each attempt
// bounded by --store-timeout; the deadline cuts the third attempt.
func queueCallBound(c config) time.Duration { return 2 * c.s3.Timeout }

// queueExpireGap is the queue storage's ExpireGap: more than twice the call
// bound, as bucket.New requires, by queueExpireMargin, and at least
// minQueueExpireGap (150 s with the default --store-timeout).
func queueExpireGap(c config) time.Duration {
	return max(minQueueExpireGap, 2*queueCallBound(c)+queueExpireMargin)
}

// queueStoreOptions are the options of the process's queue storage.
func queueStoreOptions(c config, logf func(string, ...any)) bucket.Options {
	return bucket.Options{CallBound: queueCallBound(c), ExpireGap: queueExpireGap(c), Logf: logf}
}

// newQueueStore is the process's one queue storage, on store (the
// coordinator's bounded store) under --prefix: the queue API, the dispatch
// routes and the sweeps share it, and its counts with them.
func newQueueStore(c config, store objstore.Store, logf func(string, ...any)) (*bucket.Store, error) {
	return bucket.New(store, c.prefix, queueStoreOptions(c, logf))
}

// newQueueSweeper is the process's one Sweeper of st: it sweeps the
// namespaces owns gives this replica, asks qs about Queues and deletes
// through srv's queue of deletions, with the reason queue.
func newQueueSweeper(st *bucket.Store, qs bucket.Queues, srv *coord.Server, owns func(string) bool, interval time.Duration) *bucket.Sweeper {
	del := func(ctx context.Context, objs []objstore.ObjectInfo, guard func() bool) error {
		return srv.DeleteGuarded(ctx, coord.ReasonQueue, objs, guard)
	}
	return bucket.NewSweeper(st, qs, del, bucket.SweepOptions{Owns: owns, AbsentGap: max(interval, minQueueAbsentGap)})
}

// queueSweeps are the passes of a bucket.Sweeper.
type queueSweeps interface {
	Expire(ctx context.Context) error
	Orphans(ctx context.Context) error
	Deleted(ctx context.Context) error
}

// sweepPass is one pass of queueSweepLoop and what it does, for the log.
type sweepPass struct {
	what string
	pass func(context.Context) error
}

// queueSweepLoop runs the passes of w every interval, counted from the end
// of the previous pass (so a pass never starts while one runs, and two are
// at least interval apart, which Deleted's AbsentGap relies on), until ctx
// ends: Expire every time; Orphans and Deleted as well on the first pass
// and every queueFullSweepEvery-th after it. A failed pass is logged and
// the next one starts afresh from the store. Like the retention sweeps,
// the first pass comes one interval after the start.
func queueSweepLoop(ctx context.Context, w queueSweeps, interval time.Duration, logf func(string, ...any)) {
	t := time.NewTimer(interval)
	defer t.Stop()
	for n := 0; ; n++ {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		passes := []sweepPass{{"expiring finished items", w.Expire}}
		if n%queueFullSweepEvery == 0 {
			passes = append(passes, sweepPass{"repairing the index", w.Orphans},
				sweepPass{"deleting the storage of gone Queues", w.Deleted})
		}
		for _, p := range passes {
			if ctx.Err() != nil {
				return
			}
			if err := p.pass(ctx); err != nil && ctx.Err() == nil {
				logf("queue sweep: %s: %v; the next pass starts afresh from the store", p.what, err)
			}
		}
		t.Reset(interval)
	}
}
