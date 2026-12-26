package kube

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
)

// NewQueueLookup finds Queues by name in r, the coordinator's cache
// (NewRunCache, which holds Queues too). It fails, wrapping
// coord.ErrUnavailable, until synced (RunCache.QueuesSynced) reports true:
// before, a Queue missing from the cache may exist all the same. A Queue
// being deleted (with a deletion timestamp) is queueapi.ErrNoQueue. Its
// KeepFinished is spec.keepFinished, defaultKeepFinished when unset.
func NewQueueLookup(r client.Reader, synced func() bool) queueapi.Queues {
	return queueLookup{r: r, synced: synced}
}

type queueLookup struct {
	r      client.Reader
	synced func() bool
}

// defaultKeepFinished is the default of a Queue's spec.keepFinished, for
// an object the API server did not default (one stored before the field).
const defaultKeepFinished = 720 * time.Hour

func (l queueLookup) Lookup(ctx context.Context, namespace, name string) (queueapi.QueueInfo, error) {
	if !l.synced() {
		return queueapi.QueueInfo{}, fmt.Errorf("kube: the Queue cache has not synced: %w", coord.ErrUnavailable)
	}
	var q v1.Queue
	if err := l.r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &q); err != nil {
		if apierrors.IsNotFound(err) {
			return queueapi.QueueInfo{}, fmt.Errorf("kube: queue %s/%s: %w", namespace, name, queueapi.ErrNoQueue)
		}
		return queueapi.QueueInfo{}, fmt.Errorf("kube: get queue %s/%s: %v: %w", namespace, name, err, coord.ErrUnavailable)
	}
	if q.DeletionTimestamp != nil {
		// Going away: no pushes to it. Its storage is not swept while
		// the object exists (Known still reports it).
		return queueapi.QueueInfo{}, fmt.Errorf("kube: queue %s/%s is being deleted: %w", namespace, name, queueapi.ErrNoQueue)
	}
	keep := defaultKeepFinished
	if q.Spec.KeepFinished != nil {
		keep = q.Spec.KeepFinished.Duration
	}
	return queueapi.QueueInfo{UID: string(q.UID), KeepFinished: keep}, nil
}

// NewSweepQueues is the queue sweeps' bucket.Queues: Known reads r, the
// coordinator's cache (NewRunCache), and fails, wrapping
// coord.ErrUnavailable, until synced (RunCache.QueuesSynced) reports true, so a sweep that runs
// before the cache has synced decides nothing. Once synced, a Queue of
// that UID not in the cache does not exist (one being deleted still
// exists: its storage stays while the object does) as of the cache's last event,
// with the caveats NewRetentionRuns gives for Runs (a lagging or frozen
// cache, a Queue created after its last event); the sweep deletes a
// queue's storage only once ConfirmAbsent agrees.
//
// ConfirmAbsent reads direct, a client of the API server without a cache:
// a paged list of the namespace's Queues matched by UID, each page bounded
// by confirmTimeout; absent only when every page was read and none holds
// that UID. A replica cut off from the API server fails it and so deletes
// nothing.
func NewSweepQueues(r, direct client.Reader, synced func() bool) bucket.Queues {
	return sweepQueues{r: r, direct: direct, synced: synced}
}

type sweepQueues struct {
	r, direct client.Reader
	synced    func() bool
}

func (s sweepQueues) Known(ctx context.Context, namespace, uid string) (bool, error) {
	if !s.synced() {
		return false, fmt.Errorf("kube: the Queue cache has not synced: %w", coord.ErrUnavailable)
	}
	var qs v1.QueueList
	if err := s.r.List(ctx, &qs, client.InNamespace(namespace)); err != nil {
		return false, fmt.Errorf("kube: list queues in %s: %v: %w", namespace, err, coord.ErrUnavailable)
	}
	for i := range qs.Items {
		if q := &qs.Items[i]; q.Namespace == namespace && string(q.UID) == uid {
			return true, nil
		}
	}
	return false, nil
}

func (s sweepQueues) ConfirmAbsent(ctx context.Context, namespace, uid string) (bool, error) {
	cont := ""
	for {
		var qs v1.QueueList
		pctx, cancel := context.WithTimeout(ctx, confirmTimeout)
		err := s.direct.List(pctx, &qs, client.InNamespace(namespace), client.Limit(confirmPage), client.Continue(cont))
		cancel()
		if err != nil {
			return false, fmt.Errorf("kube: list queues in %s from the API server: %v: %w", namespace, err, coord.ErrUnavailable)
		}
		for i := range qs.Items {
			if string(qs.Items[i].UID) == uid {
				return false, nil
			}
		}
		if cont = qs.Continue; cont == "" {
			return true, nil
		}
	}
}
