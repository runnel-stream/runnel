package kube

import (
	"context"
	"crypto/sha256"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queueapi"
)

// TestQueueSharedReviewOutlivesItsFirstCaller: on the queue side too, the
// caller that started a review goes away mid-review; a caller waiting on
// the same review still gets the real outcome.
func TestQueueSharedReviewOutlivesItsFirstCaller(t *testing.T) {
	release := make(chan struct{})
	var entered atomic.Int32
	a := NewAccess(blockingReviews(t, release, &entered), names.TokenAudience, 10*time.Second, time.Now)
	queues := a.Queues()
	leaderCtx, cancelLeader := context.WithCancel(t.Context())
	leader := make(chan error, 1)
	go func() { leader <- queues(leaderCtx, "block-shared", "team-a", "q1", "create") }()
	require.Eventually(t, func() bool { return entered.Load() == 1 }, 5*time.Second, time.Millisecond)
	waiter := make(chan error, 1)
	go func() { waiter <- queues(t.Context(), "block-shared", "team-a", "q1", "create") }()
	key := accessKey{token: sha256.Sum256([]byte("block-shared")), namespace: "team-a", run: "q1",
		verb: "create", resource: names.QueueResource, subresource: names.QueueItemsSubresource}
	require.Eventually(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.inflight[key] != nil
	}, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond) // let the waiter join
	cancelLeader()
	time.Sleep(50 * time.Millisecond)
	close(release)
	require.ErrorIs(t, <-waiter, queueapi.ErrUnauthenticated, "the waiter gets the real outcome")
	<-leader
	require.EqualValues(t, 1, entered.Load())
}
