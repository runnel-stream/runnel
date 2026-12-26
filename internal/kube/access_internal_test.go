package kube

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/readapi"
)

// TestUnauthenticatedNeverEvictsAllowed: a flood of garbage tokens fills a
// negative cache of its own, at most 1024 entries, and never touches the
// cached answers of real readers.
func TestUnauthenticatedNeverEvictsAllowed(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	var reviews atomic.Int32
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			switch o := obj.(type) {
			case *authenticationv1.TokenReview:
				reviews.Add(1)
				if o.Spec.Token == "good" {
					o.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{names.TokenAudience},
						User: authenticationv1.UserInfo{Username: "alice"}}
				}
				return nil
			case *authorizationv1.SubjectAccessReview:
				o.Status.Allowed = true
				return nil
			}
			return fmt.Errorf("unexpected %T", obj)
		},
	}).Build()
	a := newStreamAuthz(c, names.TokenAudience, 10*time.Second, time.Now)
	a.limit = rate.NewLimiter(rate.Inf, 0) // the flood is not refused as busy here
	ctx := t.Context()

	require.NoError(t, a.authorize(ctx, "good", "team-a", "r1"))
	for i := range 5000 {
		require.ErrorIs(t, a.authorize(ctx, fmt.Sprintf("garbage-%d", i), "team-a", "r1"), readapi.ErrUnauthenticated)
		a.mu.Lock()
		require.LessOrEqual(t, len(a.unauth), maxUnauthenticatedEntries)
		a.mu.Unlock()
	}
	a.mu.Lock()
	require.Len(t, a.cache, 1, "the main cache holds the reader's answer alone")
	require.Len(t, a.unauth, maxUnauthenticatedEntries)
	a.mu.Unlock()

	before := reviews.Load()
	require.NoError(t, a.authorize(ctx, "good", "team-a", "r1"))
	require.Equal(t, before, reviews.Load(), "the reader's answer is still cached")
	// A recent garbage token is answered from the negative cache.
	require.ErrorIs(t, a.authorize(ctx, "garbage-4999", "team-a", "r1"), readapi.ErrUnauthenticated)
	require.Equal(t, before, reviews.Load())
}

// blockingReviews is a client whose TokenReviews of tokens starting with
// "block" wait until release is closed, then fail to authenticate; "good"
// is an allowed reader; anything else is not authenticated at once.
func blockingReviews(t *testing.T, release <-chan struct{}, entered *atomic.Int32) client.Client {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	return fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			switch o := obj.(type) {
			case *authenticationv1.TokenReview:
				entered.Add(1)
				switch {
				case o.Spec.Token == "good":
					o.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{names.TokenAudience},
						User: authenticationv1.UserInfo{Username: "alice"}}
				case len(o.Spec.Token) >= 5 && o.Spec.Token[:5] == "block":
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			case *authorizationv1.SubjectAccessReview:
				o.Status.Allowed = true
				return nil
			}
			return fmt.Errorf("unexpected %T", obj)
		},
	}).Build()
}

// atOnce runs f and returns its error, failing the test unless f returns
// within a second.
func atOnce(t *testing.T, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Second):
		t.Fatal("not answered at once")
		return nil
	}
}

// TestFreshReviewCap: at most 16 fresh reviews run at once; the 17th is
// refused at once as busy, while a cached reader is still answered.
func TestFreshReviewCap(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var entered atomic.Int32
	a := newStreamAuthz(blockingReviews(t, release, &entered), names.TokenAudience, 10*time.Second, time.Now)
	ctx := t.Context()
	require.NoError(t, a.authorize(ctx, "good", "team-a", "r1"))

	for i := range maxFreshReviews {
		go func() { _ = a.authorize(ctx, fmt.Sprintf("block-%d", i), "team-a", "r1") }()
	}
	require.Eventually(t, func() bool { return entered.Load() == 1+maxFreshReviews }, 5*time.Second, time.Millisecond)

	require.ErrorIs(t, atOnce(t, func() error { return a.authorize(ctx, "block-17", "team-a", "r1") }), readapi.ErrBusy)
	require.ErrorIs(t, atOnce(t, func() error { return a.authorize(ctx, "another", "team-a", "r1") }), readapi.ErrBusy)
	require.NoError(t, a.authorize(ctx, "good", "team-a", "r1"), "a cached answer costs no review")
	require.EqualValues(t, 1+maxFreshReviews, entered.Load())
}

// TestReviewRateLimit: reviews beyond the authorizer's own rate (20/s,
// burst 40) are refused as busy, not waited for.
func TestReviewRateLimit(t *testing.T) {
	var entered atomic.Int32
	a := newStreamAuthz(blockingReviews(t, nil, &entered), names.TokenAudience, 10*time.Second, time.Now)
	var busy int
	for i := range 60 {
		err := a.authorize(t.Context(), fmt.Sprintf("garbage-%d", i), "team-a", "r1")
		if i < ReadAccessBurst {
			require.ErrorIs(t, err, readapi.ErrUnauthenticated, i)
		} else if errors.Is(err, readapi.ErrBusy) {
			busy++
		}
	}
	require.Positive(t, busy)
	require.Less(t, int(entered.Load()), 60)
}

// TestReviewSingleFlight: callers with the same token, namespace and run
// that miss the cache together share one review.
func TestReviewSingleFlight(t *testing.T) {
	release := make(chan struct{})
	var entered atomic.Int32
	a := newStreamAuthz(blockingReviews(t, release, &entered), names.TokenAudience, 10*time.Second, time.Now)
	errs := make(chan error, 5)
	for range 5 {
		go func() { errs <- a.authorize(t.Context(), "block-same", "team-a", "r1") }()
	}
	require.Eventually(t, func() bool { return entered.Load() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond) // let the others join
	close(release)
	for range 5 {
		require.ErrorIs(t, <-errs, readapi.ErrUnauthenticated)
	}
	require.EqualValues(t, 1, entered.Load())
}

// TestSharedReviewOutlivesItsFirstCaller: the caller that started a review
// goes away mid-review; a caller waiting on the same review still gets the
// real outcome.
func TestSharedReviewOutlivesItsFirstCaller(t *testing.T) {
	release := make(chan struct{})
	var entered atomic.Int32
	a := newStreamAuthz(blockingReviews(t, release, &entered), names.TokenAudience, 10*time.Second, time.Now)
	leaderCtx, cancelLeader := context.WithCancel(t.Context())
	leader := make(chan error, 1)
	go func() { leader <- a.authorize(leaderCtx, "block-shared", "team-a", "r1") }()
	require.Eventually(t, func() bool { return entered.Load() == 1 }, 5*time.Second, time.Millisecond)
	waiter := make(chan error, 1)
	go func() { waiter <- a.authorize(t.Context(), "block-shared", "team-a", "r1") }()
	require.Eventually(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.inflight[accessKey{token: sha256.Sum256([]byte("block-shared")), namespace: "team-a", run: "r1"}] != nil
	}, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond) // let the waiter join
	cancelLeader()
	time.Sleep(50 * time.Millisecond)
	close(release)
	require.ErrorIs(t, <-waiter, readapi.ErrUnauthenticated, "the waiter gets the real outcome")
	<-leader
	require.EqualValues(t, 1, entered.Load())
}

// TestReviewTimesOut: a review against an API server that does not answer
// ends after its own bound, is unavailable, and is not cached.
func TestReviewTimesOut(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var entered atomic.Int32
	a := newStreamAuthz(blockingReviews(t, release, &entered), names.TokenAudience, 10*time.Second, time.Now)
	require.Equal(t, 10*time.Second, a.reviewTimeout)
	a.reviewTimeout = 100 * time.Millisecond
	start := time.Now()
	err := atOnce(t, func() error { return a.authorize(t.Context(), "block-hung", "team-a", "r1") })
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.GreaterOrEqual(t, time.Since(start), a.reviewTimeout)
	_ = atOnce(t, func() error { return a.authorize(t.Context(), "block-hung", "team-a", "r1") })
	require.EqualValues(t, 2, entered.Load(), "not cached: reviewed again")
}

// TestBusyIsNotCached: a caller refused as busy, for want of a fresh-review
// slot or of a rate token, is reviewed for real once there is room.
func TestBusyIsNotCached(t *testing.T) {
	release := make(chan struct{})
	var entered atomic.Int32
	a := newStreamAuthz(blockingReviews(t, release, &entered), names.TokenAudience, 10*time.Second, time.Now)
	ctx := t.Context()
	for i := range maxFreshReviews {
		go func() { _ = a.authorize(ctx, fmt.Sprintf("block-%d", i), "team-a", "r1") }()
	}
	require.Eventually(t, func() bool { return entered.Load() == maxFreshReviews }, 5*time.Second, time.Millisecond)
	require.ErrorIs(t, atOnce(t, func() error { return a.authorize(ctx, "garbage-x", "team-a", "r1") }), readapi.ErrBusy)
	close(release)
	require.Eventually(t, func() bool { return len(a.fresh) == 0 }, 5*time.Second, time.Millisecond)
	require.ErrorIs(t, a.authorize(ctx, "garbage-x", "team-a", "r1"), readapi.ErrUnauthenticated)
	require.EqualValues(t, maxFreshReviews+1, entered.Load(), "reviewed for real")

	a.limit = rate.NewLimiter(0, 0) // no token
	require.ErrorIs(t, a.authorize(ctx, "garbage-y", "team-a", "r1"), readapi.ErrBusy)
	a.limit = rate.NewLimiter(rate.Inf, 0)
	require.ErrorIs(t, a.authorize(ctx, "garbage-y", "team-a", "r1"), readapi.ErrUnauthenticated)
	require.EqualValues(t, maxFreshReviews+2, entered.Load(), "reviewed for real")
}
