package kube_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

const (
	leaseDuration = 15 * time.Second
	leaseRenew    = 5 * time.Second
)

// startMembers starts an API server with the system namespace.
func startMembers(t *testing.T) (context.Context, client.WithWatch) {
	t.Helper()
	cfg, _ := envtest.Start(t)
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	return t.Context(), c
}

func self(pod string) member.Member {
	return member.Member{ID: pod, ShimAddr: pod + ":8044", APIAddr: pod + ":8045"}
}

// replica is the membership of pod over c, judged by clock.
func replica(c client.Client, pod string, clock *fakeClock) *kube.LeaseMembers {
	return kube.NewLeaseMembers(c, kube.LeaseOptions{
		Namespace: names.SystemNamespace,
		PodName:   pod,
		PodUID:    "uid-" + pod,
		Self:      self(pod),
		Duration:  leaseDuration,
		Renew:     leaseRenew,
		Now:       clock.Now,
	})
}

func tick(t *testing.T, ms ...*kube.LeaseMembers) {
	t.Helper()
	for _, m := range ms {
		require.NoError(t, m.Tick(t.Context()))
	}
}

func requireMembers(t *testing.T, m *kube.LeaseMembers, pods ...string) {
	t.Helper()
	want := make([]member.Member, len(pods))
	for i, p := range pods {
		want[i] = self(p)
	}
	require.ElementsMatch(t, want, m.View().Members())
}

func fired(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

// twoReplicas returns replicas a and b that see each other, each with its
// own clock.
func twoReplicas(t *testing.T, c client.Client) (a, b *kube.LeaseMembers, ca, cb *fakeClock) {
	t.Helper()
	ca, cb = newClock(), newClock()
	a, b = replica(c, "coordinator-a", ca), replica(c, "coordinator-b", cb)
	tick(t, a, b, a)
	requireMembers(t, a, "coordinator-a", "coordinator-b")
	requireMembers(t, b, "coordinator-a", "coordinator-b")
	return a, b, ca, cb
}

func TestTwoReplicasSeeEachOther(t *testing.T) {
	_, c := startMembers(t)
	a := replica(c, "coordinator-a", newClock())
	_, _, ok := a.View().Owner("k")
	require.False(t, ok, "membership known before the first tick")
	tick(t, a)
	requireMembers(t, a, "coordinator-a")
	m, isSelf, ok := a.View().Owner("k")
	require.True(t, ok)
	require.True(t, isSelf)
	require.Equal(t, self("coordinator-a"), m)

	b := replica(c, "coordinator-b", newClock())
	tick(t, b, a)
	requireMembers(t, a, "coordinator-a", "coordinator-b")
	requireMembers(t, b, "coordinator-a", "coordinator-b")
}

func TestSilentReplicaExpires(t *testing.T) {
	_, c := startMembers(t)
	a, _, ca, _ := twoReplicas(t, c)
	changed := a.View().Changed()

	// A keeps ticking every Renew; b's renewTime stops changing.
	for range 2 {
		ca.Advance(leaseRenew)
		tick(t, a)
		requireMembers(t, a, "coordinator-a", "coordinator-b")
	}
	require.False(t, fired(changed))

	ca.Advance(leaseRenew) // leaseDuration since b was last seen renewed
	tick(t, a)
	requireMembers(t, a, "coordinator-a")
	require.True(t, fired(changed))
}

func TestDeletedLeaseLeavesAtOnce(t *testing.T) {
	ctx, c := startMembers(t)
	a, _, _, _ := twoReplicas(t, c)
	changed := a.View().Changed()

	require.NoError(t, c.Delete(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
		Name: "coordinator-b", Namespace: names.SystemNamespace}}))
	tick(t, a)
	requireMembers(t, a, "coordinator-a")
	require.True(t, fired(changed))
}

// deadLease creates the Lease a pod that no longer runs left behind: it is
// complete, and its renewTime never changes again.
func deadLease(t *testing.T, c client.Client, pod string, renew time.Time) {
	t.Helper()
	require.NoError(t, c.Create(t.Context(), &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name: pod, Namespace: names.SystemNamespace,
			Labels: map[string]string{names.LabelMember: "true"},
			Annotations: map[string]string{
				names.AnnotationShimAddr: pod + ":8044",
				names.AnnotationAPIAddr:  pod + ":8045",
			},
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       ptr.To(pod),
			LeaseDurationSeconds: ptr.To[int32](15),
			RenewTime:            &metav1.MicroTime{Time: renew},
		},
	}))
}

func TestStaleLeaseOfDeadPodCountsOnlyForOneDuration(t *testing.T) {
	_, c := startMembers(t)
	ca := newClock()
	// Renewed "now" by the dead pod's clock: that says nothing.
	deadLease(t, c, "coordinator-dead", ca.Now())
	a := replica(c, "coordinator-a", ca)
	tick(t, a)
	requireMembers(t, a, "coordinator-a", "coordinator-dead")

	for range 2 {
		ca.Advance(leaseRenew)
		tick(t, a)
		requireMembers(t, a, "coordinator-a", "coordinator-dead")
	}
	ca.Advance(leaseRenew)
	tick(t, a)
	requireMembers(t, a, "coordinator-a")
}

// TestIncompleteLeaseIsNoMember: a labelled Lease without an address or a
// holder never joins, so a REDIRECT never carries an empty address.
func TestIncompleteLeaseIsNoMember(t *testing.T) {
	ctx, c := startMembers(t)
	ca := newClock()
	for _, l := range []*coordinationv1.Lease{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "no-shim", Annotations: map[string]string{names.AnnotationAPIAddr: "x:8045"}},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To("no-shim")},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "no-api", Annotations: map[string]string{names.AnnotationShimAddr: "x:8044"}},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To("no-api")},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "no-holder", Annotations: map[string]string{
				names.AnnotationShimAddr: "x:8044", names.AnnotationAPIAddr: "x:8045"}},
		},
		badAddrLease("shim-no-port", "10.0.0.1", "x:8045"),
		badAddrLease("shim-no-host", ":8044", "x:8045"),
		badAddrLease("api-bad-port", "x:8044", "x:http"),
		badAddrLease("api-port-zero", "x:8044", "x:0"),
		badAddrLease("api-port-too-big", "x:8044", "x:65536"),
	} {
		l.Namespace = names.SystemNamespace
		l.Labels = map[string]string{names.LabelMember: "true"}
		l.Spec.RenewTime = &metav1.MicroTime{Time: ca.Now()}
		require.NoError(t, c.Create(ctx, l))
	}
	a := replica(c, "coordinator-a", ca)
	tick(t, a)
	requireMembers(t, a, "coordinator-a")
}

// badAddrLease is a Lease with a holder and the addresses shim and api.
func badAddrLease(name, shim, api string) *coordinationv1.Lease {
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{
			names.AnnotationShimAddr: shim, names.AnnotationAPIAddr: api}},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(name)},
	}
}

// failing wraps c so that every call fails while fail is set.
func failing(c client.WithWatch, fail *atomic.Bool) client.Client {
	errDown := errors.New("api server unreachable")
	return interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if fail.Load() {
				return errDown
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if fail.Load() {
				return errDown
			}
			return c.List(ctx, list, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if fail.Load() {
				return errDown
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if fail.Load() {
				return errDown
			}
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if fail.Load() {
				return errDown
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
}

func TestAPIFailureFreezesView(t *testing.T) {
	_, c := startMembers(t)
	var fail atomic.Bool
	fail.Store(true)

	// A view never set stays unknown.
	never := replica(failing(c, &fail), "coordinator-never", newClock())
	require.Error(t, never.Tick(t.Context()))
	_, _, ok := never.View().Owner("k")
	require.False(t, ok)
	fail.Store(false)

	ca, cb := newClock(), newClock()
	a, b := replica(failing(c, &fail), "coordinator-a", ca), replica(c, "coordinator-b", cb)
	tick(t, a, b, a)
	requireMembers(t, a, "coordinator-a", "coordinator-b")
	changed := a.View().Changed()

	fail.Store(true)
	for range 10 {
		ca.Advance(leaseDuration)
		require.Error(t, a.Tick(t.Context()))
	}
	requireMembers(t, a, "coordinator-a", "coordinator-b")
	require.False(t, fired(changed))

	// Back: a could not observe b during the outage, so that time does
	// not count against b.
	fail.Store(false)
	tick(t, a)
	requireMembers(t, a, "coordinator-a", "coordinator-b")
	require.False(t, fired(changed))
}

// TestOutageLongerThanDurationDropsNobody: both replicas are cut off for
// ten Durations; whichever reaches the API server first afterwards, neither
// drops the other. A replica that then really stops is dropped one
// Duration after the recovery.
func TestOutageLongerThanDurationDropsNobody(t *testing.T) {
	for _, aFirst := range []bool{true, false} {
		name := map[bool]string{true: "a first", false: "b first"}[aFirst]
		t.Run(name, func(t *testing.T) {
			_, c := startMembers(t)
			var fail atomic.Bool
			ca, cb := newClock(), newClock()
			a, b := replica(failing(c, &fail), "coordinator-a", ca), replica(failing(c, &fail), "coordinator-b", cb)
			tick(t, a, b, a)
			requireMembers(t, a, "coordinator-a", "coordinator-b")
			requireMembers(t, b, "coordinator-a", "coordinator-b")
			changedA, changedB := a.View().Changed(), b.View().Changed()

			fail.Store(true)
			for range 10 * int(leaseDuration/leaseRenew) {
				ca.Advance(leaseRenew)
				cb.Advance(leaseRenew)
				require.Error(t, a.Tick(t.Context()))
				require.Error(t, b.Tick(t.Context()))
			}
			fail.Store(false)
			ca.Advance(leaseRenew)
			cb.Advance(leaseRenew)
			if aFirst {
				tick(t, a, b)
			} else {
				tick(t, b, a)
			}
			requireMembers(t, a, "coordinator-a", "coordinator-b")
			requireMembers(t, b, "coordinator-a", "coordinator-b")
			require.False(t, fired(changedA))
			require.False(t, fired(changedB))

			// b stops for real: a drops it one Duration after the recovery,
			// or one Renew later when b's recovery tick came after a's.
			var since time.Duration
			for len(a.View().Members()) == 2 {
				require.LessOrEqual(t, since, leaseDuration, "b still a member")
				ca.Advance(leaseRenew)
				since += leaseRenew
				tick(t, a)
			}
			require.GreaterOrEqual(t, since, leaseDuration, "b dropped early")
			requireMembers(t, a, "coordinator-a")
		})
	}
}

// TestFlakyAPIStillDropsADeadPeer: b stops for real and every other tick
// of a fails. Only the time between two successful lists beyond one Renew
// is unobserved, so each 2×Renew cycle counts Renew of b's age: b's age
// reaches Duration (15 s) after three cycles, at the successful tick 30 s
// after b was last seen renewed, and not before.
func TestFlakyAPIStillDropsADeadPeer(t *testing.T) {
	_, c := startMembers(t)
	var fail atomic.Bool
	ca, cb := newClock(), newClock()
	a, b := replica(failing(c, &fail), "coordinator-a", ca), replica(c, "coordinator-b", cb)
	tick(t, a, b, a) // a sees b at ca's start; b stops here
	requireMembers(t, a, "coordinator-a", "coordinator-b")

	var since time.Duration
	for i := 0; len(a.View().Members()) == 2; i++ {
		require.Less(t, since, 2*leaseDuration, "a dead peer kept by a flaky API")
		ca.Advance(leaseRenew)
		since += leaseRenew
		fail.Store(i%2 == 0)
		if err := a.Tick(t.Context()); fail.Load() {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
	require.Equal(t, 2*leaseDuration, since, "dropped at the first successful tick with %s observed", leaseDuration)
	requireMembers(t, a, "coordinator-a")
}

// TestLongPauseDropsNobody: a's clock jumps ten Durations between two
// successful ticks (the process was paused), and b, paused too, has not
// renewed: a keeps b.
func TestLongPauseDropsNobody(t *testing.T) {
	_, c := startMembers(t)
	a, _, ca, _ := twoReplicas(t, c)
	changed := a.View().Changed()
	ca.Advance(10 * leaseDuration)
	tick(t, a)
	requireMembers(t, a, "coordinator-a", "coordinator-b")
	require.False(t, fired(changed))
}

// TestTickIsBounded: a tick whose calls hang fails within about Renew and
// leaves the view as it was.
func TestTickIsBounded(t *testing.T) {
	_, c := startMembers(t)
	var hang atomic.Bool
	hanging := interceptor.NewClient(c, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if hang.Load() {
				<-ctx.Done()
				return ctx.Err()
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	const renew = 300 * time.Millisecond
	ca := newClock()
	a := kube.NewLeaseMembers(hanging, kube.LeaseOptions{
		Namespace: names.SystemNamespace, PodName: "coordinator-a", PodUID: "uid-a",
		Self: self("coordinator-a"), Duration: time.Second, Renew: renew, Now: ca.Now,
	})
	tick(t, a)
	requireMembers(t, a, "coordinator-a")
	changed := a.View().Changed()

	hang.Store(true)
	ca.Advance(renew)
	start := time.Now()
	err := a.Tick(t.Context())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), renew+2*time.Second)
	requireMembers(t, a, "coordinator-a")
	require.False(t, fired(changed))
}

// keyOwnedBy returns a run key that the members of v place on id.
func keyOwnedBy(t *testing.T, v member.View, id string) string {
	t.Helper()
	for i := range 10000 {
		k := member.RunKey("ns", fmt.Sprintf("run-%d", i))
		if m, _, ok := v.Owner(k); ok && m.ID == id {
			return k
		}
	}
	t.Fatalf("no key owned by %s", id)
	return ""
}

// leaveNow runs m until it has ticked once and left.
func leaveNow(t *testing.T, m *kube.LeaseMembers) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, m.Run(ctx))
}

// TestLeavingReplicaRemovesItselfFromItsView: once Run has returned, the
// view never answers self: a run goes to the peer, or, alone, the
// membership is not known.
func TestLeavingReplicaRemovesItselfFromItsView(t *testing.T) {
	_, c := startMembers(t)
	a, _, _, _ := twoReplicas(t, c)
	key := keyOwnedBy(t, a.View(), "coordinator-a")
	leaveNow(t, a)
	m, isSelf, ok := a.View().Owner(key)
	require.True(t, ok)
	require.False(t, isSelf)
	require.Equal(t, self("coordinator-b"), m)
	_, err := getLease(t, c, "coordinator-a")
	require.True(t, apierrors.IsNotFound(err), "Lease left behind: %v", err)

	require.NoError(t, c.Delete(t.Context(), &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
		Name: "coordinator-b", Namespace: names.SystemNamespace}}))
	alone := replica(c, "coordinator-alone", newClock())
	tick(t, alone)
	key = keyOwnedBy(t, alone.View(), "coordinator-alone")
	leaveNow(t, alone)
	_, isSelf, ok = alone.View().Owner(key)
	require.False(t, ok)
	require.False(t, isSelf)
}

// listFails fails only the List of c.
func listFails(c client.WithWatch) client.Client {
	return interceptor.NewClient(c, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("list refused")
		},
	})
}

// TestFailedListFreezesView: a renewal that succeeds is not enough to
// replace the view.
func TestFailedListFreezesView(t *testing.T) {
	_, c := startMembers(t)
	ca := newClock()
	a := replica(listFails(c), "coordinator-a", ca)
	require.Error(t, a.Tick(t.Context()))
	_, _, ok := a.View().Owner("k")
	require.False(t, ok, "own Lease written, list failed: still unknown")
}

func TestSkewedClocksDoNotMatter(t *testing.T) {
	_, c := startMembers(t)
	ca := newClock()
	cb := &fakeClock{t: ca.Now().Add(-time.Hour)}
	a, b := replica(c, "coordinator-a", ca), replica(c, "coordinator-b", cb)
	tick(t, a, b)
	for range 10 {
		ca.Advance(leaseRenew)
		cb.Advance(leaseRenew)
		tick(t, b, a)
		requireMembers(t, a, "coordinator-a", "coordinator-b")
	}
}

func getLease(t *testing.T, c client.Client, pod string) (*coordinationv1.Lease, error) {
	t.Helper()
	l := &coordinationv1.Lease{}
	err := c.Get(t.Context(), types.NamespacedName{Namespace: names.SystemNamespace, Name: pod}, l)
	return l, err
}

func TestRunDeletesLeaseOnExit(t *testing.T) {
	_, c := startMembers(t)
	m := kube.NewLeaseMembers(c, kube.LeaseOptions{
		Namespace: names.SystemNamespace, PodName: "coordinator-a", PodUID: "uid-a",
		Self: self("coordinator-a"), Duration: time.Second, Renew: 50 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	require.Eventually(t, func() bool { return len(m.View().Members()) == 1 }, 10*time.Second, 10*time.Millisecond)
	_, err := getLease(t, c, "coordinator-a")
	require.NoError(t, err)

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	_, err = getLease(t, c, "coordinator-a")
	require.True(t, apierrors.IsNotFound(err), "Lease left behind: %v", err)
}

func requireShape(t *testing.T, l *coordinationv1.Lease, pod, uid string) {
	t.Helper()
	require.Equal(t, "true", l.Labels[names.LabelMember])
	require.Equal(t, pod+":8044", l.Annotations[names.AnnotationShimAddr])
	require.Equal(t, pod+":8045", l.Annotations[names.AnnotationAPIAddr])
	require.Equal(t, ptr.To(pod), l.Spec.HolderIdentity)
	require.Equal(t, ptr.To[int32](15), l.Spec.LeaseDurationSeconds)
	require.NotNil(t, l.Spec.RenewTime)
	require.Equal(t, []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: pod, UID: types.UID(uid)}},
		l.OwnerReferences, "owned by the pod, without blockOwnerDeletion")
}

func TestLeaseShape(t *testing.T) {
	_, c := startMembers(t)
	ca := newClock()
	a := replica(c, "coordinator-a", ca)
	tick(t, a)
	l, err := getLease(t, c, "coordinator-a")
	require.NoError(t, err)
	requireShape(t, l, "coordinator-a", "uid-coordinator-a")
	first := l.Spec.RenewTime.Time

	ca.Advance(leaseRenew)
	tick(t, a)
	l, err = getLease(t, c, "coordinator-a")
	require.NoError(t, err)
	require.Equal(t, leaseRenew, l.Spec.RenewTime.Sub(first), "renewed by the replica's clock")
}

// TestTakesOverOwnLease: a Lease named after this pod but owned by an
// earlier pod of the same name is taken over, owner reference included.
func TestTakesOverOwnLease(t *testing.T) {
	ctx, c := startMembers(t)
	ca := newClock()
	deadLease(t, c, "coordinator-a", ca.Now().Add(-time.Hour))
	l, err := getLease(t, c, "coordinator-a")
	require.NoError(t, err)
	l.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "coordinator-a", UID: "uid-earlier"}}
	l.Annotations[names.AnnotationShimAddr] = "10.0.0.1:8044"
	require.NoError(t, c.Update(ctx, l))

	a := replica(c, "coordinator-a", ca)
	tick(t, a)
	l, err = getLease(t, c, "coordinator-a")
	require.NoError(t, err)
	requireShape(t, l, "coordinator-a", "uid-coordinator-a")
	requireMembers(t, a, "coordinator-a")
}

// TestLeaseCaps: a replica announces its capabilities in its Lease
// (comma-separated) and reads the others'; one of an older version
// announces none.
func TestLeaseCaps(t *testing.T) {
	_, c := startMembers(t)
	withCaps := func(pod string, clock *fakeClock, caps ...string) *kube.LeaseMembers {
		s := self(pod)
		s.Caps = caps
		return kube.NewLeaseMembers(c, kube.LeaseOptions{Namespace: names.SystemNamespace, PodName: pod,
			PodUID: "uid-" + pod, Self: s, Duration: leaseDuration, Renew: leaseRenew, Now: clock.Now})
	}
	ca, cb := newClock(), newClock()
	a := withCaps("coordinator-a", ca, names.CapTrim, "other")
	b := withCaps("coordinator-b", cb)
	tick(t, a, b, a)
	l, err := getLease(t, c, "coordinator-a")
	require.NoError(t, err)
	require.Equal(t, names.CapTrim+",other", l.Annotations[names.AnnotationCaps])
	l, err = getLease(t, c, "coordinator-b")
	require.NoError(t, err)
	require.NotContains(t, l.Annotations, names.AnnotationCaps)
	ms := a.View().Members()
	require.Len(t, ms, 2)
	require.Equal(t, []string{names.CapTrim, "other"}, ms[0].Caps)
	require.Empty(t, ms[1].Caps)
	require.False(t, member.AllHave(ms, names.CapTrim))

	b = withCaps("coordinator-b", cb, names.CapTrim) // b upgraded
	tick(t, b, a)
	require.True(t, member.AllHave(a.View().Members(), names.CapTrim))
}

// TestFreshness: the view is fresh while the last successful list is less
// than the Lease duration old. Failed ticks keep the view (frozen) and,
// once the last success is a Duration old, it is no longer fresh, so the
// trim gate closes (cmd/runnel-coordinator); the next successful tick makes
// it fresh again.
func TestFreshness(t *testing.T) {
	var fail atomic.Bool
	clock := newClock()
	c := fake.NewClientBuilder().WithScheme(envtest.Scheme).Build()
	a := replica(failing(c, &fail), "coordinator-a", clock)
	require.False(t, a.Fresh(), "no view before the first tick")
	tick(t, a)
	require.True(t, a.Fresh())

	fail.Store(true)
	clock.Advance(leaseDuration - time.Second)
	require.Error(t, a.Tick(t.Context()))
	require.True(t, a.Fresh(), "the last list is less than a Duration old")
	clock.Advance(time.Second)
	require.Error(t, a.Tick(t.Context()))
	requireMembers(t, a, "coordinator-a")
	require.False(t, a.Fresh(), "the view is kept but a Duration old")

	require.Zero(t, a.Regained(), "the first list and one inside the Duration end no stale period")
	fail.Store(false)
	tick(t, a)
	require.True(t, a.Fresh())
	require.EqualValues(t, 1, a.Regained(), "the list that ended the stale period")
	clock.Advance(leaseDuration - time.Second)
	tick(t, a)
	require.EqualValues(t, 1, a.Regained(), "a list inside the Duration")
	clock.Advance(leaseDuration)
	require.False(t, a.Fresh(), "no tick for a Duration")
	tick(t, a)
	require.EqualValues(t, 2, a.Regained(), "stale without a failed tick counts as well")
}
