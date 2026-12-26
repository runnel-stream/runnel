package kube_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/test/envtest"
)

func (e *env) queue(namespace, name string, lbls map[string]string) *v1.Queue {
	e.t.Helper()
	q := &v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: lbls}}
	e.create(q)
	return q
}

// TestQueueLookup: the coordinator's cache (NewRunCache) holds Queues; a
// Queue there before the cache started is found as soon as it has synced;
// a missing one is ErrNoQueue; nothing is told before synced reports true.
func TestQueueLookup(t *testing.T) {
	e := start(t)
	before := e.queue(ns, "early", nil)
	ca := e.startCache()
	var synced atomic.Bool
	lookup := kube.NewQueueLookup(ca, synced.Load)

	_, err := lookup.Lookup(e.ctx, ns, "early")
	require.ErrorIs(t, err, coord.ErrUnavailable, "not synced: tells nothing")
	require.NotErrorIs(t, err, queueapi.ErrNoQueue)
	synced.Store(true)

	info, err := lookup.Lookup(e.ctx, ns, "early")
	require.NoError(t, err, "the cache's sync covers Queues")
	require.Equal(t, queueapi.QueueInfo{UID: string(before.UID), KeepFinished: 720 * time.Hour}, info, "keepFinished defaulted")

	q := &v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "late", Namespace: ns},
		Spec: v1.QueueSpec{KeepFinished: &metav1.Duration{Duration: 90 * time.Minute}}}
	e.create(q)
	require.Eventually(t, func() bool {
		info, err := lookup.Lookup(e.ctx, ns, "late")
		return err == nil && info == queueapi.QueueInfo{UID: string(q.UID), KeepFinished: 90 * time.Minute}
	}, 5*time.Second, 20*time.Millisecond)

	_, err = lookup.Lookup(e.ctx, ns, "missing")
	require.ErrorIs(t, err, queueapi.ErrNoQueue)
	_, err = lookup.Lookup(e.ctx, "team-b", "early")
	require.ErrorIs(t, err, queueapi.ErrNoQueue, "looked up in its namespace")

	require.NoError(t, e.c.Delete(e.ctx, q))
	require.Eventually(t, func() bool {
		_, err := lookup.Lookup(e.ctx, ns, "late")
		return errors.Is(err, queueapi.ErrNoQueue)
	}, 5*time.Second, 20*time.Millisecond)
}

// TestSweepQueuesKnown: Known reads the cache by namespace and UID, and
// fails until the cache has synced.
func TestSweepQueuesKnown(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	var synced atomic.Bool
	queues := kube.NewSweepQueues(ca, e.c, synced.Load)
	q := e.queue(ns, "q1", nil)

	_, err := queues.Known(e.ctx, ns, string(q.UID))
	require.ErrorIs(t, err, coord.ErrUnavailable, "not synced: an error, not false")
	synced.Store(true)
	require.Eventually(t, func() bool {
		ok, err := queues.Known(e.ctx, ns, string(q.UID))
		require.NoError(t, err)
		return ok
	}, 5*time.Second, 20*time.Millisecond)
	ok, err := queues.Known(e.ctx, ns, "no-such-uid")
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = queues.Known(e.ctx, "team-b", string(q.UID))
	require.NoError(t, err)
	require.False(t, ok, "a UID is looked up in its namespace")
}

// TestSweepQueuesConfirmAbsent: the uncached read asks the API server: a
// Queue present there and missing from a stale cache is reported present;
// a UID no Queue has is absent; an API server that does not answer is an
// error, never "absent".
func TestSweepQueuesConfirmAbsent(t *testing.T) {
	e := start(t)
	// The cache sees only labelled Queues: one it lags behind.
	visible := names.APIGroup + "/test-visible"
	ca, err := cache.New(e.cfg, cache.Options{Scheme: envtest.Scheme, ByObject: map[client.Object]cache.ByObject{
		&v1.Queue{}: {Label: labels.SelectorFromSet(labels.Set{visible: "true"})},
	}})
	require.NoError(t, err)
	_, err = ca.GetInformer(e.ctx, &v1.Queue{})
	require.NoError(t, err)
	go func() { _ = ca.Start(e.ctx) }()
	require.True(t, ca.WaitForCacheSync(e.ctx))
	queues := kube.NewSweepQueues(ca, e.c, func() bool { return true })

	for i := range 3 {
		e.queue(ns, fmt.Sprintf("other-%d", i), nil)
	}
	q := e.queue(ns, "x", nil)
	known, err := queues.Known(e.ctx, ns, string(q.UID))
	require.NoError(t, err)
	require.False(t, known, "the stale cache does not show it")
	absent, err := queues.ConfirmAbsent(e.ctx, ns, string(q.UID))
	require.NoError(t, err)
	require.False(t, absent, "the API server does")
	absent, err = queues.ConfirmAbsent(e.ctx, ns, "no-such-uid")
	require.NoError(t, err)
	require.True(t, absent)
	absent, err = queues.ConfirmAbsent(e.ctx, "team-b", string(q.UID))
	require.NoError(t, err)
	require.True(t, absent, "looked up in its namespace")

	down, err := client.New(&rest.Config{Host: "http://127.0.0.1:1", Timeout: 2 * time.Second}, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	absent, err = kube.NewSweepQueues(ca, down, func() bool { return true }).ConfirmAbsent(e.ctx, ns, "no-such-uid")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.False(t, absent)
}

// pagedQueues is a client.Reader whose namespace holds two pages of
// Queues, the second with uid "page-2-queue". It records the continue
// token and limit of each List.
type pagedQueues struct {
	conts  []string
	limits []int64
}

func (p *pagedQueues) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("pagedQueues: no Get")
}

func (p *pagedQueues) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := &client.ListOptions{}
	o.ApplyOptions(opts)
	p.conts, p.limits = append(p.conts, o.Continue), append(p.limits, o.Limit)
	qs := list.(*v1.QueueList)
	switch o.Continue {
	case "":
		for i := range 3 {
			qs.Items = append(qs.Items, v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("q%d", i), UID: types.UID(fmt.Sprintf("page-1-%d", i))}})
		}
		qs.Continue = "page-2"
	case "page-2":
		qs.Items = append(qs.Items, v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "late", UID: "page-2-queue"}})
	default:
		return fmt.Errorf("pagedQueues: unexpected continue token %q", o.Continue)
	}
	return nil
}

// TestSweepQueuesConfirmAbsentReadsEveryPage: absent only once the last
// page was read; a Queue on the second page is found.
func TestSweepQueuesConfirmAbsentReadsEveryPage(t *testing.T) {
	ca := fake.NewClientBuilder().WithScheme(envtest.Scheme).Build()
	for name, c := range map[string]struct {
		uid    string
		absent bool
	}{
		"absent from both pages": {"no-such-uid", true},
		"on the second page":     {"page-2-queue", false},
	} {
		t.Run(name, func(t *testing.T) {
			direct := &pagedQueues{}
			absent, err := kube.NewSweepQueues(ca, direct, func() bool { return true }).ConfirmAbsent(t.Context(), ns, c.uid)
			require.NoError(t, err)
			require.Equal(t, c.absent, absent)
			require.Equal(t, []string{"", "page-2"}, direct.conts, "both pages are read")
			require.Equal(t, []int64{500, 500}, direct.limits)
		})
	}
}

// TestQueueBeingDeleted: a Queue with a deletion timestamp takes no
// pushes (Lookup answers ErrNoQueue) but still exists for the sweeps
// (Known), so its storage is not swept while the object exists.
func TestQueueBeingDeleted(t *testing.T) {
	e := start(t)
	ca, err := kube.NewRunCache(e.ctx, e.cfg, envtest.Scheme)
	require.NoError(t, err)
	go func() { _ = ca.Start(e.ctx) }()
	require.True(t, ca.WaitForCacheSync(e.ctx))
	require.Eventually(t, ca.QueuesSynced, 10*time.Second, 20*time.Millisecond)
	lookup := kube.NewQueueLookup(ca, ca.QueuesSynced)
	queues := kube.NewSweepQueues(ca, e.c, ca.QueuesSynced)

	q := &v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "going", Namespace: ns, Finalizers: []string{names.APIGroup + "/test-hold"}}}
	e.create(q)
	require.Eventually(t, func() bool {
		info, err := lookup.Lookup(e.ctx, ns, "going")
		return err == nil && info.UID == string(q.UID)
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, e.c.Delete(e.ctx, q))
	require.Eventually(t, func() bool {
		_, err := lookup.Lookup(e.ctx, ns, "going")
		return errors.Is(err, queueapi.ErrNoQueue)
	}, 5*time.Second, 20*time.Millisecond, "being deleted: no such queue for the API")
	known, err := queues.Known(e.ctx, ns, string(q.UID))
	require.NoError(t, err)
	require.True(t, known, "still there for the sweeps while the object exists")
	absent, err := queues.ConfirmAbsent(e.ctx, ns, string(q.UID))
	require.NoError(t, err)
	require.False(t, absent)
}

// TestRunsSyncWithoutQueueAccess: a coordinator that may read Runs but not
// Queues (a ClusterRole that lacks queues) still syncs its Runs, so its
// readiness and run paths do not wait on Queues; the Queues stay unsynced,
// the queue lookup is unavailable, Known an error; and the cache still
// stops when its context ends.
func TestRunsSyncWithoutQueueAccess(t *testing.T) {
	const user = "runs-only"
	cfg, admin := envtest.StartAs(t, user)
	e := &env{t: t, ctx: t.Context(), cfg: cfg, c: admin}
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	e.create(&rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{names.APIGroup},
			Resources: []string{names.RunResource}, Verbs: []string{"get", "list", "watch"}}},
	})
	e.create(&rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: user},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: user}},
	})
	r := e.run("r1")
	e.queue(ns, "q1", nil)

	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	ca, err := kube.NewRunCache(ctx, cfg, envtest.Scheme)
	require.NoError(t, err)
	stopped := make(chan error, 1)
	go func() { stopped <- ca.Start(ctx) }()
	wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
	defer wcancel()
	require.True(t, ca.WaitForCacheSync(wctx), "the Runs sync without Queue access")
	require.Eventually(t, func() bool {
		var got v1.Run
		return ca.Get(ctx, client.ObjectKeyFromObject(r), &got) == nil && got.UID == r.UID
	}, 5*time.Second, 20*time.Millisecond, "Runs are read from the cache")

	time.Sleep(time.Second) // the Queue informer has had its tries
	require.False(t, ca.QueuesSynced())
	_, err = kube.NewQueueLookup(ca, ca.QueuesSynced).Lookup(ctx, ns, "q1")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.NotErrorIs(t, err, queueapi.ErrNoQueue)
	_, err = kube.NewSweepQueues(ca, admin, ca.QueuesSynced).Known(ctx, ns, "any-uid")
	require.Error(t, err)

	cancel()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the cache did not stop with its context")
	}
}
