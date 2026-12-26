package kube_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/envtest"
)

// queuePusher binds service account sa in namespace to a Role allowing
// verbs on queues/items.
func (e *env) queuePusher(namespace, sa string, verbs ...string) {
	e.t.Helper()
	e.create(&rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "push-" + sa, Namespace: namespace},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{names.APIGroup},
			Resources: []string{names.QueueResource + "/" + names.QueueItemsSubresource}, Verbs: verbs}},
	})
	e.create(&rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "push-" + sa, Namespace: namespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "push-" + sa},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: sa, Namespace: ns}},
	})
}

// TestQueueAuthorizerAllowsBoundVerb: a service account bound to create on
// queues/items may create items, may not delete them, and no verb outside
// create, get, update and delete is allowed at all.
func TestQueueAuthorizerAllowsBoundVerb(t *testing.T) {
	e := start(t)
	e.queuePusher(ns, nodeSA, "create", "list")
	tok := e.token(ns, nodeSA, names.TokenAudience, nil)
	require.Eventually(t, func() bool {
		return kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).Queues()(e.ctx, tok, ns, "q1", "create") == nil
	}, 10*time.Second, 50*time.Millisecond)

	authz := kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).Queues()
	require.NoError(t, authz(e.ctx, tok, ns, "q1", "create"))
	require.NoError(t, authz(e.ctx, tok, ns, "q2", "create"), "any queue of the namespace")
	require.ErrorIs(t, authz(e.ctx, tok, ns, "q1", "delete"), queueapi.ErrForbidden)
	require.ErrorIs(t, authz(e.ctx, tok, ns, "q1", "list"), queueapi.ErrForbidden, "not a verb of the queue API, though bound")
	require.ErrorIs(t, authz(e.ctx, tok, ns, "q1", ""), queueapi.ErrForbidden)
	require.ErrorIs(t, authz(e.ctx, "garbage", ns, "q1", "create"), queueapi.ErrUnauthenticated)
	require.ErrorIs(t, authz(e.ctx, e.token(ns, nodeSA, "other", nil), ns, "q1", "create"), queueapi.ErrUnauthenticated)

	// The stream authorizer of the same Access is not answered by it.
	require.ErrorIs(t, kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).Streams()(e.ctx, tok, ns, "q1"),
		readapi.ErrForbidden)
}

func TestQueueAuthorizerOtherNamespaceForbidden(t *testing.T) {
	e := start(t)
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}})
	e.queuePusher(ns, nodeSA, "create", "get", "update", "delete")
	tok := e.token(ns, nodeSA, names.TokenAudience, nil)
	require.Eventually(t, func() bool {
		return kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).Queues()(e.ctx, tok, ns, "q1", "get") == nil
	}, 10*time.Second, 50*time.Millisecond)
	authz := kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).Queues()
	for _, verb := range []string{"create", "get", "update", "delete"} {
		require.NoError(t, authz(e.ctx, tok, ns, "q1", verb), verb)
		require.ErrorIs(t, authz(e.ctx, tok, "team-b", "q1", verb), queueapi.ErrForbidden, verb)
	}
}

// reviewsWith is a client whose TokenReviews authenticate "good" as alice
// and any token starting with "block" only once release is closed (and
// then not at all); allowed decides each access review. It counts the
// TokenReviews entered and the access reviews made.
func reviewsWith(t *testing.T, release <-chan struct{}, entered, sars *atomic.Int32,
	allowed func(*authorizationv1.ResourceAttributes) bool) client.Client {
	return fake.NewClientBuilder().WithScheme(envtest.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			switch o := obj.(type) {
			case *authenticationv1.TokenReview:
				entered.Add(1)
				switch {
				case o.Spec.Token == "good":
					o.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{names.TokenAudience},
						User: authenticationv1.UserInfo{Username: "alice", UID: "u-1", Groups: []string{"devs"}}}
				case strings.HasPrefix(o.Spec.Token, "block"):
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			case *authorizationv1.SubjectAccessReview:
				sars.Add(1)
				o.Status.Allowed = allowed(o.Spec.ResourceAttributes)
				return nil
			}
			return fmt.Errorf("unexpected %T", obj)
		},
	}).Build()
}

// TestQueueAuthorizerSharesTheFreshCap: the stream and queue authorizers
// of one Access share its 16 fresh reviews: 16 stream reviews held open
// make a queue review busy, at once.
func TestQueueAuthorizerSharesTheFreshCap(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var entered, sars atomic.Int32
	a := kube.NewAccess(reviewsWith(t, release, &entered, &sars, func(*authorizationv1.ResourceAttributes) bool { return true }),
		names.TokenAudience, 10*time.Second, time.Now)
	streams, queues := a.Streams(), a.Queues()
	ctx := t.Context()
	require.NoError(t, queues(ctx, "good", ns, "q1", "create"))

	for i := range 16 {
		go func() { _ = streams(ctx, fmt.Sprintf("block-%d", i), ns, "r1") }()
	}
	require.Eventually(t, func() bool { return entered.Load() == 17 }, 5*time.Second, time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- queues(ctx, "good", ns, "q1", "get") }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, queueapi.ErrBusy)
		require.NotErrorIs(t, err, readapi.ErrBusy)
	case <-time.After(time.Second):
		t.Fatal("not answered at once")
	}
	require.NoError(t, queues(ctx, "good", ns, "q1", "create"), "a cached answer costs no review")
	require.EqualValues(t, 17, entered.Load())
}

// TestQueueAuthorizerCachesPerVerb: an answer is cached per verb and per
// authorizer: an allowed get answers neither a delete nor a stream read of
// the same name. The access review asks for the verb on queues/items of
// the queue, in its namespace, as the token's user.
func TestQueueAuthorizerCachesPerVerb(t *testing.T) {
	var entered, sars atomic.Int32
	var last atomic.Pointer[authorizationv1.ResourceAttributes]
	c := reviewsWith(t, nil, &entered, &sars, func(ra *authorizationv1.ResourceAttributes) bool {
		last.Store(ra)
		return ra.Verb == "get"
	})
	a := kube.NewAccess(c, names.TokenAudience, 10*time.Second, time.Now)
	queues := a.Queues()
	ctx := t.Context()

	require.NoError(t, queues(ctx, "good", ns, "q1", "get"))
	require.Equal(t, &authorizationv1.ResourceAttributes{Namespace: ns, Verb: "get", Group: names.APIGroup,
		Resource: names.QueueResource, Subresource: names.QueueItemsSubresource, Name: "q1"}, last.Load())
	require.NoError(t, queues(ctx, "good", ns, "q1", "get"))
	require.EqualValues(t, 1, sars.Load(), "cached")

	require.ErrorIs(t, queues(ctx, "good", ns, "q1", "delete"), queueapi.ErrForbidden)
	require.EqualValues(t, 2, sars.Load(), "another verb is another question")
	require.ErrorIs(t, queues(ctx, "good", ns, "q1", "delete"), queueapi.ErrForbidden)
	require.EqualValues(t, 2, sars.Load(), "a refusal is cached as well")

	require.NoError(t, queues(ctx, "good", ns, "q2", "get"))
	require.EqualValues(t, 3, sars.Load(), "another queue is another question")

	// A stream read of a run of the same name is another question too,
	// though get on runs/streams is "get" as well.
	require.NoError(t, a.Streams()(ctx, "good", ns, "q1"))
	require.EqualValues(t, 4, sars.Load())
	require.Equal(t, names.RunResource, last.Load().Resource)

	// An unauthenticated token is cached apart, per authorizer's error.
	require.ErrorIs(t, queues(ctx, "nobody", ns, "q1", "get"), queueapi.ErrUnauthenticated)
	require.ErrorIs(t, a.Streams()(ctx, "nobody", ns, "q1"), readapi.ErrUnauthenticated)

	// A verb outside the queue API costs no review.
	before := entered.Load()
	require.ErrorIs(t, queues(ctx, "good", ns, "q1", "patch"), queueapi.ErrForbidden)
	require.Equal(t, before, entered.Load())
}

// TestQueueAuthorizerUnavailableIsNotCached: a failed review is
// unavailable, not a refusal, and is reviewed again.
func TestQueueAuthorizerUnavailableIsNotCached(t *testing.T) {
	var reviews atomic.Int32
	c := fake.NewClientBuilder().WithScheme(envtest.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			reviews.Add(1)
			return errors.New("connection refused")
		},
	}).Build()
	queues := kube.NewAccess(c, names.TokenAudience, 10*time.Second, time.Now).Queues()
	for range 2 {
		err := queues(t.Context(), "some-token", ns, "q1", "create")
		require.ErrorIs(t, err, coord.ErrUnavailable)
		require.NotErrorIs(t, err, queueapi.ErrForbidden)
		require.NotErrorIs(t, err, queueapi.ErrUnauthenticated)
	}
	require.EqualValues(t, 2, reviews.Load())
}

// fullRecord is the full run record of run r with resolved, as the
// operator writes it.
func fullRecord(r *v1.Run, resolved []v1.ResolvedNode, at time.Time) history.Record {
	created := r.CreationTimestamp.UTC()
	return history.Record{V: history.SchemaVersion, UID: string(r.UID), Name: r.Name, Namespace: r.Namespace,
		Pipeline: r.Spec.PipelineRef.Name, Phase: history.PhaseRunning, PipelineSpec: &v1.PipelineSpec{},
		Resolved: resolved, CreatedAt: &created, RecordedAt: at, Full: true}
}

// TestRunLookupFallsBackToHistory: a Run deleted and its name reused by a
// new Run. Lookup finds live Runs alone (by name or UID); LookupHistory
// finds the old run's topology by its UID from its newest full history
// record, and, once the new Run is gone too, the name the newest run of
// that name. A UID is found in its own namespace only; answers are kept
// for a while; a failing store is unavailable, never "no run".
func TestRunLookupFallsBackToHistory(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	mem := objstore.NewMem()
	hw := history.NewWriter(mem, "root", "c1")
	lookup := kube.NewRunLookup(ca, history.NewFinder(mem, "root", 0), t.Logf)

	old := e.run("r1")
	e.resolve(old, exampleResolved())
	at := time.Now().UTC()
	require.NoError(t, hw.PutRun(e.ctx, fullRecord(old, nil, at)))                                // at create: not resolved yet
	require.NoError(t, hw.PutRun(e.ctx, fullRecord(old, exampleResolved(), at.Add(time.Second)))) // newest full
	slim := fullRecord(old, nil, at.Add(2*time.Second))
	slim.Full, slim.PipelineSpec = false, nil
	require.NoError(t, hw.PutRun(e.ctx, slim))
	require.NoError(t, e.c.Delete(e.ctx, old))
	require.Eventually(t, func() bool {
		var r v1.Run
		return apierrors.IsNotFound(ca.Get(e.ctx, client.ObjectKeyFromObject(old), &r))
	}, 5*time.Second, 20*time.Millisecond)

	reused := e.run("r1")
	newResolved := exampleResolved()[:1]
	e.resolve(reused, newResolved)
	require.NotEqual(t, old.UID, reused.UID)
	require.NoError(t, hw.PutRun(e.ctx, fullRecord(reused, newResolved, at.Add(3*time.Second))))

	_, err := lookup.Lookup(e.ctx, ns, string(old.UID))
	require.ErrorIs(t, err, readapi.ErrNoRun, "Lookup finds live Runs alone")
	wantOld := exampleTopology(old.UID)
	wantOld.Ended = true
	got, err := lookup.LookupHistory(e.ctx, ns, string(old.UID))
	require.NoError(t, err)
	require.Equal(t, wantOld, got)

	wantNew := exampleTopology(reused.UID)
	wantNew.Nodes = wantNew.Nodes[:1]
	require.Eventually(t, func() bool {
		got, err := lookup.Lookup(e.ctx, ns, "r1")
		return err == nil && len(got.Nodes) == 1
	}, 5*time.Second, 20*time.Millisecond)
	got, err = lookup.Lookup(e.ctx, ns, "r1")
	require.NoError(t, err)
	require.Equal(t, wantNew, got, "the name is the live Run")
	got, err = lookup.Lookup(e.ctx, ns, string(reused.UID))
	require.NoError(t, err)
	require.Equal(t, wantNew, got, "a live Run's UID finds it in the cache")

	// A UID of another namespace's run is not found there.
	_, err = lookup.LookupHistory(e.ctx, "team-b", string(old.UID))
	require.ErrorIs(t, err, readapi.ErrNoRun)
	_, err = lookup.LookupHistory(e.ctx, ns, "never")
	require.ErrorIs(t, err, readapi.ErrNoRun)

	// Both gone: the name is the newest run of that name.
	require.NoError(t, e.c.Delete(e.ctx, reused))
	require.Eventually(t, func() bool {
		var r v1.Run
		return apierrors.IsNotFound(ca.Get(e.ctx, client.ObjectKeyFromObject(reused), &r))
	}, 5*time.Second, 20*time.Millisecond)
	wantNew.Ended = true
	got, err = lookup.LookupHistory(e.ctx, ns, "r1")
	require.NoError(t, err)
	require.Equal(t, wantNew, got)

	// Answers are kept: a miss stays a miss until it expires, without
	// asking the store.
	require.NoError(t, hw.PutRun(e.ctx, fullRecord(&v1.Run{ObjectMeta: metav1.ObjectMeta{Name: "never", Namespace: ns,
		UID: "44444444-4444-4444-4444-444444444444"}, Spec: v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "ingest"}}},
		newResolved, at.Add(4*time.Second))))
	_, err = lookup.LookupHistory(e.ctx, ns, "never")
	require.ErrorIs(t, err, readapi.ErrNoRun, "the miss is kept")
	_, err = kube.NewRunLookup(ca, history.NewFinder(mem, "root", 0), nil).LookupHistory(e.ctx, ns, "never")
	require.NoError(t, err, "a fresh lookup finds it")

	// Without history a Run that is gone is not found.
	_, err = kube.NewRunLookup(ca, nil, nil).LookupHistory(e.ctx, ns, string(old.UID))
	require.ErrorIs(t, err, readapi.ErrNoRun)
	// A store that fails is unavailable, never "no run".
	failing := kube.NewRunLookup(ca, history.NewFinder(failingStore{mem}, "root", 0), nil)
	_, err = failing.LookupHistory(e.ctx, ns, string(old.UID))
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

// TestDeletedRunReadableByConsoleOnly: through the read API, with the
// coordinator's access reviewer and run lookup, a run whose Run is gone is
// found from history for the console's service account alone (by UID and
// by name); a reader the namespace's RoleBindings allow gets 404, as
// namespace names are reused. Who is the console comes from the token's
// review only.
func TestDeletedRunReadableByConsoleOnly(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	const consoleSA = "console"
	e.create(&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: consoleSA, Namespace: ns}})
	e.streamReader(ns, nodeSA)
	e.streamReader(ns, consoleSA)
	console := e.token(ns, consoleSA, names.TokenAudience, nil)
	reader := e.token(ns, nodeSA, names.TokenAudience, nil)
	require.Eventually(t, func() bool {
		a := kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now)
		return a.Streams()(e.ctx, reader, ns, "r1") == nil && a.Streams()(e.ctx, console, ns, "r1") == nil
	}, 10*time.Second, 50*time.Millisecond)

	mem := objstore.NewMem()
	run := e.run("r1")
	e.resolve(run, exampleResolved())
	require.NoError(t, history.NewWriter(mem, "root", "c1").PutRun(e.ctx, fullRecord(run, exampleResolved(), time.Now().UTC())))
	// The run's data is still in the store.
	require.NoError(t, mem.PutIfAbsent(e.ctx, "root/"+ns+"/runs/"+string(run.UID)+"/x", []byte("x"), wire.CRC32C([]byte("x"))))
	require.NoError(t, e.c.Delete(e.ctx, run))
	require.Eventually(t, func() bool {
		var r v1.Run
		return apierrors.IsNotFound(ca.Get(e.ctx, client.ObjectKeyFromObject(run), &r))
	}, 5*time.Second, 20*time.Millisecond)

	access := kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).WithConsole("system:serviceaccount:" + ns + ":" + consoleSA)
	h := readapi.NewHandlerWithHistory(mem, nil, "root", kube.NewRunLookup(ca, history.NewFinder(mem, "root", 0), t.Logf),
		access.Streams(), access.History(), t.Logf)
	get := func(run, token string) int {
		req := httptest.NewRequest(http.MethodGet, names.ReadAPIPrefix+"/namespaces/"+ns+"/runs/"+run+"/nodes/fetch/checkpoints", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	for _, name := range []string{string(run.UID), "r1"} {
		require.Equal(t, http.StatusNotFound, get(name, reader), "a namespace reader, %s", name)
		require.Equal(t, http.StatusOK, get(name, console), "the console, %s", name)
	}
}

// failingStore fails every listing.
type failingStore struct{ objstore.Store }

func (failingStore) List(context.Context, string) ([]objstore.ObjectInfo, error) {
	return nil, errors.New("connection refused")
}

// TestStreamsReadableAfterNamespaceGone: the console's service account
// may read the streams of a namespace that no longer exists (or is being
// deleted), where no RoleBinding can grant it; anyone else may not, and
// the console may not read a live namespace that does not bind it. The
// history authorizer allows the console's service account alone.
func TestStreamsReadableAfterNamespaceGone(t *testing.T) {
	e := start(t)
	const consoleSA = "console"
	e.create(&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: consoleSA, Namespace: ns}})
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}})
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-c"}})
	consoleUser := "system:serviceaccount:" + ns + ":" + consoleSA
	access := func() *kube.Access {
		return kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).WithConsole(consoleUser)
	}
	console := e.token(ns, consoleSA, names.TokenAudience, nil)
	other := e.token(ns, nodeSA, names.TokenAudience, nil)

	streams := access().Streams()
	require.NoError(t, streams(e.ctx, console, "gone", "r1"))
	require.ErrorIs(t, streams(e.ctx, other, "gone", "r1"), readapi.ErrForbidden)
	require.ErrorIs(t, streams(e.ctx, console, "team-b", "r1"), readapi.ErrForbidden, "a live namespace that binds nothing")
	require.ErrorIs(t, streams(e.ctx, "garbage", "gone", "r1"), readapi.ErrUnauthenticated)
	// Without a console user nobody is let in.
	require.ErrorIs(t, kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).Streams()(e.ctx, console, "gone", "r1"),
		readapi.ErrForbidden)

	// A namespace being deleted (envtest has no namespace controller, so
	// it stays Terminating).
	require.NoError(t, e.c.Delete(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-c"}}))
	require.Eventually(t, func() bool {
		var n corev1.Namespace
		return e.c.Get(e.ctx, client.ObjectKey{Name: "team-c"}, &n) == nil && n.DeletionTimestamp != nil
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, access().Streams()(e.ctx, console, "team-c", "r1"))
	require.ErrorIs(t, access().Streams()(e.ctx, other, "team-c", "r1"), readapi.ErrForbidden)

	hist := access().History()
	require.NoError(t, hist(e.ctx, console))
	require.ErrorIs(t, hist(e.ctx, other), readapi.ErrForbidden)
	require.ErrorIs(t, hist(e.ctx, "garbage"), readapi.ErrUnauthenticated)
	require.ErrorIs(t, kube.NewAccess(e.c, names.TokenAudience, 10*time.Second, time.Now).History()(e.ctx, console),
		readapi.ErrForbidden, "without a console user nobody reads history")
}
