package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/envtest"
)

// countingStore counts every call made to the store it wraps.
type countingStore struct {
	objstore.Store
	n atomic.Int64
}

func (s *countingStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	s.n.Add(1)
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

func (s *countingStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	s.n.Add(1)
	return s.Store.Get(ctx, key)
}

func (s *countingStore) Head(ctx context.Context, key string) (int64, uint32, error) {
	s.n.Add(1)
	return s.Store.Head(ctx, key)
}

func (s *countingStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	s.n.Add(1)
	return s.Store.List(ctx, prefix)
}

func (s *countingStore) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	s.n.Add(1)
	return s.Store.ListPages(ctx, prefix, after, fn)
}

func (s *countingStore) Delete(ctx context.Context, key string) error {
	s.n.Add(1)
	return s.Store.Delete(ctx, key)
}

func (s *countingStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	s.n.Add(1)
	return s.Store.ListDirs(ctx, prefix)
}

func (s *countingStore) DeleteMany(ctx context.Context, keys []string) error {
	s.n.Add(1)
	return s.Store.DeleteMany(ctx, keys)
}

// queueCluster is a test API server with what the queue tests need: the
// system namespace and the operator's service account, a project
// namespace with a Queue and a service account allowed to use its items.
type queueCluster struct {
	cfg      *rest.Config // what the coordinator connects with
	c        client.Client
	queue    *v1.Queue
	operator *corev1.ServiceAccount
	pusher   *corev1.ServiceAccount
}

const queueNS = "team-a"

func newQueueCluster(t *testing.T, cfg *rest.Config, c client.Client) *queueCluster {
	t.Helper()
	ctx := t.Context()
	qc := &queueCluster{cfg: cfg, c: c,
		operator: &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: names.OperatorName, Namespace: names.SystemNamespace}},
		pusher:   &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "pusher", Namespace: queueNS}},
		queue:    &v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: queueNS}},
	}
	for _, o := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: queueNS}},
		qc.operator, qc.pusher, qc.queue,
		// As deploy/base/queue-roles.yaml has it.
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: names.QueueAdminRole}, Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{names.APIGroup}, Resources: []string{names.QueueResource + "/" + names.QueueItemsSubresource},
			Verbs: []string{"create", "get", "update", "delete"},
		}}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "pusher", Namespace: queueNS},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: names.QueueAdminRole},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "pusher", Namespace: queueNS}}},
	} {
		require.NoError(t, c.Create(ctx, o))
	}
	return qc
}

// start runs the coordinator with --kube against the cluster, on store,
// with args added, until the test ends.
func (qc *queueCluster) start(t *testing.T, store objstore.Store, args ...string) (string, *syncBuffer) {
	t.Helper()
	return startCoordinatorWith(t, slices.Concat([]string{"--kube", "--kubeconfig", envtest.WriteKubeconfig(t, qc.cfg),
		"--listen", "127.0.0.1:0", "--api-listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0",
		"--s3-bucket", "b", "--plaintext"}, args), kubeEnv, store)
}

// queueRoot is the directory of the Queue's objects in the store.
func (qc *queueCluster) queueRoot() string {
	return queue.Keys{Prefix: names.Product, Namespace: queueNS, QueueUID: string(qc.queue.UID)}.Root()
}

// do sends method path with body (none when empty) and token (none when
// empty) to addr and returns the status code and the body.
func do(t *testing.T, addr, method, path, token, body string) (int, string) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, "http://"+addr+path, r)
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(b)
}

func queueAPIPath(rest string) string {
	return names.QueueAPIPrefix + "/namespaces/" + queueNS + "/queues/q" + rest
}

func dispatchPath(rest string) string {
	return names.DispatchAPIPrefix + "/namespaces/" + queueNS + "/queues/q" + rest
}

// push pushes one item of key through the queue API with token, once the
// Queue cache has synced, and returns its ID.
func push(t *testing.T, addr, token, key string) string {
	t.Helper()
	var code int
	var body string
	require.Eventually(t, func() bool {
		code, body = do(t, addr, http.MethodPost, queueAPIPath("/items"), token, `{"key":"`+key+`","params":{"n":1}}`+"\n")
		return code != http.StatusServiceUnavailable
	}, 15*time.Second, 20*time.Millisecond)
	require.Equal(t, http.StatusOK, code, body)
	var res queue.PushResult
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(body)), &res), body)
	require.Equal(t, "created", res.Result, body)
	return res.ID
}

// TestQueueAPIServedWithKube: with --kube the API port serves the queue
// API; a push by a service account RBAC allows lands in the store under
// the Queue's UID.
func TestQueueAPIServedWithKube(t *testing.T) {
	cfg, c := envtest.Start(t)
	qc := newQueueCluster(t, cfg, c)
	mem := objstore.NewMem()
	addr, _ := qc.start(t, mem, "--queue-sweep", "0")

	tok := saToken(t, c, qc.pusher)
	id := push(t, addr, tok, "k1")
	objs, err := mem.List(t.Context(), qc.queueRoot()+"items/")
	require.NoError(t, err)
	require.Len(t, objs, 1)
	require.True(t, strings.HasSuffix(objs[0].Key, "/"+id), objs[0].Key)

	code, body := do(t, addr, http.MethodGet, queueAPIPath("/items/"+id), tok, "")
	require.Equal(t, http.StatusOK, code, body)
	require.Contains(t, body, `"key":"k1"`)

	// No token, a garbage one, or one without rights on the Queue.
	code, _ = do(t, addr, http.MethodGet, queueAPIPath("/stats"), "", "")
	require.Equal(t, http.StatusUnauthorized, code)
	code, _ = do(t, addr, http.MethodGet, queueAPIPath("/stats"), "garbage", "")
	require.Equal(t, http.StatusUnauthorized, code)
	code, _ = do(t, addr, http.MethodGet, queueAPIPath("/stats"), saToken(t, c, qc.operator), "")
	require.Equal(t, http.StatusForbidden, code)
}

// TestDispatchRoutesRefuseOthers: the dispatch routes take the operator's
// token alone, as the run routes do; a project's token, a garbage one or
// none gets 401 on every one of them, and nothing reaches the store.
func TestDispatchRoutesRefuseOthers(t *testing.T) {
	cfg, c := envtest.Start(t)
	qc := newQueueCluster(t, cfg, c)
	store := &countingStore{Store: objstore.NewMem()}
	// Nothing else calls the store in the background: the history
	// compactor too is off, whose first pass comes whenever it wins its
	// Lease.
	addr, stderr := qc.start(t, store, "--queue-sweep", "0", "--retention-sweep", "0", "--retention-adopt", "0", "--trim-interval", "0",
		"--history-compact-interval", "0")
	uid := string(qc.queue.UID)
	operator := saToken(t, c, qc.operator)
	require.Eventually(t, func() bool {
		code, _ := do(t, addr, http.MethodGet, dispatchPath("/stats?uid="+uid), operator, "")
		return code == http.StatusOK
	}, 15*time.Second, 20*time.Millisecond, stderr.String())

	routes := []struct{ method, path, body string }{
		{http.MethodPost, dispatchPath("/lease"), `{"uid":"` + uid + `","maxConcurrent":1,"limit":1}`},
		{http.MethodPost, dispatchPath("/finish"), `{"uid":"` + uid + `","id":"x","life":"l","attempt":1,"outcome":"succeeded"}`},
		{http.MethodGet, dispatchPath("/running?uid=" + uid), ""},
		{http.MethodGet, dispatchPath("/stats?uid=" + uid), ""},
	}
	before := store.n.Load()
	for _, tok := range []string{saToken(t, c, qc.pusher), "garbage", ""} {
		for _, r := range routes {
			code, body := do(t, addr, r.method, r.path, tok, r.body)
			require.Equal(t, http.StatusUnauthorized, code, "%s %s: %s", r.method, r.path, body)
		}
	}
	require.Equal(t, before, store.n.Load(), "a refused dispatch call reached the store")

	// The operator's lease does reach it.
	code, body := do(t, addr, routes[0].method, routes[0].path, operator, routes[0].body)
	require.Equal(t, http.StatusOK, code, body)
	require.Greater(t, store.n.Load(), before)
}

// TestQueueAPIWaitsForQueues: while the Queue cache cannot sync (here the
// coordinator may not list Queues), the queue API answers 503, and
// readiness, the run routes and the read API are unaffected.
func TestQueueAPIWaitsForQueues(t *testing.T) {
	qc := newQueueClusterWithoutQueues(t)
	admin := qc.c
	addr, stderr := qc.start(t, objstore.NewMem(), "--queue-sweep", "0")

	require.Eventually(t, func() bool { return get(t, addr, "/readyz", "") == http.StatusOK },
		15*time.Second, 20*time.Millisecond, stderr.String())
	operator := saToken(t, admin, qc.operator)
	require.Equal(t, http.StatusNotFound, get(t, addr, runPath, operator))
	require.Equal(t, http.StatusForbidden, get(t, addr, readPath, operator))
	pusher := saToken(t, admin, qc.pusher)
	for range 5 {
		code, body := do(t, addr, http.MethodGet, queueAPIPath("/stats"), pusher, "")
		require.Equal(t, http.StatusServiceUnavailable, code, body)
		code, body = do(t, addr, http.MethodGet, dispatchPath("/stats?uid="+string(qc.queue.UID)), operator, "")
		require.Equal(t, http.StatusServiceUnavailable, code, body)
		time.Sleep(100 * time.Millisecond)
	}
}

// newQueueClusterWithoutQueues is newQueueCluster where the coordinator
// connects as a user whose ClusterRole grants what it needs but queues: its
// Queue cache never syncs.
func newQueueClusterWithoutQueues(t *testing.T) *queueCluster {
	t.Helper()
	const user = "coordinator"
	cfg, admin := envtest.StartAs(t, user)
	qc := newQueueCluster(t, cfg, admin)
	all := []string{"*"}
	ctx := t.Context()
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "no-queues"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: all, Verbs: all},
		{APIGroups: []string{"coordination.k8s.io", "authentication.k8s.io", "authorization.k8s.io"}, Resources: all, Verbs: all},
		{APIGroups: []string{names.APIGroup}, Resources: []string{"runs"}, Verbs: all},
	}}))
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "no-queues"},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "no-queues"},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: user, APIGroup: rbacv1.GroupName}}}))
	return qc
}

// TestQueueSweepDecidesNothingUnsynced: while the Queue cache has not
// synced, the sweeps run and delete nothing, not even the storage of a
// queue whose Queue does not exist.
func TestQueueSweepDecidesNothingUnsynced(t *testing.T) {
	old := minQueueAbsentGap
	minQueueAbsentGap = 0
	t.Cleanup(func() { minQueueAbsentGap = old })
	qc := newQueueClusterWithoutQueues(t)
	mem := objstore.NewMem()
	gone := queue.Keys{Prefix: names.Product, Namespace: queueNS, QueueUID: "no-such-queue"}
	keys := []string{gone.Item("a"), gone.Item("b"), gone.Root() + "ready/x", qc.queueRoot() + "items/c"}
	for _, k := range keys {
		require.NoError(t, mem.PutIfAbsent(t.Context(), k, []byte("{}"), wire.CRC32C([]byte("{}"))))
	}
	addr, stderr := qc.start(t, mem, "--queue-sweep", "20ms")
	require.Eventually(t, func() bool { return get(t, addr, "/readyz", "") == http.StatusOK },
		15*time.Second, 20*time.Millisecond, stderr.String())
	// Several full passes (every sixth of 20 ms ones) find the Queue cache
	// unsynced.
	require.Eventually(t, func() bool {
		return strings.Count(stderr.String(), "queue: sweep: queue "+queueNS+"/no-such-queue") >= 3
	}, 15*time.Second, 20*time.Millisecond, stderr.String())
	for _, k := range keys {
		_, _, err := mem.Head(t.Context(), k)
		require.NoError(t, err, k)
	}
	require.NotContains(t, stderr.String(), "has no Queue")
}

// TestUnknownPathStillAnswers401Before404: a path no route serves is 401
// without the operator's token and 404 with it, as before the queue API;
// without --kube the queue and dispatch prefixes are such paths.
func TestUnknownPathStillAnswers401Before404(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok"), 0o600))
	addr, _ := startCoordinator(t, append(baseArgs, "--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile))
	for _, p := range []string{"/nope", queueAPIPath("/stats"), dispatchPath("/stats?uid=u")} {
		require.Equal(t, http.StatusUnauthorized, get(t, addr, p, ""), p)
		require.Equal(t, http.StatusUnauthorized, get(t, addr, p, "wrong"), p)
		require.Equal(t, http.StatusNotFound, get(t, addr, p, "tok"), p)
	}

	cfg, c := envtest.Start(t)
	qc := newQueueCluster(t, cfg, c)
	addr, stderr := qc.start(t, objstore.NewMem(), "--queue-sweep", "0")
	require.Eventually(t, func() bool { return get(t, addr, "/readyz", "") == http.StatusOK },
		15*time.Second, 20*time.Millisecond, stderr.String())
	require.Equal(t, http.StatusUnauthorized, get(t, addr, "/nope", ""))
	require.Equal(t, http.StatusUnauthorized, get(t, addr, "/nope", saToken(t, c, qc.pusher)))
	require.Equal(t, http.StatusNotFound, get(t, addr, "/nope", saToken(t, c, qc.operator)))
}

// TestQueueSweepDeletesAGoneQueue: the storage of a Queue that was deleted
// is deleted by the sweeps, once two of their full passes found it gone.
func TestQueueSweepDeletesAGoneQueue(t *testing.T) {
	old := minQueueAbsentGap
	minQueueAbsentGap = 0
	t.Cleanup(func() { minQueueAbsentGap = old })
	cfg, c := envtest.Start(t)
	qc := newQueueCluster(t, cfg, c)
	mem := objstore.NewMem()
	addr, stderr := qc.start(t, mem, "--queue-sweep", "20ms")

	push(t, addr, saToken(t, c, qc.pusher), "k1")
	// A few full passes with the Queue present delete nothing.
	time.Sleep(time.Second)
	objs, err := mem.List(t.Context(), qc.queueRoot())
	require.NoError(t, err)
	require.NotEmpty(t, objs)

	require.NoError(t, c.Delete(t.Context(), qc.queue))
	require.Eventually(t, func() bool {
		objs, err := mem.List(t.Context(), qc.queueRoot())
		return err == nil && len(objs) == 0
	}, 20*time.Second, 50*time.Millisecond, stderr.String())
	require.Contains(t, stderr.String(), "has no Queue")
}

// fakeSweeps records the passes of queueSweepLoop.
type fakeSweeps struct {
	mu       sync.Mutex
	calls    []string
	inFlight int
	most     int
	block    chan struct{} // when set, Expire waits on it or ctx
	started  chan struct{} // when set, told of every Expire
	err      error
}

func (f *fakeSweeps) call(ctx context.Context, name string) error {
	f.mu.Lock()
	f.calls = append(f.calls, name)
	f.inFlight++
	f.most = max(f.most, f.inFlight)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()
	if name == "E" {
		if f.started != nil {
			select {
			case f.started <- struct{}{}:
			default:
			}
		}
		if f.block != nil {
			select {
			case <-f.block:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return f.err
}

func (f *fakeSweeps) Expire(ctx context.Context) error  { return f.call(ctx, "E") }
func (f *fakeSweeps) Orphans(ctx context.Context) error { return f.call(ctx, "O") }
func (f *fakeSweeps) Deleted(ctx context.Context) error { return f.call(ctx, "D") }

func (f *fakeSweeps) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// TestQueueSweepLoopPasses: every pass expires; the first and every sixth
// after it also repair the index and delete gone queues. A failed pass is
// logged and the loop goes on.
func TestQueueSweepLoopPasses(t *testing.T) {
	f := &fakeSweeps{err: errors.New("boom")}
	var log syncBuffer
	logf := func(format string, a ...any) { _, _ = log.Write([]byte(strings.TrimSpace(format) + "\n")) }
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		queueSweepLoop(ctx, f, time.Millisecond, logf)
	}()
	require.Eventually(t, func() bool { return len(f.snapshot()) >= 21 }, 10*time.Second, time.Millisecond)
	cancel()
	<-done
	full := []string{"E", "O", "D"}
	want := slices.Concat(full, []string{"E", "E", "E", "E", "E"}, full, []string{"E", "E", "E", "E", "E"}, full)
	require.Equal(t, want, f.snapshot()[:len(want)])
	require.Equal(t, 1, f.most, "one pass at a time")
	require.Contains(t, log.String(), "queue sweep")
}

// TestQueueSweepLoopStopsOnShutdown: ending the loop's context ends a pass
// in progress, and the loop returns without starting another.
func TestQueueSweepLoopStopsOnShutdown(t *testing.T) {
	f := &fakeSweeps{block: make(chan struct{}), started: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		queueSweepLoop(ctx, f, time.Millisecond, func(string, ...any) {})
	}()
	<-f.started
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the sweep loop did not stop")
	}
	require.Equal(t, []string{"E"}, f.snapshot(), "nothing after the interrupted pass")
}

func TestQueueFlags(t *testing.T) {
	kube := []string{"--s3-bucket", "b", "--plaintext", "--kube"}
	c, err := parseFlags(kube, kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 10*time.Minute, c.queueSweep)
	require.Equal(t, 32, c.queueRequests)
	require.Equal(t, 8, c.queueRequestsNamespace)

	c, err = parseFlags(with(kube, "--queue-sweep", "0", "--queue-requests", "4", "--queue-requests-namespace", "2"), kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Zero(t, c.queueSweep)
	require.Equal(t, 4, c.queueRequests)
	require.Equal(t, 2, c.queueRequestsNamespace)

	for _, bad := range [][]string{{"--queue-sweep", "-1s"}, {"--queue-requests", "-1"}, {"--queue-requests", "0"},
		{"--queue-requests-namespace", "-1"}, {"--queue-requests-namespace", "0"}} {
		_, err := parseFlags(with(kube, bad...), kubeEnv, io.Discard)
		require.ErrorContains(t, err, bad[0], bad)
		// The queue API is served with --kube alone.
		good := map[string]string{"--queue-sweep": "1m"}[bad[0]]
		if good == "" {
			good = "1"
		}
		_, err = parseFlags(with(baseArgs, bad[0], good), noEnv, io.Discard)
		require.ErrorContains(t, err, "needs --kube", bad)
	}
}

// TestQueueStoreBounds: the queue storage is told the store's bound of one
// call, retries included (twice --store-timeout, objstore.Bounded), and
// holds a swept item's key back for more than twice that.
func TestQueueStoreBounds(t *testing.T) {
	for _, tc := range []struct {
		timeout, bound, gap time.Duration
	}{
		{30 * time.Second, time.Minute, 150 * time.Second},
		{time.Second, 2 * time.Second, 2 * time.Minute},
		{5 * time.Minute, 10 * time.Minute, 20*time.Minute + 30*time.Second},
	} {
		c := config{}
		c.s3.Timeout = tc.timeout
		require.Equal(t, tc.bound, queueCallBound(c), tc.timeout)
		require.Equal(t, tc.gap, queueExpireGap(c), tc.timeout)
		_, err := bucket.New(objstore.NewMem(), "p", queueStoreOptions(c, nil))
		require.NoError(t, err, tc.timeout)
	}
}
