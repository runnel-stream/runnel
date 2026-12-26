package operator

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/notify"
	"runnel.stream/runnel/test/envtest"
)

// labelGroup marks the namespaces of one multi-namespace test, so that its
// manager's Projects sees them and no other test's.
const labelGroup = "test.runnel.stream/group"

// pairManager makes two enrolled namespaces, a and b, and a manager whose
// cache holds the objects of both, with Projects set up on it.
func pairManager(t *testing.T) (a, b *testEnv, mgr ctrl.Manager, p *Projects) {
	t.Helper()
	envs, mgr, p := groupManager(t, 2)
	return envs[0], envs[1], mgr, p
}

// groupManager makes n enrolled namespaces and a manager whose cache holds
// the objects of all of them, with Projects set up on it.
func groupManager(t *testing.T, n int) ([]*testEnv, ctrl.Manager, *Projects) {
	t.Helper()
	envs := make([]*testEnv, n)
	nss := map[string]cache.Config{}
	for i := range envs {
		envs[i], _ = newTestEnvOn(t, server.Client, true)
		nss[envs[i].ns] = cache.Config{}
	}
	a := envs[0]
	group := a.ns
	for _, e := range envs {
		var ns corev1.Namespace
		require.NoError(t, a.c.Get(a.ctx, client.ObjectKey{Name: e.ns}, &ns))
		ns.Labels[labelGroup] = group
		require.NoError(t, a.c.Update(a.ctx, &ns))
	}
	skip := true
	mgr, err := ctrl.NewManager(server.Config, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache: cache.Options{
			DefaultNamespaces: nss,
			ByObject: map[client.Object]cache.ByObject{&corev1.Namespace{}: {
				Label: labels.SelectorFromSet(labels.Set{names.LabelEnvironment: names.EnvironmentEnabled, labelGroup: group}),
			}},
		},
		Controller: config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(t, p.SetupWithManager(mgr))
	return envs, mgr, p
}

// tarpit is a receiver that takes every request and answers only after
// hold (or when the test ends): a receiver that never answers in time.
// hits counts the requests it got.
func tarpit(t *testing.T, hold time.Duration) (url string, hits *atomic.Int32) {
	t.Helper()
	hits = &atomic.Int32{}
	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		select {
		case <-time.After(hold):
		case <-stop:
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stop) }) // runs first: the handlers return
	return srv.URL + "/hook/" + secretPath, hits
}

// TestTestSendsBoundedPerNamespace: six test deliveries of namespace A to
// a receiver that does not answer hold at most one worker (one test in
// flight per namespace); a Notifier made meanwhile in namespace B is Ready
// at once, not after A's tries.
func TestTestSendsBoundedPerNamespace(t *testing.T) {
	t.Parallel()
	a, b, mgr, p := pairManager(t)
	ctx, cancel := context.WithCancel(a.ctx)
	r := &NotifierReconciler{Client: mgr.GetClient(), Projects: p, Now: time.Now, Recorder: a.events,
		StartCheck: 100 * time.Millisecond, AllowAny: true,
		Notify:  notify.NewClient(notify.Options{AllowAnyAddress: true}),
		Recheck: notifierRecheckForTests, TestInterval: time.Millisecond}
	require.NoError(t, r.SetupWithManager(mgr))
	runManager(t, mgr, ctx, cancel)

	const hold = 8 * time.Second
	url, hits := tarpit(t, hold)
	ea, eb := &notifierEnv{testEnv: a}, &notifierEnv{testEnv: b, recv: newReceiver(t)}
	ea.putSecret("hook", true, map[string]string{"url": url})
	eb.putSecret("hook", true, map[string]string{"url": eb.recv.url()})
	for i := range 6 {
		name := fmt.Sprintf("n%d", i)
		ea.createNotifier(name)
		ea.waitReady(name, metav1.ConditionTrue, reasonNotifierReady)
	}
	for i := range 6 {
		ea.annotate(fmt.Sprintf("n%d", i), names.AnnotationTestDelivery, fmt.Sprintf("1-n%d", i))
	}
	require.Eventually(t, func() bool { return hits.Load() >= 1 }, waitTimeout, waitTick)
	time.Sleep(300 * time.Millisecond) // the other tests' passes run meanwhile
	require.EqualValues(t, 1, hits.Load(), "one test in flight per namespace")

	start := time.Now()
	eb.createNotifier("b")
	eb.waitReady("b", metav1.ConditionTrue, reasonNotifierReady)
	require.Less(t, time.Since(start), 3*time.Second, "B waited for A's tests")
	eb.annotate("b", names.AnnotationTestDelivery, "1-b")
	eb.waitTest("b", "1-b")
	require.Less(t, time.Since(start), 4*time.Second, "B's test waited for A's")
}

// TestDeliveryFairBetweenNamespaces: namespace A has eight Notifiers whose
// receiver never answers in time and six failed Runs; a Run of namespace B
// that ends meanwhile is posted within seconds, not after A's tries. A's
// sends in flight stay within sendsPerNamespace, and every Run of A gets
// its entries at once.
func TestDeliveryFairBetweenNamespaces(t *testing.T) {
	t.Parallel()
	a, b, mgr, p := pairManager(t)
	ctx, cancel := context.WithCancel(a.ctx)
	r := &DeliveryReconciler{Client: mgr.GetClient(), Projects: p, Now: time.Now, Recorder: a.events,
		StartCheck: 100 * time.Millisecond, AllowAny: true,
		Notify: notify.NewClient(notify.Options{AllowAnyAddress: true}), Waits: deliveryWaits}
	require.NoError(t, r.SetupWithManager(mgr))
	runManager(t, mgr, ctx, cancel)

	const hold = 8 * time.Second
	url, hits := tarpit(t, hold)
	da := &deliveryEnv{notifierEnv: &notifierEnv{testEnv: a}, clock: &queueClock{}}
	db := &deliveryEnv{notifierEnv: &notifierEnv{testEnv: b}, recv: newScriptReceiver(t), clock: &queueClock{}}
	da.putSecret("hook", true, map[string]string{"url": url})
	db.putSecret("hook", true, map[string]string{"url": db.recv.url()})
	for i := range 8 {
		da.createNotifier(fmt.Sprintf("n%d", i))
	}
	ops := db.createNotifier("ops")
	waitCached(t, mgr.GetClient(), a.ns, 8)
	waitCached(t, mgr.GetClient(), b.ns, 1)
	// A pass over a Run whose namespace is still syncing comes back in
	// syncingRequeue: B could be delivered before A's Runs had a pass.
	waitProjects(t, p, a.ns, b.ns)

	const runs = 6
	for i := range runs {
		name := fmt.Sprintf("a%d", i)
		da.newRun(name, pipelineName)
		da.end(name, v1alpha1.RunFailed, time.Now())
	}
	require.Eventually(t, func() bool { return hits.Load() >= 1 }, waitTimeout, waitTick)

	start := time.Now()
	run := db.newRun("b", pipelineName)
	db.end("b", v1alpha1.RunFailed, time.Now())
	require.Eventually(t, func() bool { return len(db.recv.to(idOf(run, ops))) == 1 }, 3*time.Second, waitTick,
		"B's POST waited for A's receivers")
	db.waitEntry("b", "ops", v1alpha1.NotificationDelivered)
	require.Less(t, time.Since(start), hold/2)
	// Within hold/4, so while A's first tries still hold every slot of A:
	// no Run's entries wait for a slot.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for i := range runs {
			assert.Len(c, da.getRun(fmt.Sprintf("a%d", i)).Status.Notifications, 8, "run a%d has its entries", i)
		}
	}, hold/4, waitTick)
	require.LessOrEqual(t, hits.Load(), int32(sendsPerNamespace), "A's sends in flight are bounded")
	require.LessOrEqual(t, r.slots.inFlight(a.ns), sendsPerNamespace)
}

// waitCached waits for c's cache to hold n Notifiers in namespace.
func waitCached(t *testing.T, c client.Client, namespace string, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var list v1alpha1.NotifierList
		return c.List(context.Background(), &list, client.InNamespace(namespace)) == nil && len(list.Items) == n
	}, waitTimeout, waitTick)
}

// waitProjects waits until p has every namespace enrolled and synced.
func waitProjects(t *testing.T, p *Projects, namespaces ...string) {
	t.Helper()
	for _, ns := range namespaces {
		require.Eventually(t, func() bool { return p.State(ns) == ProjectReady }, waitTimeout, waitTick, "project %s is ready", ns)
	}
}

// runGetCounter counts the Gets of Runs through its client: one per pass
// of the delivery controller.
type runGetCounter struct {
	client.Client
	gets atomic.Int64
}

func (c *runGetCounter) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1alpha1.Run); ok {
		c.gets.Add(1)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// gate is a receiver that holds every request until opened, then answers
// 204 at once.
func gate(t *testing.T) (url string, hits *atomic.Int32, open func()) {
	t.Helper()
	hits = &atomic.Int32{}
	ch := make(chan struct{})
	var once sync.Once
	open = func() { once.Do(func() { close(ch) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		<-ch
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(open) // runs first: the handlers return
	return srv.URL + "/hook/" + secretPath, hits, open
}

// TestParkedRunsDoNotPoll: 200 failed Runs of namespace A wait for A's
// four slots without polling: over 3 s with every slot held, the passes
// are a handful, not thousands; B's Run is posted within 3 s meanwhile;
// once A's receiver answers, every Run of A is delivered, including the
// ones parked behind a Run deleted while it waited.
func TestParkedRunsDoNotPoll(t *testing.T) {
	t.Parallel()
	a, b, mgr, p := pairManager(t)
	ctx, cancel := context.WithCancel(a.ctx)
	counter := &runGetCounter{Client: mgr.GetClient()}
	r := &DeliveryReconciler{Client: counter, Projects: p, Now: time.Now, Recorder: a.events,
		StartCheck: 100 * time.Millisecond, AllowAny: true,
		Notify: notify.NewClient(notify.Options{AllowAnyAddress: true}), Waits: deliveryWaits}
	require.NoError(t, r.SetupWithManager(mgr))
	runManager(t, mgr, ctx, cancel)

	url, hits, open := gate(t)
	da := &deliveryEnv{notifierEnv: &notifierEnv{testEnv: a}, clock: &queueClock{}}
	db := &deliveryEnv{notifierEnv: &notifierEnv{testEnv: b}, recv: newScriptReceiver(t), clock: &queueClock{}}
	da.putSecret("hook", true, map[string]string{"url": url})
	db.putSecret("hook", true, map[string]string{"url": db.recv.url()})
	da.createNotifier("ops")
	ops := db.createNotifier("ops")
	waitCached(t, mgr.GetClient(), a.ns, 1)
	waitCached(t, mgr.GetClient(), b.ns, 1)

	const runs = 200
	for i := range runs {
		name := fmt.Sprintf("a%03d", i)
		da.newRun(name, pipelineName)
		da.end(name, v1alpha1.RunFailed, time.Now())
	}
	require.Eventually(t, func() bool {
		var list v1alpha1.RunList
		if a.c.List(a.ctx, &list, client.InNamespace(a.ns)) != nil {
			return false
		}
		n := 0
		for _, run := range list.Items {
			if len(run.Status.Notifications) == 1 {
				n++
			}
		}
		return n == runs
	}, waitTimeout, waitTick, "every Run has its entry")
	require.Eventually(t, func() bool { return hits.Load() >= sendsPerNamespace }, waitTimeout, waitTick)
	time.Sleep(200 * time.Millisecond) // the last passes of the creations settle

	before := counter.gets.Load()
	run := db.newRun("b", pipelineName)
	db.end("b", v1alpha1.RunFailed, time.Now())
	require.Eventually(t, func() bool { return len(db.recv.to(idOf(run, ops))) == 1 }, 3*time.Second, waitTick,
		"B's POST waited behind A's parked Runs")
	time.Sleep(3 * time.Second)
	passes := counter.gets.Load() - before
	require.Less(t, passes, int64(40), "%d passes in 3 s: parked Runs poll", passes)
	require.EqualValues(t, sendsPerNamespace, hits.Load(), "A's slots stay held")

	// One parked Run goes away; the list must not stall on it.
	require.NoError(t, a.c.Delete(a.ctx, &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "a150", Namespace: a.ns}}))
	open()
	require.Eventually(t, func() bool {
		var list v1alpha1.RunList
		if a.c.List(a.ctx, &list, client.InNamespace(a.ns)) != nil {
			return false
		}
		n := 0
		for _, run := range list.Items {
			if en := entry(&run, "ops"); en != nil && en.State == v1alpha1.NotificationDelivered {
				n++
			}
		}
		return n == runs-1
	}, 3*waitTimeout, 100*time.Millisecond, "every remaining Run of A is delivered")
}

// TestTestSendsHoldNoWorker: four namespaces each send a test to a
// receiver that does not answer; the sends hold no worker, so a Notifier
// made in a fifth namespace is Ready within 2 s, and each test is answered
// once its receiver answers.
func TestTestSendsHoldNoWorker(t *testing.T) {
	t.Parallel()
	envs, mgr, p := groupManager(t, 5)
	a := envs[0]
	ctx, cancel := context.WithCancel(a.ctx)
	r := &NotifierReconciler{Client: mgr.GetClient(), Projects: p, Now: time.Now, Recorder: a.events,
		StartCheck: 100 * time.Millisecond, AllowAny: true,
		Notify:  notify.NewClient(notify.Options{AllowAnyAddress: true}),
		Recheck: notifierRecheckForTests, TestInterval: time.Millisecond}
	require.NoError(t, r.SetupWithManager(mgr))
	runManager(t, mgr, ctx, cancel)

	url, hits, open := gate(t)
	for _, e := range envs[:4] {
		ne := &notifierEnv{testEnv: e}
		ne.putSecret("hook", true, map[string]string{"url": url})
		ne.createNotifier("n")
		ne.waitReady("n", metav1.ConditionTrue, reasonNotifierReady)
		ne.annotate("n", names.AnnotationTestDelivery, "1-t")
	}
	require.Eventually(t, func() bool { return hits.Load() == 4 }, waitTimeout, waitTick)

	last := &notifierEnv{testEnv: envs[4], recv: newReceiver(t)}
	last.putSecret("hook", true, map[string]string{"url": last.recv.url()})
	start := time.Now()
	last.createNotifier("n")
	last.waitReady("n", metav1.ConditionTrue, reasonNotifierReady)
	require.Less(t, time.Since(start), 2*time.Second, "Ready waited for other namespaces' tests")

	open()
	for _, e := range envs[:4] {
		n := (&notifierEnv{testEnv: e}).waitTest("n", "1-t")
		require.True(t, n.Status.LastTest.Delivered)
	}
	require.EqualValues(t, 4, hits.Load(), "each test sent once")
}
