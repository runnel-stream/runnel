package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/notify"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/test/envtest"
)

// deliveryWaits are the controller's Waits in tests.
var deliveryWaits = []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond}

// quiet is how long a test watches for a POST that must not come.
const quiet = time.Second

// hit is one request a scriptReceiver got.
type hit struct {
	at     time.Time
	header http.Header
	body   []byte
}

// scriptReceiver is a webhook receiver on loopback that answers the
// statuses of its script in order, then 204.
type scriptReceiver struct {
	srv    *httptest.Server
	mu     sync.Mutex
	script []int
	hits   []hit
}

func newScriptReceiver(t *testing.T) *scriptReceiver {
	t.Helper()
	r := &scriptReceiver{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.hits = append(r.hits, hit{at: time.Now(), header: req.Header.Clone(), body: b})
		status := http.StatusNoContent
		if len(r.script) > 0 {
			status, r.script = r.script[0], r.script[1:]
		}
		r.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

// answer sets the statuses answered next.
func (r *scriptReceiver) answer(statuses ...int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.script = statuses
}

func (r *scriptReceiver) url() string { return r.srv.URL + "/hook/" + secretPath }

// to returns the requests whose X-Runnel-Delivery is id.
func (r *scriptReceiver) to(id string) []hit {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []hit
	for _, h := range r.hits {
		if h.header.Get("X-Runnel-Delivery") == id {
			out = append(out, h)
		}
	}
	return out
}

func (r *scriptReceiver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.hits)
}

// deliveryEnv is one test's delivery controller on an enrolled namespace:
// no Run controller (tests write a Run's status themselves) and no
// Notifier controller.
type deliveryEnv struct {
	*notifierEnv
	recv  *scriptReceiver
	clock *queueClock
	// strict: the reconciler and its client keep the address rules.
	strict  bool
	waits   []time.Duration
	maxWait time.Duration
	wrap    func(client.Client) client.Client
	// cached is the running manager's client.
	cached client.Client
}

func newDeliveryEnv(t *testing.T) *deliveryEnv {
	t.Helper()
	e, _ := newTestEnvOn(t, server.Client, true)
	return &deliveryEnv{notifierEnv: &notifierEnv{testEnv: e}, recv: newScriptReceiver(t), clock: &queueClock{},
		waits: deliveryWaits}
}

// startDelivery is newDeliveryEnv with the controller started, and the
// Secret hook holding the receiver's URL and a signing key.
func startDelivery(t *testing.T) *deliveryEnv {
	t.Helper()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url(), "key": "s3cret"})
	e.start()
	return e
}

// start runs a manager with a DeliveryReconciler; stop stops it and waits
// for it to end (also called at the end of the test).
func (e *deliveryEnv) start() (stop func()) {
	e.t.Helper()
	ctx, cancel := context.WithCancel(e.ctx)
	mgr := newTestManager(e.t, server.Config, e.ns)
	c := mgr.GetClient()
	e.cached = c
	if e.wrap != nil {
		c = e.wrap(c)
	}
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(e.t, p.SetupWithManager(mgr))
	r := &DeliveryReconciler{Client: c, Projects: p, Now: e.clock.Now, Recorder: e.events,
		StartCheck: 100 * time.Millisecond, AllowAny: !e.strict,
		Notify: notify.NewClient(notify.Options{AllowAnyAddress: !e.strict}),
		Waits:  e.waits, MaxWait: e.maxWait}
	require.NoError(e.t, r.SetupWithManager(mgr))
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				e.t.Errorf("manager: %v", err)
			}
		})
	}
	e.t.Cleanup(stop)
	return stop
}

// newRun creates a Run of pipeline; mutate adjusts it first.
func (e *deliveryEnv) newRun(name, pipeline string, mutate ...func(*v1alpha1.Run)) *v1alpha1.Run {
	e.t.Helper()
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipeline}}}
	for _, m := range mutate {
		m(run)
	}
	require.NoError(e.t, e.c.Create(e.ctx, run))
	return run
}

// end writes the Run's end as the Run controller would: phase, message,
// completion time at, and mutate's changes.
func (e *deliveryEnv) end(name string, phase v1alpha1.RunPhase, at time.Time, mutate ...func(*v1alpha1.RunStatus)) *v1alpha1.Run {
	e.t.Helper()
	var out *v1alpha1.Run
	require.Eventually(e.t, func() bool {
		run := e.getRun(name)
		t := metav1.NewTime(at)
		run.Status.Phase, run.Status.Message, run.Status.CompletionTime = phase, "it ended "+string(phase), &t
		for _, m := range mutate {
			m(&run.Status)
		}
		err := e.c.Status().Update(e.ctx, run)
		require.True(e.t, err == nil || apierrors.IsConflict(err), "%v", err)
		out = run
		return err == nil
	}, waitTimeout, waitTick)
	return out
}

// mergeRun JSON-merge-patches the Run (metadata only).
func (e *deliveryEnv) mergeRun(name string, patch map[string]any) {
	e.t.Helper()
	b, err := json.Marshal(patch)
	require.NoError(e.t, err)
	require.NoError(e.t, e.c.Patch(e.ctx, &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns}},
		client.RawPatch(types.MergePatchType, b)))
}

// waitEntry waits for the Run's entry of notifier to be in state.
func (e *deliveryEnv) waitEntry(run, notifier string, state v1alpha1.NotificationState) *v1alpha1.RunNotification {
	e.t.Helper()
	got := e.waitRun(run, "entry "+notifier+" "+string(state), func(r *v1alpha1.Run) bool {
		en := entry(r, notifier)
		return en != nil && en.State == state
	})
	return entry(got, notifier)
}

// idOf is the delivery ID of run to the Notifier n.
func idOf(run *v1alpha1.Run, n *v1alpha1.Notifier) string { return notify.DeliveryID(run.UID, n.UID) }

// noHitsFor fails if any request to id arrives within d.
func (e *deliveryEnv) noHitsFor(id string, d time.Duration) {
	e.t.Helper()
	time.Sleep(d)
	require.Empty(e.t, e.recv.to(id))
}

// waitHits waits until id has n requests, then returns them.
func (e *deliveryEnv) waitHits(id string, n int) []hit {
	e.t.Helper()
	require.Eventually(e.t, func() bool { return len(e.recv.to(id)) >= n }, waitTimeout, waitTick, "want %d requests", n)
	return e.recv.to(id)
}

func onEvents(list ...v1alpha1.NotifierEvent) func(*v1alpha1.NotifierSpec) {
	return func(s *v1alpha1.NotifierSpec) { s.Events = list }
}

func signed(s *v1alpha1.NotifierSpec) { s.SecretRef.SigningKey = "key" }

// eventsWith returns the Events that start with prefix and contain part.
func (e *deliveryEnv) eventsWith(prefix, part string) []string {
	var out []string
	for _, ev := range e.events.List() {
		if strings.HasPrefix(ev, prefix) && strings.Contains(ev, part) {
			out = append(out, ev)
		}
	}
	return out
}

// TestFailedRunDelivered: a failed top-level Run is posted once, signed,
// with its delivery ID; the Run records the entry Delivered and the
// Notifier its last delivery and count.
func TestFailedRunDelivered(t *testing.T) {
	t.Parallel()
	e := startDelivery(t)
	ops := e.createNotifier("ops", signed)
	run := e.newRun("r1", pipelineName)
	e.end("r1", v1alpha1.RunFailed, time.Now())

	en := e.waitEntry("r1", "ops", v1alpha1.NotificationDelivered)
	require.EqualValues(t, 1, en.Tries)
	require.EqualValues(t, http.StatusNoContent, en.HTTPStatus)
	require.Equal(t, ops.UID, en.NotifierUID)
	require.Equal(t, "failed", en.Event)
	hits := e.recv.to(idOf(run, ops))
	require.Len(t, hits, 1)
	require.Equal(t, notify.Sign([]byte("s3cret"), hits[0].body), hits[0].header.Get("X-Runnel-Signature"))
	require.Equal(t, "failed", hits[0].header.Get("X-Runnel-Event"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(hits[0].body, &body))
	require.Equal(t, "failed", body["event"])
	require.Equal(t, "r1", body["run"].(map[string]any)["name"])

	require.Eventually(t, func() bool { return e.getNotifier("ops").Status.Delivered == 1 }, waitTimeout, waitTick)
	n := e.getNotifier("ops")
	require.NotNil(t, n.Status.LastDelivery)
	require.Equal(t, "r1", n.Status.LastDelivery.Run)
	require.Equal(t, "failed", n.Status.LastDelivery.Event)
	require.True(t, n.Status.LastDelivery.Delivered)
	require.EqualValues(t, http.StatusNoContent, n.Status.LastDelivery.HTTPStatus)
	require.Zero(t, n.Status.Failed)
	time.Sleep(quiet)
	require.Len(t, e.recv.to(idOf(run, ops)), 1)
	require.EqualValues(t, 1, e.getNotifier("ops").Status.Delivered, "counted once")
}

// TestWhichRunsNotify: a Run with a parent, a Cancelled Run, a Succeeded
// Run under events [failed] and a Run of another pipeline than the
// Notifier's are not posted; a Succeeded Run under [failed, succeeded]
// and a failure at start are.
func TestWhichRunsNotify(t *testing.T) {
	t.Parallel()
	e := startDelivery(t)
	failedOnly := e.createNotifier("failed-only")
	both := e.createNotifier("both", onEvents(v1alpha1.NotifierEventFailed, v1alpha1.NotifierEventSucceeded))
	etl := e.createNotifier("etl", func(s *v1alpha1.NotifierSpec) { s.Pipelines = []string{"etl"} })

	child := e.newRun("child", pipelineName, func(r *v1alpha1.Run) { r.Spec.ParentRun = "parent" })
	cancelled := e.newRun("cancelled", pipelineName)
	ok := e.newRun("ok", pipelineName)
	other := e.newRun("other", "other")
	etlRun := e.newRun("etl-run", "etl")
	atStart := e.newRun("at-start", pipelineName)
	now := time.Now()
	e.end("child", v1alpha1.RunFailed, now)
	e.end("cancelled", v1alpha1.RunCancelled, now)
	e.end("ok", v1alpha1.RunSucceeded, now)
	e.end("other", v1alpha1.RunFailed, now)
	e.end("etl-run", v1alpha1.RunFailed, now)
	e.end("at-start", v1alpha1.RunFailed, now, func(s *v1alpha1.RunStatus) { s.FailedAtStart = true })

	require.Len(t, e.waitHits(idOf(ok, both), 1), 1)
	require.Len(t, e.waitHits(idOf(atStart, failedOnly), 1), 1)
	require.Len(t, e.waitHits(idOf(etlRun, etl), 1), 1)
	require.Len(t, e.waitHits(idOf(other, failedOnly), 1), 1)
	time.Sleep(quiet)
	for _, n := range []*v1alpha1.Notifier{failedOnly, both, etl} {
		require.Empty(t, e.recv.to(idOf(child, n)), "child run, %s", n.Name)
		require.Empty(t, e.recv.to(idOf(cancelled, n)), "cancelled run, %s", n.Name)
	}
	require.Empty(t, e.recv.to(idOf(ok, failedOnly)))
	require.Empty(t, e.recv.to(idOf(ok, etl)))
	require.Empty(t, e.recv.to(idOf(other, etl)))
	require.Len(t, e.recv.to(idOf(atStart, failedOnly)), 1)
	require.Empty(t, e.getRun("child").Status.Notifications)
	require.Empty(t, e.getRun("cancelled").Status.Notifications)
	require.Len(t, e.getRun("ok").Status.Notifications, 1, "only the Notifier that serves it has an entry")
}

// TestRetriesThenGivesUp: 503 five times is five POSTs with the same
// delivery ID, spaced by the waits, then Failed with one Warning and one
// failure counted; 503, 503, 204 is three POSTs and Delivered; a 404 is
// one POST and Failed at once.
func TestRetriesThenGivesUp(t *testing.T) {
	t.Parallel()
	e := startDelivery(t)
	ops := e.createNotifier("ops")

	e.recv.answer(503, 503, 503, 503, 503, 503, 503)
	r1 := e.newRun("r1", pipelineName)
	e.end("r1", v1alpha1.RunFailed, time.Now())
	en := e.waitEntry("r1", "ops", v1alpha1.NotificationFailed)
	require.EqualValues(t, notify.MaxTries, en.Tries)
	require.EqualValues(t, http.StatusServiceUnavailable, en.HTTPStatus)
	require.Nil(t, en.NextTryTime)
	hits := e.recv.to(idOf(r1, ops))
	require.Len(t, hits, notify.MaxTries)
	for i := 1; i < len(hits); i++ {
		require.GreaterOrEqual(t, hits[i].at.Sub(hits[i-1].at), deliveryWaits[i-1], "gap %d", i)
	}
	require.Eventually(t, func() bool { return e.getNotifier("ops").Status.Failed == 1 }, waitTimeout, waitTick)
	require.Eventually(t, func() bool { return e.countEvents(eventDeliveryFailed) == 1 }, waitTimeout, waitTick)
	ld := e.getNotifier("ops").Status.LastDelivery
	require.False(t, ld.Delivered)
	require.Equal(t, "r1", ld.Run)
	time.Sleep(quiet)
	require.Len(t, e.recv.to(idOf(r1, ops)), notify.MaxTries, "no sixth try")
	require.Equal(t, 1, e.countEvents(eventDeliveryFailed))
	require.Len(t, e.eventsWith("Warning DeliveryFailed run r1: not delivered after 5 tries: ", "answered 503"), 1)

	e.recv.answer(503, 503)
	r2 := e.newRun("r2", pipelineName)
	e.end("r2", v1alpha1.RunFailed, time.Now())
	en = e.waitEntry("r2", "ops", v1alpha1.NotificationDelivered)
	require.EqualValues(t, 3, en.Tries)
	require.Len(t, e.recv.to(idOf(r2, ops)), 3)
	require.Eventually(t, func() bool { return e.getNotifier("ops").Status.Delivered == 1 }, waitTimeout, waitTick)

	e.recv.answer(404)
	r3 := e.newRun("r3", pipelineName)
	e.end("r3", v1alpha1.RunFailed, time.Now())
	en = e.waitEntry("r3", "ops", v1alpha1.NotificationFailed)
	require.EqualValues(t, 1, en.Tries)
	require.EqualValues(t, http.StatusNotFound, en.HTTPStatus)
	time.Sleep(quiet)
	require.Len(t, e.recv.to(idOf(r3, ops)), 1)
	n := e.getNotifier("ops")
	require.EqualValues(t, 2, n.Status.Failed)
	require.EqualValues(t, 1, n.Status.Delivered)
	require.Equal(t, 2, e.countEvents(eventDeliveryFailed))
}

// TestProductionWaits: without Waits, the tries are 10 s, 30 s, 2 m and
// 10 m apart on the controller's clock, five in all.
func TestProductionWaits(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.waits, e.maxWait = nil, 50*time.Millisecond
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	e.start()
	ops := e.createNotifier("ops")
	e.recv.answer(503, 503, 503, 503, 503)
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	for i, wait := range notify.Waits {
		e.waitHits(idOf(run, ops), i+1)
		got := e.waitRun("r", "tries recorded", func(r *v1alpha1.Run) bool {
			en := entry(r, "ops")
			return en != nil && en.Tries == int32(i+1)
		})
		en := entry(got, "ops")
		require.Equal(t, v1alpha1.NotificationPending, en.State)
		require.NotNil(t, en.NextTryTime)
		left := en.NextTryTime.Sub(e.clock.Now())
		require.InDelta(t, wait.Seconds(), left.Seconds(), 2, "wait after try %d", i+1)
		time.Sleep(3 * e.maxWait)
		require.Len(t, e.recv.to(idOf(run, ops)), i+1, "no try before the wait")
		e.clock.Advance(wait)
	}
	en := e.waitEntry("r", "ops", v1alpha1.NotificationFailed)
	require.EqualValues(t, notify.MaxTries, en.Tries)
	require.Len(t, e.recv.to(idOf(run, ops)), notify.MaxTries)
}

// TestPermanentFailuresGiveUpAtOnce: a refused address and a URL that is
// not acceptable give up at the first try; a missing Secret is retried.
func TestPermanentFailuresGiveUpAtOnce(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.strict = true
	e.putSecret("loopback", true, map[string]string{"url": "https://127.0.0.1:1/" + secretPath})
	e.putSecret("plain", true, map[string]string{"url": "http://hooks.example.com/" + secretPath})
	e.start()
	e.createNotifier("refused", func(s *v1alpha1.NotifierSpec) { s.SecretRef.Name = "loopback" })
	e.createNotifier("bad-url", func(s *v1alpha1.NotifierSpec) { s.SecretRef.Name = "plain" })
	e.createNotifier("no-secret", func(s *v1alpha1.NotifierSpec) { s.SecretRef.Name = "missing" })
	e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())

	refused := e.waitEntry("r", "refused", v1alpha1.NotificationFailed)
	require.EqualValues(t, 1, refused.Tries)
	require.Contains(t, refused.Message, "127.0.0.1")
	noURL(t, refused.Message)
	bad := e.waitEntry("r", "bad-url", v1alpha1.NotificationFailed)
	require.EqualValues(t, 1, bad.Tries)
	require.Contains(t, bad.Message, "not https")
	noURL(t, bad.Message)
	got := e.waitRun("r", "the missing Secret retried", func(r *v1alpha1.Run) bool {
		en := entry(r, "no-secret")
		return en != nil && en.Tries >= 2
	})
	missing := entry(got, "no-secret")
	require.Equal(t, v1alpha1.NotificationPending, missing.State)
	require.Contains(t, missing.Message, "Secret missing not found")
	require.Zero(t, e.recv.count())
}

// TestDeliveryResumesAfterRestart: an operator stopped after the second
// try continues with the third at its recorded next try time, and never
// sends a fourth after the 204.
func TestDeliveryResumesAfterRestart(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.waits = []time.Duration{50 * time.Millisecond, 2 * time.Second, 150 * time.Millisecond, 200 * time.Millisecond}
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	stop := e.start()
	ops := e.createNotifier("ops")
	e.recv.answer(503, 503)
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	got := e.waitRun("r", "two tries recorded", func(r *v1alpha1.Run) bool {
		en := entry(r, "ops")
		return en != nil && en.Tries == 2
	})
	stop()
	en := entry(got, "ops")
	require.Equal(t, v1alpha1.NotificationPending, en.State)
	require.NotNil(t, en.NextTryTime)
	next := en.NextTryTime.Time
	require.Len(t, e.recv.to(idOf(run, ops)), 2)

	e.start()
	en = e.waitEntry("r", "ops", v1alpha1.NotificationDelivered)
	require.EqualValues(t, 3, en.Tries)
	hits := e.recv.to(idOf(run, ops))
	require.Len(t, hits, 3)
	// nextTryTime is kept to the second.
	require.False(t, hits[2].at.Before(next.Truncate(time.Second)), "third try at %s, before %s", hits[2].at, next)
	time.Sleep(quiet)
	require.Len(t, e.recv.to(idOf(run, ops)), 3)
}

// TestDeliveredNeverResent: a Delivered entry is not sent again after a
// change to the Run and a restart.
func TestDeliveredNeverResent(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	stop := e.start()
	ops := e.createNotifier("ops")
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	e.waitEntry("r", "ops", v1alpha1.NotificationDelivered)
	stop()
	e.mergeRun("r", map[string]any{"metadata": map[string]any{"labels": map[string]string{"example.com/touched": "1"}}})
	e.start()
	time.Sleep(quiet)
	require.Len(t, e.recv.to(idOf(run, ops)), 1)
	require.EqualValues(t, 1, e.getNotifier("ops").Status.Delivered)
}

// statusConflicter fails a status patch with a Conflict when hit says so.
// fail, when set, is answered instead of the Conflict.
type statusConflicter struct {
	client.Client
	hit  func(client.Object) bool
	fail error
}

func (c *statusConflicter) Status() client.SubResourceWriter {
	return &patchConflictWriter{SubResourceWriter: c.Client.Status(), hit: c.hit, fail: c.fail}
}

type patchConflictWriter struct {
	client.SubResourceWriter
	hit  func(client.Object) bool
	fail error
}

func (w *patchConflictWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if w.hit(obj) {
		if w.fail != nil {
			return w.fail
		}
		return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("runs").GroupResource(), obj.GetName(),
			errors.New("the object has been modified"))
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// TestOutcomeWrittenAfterConflict: the outcome's status write conflicts
// once; it is written on a fresh read, with no second POST.
func TestOutcomeWrittenAfterConflict(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	var mu sync.Mutex
	conflicted := false
	e.wrap = func(c client.Client) client.Client {
		return &statusConflicter{Client: c, hit: func(obj client.Object) bool {
			run, ok := obj.(*v1alpha1.Run)
			if !ok {
				return false
			}
			en := entry(run, "ops")
			if en == nil || en.Tries == 0 {
				return false
			}
			mu.Lock()
			defer mu.Unlock()
			first := !conflicted
			conflicted = true
			return first
		}}
	}
	e.start()
	ops := e.createNotifier("ops")
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	en := e.waitEntry("r", "ops", v1alpha1.NotificationDelivered)
	require.EqualValues(t, 1, en.Tries)
	mu.Lock()
	require.True(t, conflicted)
	mu.Unlock()
	time.Sleep(quiet)
	require.Len(t, e.recv.to(idOf(run, ops)), 1)
	require.EqualValues(t, 1, e.getNotifier("ops").Status.Delivered)
}

// TestNoBacklogOnCreateResumeOrRecreate: a Notifier made after a Run ended
// never reports it; one suspended at the Run's end skips it, and its
// resume sends nothing; a Pending entry whose Notifier is deleted and
// made again under its name is skipped, and the new one is not posted.
func TestNoBacklogOnCreateResumeOrRecreate(t *testing.T) {
	t.Parallel()
	e := startDelivery(t)

	old := e.newRun("old", pipelineName)
	e.end("old", v1alpha1.RunFailed, time.Now().Add(-time.Minute))
	late := e.createNotifier("late")
	e.noHitsFor(idOf(old, late), quiet)
	require.Nil(t, entry(e.getRun("old"), "late"))

	paused := e.createNotifier("paused", func(s *v1alpha1.NotifierSpec) { s.Suspend = true })
	sus := e.newRun("while-paused", pipelineName)
	e.end("while-paused", v1alpha1.RunFailed, time.Now())
	en := e.waitEntry("while-paused", "paused", v1alpha1.NotificationSkipped)
	require.Equal(t, "notifier suspended", en.Message)
	require.Zero(t, en.Tries)
	n := e.getNotifier("paused")
	n.Spec.Suspend = false
	require.NoError(t, e.c.Update(e.ctx, n))
	e.noHitsFor(idOf(sus, paused), quiet)

	// Its own receiver, failing every try until the Notifier is gone.
	flakyRecv := newScriptReceiver(t)
	flakyRecv.answer(503, 503, 503, 503, 503)
	e.putSecret("flaky-hook", true, map[string]string{"url": flakyRecv.url()})
	first := e.createNotifier("flaky", func(s *v1alpha1.NotifierSpec) { s.SecretRef.Name = "flaky-hook" })
	run := e.newRun("recreated", pipelineName)
	e.end("recreated", v1alpha1.RunFailed, time.Now())
	require.Eventually(t, func() bool { return len(flakyRecv.to(idOf(run, first))) >= 1 }, waitTimeout, waitTick)
	require.NoError(t, e.c.Delete(e.ctx, first))
	require.Eventually(t, func() bool { return apierrors.IsNotFound(e.c.Get(e.ctx, e.key("flaky"), &v1alpha1.Notifier{})) }, waitTimeout, waitTick)
	second := e.createNotifier("flaky", func(s *v1alpha1.NotifierSpec) { s.SecretRef.Name = "flaky-hook" })
	en = e.waitEntry("recreated", "flaky", v1alpha1.NotificationSkipped)
	require.Equal(t, "notifier deleted", en.Message)
	require.Equal(t, first.UID, en.NotifierUID)
	sent := len(flakyRecv.to(idOf(run, first)))
	time.Sleep(quiet)
	require.Len(t, flakyRecv.to(idOf(run, first)), sent, "nothing more after the skip")
	require.Empty(t, flakyRecv.to(idOf(run, second)))
	require.Zero(t, e.getNotifier("flaky").Status.Failed)
}

// TestQueueItemAlertsOnlyWhenFinal: a queue item's Run is reported only
// with the dispatcher's final mark: failed reports failed (also for a
// Cancelled Run whose last attempt timed out, but not for one a person
// cancelled), done reports succeeded when asked, no mark or done under
// [failed] report nothing.
func TestQueueItemAlertsOnlyWhenFinal(t *testing.T) {
	t.Parallel()
	e := startDelivery(t)
	ops := e.createNotifier("ops")
	both := e.createNotifier("both", onEvents(v1alpha1.NotifierEventFailed, v1alpha1.NotifierEventSucceeded))
	queued := func(r *v1alpha1.Run) {
		r.Labels = map[string]string{names.LabelQueue: "videos", names.LabelQueueItem: "k"}
	}
	mark := func(name string, st queue.State) {
		e.mergeRun(name, map[string]any{"metadata": map[string]any{"annotations": map[string]string{names.AnnotationQueueItemState: string(st)}}})
	}

	retried := e.newRun("attempt-1", pipelineName, queued)
	e.end("attempt-1", v1alpha1.RunFailed, time.Now())
	e.noHitsFor(idOf(retried, ops), quiet)
	require.Empty(t, e.getRun("attempt-1").Status.Notifications)
	mark("attempt-1", queue.StateFailed)
	require.Len(t, e.waitHits(idOf(retried, ops), 1), 1)
	require.Len(t, e.waitHits(idOf(retried, both), 1), 1)

	done := e.newRun("done", pipelineName, queued)
	e.end("done", v1alpha1.RunSucceeded, time.Now())
	mark("done", queue.StateDone)
	require.Len(t, e.waitHits(idOf(done, both), 1), 1)
	require.Equal(t, "succeeded", e.recv.to(idOf(done, both))[0].header.Get("X-Runnel-Event"))

	timedOut := e.newRun("timed-out", pipelineName, queued, func(r *v1alpha1.Run) {
		r.Annotations = map[string]string{names.AnnotationQueueTimeout: "1"}
	})
	e.end("timed-out", v1alpha1.RunCancelled, time.Now())
	mark("timed-out", queue.StateFailed)
	require.Len(t, e.waitHits(idOf(timedOut, ops), 1), 1)
	require.Equal(t, "failed", e.recv.to(idOf(timedOut, ops))[0].header.Get("X-Runnel-Event"))

	// A person's cancel of the last attempt sets the item aside, failed:
	// it never alerts.
	byPerson := e.newRun("cancelled-by-person", pipelineName, queued)
	e.end("cancelled-by-person", v1alpha1.RunCancelled, time.Now())
	mark("cancelled-by-person", queue.StateFailed)

	time.Sleep(quiet)
	require.Empty(t, e.recv.to(idOf(byPerson, ops)), "a person's cancel never alerts")
	require.Empty(t, e.recv.to(idOf(byPerson, both)))
	require.Empty(t, e.getRun("cancelled-by-person").Status.Notifications)
	require.Empty(t, e.recv.to(idOf(done, ops)), "done is not reported under [failed]")
	require.Len(t, e.recv.to(idOf(retried, ops)), 1)
}

// TestDeliveryFailureHidesURL: a receiver that cannot be reached is given
// up on; the entry, lastDelivery and the Warning carry no part of the URL.
func TestDeliveryFailureHidesURL(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	closed := httptest.NewServer(http.NotFoundHandler())
	addr := closed.Listener.Addr().String()
	closed.Close()
	e.putSecret("hook", true, map[string]string{"url": "https://" + addr + "/T000/B000/secretpath"})
	e.start()
	e.createNotifier("ops")
	e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	en := e.waitEntry("r", "ops", v1alpha1.NotificationFailed)
	require.EqualValues(t, notify.MaxTries, en.Tries)
	require.Eventually(t, func() bool { return e.countEvents(eventDeliveryFailed) == 1 }, waitTimeout, waitTick)
	// The Warning is emitted before the count is written.
	require.Eventually(t, func() bool { return e.getNotifier("ops").Status.LastDelivery != nil }, waitTimeout, waitTick)
	msgs := []string{en.Message, e.getNotifier("ops").Status.LastDelivery.Message}
	msgs = append(msgs, e.events.List()...)
	for _, m := range msgs {
		require.NotEmpty(t, m)
		require.NotContains(t, m, "secretpath")
		require.NotContains(t, m, "https://")
		require.NotContains(t, m, "/T000")
	}
	require.Contains(t, en.Message, "connection refused")
}

// TestDeliveryNeverChangesTheRun: deliveries leave the Run's phase,
// message, completion time and nodes as they were.
func TestDeliveryNeverChangesTheRun(t *testing.T) {
	t.Parallel()
	e := startDelivery(t)
	e.createNotifier("ops")
	e.createNotifier("flaky", func(s *v1alpha1.NotifierSpec) { s.SecretRef.Name = "missing" })
	e.newRun("r", pipelineName)
	at := time.Now().Truncate(time.Second)
	nodes := []v1alpha1.NodeStatus{{ID: "a", Phase: v1alpha1.NodeFailed, Message: "exit status 1"}}
	set := e.end("r", v1alpha1.RunFailed, at, func(s *v1alpha1.RunStatus) { s.Nodes = nodes })
	e.waitEntry("r", "ops", v1alpha1.NotificationDelivered)
	e.waitRun("r", "flaky retried", func(r *v1alpha1.Run) bool { en := entry(r, "flaky"); return en != nil && en.Tries >= 2 })
	got := e.getRun("r")
	require.Equal(t, v1alpha1.RunFailed, got.Status.Phase)
	require.Equal(t, set.Status.Message, got.Status.Message)
	require.True(t, got.Status.CompletionTime.Time.Equal(at))
	require.Len(t, got.Status.Nodes, 1)
	require.Equal(t, "a", got.Status.Nodes[0].ID)
	require.Equal(t, v1alpha1.NodeFailed, got.Status.Nodes[0].Phase)
	require.Equal(t, "exit status 1", got.Status.Nodes[0].Message)
	require.Equal(t, set.Spec, got.Spec)
}

// TestTooManyNotifiers: of 33 Notifiers that serve a Run, the first 32 by
// name get an entry, with one TooManyNotifiers Warning, not repeated by a
// restart.
func TestTooManyNotifiers(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	stop := e.start()
	for i := range maxNotifications + 1 {
		e.createNotifier(fmt.Sprintf("n%02d", i), func(s *v1alpha1.NotifierSpec) { s.Suspend = true })
	}
	require.Eventually(t, func() bool { // the controller's cache holds them all
		var list v1alpha1.NotifierList
		return e.cached.List(e.ctx, &list, client.InNamespace(e.ns)) == nil && len(list.Items) == maxNotifications+1
	}, waitTimeout, waitTick)
	e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	got := e.waitRun("r", "32 entries", func(r *v1alpha1.Run) bool { return len(r.Status.Notifications) == maxNotifications })
	require.Nil(t, entry(got, fmt.Sprintf("n%02d", maxNotifications)), "the last by name is left out")
	require.Eventually(t, func() bool { return e.countEvents(eventTooManyNotifiers) == 1 }, waitTimeout, waitTick)
	stop()
	e.start()
	time.Sleep(quiet)
	require.Equal(t, 1, e.countEvents(eventTooManyNotifiers))
	require.Len(t, e.getRun("r").Status.Notifications, maxNotifications)
	require.Zero(t, e.recv.count())
}

// TestRunDeletedWhilePending: a Run deleted between tries is not posted
// again, and the controller goes on serving other Runs.
func TestRunDeletedWhilePending(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.waits = []time.Duration{500 * time.Millisecond, 100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond}
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	e.start()
	ops := e.createNotifier("ops")
	e.recv.answer(503)
	gone := e.newRun("gone", pipelineName)
	e.end("gone", v1alpha1.RunFailed, time.Now())
	got := e.waitRun("gone", "first try recorded", func(r *v1alpha1.Run) bool { en := entry(r, "ops"); return en != nil && en.Tries == 1 })
	require.NoError(t, e.c.Delete(e.ctx, gone))
	// Past the next try time (rounded up to the second), and some.
	time.Sleep(time.Until(entry(got, "ops").NextTryTime.Time) + quiet)
	require.Len(t, e.recv.to(idOf(gone, ops)), 1)

	next := e.newRun("next", pipelineName)
	e.end("next", v1alpha1.RunFailed, time.Now())
	e.waitEntry("next", "ops", v1alpha1.NotificationDelivered)
	require.Len(t, e.recv.to(idOf(next, ops)), 1)
	require.Zero(t, e.getNotifier("ops").Status.Failed)
}

// TestReportable names each case of which event an ended Run reports.
func TestReportable(t *testing.T) {
	type tc struct {
		name  string
		phase v1alpha1.RunPhase
		queue bool
		mark  queue.State
		paren string
		timer bool
		want  notify.Event
	}
	cases := []tc{
		{name: "top-level Failed reports failed", phase: v1alpha1.RunFailed, want: notify.EventFailed},
		{name: "top-level Succeeded reports succeeded", phase: v1alpha1.RunSucceeded, want: notify.EventSucceeded},
		{name: "top-level Cancelled is never reported", phase: v1alpha1.RunCancelled},
		{name: "a Run not ended is not reported", phase: v1alpha1.RunRunning},
		{name: "a Run with no phase is not reported"},
		{name: "a Run with a parent is not reported", phase: v1alpha1.RunFailed, paren: "p"},
		{name: "queue Run without the final mark is not reported", phase: v1alpha1.RunFailed, queue: true},
		{name: "queue Run Succeeded without the final mark is not reported", phase: v1alpha1.RunSucceeded, queue: true},
		{name: "queue Run failed for good reports failed", phase: v1alpha1.RunFailed, queue: true, mark: queue.StateFailed, want: notify.EventFailed},
		{name: "queue Run Cancelled (timed out) failed for good reports failed", phase: v1alpha1.RunCancelled, queue: true, mark: queue.StateFailed, timer: true, want: notify.EventFailed},
		{name: "queue Run Cancelled by a person, failed for good, is never reported", phase: v1alpha1.RunCancelled, queue: true, mark: queue.StateFailed},
		{name: "queue Run timed out but marked done is not reported", phase: v1alpha1.RunCancelled, queue: true, mark: queue.StateDone, timer: true},
		{name: "queue Run done reports succeeded", phase: v1alpha1.RunSucceeded, queue: true, mark: queue.StateDone, want: notify.EventSucceeded},
		{name: "queue Run marked done but Failed is not reported", phase: v1alpha1.RunFailed, queue: true, mark: queue.StateDone},
		{name: "queue Run marked failed but Succeeded is not reported", phase: v1alpha1.RunSucceeded, queue: true, mark: queue.StateFailed},
		{name: "queue Run marked failed but not ended is not reported", phase: v1alpha1.RunRunning, queue: true, mark: queue.StateFailed},
		{name: "queue Run with another mark is not reported", phase: v1alpha1.RunFailed, queue: true, mark: queue.StateDropped},
		{name: "a mark on a Run of no queue is ignored", phase: v1alpha1.RunCancelled, mark: queue.StateFailed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			run := &v1alpha1.Run{}
			run.Status.Phase = c.phase
			run.Spec.ParentRun = c.paren
			if c.queue {
				run.Labels = map[string]string{names.LabelQueue: "q"}
			}
			run.Annotations = map[string]string{}
			if c.mark != "" {
				run.Annotations[names.AnnotationQueueItemState] = string(c.mark)
			}
			if c.timer {
				run.Annotations[names.AnnotationQueueTimeout] = "1"
			}
			require.Equal(t, c.want, reportable(run))
		})
	}
}

// TestServes: same namespace, made no later than the Run's end, the event
// asked for (failed when none is listed), the pipeline listed or none.
func TestServes(t *testing.T) {
	end := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "env", Name: "r"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	mk := func(mutate func(*v1alpha1.Notifier)) *v1alpha1.Notifier {
		n := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Namespace: "env", Name: "n", CreationTimestamp: metav1.NewTime(end.Add(-time.Hour))},
			Spec: v1alpha1.NotifierSpec{Events: []v1alpha1.NotifierEvent{v1alpha1.NotifierEventFailed}}}
		if mutate != nil {
			mutate(n)
		}
		return n
	}
	require.True(t, serves(mk(nil), run, notify.EventFailed, end))
	require.True(t, serves(mk(func(n *v1alpha1.Notifier) { n.CreationTimestamp = metav1.NewTime(end) }), run, notify.EventFailed, end), "made at the end")
	require.False(t, serves(mk(func(n *v1alpha1.Notifier) { n.CreationTimestamp = metav1.NewTime(end.Add(time.Second)) }), run, notify.EventFailed, end), "made after the end")
	require.False(t, serves(mk(nil), run, notify.EventSucceeded, end))
	require.True(t, serves(mk(func(n *v1alpha1.Notifier) { n.Spec.Events = nil }), run, notify.EventFailed, end), "no events: failed")
	require.False(t, serves(mk(func(n *v1alpha1.Notifier) { n.Spec.Events = nil }), run, notify.EventSucceeded, end))
	require.True(t, serves(mk(func(n *v1alpha1.Notifier) {
		n.Spec.Events = []v1alpha1.NotifierEvent{v1alpha1.NotifierEventSucceeded, v1alpha1.NotifierEventFailed}
	}), run, notify.EventSucceeded, end))
	require.True(t, serves(mk(func(n *v1alpha1.Notifier) { n.Spec.Pipelines = []string{"x", "etl"} }), run, notify.EventFailed, end))
	require.False(t, serves(mk(func(n *v1alpha1.Notifier) { n.Spec.Pipelines = []string{"x"} }), run, notify.EventFailed, end))
	require.False(t, serves(mk(func(n *v1alpha1.Notifier) { n.Namespace = "other" }), run, notify.EventFailed, end))
	require.False(t, serves(mk(nil), run, "", end))
}

// TestNextWait: the waits given, then no more after MaxTries.
func TestNextWait(t *testing.T) {
	r := &DeliveryReconciler{}
	for i, w := range notify.Waits {
		got, ok := r.nextWait(i + 1)
		require.True(t, ok)
		require.Equal(t, w, got)
	}
	_, ok := r.nextWait(notify.MaxTries)
	require.False(t, ok)
	r.Waits = deliveryWaits
	got, ok := r.nextWait(2)
	require.True(t, ok)
	require.Equal(t, deliveryWaits[1], got)
	_, ok = r.nextWait(notify.MaxTries)
	require.False(t, ok)
}

// TestDeliveryNeedsTheSharedClient: SetupWithManager refuses a reconciler
// without the command's notify client rather than making its own.
func TestDeliveryNeedsTheSharedClient(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnvOn(t, server.Client, true)
	mgr := newTestManager(t, server.Config, e.ns)
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	r := &DeliveryReconciler{Client: mgr.GetClient(), Projects: p}
	require.ErrorContains(t, r.SetupWithManager(mgr), "notify client")
	r = &DeliveryReconciler{Client: mgr.GetClient(), Projects: p, Notify: notify.NewClient(notify.Options{}), Waits: deliveryWaits[:2]}
	require.ErrorContains(t, r.SetupWithManager(mgr), "waits")
}

// TestNoLateReports: entries are tried only within deliveryWindow of a
// Run's end. A Notifier widened while the operator was down reports
// nothing at the restart for a Run that ended 2 h ago (its entry is
// written Skipped, with one NotReportedLate Warning on the Run, not
// repeated by another restart), and once for one that ended 30 min ago.
func TestNoLateReports(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	stop := e.start()
	ops := e.createNotifier("ops", func(s *v1alpha1.NotifierSpec) { s.Pipelines = []string{"etl"} })
	t0 := ops.CreationTimestamp.Time.Add(time.Second)

	old := e.newRun("old", pipelineName)
	e.end("old", v1alpha1.RunFailed, t0)
	time.Sleep(quiet) // seen, not served: another pipeline
	require.Empty(t, e.getRun("old").Status.Notifications)
	stop()

	n := e.getNotifier("ops")
	n.Spec.Pipelines = nil
	require.NoError(t, e.c.Update(e.ctx, n))
	recent := e.newRun("recent", pipelineName)
	e.end("recent", v1alpha1.RunFailed, t0.Add(90*time.Minute))
	// Two hours later, by the controller's clock.
	e.clock.Advance(t0.Add(2 * time.Hour).Sub(time.Now()))
	stop = e.start()

	require.Len(t, e.waitHits(idOf(recent, ops), 1), 1)
	e.waitEntry("recent", "ops", v1alpha1.NotificationDelivered)
	en := e.waitEntry("old", "ops", v1alpha1.NotificationSkipped)
	require.Equal(t, msgNotReportedLate, en.Message)
	require.Zero(t, en.Tries)
	require.Eventually(t, func() bool { return e.countEvents(eventNotReportedLate) == 1 }, waitTimeout, waitTick)
	require.Len(t, e.eventsWith("Warning", "old"), 1)
	time.Sleep(quiet)
	require.Empty(t, e.recv.to(idOf(old, ops)), "a Run ended 2 h ago is not reported late")
	require.Len(t, e.recv.to(idOf(recent, ops)), 1)

	stop()
	e.start()
	time.Sleep(quiet)
	require.Equal(t, 1, e.countEvents(eventNotReportedLate), "once, not at every start")
	require.Len(t, e.getRun("old").Status.Notifications, 1)
}

// TestEntriesOnlyOnce: a Run with entries gets no more, even for a
// Notifier made (and so seen) later whose filter matches.
func TestEntriesOnlyOnce(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	e.start()
	e.createNotifier("ops")
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now().Add(time.Hour))
	e.waitEntry("r", "ops", v1alpha1.NotificationDelivered)
	late := e.createNotifier("late")
	e.mergeRun("r", map[string]any{"metadata": map[string]any{"labels": map[string]string{names.LabelQueue: "q"},
		"annotations": map[string]string{names.AnnotationQueueItemState: string(queue.StateFailed)}}})
	e.noHitsFor(idOf(run, late), quiet)
	require.Len(t, e.getRun("r").Status.Notifications, 1)
}

// TestOnePassIsBounded: a pass starts at most sendsPerNamespace tries,
// does not wait for them (it returns long before the slow receiver
// answers), and parks the Run for the rest (no requeue); eight slow
// receivers never hold the pass.
func TestOnePassIsBounded(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	const slow = 400 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(slow)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	e.putSecret("hook", true, map[string]string{"url": srv.URL + "/hook/" + secretPath})
	for i := range 2 * sendsPerNamespace {
		e.createNotifier(fmt.Sprintf("n%d", i))
	}
	e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	r := &DeliveryReconciler{Client: e.c, Now: e.clock.Now, Recorder: e.events, AllowAny: true,
		Notify: notify.NewClient(notify.Options{AllowAnyAddress: true}), Waits: deliveryWaits}

	start := time.Now()
	res, err := r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key("r")})
	took := time.Since(start)
	require.NoError(t, err)
	require.Less(t, took, slow, "one pass took %s", took)
	require.Zero(t, res.RequeueAfter, "the rest is due: parked until a slot is free, no polling")
	require.Equal(t, 1, r.slots.parkedCount(e.ns))
	require.Len(t, e.getRun("r").Status.Notifications, 2*sendsPerNamespace, "entries are written first")
	delivered := func() int {
		n := 0
		for _, en := range e.getRun("r").Status.Notifications {
			if en.State == v1alpha1.NotificationDelivered {
				n++
			}
		}
		return n
	}
	// A pass while the tries are in flight starts none: no slot is free;
	// the Run is parked once.
	res, err = r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key("r")})
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)
	require.Equal(t, 1, r.slots.parkedCount(e.ns))
	r.sends.Wait()
	require.Equal(t, sendsPerNamespace, delivered())

	_, err = r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key("r")})
	require.NoError(t, err)
	r.sends.Wait()
	require.Equal(t, 2*sendsPerNamespace, delivered())
	require.Zero(t, r.slots.parkedCount(e.ns), "nothing waits: the list is gone")
}

// TestNarrowedNotifierStopsRetries: a Pending entry whose Notifier no
// longer serves the Run (its pipelines or events edited) is skipped at its
// next try.
func TestNarrowedNotifierStopsRetries(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.waits = []time.Duration{time.Second, 100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond}
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	e.start()
	ops := e.createNotifier("ops")
	evs := e.createNotifier("evs")
	e.recv.answer(503, 503)
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	e.waitRun("r", "first tries recorded", func(r *v1alpha1.Run) bool {
		a, b := entry(r, "ops"), entry(r, "evs")
		return a != nil && b != nil && a.Tries == 1 && b.Tries == 1
	})
	n := e.getNotifier("ops")
	n.Spec.Pipelines = []string{"etl"}
	require.NoError(t, e.c.Update(e.ctx, n))
	n = e.getNotifier("evs")
	n.Spec.Events = []v1alpha1.NotifierEvent{v1alpha1.NotifierEventSucceeded}
	require.NoError(t, e.c.Update(e.ctx, n))

	for _, name := range []string{"ops", "evs"} {
		en := e.waitEntry("r", name, v1alpha1.NotificationSkipped)
		require.Equal(t, msgNotifierNoLongerServes, en.Message)
		require.EqualValues(t, 1, en.Tries)
	}
	time.Sleep(quiet)
	require.Len(t, e.recv.to(idOf(run, ops)), 1)
	require.Len(t, e.recv.to(idOf(run, evs)), 1)
}

// TestUnrecordedSendIsRepeatedAfterRestart: a try whose outcome could not
// be written is sent again by the next operator, with the same delivery
// ID, and the entry ends with one try recorded.
func TestUnrecordedSendIsRepeatedAfterRestart(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	e.wrap = func(c client.Client) client.Client {
		return &statusConflicter{Client: c, fail: apierrors.NewInternalError(errors.New("etcd is away")),
			hit: func(obj client.Object) bool {
				run, ok := obj.(*v1alpha1.Run)
				en := (*v1alpha1.RunNotification)(nil)
				if ok {
					en = entry(run, "ops")
				}
				return en != nil && en.Tries > 0
			}}
	}
	stop := e.start()
	ops := e.createNotifier("ops")
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	e.waitHits(idOf(run, ops), 1)
	stop()
	en := entry(e.getRun("r"), "ops")
	require.NotNil(t, en)
	require.Equal(t, v1alpha1.NotificationPending, en.State)
	require.Zero(t, en.Tries, "the outcome was never written")
	before := len(e.recv.to(idOf(run, ops)))

	e.wrap = nil
	e.start()
	en = e.waitEntry("r", "ops", v1alpha1.NotificationDelivered)
	require.EqualValues(t, 1, en.Tries)
	hits := e.recv.to(idOf(run, ops))
	require.Len(t, hits, before+1, "the unrecorded try is sent again, once")
	require.Equal(t, hits[0].header.Get("X-Runnel-Delivery"), hits[len(hits)-1].header.Get("X-Runnel-Delivery"))
	// The count follows the entry's record.
	require.Eventually(t, func() bool { return e.getNotifier("ops").Status.Delivered == 1 }, waitTimeout, waitTick)
}

// TestTriesGoOnPastTheWindow: a Run that has its entries is tried until
// they end, however long after its end: the window only decides whether
// entries are written.
func TestTriesGoOnPastTheWindow(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.waits = []time.Duration{time.Second, time.Second, time.Second, time.Second}
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	e.start()
	ops := e.createNotifier("ops")
	e.recv.answer(503)
	run := e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	e.waitRun("r", "first try recorded", func(r *v1alpha1.Run) bool { en := entry(r, "ops"); return en != nil && en.Tries == 1 })
	e.clock.Advance(2 * deliveryWindow)
	en := e.waitEntry("r", "ops", v1alpha1.NotificationDelivered)
	require.EqualValues(t, 2, en.Tries)
	require.Len(t, e.recv.to(idOf(run, ops)), 2)
	require.Zero(t, e.countEvents(eventNotReportedLate))
}

// notifierStatusFailer fails the first left status updates of Notifiers
// that count a delivery.
type notifierStatusFailer struct {
	client.Client
	left *atomic.Int32
}

func (c *notifierStatusFailer) Status() client.SubResourceWriter {
	return &notifierStatusFailWriter{SubResourceWriter: c.Client.Status(), left: c.left}
}

type notifierStatusFailWriter struct {
	client.SubResourceWriter
	left *atomic.Int32
}

func (w *notifierStatusFailWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if n, ok := obj.(*v1alpha1.Notifier); ok && n.Status.LastDelivery != nil && w.left.Add(-1) >= 0 {
		return apierrors.NewInternalError(errors.New("etcd is away"))
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// TestDeliveryFailedCountedWhenNotifierWritesFail: the Notifier's status
// write fails more often than one pass retries it; the DeliveryFailed
// Warning is emitted once all the same, and a later pass counts the
// failure once the writes work: failed 1, lastDelivery for the Run.
func TestDeliveryFailedCountedWhenNotifierWritesFail(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	left := &atomic.Int32{}
	left.Store(int32(finishBackoff.Steps + 3))
	e.wrap = func(c client.Client) client.Client { return &notifierStatusFailer{Client: c, left: left} }
	e.start()
	e.createNotifier("ops")
	e.recv.answer(http.StatusGone)
	e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	en := e.waitEntry("r", "ops", v1alpha1.NotificationFailed)
	require.EqualValues(t, 1, en.Tries)
	require.Eventually(t, func() bool { return e.countEvents(eventDeliveryFailed) == 1 }, waitTimeout, waitTick)
	require.Eventually(t, func() bool { return e.getNotifier("ops").Status.Failed == 1 }, 2*waitTimeout, waitTick)
	require.Negative(t, left.Load(), "every failure was used")
	time.Sleep(quiet)
	n := e.getNotifier("ops")
	require.EqualValues(t, 1, n.Status.Failed)
	require.Zero(t, n.Status.Delivered)
	require.NotNil(t, n.Status.LastDelivery)
	require.Equal(t, "r", n.Status.LastDelivery.Run)
	require.False(t, n.Status.LastDelivery.Delivered)
	require.Equal(t, 1, e.countEvents(eventDeliveryFailed))
}

// namedStatusFailer fails every status update of the Notifier named name
// with err while on is set; it counts those updates.
type namedStatusFailer struct {
	client.Client
	name  string
	err   error
	on    *atomic.Bool
	tries *atomic.Int32
}

func (c *namedStatusFailer) Status() client.SubResourceWriter {
	return &namedStatusFailWriter{SubResourceWriter: c.Client.Status(), c: c}
}

type namedStatusFailWriter struct {
	client.SubResourceWriter
	c *namedStatusFailer
}

func (w *namedStatusFailWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if n, ok := obj.(*v1alpha1.Notifier); ok && n.Name == w.c.name && w.c.on.Load() {
		w.c.tries.Add(1)
		return w.c.err
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// TestKeptCountDoesNotHoldTheRun: Notifier x's count cannot be written,
// again and again; the Run's other entry, for y, is still tried at its
// next try time and delivered within seconds, and x is counted once its
// writes work.
func TestKeptCountDoesNotHoldTheRun(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	// y's second try comes after x's try has given up writing its count
	// (finishBackoff, about 5 s) and kept it for the passes.
	e.waits = []time.Duration{8 * time.Second, 100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond}
	gone := newScriptReceiver(t)
	gone.answer(http.StatusGone)
	e.putSecret("x-hook", true, map[string]string{"url": gone.url()})
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	on := &atomic.Bool{}
	on.Store(true)
	tries := &atomic.Int32{}
	e.wrap = func(c client.Client) client.Client {
		return &namedStatusFailer{Client: c, name: "x", err: apierrors.NewInternalError(errors.New("etcd is away")), on: on, tries: tries}
	}
	e.start()
	e.createNotifier("x", func(s *v1alpha1.NotifierSpec) { s.SecretRef.Name = "x-hook" })
	e.createNotifier("y")
	e.recv.answer(503)
	e.newRun("r", pipelineName)
	e.end("r", v1alpha1.RunFailed, time.Now())
	e.waitEntry("r", "x", v1alpha1.NotificationFailed)
	first := e.waitRun("r", "y tried once", func(r *v1alpha1.Run) bool { en := entry(r, "y"); return en != nil && en.Tries >= 1 })
	due := entry(first, "y").NextTryTime.Time
	en := e.waitEntry("r", "y", v1alpha1.NotificationDelivered)
	require.Less(t, time.Since(due), 3*time.Second, "y's next try waited for x's count")
	require.EqualValues(t, 2, en.Tries)
	require.Positive(t, tries.Load())
	require.Zero(t, e.getNotifier("x").Status.Failed)
	on.Store(false)
	require.Eventually(t, func() bool { return e.getNotifier("x").Status.Failed == 1 }, 2*waitTimeout, waitTick)
}

// TestCountNotRetriedWhenRefused: a count refused as Forbidden or Invalid
// is tried once and dropped, not kept.
func TestCountNotRetriedWhenRefused(t *testing.T) {
	t.Parallel()
	e := newDeliveryEnv(t)
	e.createNotifier("x")
	n := e.getNotifier("x")
	for _, refusal := range []error{
		apierrors.NewForbidden(v1alpha1.GroupVersion.WithResource("notifiers").GroupResource(), "x", errors.New("no")),
		apierrors.NewInvalid(v1alpha1.GroupVersion.WithKind("Notifier").GroupKind(), "x", nil),
	} {
		on, tries := &atomic.Bool{}, &atomic.Int32{}
		on.Store(true)
		r := &DeliveryReconciler{Client: &namedStatusFailer{Client: e.c, name: "x", err: refusal, on: on, tries: tries},
			Recorder: e.events, Notify: notify.NewClient(notify.Options{})}
		c := notifierCount{notifier: e.key("x"), uid: n.UID, last: v1alpha1.NotifierDelivery{Run: "r", Event: "failed"}}
		require.NoError(t, r.count(e.ctx, c, finishBackoff))
		require.EqualValues(t, 1, tries.Load(), "%v is not retried", refusal)
	}
}
