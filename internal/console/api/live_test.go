package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
)

const testLiveInterval = 20 * time.Millisecond

// fakeProgress answers Progress with answer, given the run UID and how
// many calls for that UID came before; it counts the calls.
type fakeProgress struct {
	mu     sync.Mutex
	calls  map[string]int
	answer func(uid string, n int) (coordapi.RunStatus, bool, error)
}

func newFakeProgress(answer func(uid string, n int) (coordapi.RunStatus, bool, error)) *fakeProgress {
	return &fakeProgress{calls: map[string]int{}, answer: answer}
}

func (f *fakeProgress) Progress(_ context.Context, _, runUID string) (coordapi.RunStatus, bool, error) {
	f.mu.Lock()
	n := f.calls[runUID]
	f.calls[runUID]++
	f.mu.Unlock()
	return f.answer(runUID, n)
}

func (f *fakeProgress) count(uid string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[uid]
}

// countersA and countersB are the coordinator's view of a flow run (see
// flowStatus): a's port out released 200 (then 250), b consumed 150.
func countersA() coordapi.RunStatus {
	return coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"a": {Attempt: 1, Connected: true, Ports: []coord.PortStatus{{Name: "out", Durable: 300, Released: 200}}},
		"b": {Attempt: 1, Connected: true, InputPosition: 150, Ports: []coord.PortStatus{{Name: "out", Released: 10}}},
	}}
}

func countersB() coordapi.RunStatus {
	cs := countersA()
	a := cs.Nodes["a"]
	a.Ports = []coord.PortStatus{{Name: "out", Durable: 300, Released: 250}}
	cs.Nodes["a"] = a
	return cs
}

// flowStatus is a Running run's status: a (port out) -> b (port out).
func flowStatus(phase v1alpha1.RunPhase) v1alpha1.RunStatus {
	return v1alpha1.RunStatus{Phase: phase,
		Resolved: []v1alpha1.ResolvedNode{
			{ID: "a", Image: "img", Outputs: []v1alpha1.ResolvedPort{{Name: "out"}}},
			{ID: "b", Image: "img", Outputs: []v1alpha1.ResolvedPort{{Name: "out"}},
				Input: &v1alpha1.ResolvedInput{Node: "a", Port: "out"}},
		},
		Nodes: []v1alpha1.NodeStatus{{ID: "a", Phase: v1alpha1.NodeRunning, Attempt: 1}, {ID: "b", Phase: v1alpha1.NodeRunning, Attempt: 1}},
	}
}

// startLiveFlow is a live env with project p, environment dev (namespace
// p-dev), progress read from f every testLiveInterval, and the hub
// started.
func startLiveFlow(t *testing.T, f coordapi.ProgressClient) *live {
	t.Helper()
	l := startLiveIdle(t, Config{liveInterval: testLiveInterval, progress: f})
	l.run()
	l.readyEnv("p", "dev", "p-dev")
	return l
}

// flowRun makes Run name in p-dev with flowStatus(phase) and waits until
// the cache holds it.
func (l *live) flowRun(name string, phase v1alpha1.RunPhase) *v1alpha1.Run {
	l.t.Helper()
	ctx := l.t.Context()
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "p-dev", Name: name},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(l.t, l.c.Create(ctx, run))
	run.Status = flowStatus(phase)
	require.NoError(l.t, l.c.Status().Update(ctx, run))
	cached := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "p-dev", Name: name}}
	l.cached(cached, func() bool { return cached.Status.Phase == phase })
	return run
}

// openLive sends GET .../runs/{run}/live; it may be called from any
// goroutine.
func (l *live) openLive(run string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(l.t.Context(), http.MethodGet, l.url+"/api/envs/p/dev/runs/"+run+"/live", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	return http.DefaultClient.Do(req)
}

// connectLive opens the live stream of run, checks it is a stream whose
// first block is the retry delay, and returns its response and its
// blocks after that.
func (l *live) connectLive(run string) (*http.Response, <-chan sseEvent) {
	l.t.Helper()
	resp, err := l.openLive(run)
	require.NoError(l.t, err)
	require.Equal(l.t, http.StatusOK, resp.StatusCode)
	require.Equal(l.t, "text/event-stream", resp.Header.Get("Content-Type"))
	require.Equal(l.t, "no-cache", resp.Header.Get("Cache-Control"))
	require.Equal(l.t, "no", resp.Header.Get("X-Accel-Buffering"))
	ch := l.stream(resp)
	ev := next(l.t, ch, 5*time.Second)
	require.Equal(l.t, "3000", ev.retry, "the retry delay first")
	return resp, ch
}

// nextEvent returns the next named event, skipping pings.
func nextEvent(t *testing.T, ch <-chan sseEvent) sseEvent {
	t.Helper()
	for {
		ev := next(t, ch, 5*time.Second)
		if ev.event != "" {
			return ev
		}
		require.Equal(t, "ping", ev.comment, "only pings between events")
	}
}

// streamEnded waits until the stream ends.
func streamEnded(t *testing.T, ch <-chan sseEvent) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				return
			}
			require.Empty(t, ev.event, "no event after the last")
		case <-deadline:
			t.Fatal("stream did not end")
		}
	}
}

// quiet asserts that no event comes within d.
func quiet(t *testing.T, ch <-chan sseEvent, d time.Duration) {
	t.Helper()
	deadline := time.After(d)
	for {
		select {
		case ev, ok := <-ch:
			require.True(t, ok, "stream ended")
			require.Empty(t, ev.event, "no event expected, got %+v", ev)
		case <-deadline:
			return
		}
	}
}

func decodeLive(t *testing.T, ev sseEvent) liveEvent {
	t.Helper()
	require.Equal(t, "progress", ev.event)
	var le liveEvent
	require.NoError(t, json.Unmarshal([]byte(ev.data), &le), ev.data)
	return le
}

func TestLiveEventOf(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{Status: flowStatus(v1alpha1.RunRunning)}
	run.Status.Resolved = append(run.Status.Resolved, v1alpha1.ResolvedNode{ID: "c", Outputs: []v1alpha1.ResolvedPort{{Name: "out"}},
		Input:    &v1alpha1.ResolvedInput{Node: "b", Port: "out"},
		Parallel: &v1alpha1.ResolvedParallel{MaxReplicas: 3}})
	run.Status.Nodes = append(run.Status.Nodes, v1alpha1.NodeStatus{ID: "c", Phase: v1alpha1.NodeRunning})
	// An old reading of b's input stays in status; it must not show when
	// the upstream is not reported.
	old := int64(7)
	run.Status.Nodes[1].InputBytes, run.Status.Nodes[1].LagBytes = &old, &old

	cs := countersA()
	a := cs.Nodes["a"]
	a.Ports = append(a.Ports, coord.PortStatus{Name: "debug", Durable: 9, Released: 9})
	cs.Nodes["a"] = a
	cs.Nodes["c"] = coord.NodeStatus{InputPosition: 4, Ports: []coord.PortStatus{{Name: "out", Released: 1, Sealed: true}},
		Parallel: &coord.ParallelStatus{Backlog: 6, Committed: 2, Running: 1, Busy: []int{0, 2}, Connected: []int{0, 1, 2}}}
	cs.Nodes["x"] = coord.NodeStatus{Ports: []coord.PortStatus{{Name: "out", Released: 5}}}

	ev := liveEventOf(run, cs, now)
	require.Equal(t, now.UnixMilli(), ev.At)
	require.Len(t, ev.Nodes, 3, "x is not a node of the status")
	na := ev.Nodes["a"]
	require.Equal(t, map[string]livePort{"out": {Durable: 300, Released: 200}}, na.Ports, "debug is not a resolved port")
	require.Nil(t, na.InputBytes, "a source has no input")
	require.Nil(t, na.LagBytes)
	require.Nil(t, na.Parallel)
	nb := ev.Nodes["b"]
	require.EqualValues(t, 150, *nb.InputBytes)
	require.EqualValues(t, 50, *nb.LagBytes)
	require.Nil(t, nb.Parallel, "not parallel")
	nc := ev.Nodes["c"]
	require.EqualValues(t, 4, *nc.InputBytes)
	require.EqualValues(t, 6, *nc.LagBytes)
	require.Equal(t, map[string]livePort{"out": {Released: 1, Sealed: true}}, nc.Ports)
	require.Equal(t, &liveParallel{Backlog: 6, Committed: 2, Running: 1, Busy: []int{0, 2}, Connected: []int{0, 1, 2}}, nc.Parallel)

	// Without a: b's input is not reported, not the old status reading.
	delete(cs.Nodes, "a")
	ev = liveEventOf(run, cs, now)
	require.NotContains(t, ev.Nodes, "a")
	require.Nil(t, ev.Nodes["b"].InputBytes)
	require.Nil(t, ev.Nodes["b"].LagBytes)

	// The JSON names the browser reads.
	b, err := json.Marshal(liveEventOf(run, countersA(), now))
	require.NoError(t, err)
	require.Contains(t, string(b), `"a":{"ports":{"out":{"durable":300,"released":200,"sealed":false}}}`)
	require.Contains(t, string(b), `"b":{"inputBytes":150,"lagBytes":50,"ports":{"out":{"durable":0,"released":10,"sealed":false}}}`)
}

func TestLiveSendsOnChange(t *testing.T) {
	f := newFakeProgress(func(_ string, n int) (coordapi.RunStatus, bool, error) {
		if n < 2 {
			return countersA(), true, nil
		}
		return countersB(), true, nil
	})
	l := startLiveFlow(t, f)
	l.flowRun("r1", v1alpha1.RunRunning)
	_, ch := l.connectLive("r1")
	first := decodeLive(t, nextEvent(t, ch))
	require.EqualValues(t, 200, first.Nodes["a"].Ports["out"].Released)
	require.EqualValues(t, 150, *first.Nodes["b"].InputBytes, "the resolved input is known though the cache trims it")
	require.EqualValues(t, 50, *first.Nodes["b"].LagBytes)
	second := decodeLive(t, nextEvent(t, ch))
	require.EqualValues(t, 250, second.Nodes["a"].Ports["out"].Released)
	require.Greater(t, second.At, first.At)
	quiet(t, ch, 10*testLiveInterval)
}

func TestLiveNotHeldThenEnd(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return coordapi.RunStatus{}, false, nil })
	l := startLiveFlow(t, f)
	run := l.flowRun("r1", v1alpha1.RunRunning)
	_, ch := l.connectLive("r1")
	require.Eventually(t, func() bool { return f.count(string(run.UID)) >= 15 }, 10*time.Second, testLiveInterval)
	quiet(t, ch, 2*testLiveInterval)

	run.Status.Phase = v1alpha1.RunSucceeded
	require.NoError(t, l.c.Status().Update(t.Context(), run))
	ev := nextEvent(t, ch)
	require.Equal(t, "end", ev.event)
	streamEnded(t, ch)
}

func TestLiveFailures(t *testing.T) {
	long := strings.Repeat("x", 600)
	f := newFakeProgress(func(_ string, n int) (coordapi.RunStatus, bool, error) {
		switch {
		case n < 9:
			return coordapi.RunStatus{}, false, errors.New("refused")
		case n == 9:
			return countersA(), true, nil
		}
		return coordapi.RunStatus{}, false, errors.New(long)
	})
	l := startLiveFlow(t, f)
	l.flowRun("r1", v1alpha1.RunRunning)
	_, ch := l.connectLive("r1")
	decodeLive(t, nextEvent(t, ch))
	ev := nextEvent(t, ch)
	require.Equal(t, "error", ev.event)
	require.JSONEq(t, `{"error":"live counters cannot be read; showing the run record"}`, ev.data,
		"fixed text, never the client's error")
	require.NotContains(t, ev.data, "xxx")
	streamEnded(t, ch)
}

// TestLiveFailuresNotHeld: a read that finds no counters is an answer, so
// 9 errors, a not-held answer and 9 more errors end nothing.
func TestLiveFailuresNotHeld(t *testing.T) {
	f := newFakeProgress(func(_ string, n int) (coordapi.RunStatus, bool, error) {
		switch {
		case n == 9:
			return coordapi.RunStatus{}, false, nil
		case n == 19:
			return countersA(), true, nil
		}
		return coordapi.RunStatus{}, false, errors.New("refused")
	})
	l := startLiveFlow(t, f)
	l.flowRun("r1", v1alpha1.RunRunning)
	_, ch := l.connectLive("r1")
	ev := nextEvent(t, ch)
	require.Equal(t, "progress", ev.event, "no error event after 9, not-held, 9")
	decodeLive(t, ev)
	require.Equal(t, "error", nextEvent(t, ch).event, "10 errors in a row after it")
	streamEnded(t, ch)
}

func TestLiveOnePollerPerRun(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return countersA(), true, nil })
	l := startLiveFlow(t, f)
	run := l.flowRun("r1", v1alpha1.RunRunning)
	uid := string(run.UID)
	resp1, ch1 := l.connectLive("r1")
	decodeLive(t, nextEvent(t, ch1))
	resp2, ch2 := l.connectLive("r1")
	decodeLive(t, nextEvent(t, ch2)) // the last event, though nothing changed

	before := f.count(uid)
	time.Sleep(10 * testLiveInterval)
	require.LessOrEqual(t, f.count(uid)-before, 12, "one poller for both")

	resp1.Body.Close()
	resp2.Body.Close()
	// The calls stop: within 2 s, a count that holds for 5 intervals, and
	// then holds for 10 more.
	stopped := func() bool {
		c := f.count(uid)
		time.Sleep(5 * testLiveInterval)
		return f.count(uid) == c
	}
	require.Eventually(t, stopped, 2*time.Second, testLiveInterval)
	c := f.count(uid)
	time.Sleep(10 * testLiveInterval)
	require.Equal(t, c, f.count(uid), "no poller after the last subscriber left")

	_, ch3 := l.connectLive("r1")
	decodeLive(t, nextEvent(t, ch3))
	require.Greater(t, f.count(uid), c, "a new subscriber polls again")
}

func TestLiveCap(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return coordapi.RunStatus{}, false, nil })
	l := startLiveFlow(t, f)
	var resps []*http.Response
	for i := range maxLiveRuns {
		name := fmt.Sprintf("r%d", i)
		l.flowRun(name, v1alpha1.RunRunning)
		resp, _ := l.connectLive(name)
		resps = append(resps, resp)
	}
	l.flowRun("last", v1alpha1.RunRunning)
	resp, err := l.openLive("last")
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	var body map[string]string
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	resp.Body.Close()
	require.Equal(t, "too many runs are watched live; showing 5 s counters", body["error"])

	resps[0].Body.Close()
	require.Eventually(t, func() bool {
		resp, err := l.openLive("last")
		if err != nil {
			return false
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return false
		}
		l.stream(resp)
		return true
	}, 5*time.Second, testLiveInterval)
}

// The registry alone: at the cap a new run is refused, a run already
// watched is not, and a freed slot takes a new run.
func TestLiveCapRegistry(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return coordapi.RunStatus{}, false, nil })
	lv := newLive(nil, nil, f, testLiveInterval, liveGrace)
	// A stopped parent: the pollers start and end at once, the slots
	// stay held by their subscribers.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var subs []*liveSub
	for i := range maxLiveRuns {
		s, err := lv.subscribe(ctx, liveKey{ns: "n", uid: fmt.Sprint(i)}, "r", nil)
		require.NoError(t, err)
		subs = append(subs, s)
	}
	_, err := lv.subscribe(ctx, liveKey{ns: "n", uid: "new"}, "r", nil)
	require.ErrorIs(t, err, errTooManyLive)
	again, err := lv.subscribe(ctx, liveKey{ns: "n", uid: "0"}, "r", nil)
	require.NoError(t, err, "a run already watched takes more subscribers")
	lv.unsubscribe(again)
	lv.unsubscribe(subs[0])
	s, err := lv.subscribe(ctx, liveKey{ns: "n", uid: "new"}, "r", nil)
	require.NoError(t, err)
	lv.unsubscribe(s)
	for _, s := range subs[1:] {
		lv.unsubscribe(s)
	}
	lv.mu.Lock()
	defer lv.mu.Unlock()
	require.Empty(t, lv.runs)
}

// A subscriber whose buffer is full is dropped; the others get every
// event.
func TestLiveSlowSubscriberDropped(t *testing.T) {
	lv := &liveRegistry{runs: map[liveKey]*livePoller{}}
	p := &livePoller{reg: lv, key: liveKey{ns: "n", uid: "u"}, cancel: func() {}, subs: map[*liveSub]struct{}{}}
	lv.runs[p.key] = p
	slow := &liveSub{poller: p, ch: make(chan message, liveBuffer), dropped: make(chan struct{})}
	fast := &liveSub{poller: p, ch: make(chan message, liveBuffer), dropped: make(chan struct{})}
	p.subs[slow], p.subs[fast] = struct{}{}, struct{}{}
	for i := range liveBuffer + 1 {
		p.send(message{event: "progress", data: []byte{byte('0' + i)}}, false)
		<-fast.ch
	}
	select {
	case <-slow.dropped:
	default:
		t.Fatal("slow subscriber not dropped")
	}
	select {
	case <-fast.dropped:
		t.Fatal("fast subscriber dropped")
	default:
	}
	lv.unsubscribe(slow) // safe after a drop
	lv.unsubscribe(fast)
	require.Empty(t, lv.runs)
}

func TestLiveTerminalRun(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return countersA(), true, nil })
	l := startLiveFlow(t, f)
	run := l.flowRun("r1", v1alpha1.RunFailed)
	_, ch := l.connectLive("r1")
	ev := nextEvent(t, ch)
	require.Equal(t, "end", ev.event)
	streamEnded(t, ch)
	require.Zero(t, f.count(string(run.UID)), "an ended run is not polled")

	resp, err := l.openLive("nope")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
}

func TestLiveNoCoordinator(t *testing.T) {
	l := startLiveIdle(t, Config{})
	l.run()
	l.readyEnv("p", "dev", "p-dev")
	resp, err := l.openLive("r1")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
}

func TestLiveRunDeleted(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return countersA(), true, nil })
	l := startLiveFlow(t, f)
	run := l.flowRun("r1", v1alpha1.RunRunning)
	_, ch := l.connectLive("r1")
	decodeLive(t, nextEvent(t, ch))
	require.NoError(t, l.c.Delete(t.Context(), run))
	ev := nextEvent(t, ch)
	require.Equal(t, "end", ev.event)
	streamEnded(t, ch)
}

// A run watched before it started: its resolved nodes, which the cache
// trims, are read once it has them.
func TestLivePendingThenRunning(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return countersA(), true, nil })
	l := startLiveFlow(t, f)
	ctx := t.Context()
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "p-dev", Name: "r1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, l.c.Create(ctx, run))
	run.Status.Phase = v1alpha1.RunPending
	require.NoError(t, l.c.Status().Update(ctx, run))
	cached := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "p-dev", Name: "r1"}}
	l.cached(cached, func() bool { return cached.Status.Phase == v1alpha1.RunPending })
	_, ch := l.connectLive("r1")
	quiet(t, ch, 5*testLiveInterval) // no node in status: an empty event is not sent

	run.Status = flowStatus(v1alpha1.RunRunning)
	require.NoError(t, l.c.Status().Update(ctx, run))
	ev := decodeLive(t, nextEvent(t, ch))
	require.EqualValues(t, 200, ev.Nodes["a"].Ports["out"].Released)
	require.EqualValues(t, 150, *ev.Nodes["b"].InputBytes)
}

// laggingCache is a cache whose Get of a Run answers not found until held
// is set, then the Run it holds; nothing else of it is used.
type laggingCache struct {
	cache.Cache
	mu   sync.Mutex
	held *v1alpha1.Run
}

func (c *laggingCache) hold(r *v1alpha1.Run) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = r
}

func (c *laggingCache) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held == nil || c.held.Name != key.Name || c.held.Namespace != key.Namespace {
		return apierrors.NewNotFound(schema.GroupResource{Group: "runnel.stream", Resource: "runs"}, key.Name)
	}
	c.held.DeepCopyInto(obj.(*v1alpha1.Run))
	return nil
}

// recv returns the next message of s, failing after within.
func recv(t *testing.T, s *liveSub, within time.Duration) message {
	t.Helper()
	select {
	case m := <-s.ch:
		return m
	case <-s.dropped:
		t.Fatal("dropped")
	case <-time.After(within):
		t.Fatalf("no message within %v", within)
	}
	return message{}
}

// A Run the handler found but the cache does not hold yet (just created)
// is not ended while the cache catches up: the stream starts once it
// does.
func TestLiveCacheLagsBehindNewRun(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return countersA(), true, nil })
	lc := &laggingCache{}
	lv := newLive(lc, nil, f, testLiveInterval, time.Minute)
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "r1", UID: types.UID("u1")}, Status: flowStatus(v1alpha1.RunRunning)}
	key := liveKey{ns: "n", uid: "u1"}
	s, err := lv.subscribe(t.Context(), key, "r1", run.Status.Resolved)
	require.NoError(t, err)
	defer lv.unsubscribe(s)
	time.Sleep(10 * testLiveInterval)
	require.Empty(t, s.ch, "no end while the cache has not held the Run")
	require.Zero(t, f.count("u1"), "nothing to read without the Run")

	lc.hold(run)
	m := recv(t, s, 5*time.Second)
	require.Equal(t, "progress", m.event)

	// Once held, a Run the cache loses is gone at once, grace or not.
	lc.hold(nil)
	m = recv(t, s, 5*time.Second)
	require.Equal(t, "end", m.event)
}

// A Run the cache never holds is gone once the grace has passed since
// the poller started; a second subscriber does not restart it.
func TestLiveCacheNeverHoldsRun(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return countersA(), true, nil })
	const grace = 300 * time.Millisecond
	lv := newLive(&laggingCache{}, nil, f, testLiveInterval, grace)
	key := liveKey{ns: "n", uid: "u1"}
	start := time.Now()
	s1, err := lv.subscribe(t.Context(), key, "r1", nil)
	require.NoError(t, err)
	defer lv.unsubscribe(s1)
	time.Sleep(grace / 2)
	s2, err := lv.subscribe(t.Context(), key, "r1", nil)
	require.NoError(t, err)
	defer lv.unsubscribe(s2)
	require.Equal(t, "end", recv(t, s1, 5*time.Second).event)
	require.Equal(t, "end", recv(t, s2, 5*time.Second).event)
	require.GreaterOrEqual(t, time.Since(start), grace)
	require.Equal(t, s1.poller, s2.poller, "one poller: its start is the first subscriber's")
}

// A Run of another UID under the name, or one that has ended, ends the
// stream at once, before any grace.
func TestLiveOtherUIDEndsAtOnce(t *testing.T) {
	f := newFakeProgress(func(string, int) (coordapi.RunStatus, bool, error) { return countersA(), true, nil })
	for name, run := range map[string]*v1alpha1.Run{
		"other uid": {ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "r1", UID: "u2"}, Status: flowStatus(v1alpha1.RunRunning)},
		"ended":     {ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "r1", UID: "u1"}, Status: flowStatus(v1alpha1.RunSucceeded)},
	} {
		lc := &laggingCache{}
		lc.hold(run)
		lv := newLive(lc, nil, f, testLiveInterval, time.Minute)
		s, err := lv.subscribe(t.Context(), liveKey{ns: "n", uid: "u1"}, "r1", nil)
		require.NoError(t, err, name)
		require.Equal(t, "end", recv(t, s, 5*time.Second).event, name)
		lv.unsubscribe(s)
	}
}
