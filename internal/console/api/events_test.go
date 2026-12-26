package api

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/test/envtest"
)

// live is an env whose server also streams events, from a cache of its
// own, served by a real HTTP server (flushing and write deadlines work).
type live struct {
	*env
	cache cache.Cache
	hub   *Hub
	ctx   context.Context
	url   string
}

func startLive(t *testing.T, heartbeat time.Duration) *live {
	t.Helper()
	l := startLiveIdle(t, Config{Heartbeat: heartbeat})
	l.run()
	return l
}

// startLiveIdle is startLive with the hub not started (l.run starts it)
// and c's stream timings.
func startLiveIdle(t *testing.T, c Config) *live {
	t.Helper()
	t.Parallel()
	cfg, cl := envtest.Start(t)
	cs, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	scheme, err := kube.NewScheme()
	require.NoError(t, err)
	// The console's transforms: the stream must not need what they drop.
	opts := cache.Options{Scheme: scheme}
	AddCacheTransforms(&opts)
	ca, err := cache.New(cfg, opts)
	require.NoError(t, err)

	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: cl})
	e := &env{t: t, c: cl, clock: time.Unix(1_800_000_000, 0)}
	c.Client, c.Reader, c.Pods, c.Cache = cl, cl, cs.CoreV1(), ca
	c.Now = func() time.Time { return e.clock }
	hub := Register(s, c)
	require.NotNil(t, hub)
	e.h = s.Handler()

	ts := httptest.NewServer(e.h)
	t.Cleanup(ts.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel) // runs before ts.Close: streams end first
	go func() { _ = ca.Start(ctx) }()
	require.True(t, ca.WaitForCacheSync(t.Context()))
	return &live{env: e, cache: ca, hub: hub, ctx: ctx, url: ts.URL}
}

// run starts the hub and waits until it is ready.
func (l *live) run() {
	l.t.Helper()
	go func() { _ = l.hub.Start(l.ctx) }()
	select {
	case <-l.hub.ready:
	case <-time.After(10 * time.Second):
		l.t.Fatal("hub not ready")
	}
}

// sseEvent is one block of a stream: an event, a comment or a retry; err
// is a malformed block, reported by the reader goroutine.
type sseEvent struct {
	id, event, data, comment, retry, err string
}

// open sends GET /api/events?<query>; it may be called from any goroutine.
func (l *live) open(query string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(l.t.Context(), http.MethodGet, l.url+"/api/events?"+query, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	return http.DefaultClient.Do(req)
}

// connect opens GET /api/events?<query> and returns its response and the
// stream's blocks in order. The stream ends with the test.
func (l *live) connect(query string) (*http.Response, <-chan sseEvent) {
	l.t.Helper()
	resp, err := l.open(query)
	require.NoError(l.t, err)
	return resp, l.stream(resp)
}

// stream reads resp's blocks. Its goroutine never fails the test itself:
// a malformed block comes as an event with err set, which next asserts.
func (l *live) stream(resp *http.Response) <-chan sseEvent {
	l.t.Cleanup(func() { resp.Body.Close() })
	ch := make(chan sseEvent, 100)
	go func() {
		defer close(ch)
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		var ev sseEvent
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "":
				ch <- ev
				ev = sseEvent{}
			case strings.HasPrefix(line, ":"):
				ev.comment = strings.TrimSpace(strings.TrimPrefix(line, ":"))
			case strings.HasPrefix(line, "id: "):
				ev.id = strings.TrimPrefix(line, "id: ")
			case strings.HasPrefix(line, "event: "):
				ev.event = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "retry: "):
				ev.retry = strings.TrimPrefix(line, "retry: ")
			case strings.HasPrefix(line, "data: "):
				if ev.data != "" {
					ev.err = "data on more than one line"
				}
				ev.data = strings.TrimPrefix(line, "data: ")
			default:
				ev.err = "unexpected line " + line
			}
		}
	}()
	return ch
}

// next returns the next block, failing after within or on a malformed
// one.
func next(t *testing.T, ch <-chan sseEvent, within time.Duration) sseEvent {
	t.Helper()
	select {
	case ev, ok := <-ch:
		require.True(t, ok, "stream ended")
		require.Empty(t, ev.err)
		return ev
	case <-time.After(within):
		t.Fatalf("no event within %v", within)
		return sseEvent{}
	}
}

// snap returns the stream's snapshot event, checking that the retry delay
// comes first.
func snap(t *testing.T, ch <-chan sseEvent) sseEvent {
	t.Helper()
	ev := next(t, ch, 5*time.Second)
	require.Equal(t, sseEvent{retry: "3000"}, ev, "the retry delay first")
	ev = next(t, ch, 5*time.Second)
	require.Equal(t, "snapshot", ev.event)
	require.Equal(t, "1", ev.id)
	return ev
}

// cached waits until the cache holds obj's key (a fresh copy is read into
// obj).
func (l *live) cached(obj client.Object, ok func() bool) {
	l.t.Helper()
	require.Eventually(l.t, func() bool {
		return l.cache.Get(l.t.Context(), client.ObjectKeyFromObject(obj), obj) == nil && (ok == nil || ok())
	}, 10*time.Second, 20*time.Millisecond)
}

type snapshotJSON struct {
	Projects     []projectJSON  `json:"projects"`
	Project      string         `json:"project"`
	Environments []envEventJSON `json:"environments"`
}

type envEventJSON struct {
	Project string       `json:"project"`
	Env     string       `json:"env"`
	View    *envViewJSON `json:"view"`
}

func TestEventsSnapshotOnConnect(t *testing.T) {
	l := startLive(t, time.Hour)
	const ns = "cinelabs-dev"
	l.readyEnv("cinelabs", "dev", ns)
	p := pipeline(ns, "etl")
	require.NoError(t, l.c.Create(t.Context(), p))
	l.cached(p, nil)
	pr := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}
	l.cached(pr, func() bool { return len(pr.Status.Environments) == 1 })

	// Every connection (a reconnect after a restart is one) starts with a
	// full snapshot.
	for range 2 {
		resp, ch := l.connect("project=cinelabs")
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
		require.Equal(t, "no-cache", resp.Header.Get("Cache-Control"))
		require.Equal(t, "no", resp.Header.Get("X-Accel-Buffering"))

		ev := snap(t, ch)
		var s snapshotJSON
		require.NoError(t, json.Unmarshal([]byte(ev.data), &s), ev.data)
		require.Len(t, s.Projects, 1)
		require.Equal(t, "cinelabs", s.Projects[0].Name)
		require.Equal(t, "cinelabs", s.Project)
		require.Len(t, s.Environments, 1)
		require.Equal(t, "dev", s.Environments[0].Env)
		require.NotNil(t, s.Environments[0].View)
		require.Equal(t, ns, s.Environments[0].View.Namespace)
		require.Len(t, s.Environments[0].View.Pipelines, 1)
		require.Equal(t, "etl", s.Environments[0].View.Pipelines[0].Name)
	}

	// An unknown project still connects, with no environments.
	resp, ch := l.connect("project=nobody")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	ev := snap(t, ch)
	require.JSONEq(t, `[]`, string(rawField(t, ev.data, "environments")))

	// Without a project: the projects only.
	_, ch = l.connect("")
	ev = snap(t, ch)
	require.JSONEq(t, `[]`, string(rawField(t, ev.data, "environments")))
}

func rawField(t *testing.T, data, key string) json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(data), &m), data)
	return m[key]
}

func TestEventsOnRunChange(t *testing.T) {
	l := startLive(t, time.Hour)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	l.readyEnv("cinelabs", "dev", ns)
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, l.c.Create(ctx, run))
	l.cached(run.DeepCopy(), nil)
	pr := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}
	l.cached(pr, func() bool { return len(pr.Status.Environments) == 1 })

	_, ch := l.connect("project=cinelabs")
	snap(t, ch)
	_, other := l.connect("")
	snap(t, other)

	run.Status.Phase = v1alpha1.RunRunning
	run.Status.Nodes = []v1alpha1.NodeStatus{{ID: "read", Phase: v1alpha1.NodeRunning}}
	require.NoError(t, l.c.Status().Update(ctx, run))

	deadline := time.Now().Add(2 * time.Second)
	last := 1
	for {
		ev := next(t, ch, time.Until(deadline))
		if ev.comment != "" {
			continue
		}
		require.Equal(t, "env", ev.event, ev.data)
		id := 0
		require.NoError(t, json.Unmarshal([]byte(ev.id), &id))
		require.Greater(t, id, last, "ids increase")
		last = id
		var e envEventJSON
		require.NoError(t, json.Unmarshal([]byte(ev.data), &e), ev.data)
		require.Equal(t, "cinelabs", e.Project)
		require.Equal(t, "dev", e.Env)
		require.NotNil(t, e.View)
		if len(e.View.Runs) == 1 && e.View.Runs[0].Phase == "Running" {
			require.Equal(t, "Running", e.View.Runs[0].Nodes[0].Phase)
			break
		}
	}

	// The connection without a project gets no env event: its next is the
	// project event of a Project change.
	require.NoError(t, l.c.Create(ctx, &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "zygote"}}))
	for {
		ev := next(t, other, 5*time.Second)
		if ev.comment != "" {
			continue
		}
		require.Equal(t, "project", ev.event, ev.data)
		var ps []projectJSON
		require.NoError(t, json.Unmarshal([]byte(ev.data), &ps), ev.data)
		if len(ps) == 2 {
			require.Equal(t, "zygote", ps[1].Name)
			break
		}
	}
}

// A Schedule's status change produces an env event, as a Queue's or a
// Run's does: the view reads Schedules from the cache.
func TestEventsOnScheduleChange(t *testing.T) {
	l := startLive(t, time.Hour)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	l.readyEnv("cinelabs", "dev", ns)
	s := &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "nightly"},
		Spec: v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}, Cron: "0 9 * * *"}}
	require.NoError(t, l.c.Create(ctx, s))
	l.cached(s.DeepCopy(), nil)
	pr := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}
	l.cached(pr, func() bool { return len(pr.Status.Environments) == 1 })

	_, ch := l.connect("project=cinelabs")
	ev := snap(t, ch)
	var sn snapshotJSON
	require.NoError(t, json.Unmarshal([]byte(ev.data), &sn), ev.data)
	require.Len(t, sn.Environments, 1)
	require.Len(t, sn.Environments[0].View.Schedules, 1)
	require.False(t, sn.Environments[0].View.Schedules[0].Ready)

	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionReady,
		Status: metav1.ConditionTrue, Reason: "Ready", Message: "fires at 09:00"})
	require.NoError(t, l.c.Status().Update(ctx, s))

	deadline := time.Now().Add(5 * time.Second)
	for {
		ev := next(t, ch, time.Until(deadline))
		if ev.comment != "" {
			continue
		}
		require.Equal(t, "env", ev.event, ev.data)
		var e envEventJSON
		require.NoError(t, json.Unmarshal([]byte(ev.data), &e), ev.data)
		require.NotNil(t, e.View)
		if len(e.View.Schedules) == 1 && e.View.Schedules[0].Ready {
			require.Equal(t, "nightly", e.View.Schedules[0].Name)
			require.Equal(t, "fires at 09:00", e.View.Schedules[0].Message)
			break
		}
	}
}

// A Notifier's status change produces an env event: the view reads
// Notifiers from the cache.
func TestEventsOnNotifierChange(t *testing.T) {
	l := startLive(t, time.Hour)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	l.readyEnv("cinelabs", "dev", ns)
	n := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "ops"},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatSlack, SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}
	require.NoError(t, l.c.Create(ctx, n))
	l.cached(n.DeepCopy(), nil)
	pr := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}
	l.cached(pr, func() bool { return len(pr.Status.Environments) == 1 })

	_, ch := l.connect("project=cinelabs")
	ev := snap(t, ch)
	var sn snapshotJSON
	require.NoError(t, json.Unmarshal([]byte(ev.data), &sn), ev.data)
	require.Len(t, sn.Environments, 1)
	require.Len(t, sn.Environments[0].View.Notifiers, 1)
	require.False(t, sn.Environments[0].View.Notifiers[0].Ready)

	meta.SetStatusCondition(&n.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionReady,
		Status: metav1.ConditionTrue, Reason: "Ready", Message: "delivers to hooks.slack.com"})
	require.NoError(t, l.c.Status().Update(ctx, n))

	deadline := time.Now().Add(5 * time.Second)
	for {
		ev := next(t, ch, time.Until(deadline))
		if ev.comment != "" {
			continue
		}
		require.Equal(t, "env", ev.event, ev.data)
		var e envEventJSON
		require.NoError(t, json.Unmarshal([]byte(ev.data), &e), ev.data)
		require.NotNil(t, e.View)
		if len(e.View.Notifiers) == 1 && e.View.Notifiers[0].Ready {
			require.Equal(t, "ops", e.View.Notifiers[0].Name)
			require.Equal(t, "delivers to hooks.slack.com", e.View.Notifiers[0].Message)
			break
		}
	}
}

func TestEventsKeepAlive(t *testing.T) {
	l := startLive(t, 50*time.Millisecond)
	_, ch := l.connect("")
	snap(t, ch)
	ev := next(t, ch, 2*time.Second)
	require.Equal(t, "ping", ev.comment)
	require.Empty(t, ev.event)
}

// A client that does not read is dropped once its buffer is full; the
// others still get every message.
func TestEventsSlowClientDropped(t *testing.T) {
	h := &Hub{buffer: 2, subs: map[*subscriber]struct{}{}}
	slow := h.subscribe("p")
	fast := h.subscribe("p")
	got := 0
	for i := range 5 {
		h.broadcast(message{event: "env", data: []byte{byte('0' + i)}}, func(s *subscriber) bool { return s.project == "p" })
		select {
		case <-fast.ch:
			got++
		default:
		}
	}
	require.Equal(t, 5, got)
	select {
	case <-slow.dropped:
	default:
		t.Fatal("slow client not dropped")
	}
	h.mu.Lock()
	_, still := h.subs[slow]
	h.mu.Unlock()
	require.False(t, still)
	h.unsubscribe(slow) // safe after a drop
	h.unsubscribe(fast)
}

// Until its informers are synced the stream answers 503 (the browser
// retries).
func TestEventsNotReady(t *testing.T) {
	h := newHub(Config{ReadyWait: 50 * time.Millisecond})
	w := httptest.NewRecorder()
	h.serve(w, httptest.NewRequest(http.MethodGet, "/api/events", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}

// A stream opened while the console is still syncing (just restarted)
// waits for it instead of failing: EventSource would not retry a 503.
func TestEventsWaitForReady(t *testing.T) {
	l := startLiveIdle(t, Config{Heartbeat: time.Hour})
	type result struct {
		resp *http.Response
		err  error
	}
	got := make(chan result, 1)
	go func() {
		resp, err := l.open("")
		got <- result{resp, err}
	}()
	select {
	case r := <-got:
		t.Fatalf("answered before the hub was ready: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}
	l.run()
	var r result
	select {
	case r = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("no answer after the hub was ready")
	}
	require.NoError(t, r.err)
	require.Equal(t, http.StatusOK, r.resp.StatusCode)
	snap(t, l.stream(r.resp))
}

// With no connection open, changes in environments list no Projects.
func TestEventsIdleListsNothing(t *testing.T) {
	l := startLiveIdle(t, Config{Heartbeat: time.Hour, Debounce: 10 * time.Millisecond})
	l.run()
	ctx := t.Context()
	const ns = "cinelabs-dev"
	l.readyEnv("cinelabs", "dev", ns)
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, l.c.Create(ctx, run))
	run.Status.Phase = v1alpha1.RunRunning
	require.NoError(t, l.c.Status().Update(ctx, run))
	got := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-1"}}
	l.cached(got, func() bool { return got.Status.Phase == v1alpha1.RunRunning })
	time.Sleep(100 * time.Millisecond) // well past the debounce
	require.Zero(t, l.hub.projectLists.Load())

	// The namespace index found the environment all the same.
	require.Eventually(t, func() bool {
		l.hub.envMu.Lock()
		defer l.hub.envMu.Unlock()
		return l.hub.envs[ns] == key{project: "cinelabs", env: "dev"}
	}, 5*time.Second, 10*time.Millisecond)
}
