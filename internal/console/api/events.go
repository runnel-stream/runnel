package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
)

// The stream's defaults (Config overrides the first three).
const (
	defaultHeartbeat = 15 * time.Second
	defaultDebounce  = 250 * time.Millisecond
	defaultLifetime  = 30 * time.Minute
	// defaultReadyWait is how long a connection made before the informers
	// synced waits for them before it is answered 503.
	defaultReadyWait = 30 * time.Second
	// retryMillis is the reconnect delay the stream asks of EventSource.
	retryMillis = 3000
	// maxLogged bounds the distinct errors remembered as logged.
	maxLogged = 100
	// writeTimeout bounds each write to a client: a stalled one is cut.
	writeTimeout = 10 * time.Second
	// clientBuffer is how many messages wait for a client before it is
	// dropped as too slow.
	clientBuffer = 64
)

// Hub serves GET /api/events. It is a manager Runnable (every replica,
// leader or not): Start registers handlers on the cache's informers for
// Projects, Bundles, Pipelines, Queues, Schedules, Notifiers and Runs, and runs one worker that
// turns their changes into messages for every subscribed connection.
//
// A change of an object in an environment's namespace marks that
// environment, found in a namespace index the Project events keep (no
// Project is listed per change; nothing is done while no connection is
// open); a change of a Project marks the project list and each of its
// environments. A mark waits Debounce in a delaying work queue, which
// folds further marks of the same key into it, so an environment is built
// at most once per Debounce, never twice at once, and only while a
// connection watches its project. Each build is read from the cache with
// the same builders as GET /api/projects and GET /api/envs, marshalled
// once and offered to every connection that wants it.
//
// A connection that does not keep up (Hub.buffer messages waiting) is
// dropped, never waited for: it gets a last comment and its stream ends;
// the browser reconnects and gets a new snapshot.
type Hub struct {
	cache     cache.Cache
	history   *History // the environment views' runs (nil: Runs only)
	heartbeat time.Duration
	debounce  time.Duration
	lifetime  time.Duration
	readyWait time.Duration
	buffer    int
	log       *slog.Logger

	queue workqueue.TypedDelayingInterface[key]
	ready chan struct{} // closed once the informers are synced
	ctx   context.Context

	mu   sync.Mutex
	subs map[*subscriber]struct{}

	// envs maps an environment namespace to its environment; byProject
	// is each project's namespaces in it. Kept by the Project handler.
	envMu     sync.Mutex
	envs      map[string]key
	byProject map[string][]string

	// projectLists counts the Project lists the hub made (for tests).
	projectLists atomic.Int64

	logMu  sync.Mutex
	logged map[string]struct{}
}

// key is a unit of work: the project list (zero key) or one environment.
type key struct{ project, env string }

type message struct {
	event string
	data  []byte
}

type subscriber struct {
	project string // "" for the project list only
	ch      chan message
	dropped chan struct{} // closed when the hub dropped it
}

// envEvent is the data of an env event, and of each environment of a
// snapshot: View is null while the environment is not Ready or is gone.
type envEvent struct {
	Project string   `json:"project"`
	Env     string   `json:"env"`
	View    *envView `json:"view"`
}

// snapshot is the data of the first event of a stream.
type snapshot struct {
	Projects     []projectSummary `json:"projects"`
	Project      string           `json:"project"`
	Environments []envEvent       `json:"environments"`
}

func newHub(c Config) *Hub {
	h := &Hub{cache: c.Cache, history: c.History, heartbeat: c.Heartbeat, debounce: c.Debounce, lifetime: c.StreamLifetime,
		readyWait: c.ReadyWait, buffer: clientBuffer, log: c.Log, ready: make(chan struct{}),
		subs: map[*subscriber]struct{}{}, envs: map[string]key{}, byProject: map[string][]string{},
		logged: map[string]struct{}{}}
	if h.log == nil {
		h.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if h.readyWait <= 0 {
		h.readyWait = defaultReadyWait
	}
	if h.heartbeat <= 0 {
		h.heartbeat = defaultHeartbeat
	}
	if h.debounce <= 0 {
		h.debounce = defaultDebounce
	}
	if h.lifetime <= 0 {
		h.lifetime = defaultLifetime
	}
	return h
}

// NeedLeaderElection is false: every replica serves its own streams.
func (h *Hub) NeedLeaderElection() bool { return false }

// Start registers the informer handlers, waits for the cache, then works
// until ctx ends.
func (h *Hub) Start(ctx context.Context) error {
	h.ctx = ctx
	h.queue = workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[key]{Name: "console-events"})
	defer h.queue.ShutDown()
	handler := toolscache.ResourceEventHandlerFuncs{
		AddFunc:    h.changed,
		UpdateFunc: func(_, o any) { h.changed(o) },
		DeleteFunc: h.deleted,
	}
	for _, obj := range []client.Object{&v1alpha1.Project{}, &v1alpha1.Bundle{}, &v1alpha1.Pipeline{}, &v1alpha1.Queue{}, &v1alpha1.Schedule{}, &v1alpha1.Notifier{}, &v1alpha1.Run{}} {
		inf, err := h.cache.GetInformer(ctx, obj)
		if err != nil {
			return fmt.Errorf("events: informer for %T: %w", obj, err)
		}
		if _, err := inf.AddEventHandler(handler); err != nil {
			return fmt.Errorf("events: handler for %T: %w", obj, err)
		}
	}
	if !h.cache.WaitForCacheSync(ctx) {
		if ctx.Err() != nil {
			return nil // stopped before the cache synced
		}
		return errors.New("events: cache not synced")
	}
	close(h.ready)
	go func() {
		<-ctx.Done()
		h.queue.ShutDown()
	}()
	for {
		k, shutdown := h.queue.Get()
		if shutdown {
			return nil
		}
		h.work(k)
		h.queue.Done(k)
	}
}

// changed marks what a change of o affects.
func (h *Hub) changed(o any) { h.change(o, false) }

// deleted marks what the delete of o affects.
func (h *Hub) deleted(o any) { h.change(o, true) }

func (h *Hub) change(o any, gone bool) {
	if t, ok := o.(toolscache.DeletedFinalStateUnknown); ok {
		o = t.Obj
	}
	obj, err := meta.Accessor(o)
	if err != nil {
		return
	}
	if p, ok := o.(*v1alpha1.Project); ok {
		h.index(p, gone)
		if !h.anyone() {
			return
		}
		h.mark(key{})
		for _, e := range summary(p).Environments {
			h.mark(key{project: p.Name, env: e.Name})
		}
		return
	}
	ns := obj.GetNamespace()
	if ns == "" || !h.anyone() {
		return
	}
	h.envMu.Lock()
	k, ok := h.envs[ns]
	h.envMu.Unlock()
	if ok {
		h.mark(k)
	}
}

// index records p's environment namespaces from its status, replacing
// what it had; gone removes them.
func (h *Hub) index(p *v1alpha1.Project, gone bool) {
	h.envMu.Lock()
	defer h.envMu.Unlock()
	for _, ns := range h.byProject[p.Name] {
		if h.envs[ns].project == p.Name {
			delete(h.envs, ns)
		}
	}
	delete(h.byProject, p.Name)
	if gone {
		return
	}
	var nss []string
	for _, s := range p.Status.Environments {
		if s.Namespace != "" {
			h.envs[s.Namespace] = key{project: p.Name, env: s.Name}
			nss = append(nss, s.Namespace)
		}
	}
	if len(nss) > 0 {
		h.byProject[p.Name] = nss
	}
}

// anyone reports whether a connection is open.
func (h *Hub) anyone() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs) > 0
}

// listProjects is projectList from the cache, counted.
func (h *Hub) listProjects(ctx context.Context) ([]projectSummary, error) {
	h.projectLists.Add(1)
	return projectList(ctx, h.cache)
}

// logOnce logs err at debug level the first time it is seen.
func (h *Hub) logOnce(msg string, err error) {
	text := msg + ": " + err.Error()
	h.logMu.Lock()
	_, seen := h.logged[text]
	if !seen {
		if len(h.logged) >= maxLogged {
			clear(h.logged)
		}
		h.logged[text] = struct{}{}
	}
	h.logMu.Unlock()
	if !seen {
		h.log.Debug(msg, "error", err)
	}
}

// mark queues k unless no connection wants it.
func (h *Hub) mark(k key) {
	if !h.wanted(k) {
		return
	}
	h.queue.AddAfter(k, h.debounce)
}

func (h *Hub) wanted(k key) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		if k.project == "" || s.project == k.project {
			return true
		}
	}
	return false
}

// work builds k's message and offers it.
func (h *Hub) work(k key) {
	if !h.wanted(k) {
		return
	}
	if k.project == "" {
		list, err := h.listProjects(h.ctx)
		if err != nil {
			h.logOnce("events: list projects", err)
			return
		}
		h.send("project", list, func(*subscriber) bool { return true })
		return
	}
	ev, err := h.envEvent(h.ctx, k.project, k.env)
	if err != nil {
		h.logOnce(fmt.Sprintf("events: environment %s of project %s", k.env, k.project), err)
		return
	}
	h.send("env", ev, func(s *subscriber) bool { return s.project == k.project })
}

func (h *Hub) send(event string, v any, to func(*subscriber) bool) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	h.broadcast(message{event: event, data: b}, to)
}

// envEvent is environment env of project read from the cache; its view
// is nil when the project or the environment is gone or not Ready.
func (h *Hub) envEvent(ctx context.Context, project, env string) (envEvent, error) {
	ev := envEvent{Project: project, Env: env}
	var p v1alpha1.Project
	if err := h.cache.Get(ctx, client.ObjectKey{Name: project}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			return ev, nil
		}
		return ev, err
	}
	return h.envEventOf(ctx, &p, env)
}

func (h *Hub) envEventOf(ctx context.Context, p *v1alpha1.Project, env string) (envEvent, error) {
	ev := envEvent{Project: p.Name, Env: env}
	if s := readyStatus(p, env); s != nil {
		v, err := view(ctx, h.cache, h.history, p.Name, s)
		if err != nil {
			return ev, err
		}
		ev.View = v
	}
	return ev, nil
}

// snapshot is the first event of a stream for project ("" for none).
func (h *Hub) snapshot(ctx context.Context, project string) (*snapshot, error) {
	list, err := h.listProjects(ctx)
	if err != nil {
		return nil, err
	}
	out := &snapshot{Projects: list, Project: project, Environments: []envEvent{}}
	if project == "" || !isLabel(project) {
		return out, nil
	}
	var p v1alpha1.Project
	if err := h.cache.Get(ctx, client.ObjectKey{Name: project}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			return out, nil
		}
		return nil, err
	}
	for _, e := range summary(&p).Environments {
		ev, err := h.envEventOf(ctx, &p, e.Name)
		if err != nil {
			return nil, err
		}
		out.Environments = append(out.Environments, ev)
	}
	return out, nil
}

// --- subscriptions ---

func (h *Hub) subscribe(project string) *subscriber {
	s := &subscriber{project: project, ch: make(chan message, h.buffer), dropped: make(chan struct{})}
	h.mu.Lock()
	h.subs[s] = struct{}{}
	h.mu.Unlock()
	return s
}

func (h *Hub) unsubscribe(s *subscriber) {
	h.mu.Lock()
	delete(h.subs, s)
	h.mu.Unlock()
}

// broadcast offers m to every subscriber to accepts, without waiting: one
// whose buffer is full is dropped.
func (h *Hub) broadcast(m message, to func(*subscriber) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		if !to(s) {
			continue
		}
		select {
		case s.ch <- m:
		default:
			delete(h.subs, s)
			close(s.dropped)
		}
	}
}

// --- the stream ---

// awaitReady waits for the informers to sync, at most readyWait, and
// reports whether they did; it answers 503 when they did not, nothing
// when the client left. EventSource does not retry after an HTTP error,
// so a console that has just started answers late rather than 503 where
// it can.
func (h *Hub) awaitReady(w http.ResponseWriter, r *http.Request) bool {
	wait := time.NewTimer(h.readyWait)
	defer wait.Stop()
	select {
	case <-h.ready:
		return true
	case <-r.Context().Done():
		return false
	case <-wait.C:
		writeError(w, http.StatusServiceUnavailable, "live updates are starting; retry")
		return false
	}
}

// sseStream writes a Server-Sent Events response.
type sseStream struct {
	w  http.ResponseWriter
	rc *http.ResponseController
	id int
}

// openSSE sends the stream's headers and the reconnect delay.
func openSSE(w http.ResponseWriter) (*sseStream, error) {
	s := &sseStream{w: w, rc: http.NewResponseController(w)}
	hd := w.Header()
	hd.Set("Content-Type", "text/event-stream")
	hd.Set("Cache-Control", "no-cache")
	hd.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := s.rc.Flush(); err != nil {
		return nil, err
	}
	if err := s.write(fmt.Appendf(nil, "retry: %d\n\n", retryMillis)); err != nil {
		return nil, err
	}
	return s, nil
}

// write sends b and flushes it, within writeTimeout.
func (s *sseStream) write(b []byte) error {
	if err := s.rc.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := s.w.Write(b); err != nil {
		return err
	}
	return s.rc.Flush()
}

func (s *sseStream) event(name string, data []byte) error {
	s.id++
	return s.write(fmt.Appendf(nil, "id: %d\nevent: %s\ndata: %s\n\n", s.id, name, data))
}

// serve is GET /api/events?project=<name>. A connection made before the
// informers synced waits up to readyWait (awaitReady).
func (h *Hub) serve(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if !h.awaitReady(w, r) {
		return
	}
	project := r.URL.Query().Get("project")
	// Subscribed before the snapshot is read: a change meanwhile comes
	// after it, never lost between.
	sub := h.subscribe(project)
	defer h.unsubscribe(sub)
	snap, err := h.snapshot(ctx, project)
	if err != nil {
		h.logOnce("events: snapshot", err)
		writeAPIError(w, err)
		return
	}
	data, err := json.Marshal(snap)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encode snapshot")
		return
	}

	// The headers and the reconnect delay first, then the snapshot.
	s, err := openSSE(w)
	if err != nil {
		return
	}
	if err := s.event("snapshot", data); err != nil {
		return
	}
	ping := time.NewTicker(h.heartbeat)
	defer ping.Stop()
	end := time.NewTimer(h.lifetime)
	defer end.Stop()
	for {
		select {
		case <-sub.dropped:
			_ = s.write([]byte(": dropped: too slow; reconnect\n\n"))
			return
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-h.ctx.Done():
			return
		case <-end.C:
			_ = s.write([]byte(": stream lifetime reached; reconnect\n\n"))
			return
		case <-sub.dropped:
			// Written at the top of the loop.
		case <-ping.C:
			if s.write([]byte(": ping\n\n")) != nil {
				return
			}
		case m := <-sub.ch:
			if s.event(m.event, m.data) != nil {
				return
			}
		}
	}
}
