package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/progress"
)

// The live stream of a run's counters (GET .../runs/{run}/live).
const (
	// liveInterval is how often a watched run's progress is read
	// (Config.liveInterval overrides it).
	liveInterval = time.Second
	// maxLiveRuns bounds the runs watched at once per console; a new one
	// past it is answered 503 (the page falls back to the status's 5 s
	// counters).
	maxLiveRuns = 50
	// maxLiveFailures failed reads in a row end a run's streams with an
	// error event; a read that finds no counters is an answer, so it
	// starts the count again.
	maxLiveFailures = 10
	// liveBuffer is how many events wait for a subscriber before it is
	// dropped as too slow.
	liveBuffer = 8
	// livePollTimeout bounds one read of the coordinator.
	livePollTimeout = 10 * time.Second
	// liveGrace is how long a poller that has not yet seen its Run in the
	// cache takes its absence for the cache lagging behind the API server
	// (the handler found the Run there), not for the Run being gone
	// (Config.liveGrace overrides it). It covers a stream opened by a run's
	// name right after the Run was created: the handler read the Run from
	// the API server, the cache may not hold it yet. A stream opened by
	// UID is resolved through the cache already, so its Run was there.
	liveGrace = 5 * time.Second
)

var errTooManyLive = errors.New("too many runs are watched live; showing 5 s counters")

// liveErrorData is the data of every error event: fixed, since a read's
// error can carry the coordinator's address. The error itself goes to the
// debug log.
var liveErrorData = []byte(`{"error":"live counters cannot be read; showing the run record"}`)

// liveEvent is the data of a progress event: the counters of each node
// the coordinator holds, read at At (server ms).
type liveEvent struct {
	At    int64               `json:"at"` // server ms of the poll
	Nodes map[string]liveNode `json:"nodes"`
}

type liveNode struct {
	InputBytes *int64              `json:"inputBytes,omitempty"`
	LagBytes   *int64              `json:"lagBytes,omitempty"`
	Ports      map[string]livePort `json:"ports"`
	Parallel   *liveParallel       `json:"parallel,omitempty"`
}

type livePort struct {
	Durable  uint64 `json:"durable"`
	Released uint64 `json:"released"`
	Sealed   bool   `json:"sealed"`
}

type liveParallel struct {
	Backlog   uint64 `json:"backlog"`
	Committed int64  `json:"committed"`
	Running   int64  `json:"running"`
	Busy      []int  `json:"busy"`
	Connected []int  `json:"connected"`
}

// liveEventOf is the event of cs, the coordinator's view of run, read at
// now: a node of run's status that cs holds and that has a resolved
// entry. Its input and lag are set only when its upstream port is in cs
// (a reading of an earlier status is not shown as live); its ports are
// its resolved outputs that cs reports; parallel only for a parallel node
// that cs reports as one.
func liveEventOf(run *v1alpha1.Run, cs coordapi.RunStatus, now time.Time) liveEvent {
	applied := progress.Apply(run.Status, cs, now)
	ev := liveEvent{At: now.UnixMilli(), Nodes: map[string]liveNode{}}
	for _, n := range applied.Nodes {
		held, ok := cs.Nodes[n.ID]
		res := progress.ResolvedNode(applied, n.ID)
		if !ok || res == nil {
			continue
		}
		ln := liveNode{Ports: map[string]livePort{}}
		if in := res.Input; in != nil && n.InputBytes != nil && n.LagBytes != nil {
			if up, ok := cs.Nodes[in.Node]; ok && hasPort(up, in.Port) {
				ib, lb := *n.InputBytes, *n.LagBytes
				ln.InputBytes, ln.LagBytes = &ib, &lb
			}
		}
		for _, o := range res.Outputs {
			for _, p := range held.Ports {
				if p.Name == o.Name {
					ln.Ports[o.Name] = livePort{Durable: p.Durable, Released: p.Released, Sealed: p.Sealed}
				}
			}
		}
		if par := held.Parallel; par != nil && res.Parallel != nil {
			ln.Parallel = &liveParallel{Backlog: par.Backlog, Committed: par.Committed, Running: par.Running,
				Busy: append([]int{}, par.Busy...), Connected: append([]int{}, par.Connected...)}
		}
		ev.Nodes[n.ID] = ln
	}
	return ev
}

func hasPort(n coord.NodeStatus, name string) bool {
	for _, p := range n.Ports {
		if p.Name == name {
			return true
		}
	}
	return false
}

// liveKey names a watched run.
type liveKey struct{ ns, uid string }

// liveRegistry holds the watched runs: one poller per run, however many
// subscribers watch it. The first subscriber starts it, the last one
// leaving stops it and frees its slot.
type liveRegistry struct {
	cache    cache.Cache   // the Run's phase and nodes, and whether it is there
	reader   client.Reader // the full Run, for a status.resolved the cache trims
	progress coordapi.ProgressClient
	interval time.Duration
	grace    time.Duration
	logErr   func(msg string, err error) // the hub's debug log, each distinct error once

	mu   sync.Mutex
	runs map[liveKey]*livePoller
}

// livePoller reads one run's progress every interval and offers each
// change to its subscribers. subs and last are guarded by reg.mu; the
// rest belongs to its goroutine.
type livePoller struct {
	reg     *liveRegistry
	key     liveKey
	name    string
	cancel  context.CancelFunc
	started time.Time // when the first subscriber started it

	subs map[*liveSub]struct{}
	last *message // the newest progress event, for a new subscriber

	resolved  []v1alpha1.ResolvedNode
	seen      bool // the cache has held the Run
	failures  int
	sentNodes map[string]liveNode // the last event's; empty before the first, so an empty event is never sent
}

type liveSub struct {
	poller  *livePoller
	ch      chan message
	dropped chan struct{} // closed when the poller dropped it
}

func newLive(c cache.Cache, r client.Reader, p coordapi.ProgressClient, interval, grace time.Duration) *liveRegistry {
	return &liveRegistry{cache: c, reader: r, progress: p, interval: interval, grace: grace,
		logErr: func(string, error) {}, runs: map[liveKey]*livePoller{}}
}

// subscribe adds a subscriber to the run at key (name, with the resolved
// nodes of a full read of it), starting its poller under parent when it
// has none. A run not yet watched while maxLiveRuns are is refused with
// errTooManyLive. The newest event, if any, waits in the subscriber's
// buffer at once.
func (lv *liveRegistry) subscribe(parent context.Context, key liveKey, name string, resolved []v1alpha1.ResolvedNode) (*liveSub, error) {
	lv.mu.Lock()
	defer lv.mu.Unlock()
	p := lv.runs[key]
	if p == nil {
		if len(lv.runs) >= maxLiveRuns {
			return nil, errTooManyLive
		}
		ctx, cancel := context.WithCancel(parent)
		p = &livePoller{reg: lv, key: key, name: name, cancel: cancel, started: time.Now(), subs: map[*liveSub]struct{}{},
			resolved: resolved, sentNodes: map[string]liveNode{}}
		lv.runs[key] = p
		go p.run(ctx)
	}
	s := &liveSub{poller: p, ch: make(chan message, liveBuffer), dropped: make(chan struct{})}
	if p.last != nil {
		s.ch <- *p.last // an empty buffer: never blocks
	}
	p.subs[s] = struct{}{}
	return s, nil
}

// unsubscribe removes s; the last subscriber's leaving stops the poller.
// It is safe after s was dropped or the poller ended.
func (lv *liveRegistry) unsubscribe(s *liveSub) {
	lv.mu.Lock()
	defer lv.mu.Unlock()
	p := s.poller
	delete(p.subs, s)
	if len(p.subs) == 0 {
		p.stop()
	}
}

// stop frees p's slot and cancels its goroutine; reg.mu is held.
func (p *livePoller) stop() {
	if p.reg.runs[p.key] == p {
		delete(p.reg.runs, p.key)
	}
	p.cancel()
}

// send offers m to every subscriber without waiting: one whose buffer is
// full is dropped. A final message (end, error) stops p in the same
// critical section, so a subscriber that comes later starts a new poller
// rather than joining this one.
func (p *livePoller) send(m message, final bool) {
	p.reg.mu.Lock()
	defer p.reg.mu.Unlock()
	if !final {
		p.last = &m
	}
	for s := range p.subs {
		select {
		case s.ch <- m:
		default:
			delete(p.subs, s)
			close(s.dropped)
		}
	}
	if final {
		clear(p.subs)
	}
	if final || len(p.subs) == 0 {
		p.stop()
	}
}

// run polls at once, then every interval, until ctx ends or the run's
// streams end.
func (p *livePoller) run(ctx context.Context) {
	t := time.NewTicker(p.reg.interval)
	defer t.Stop()
	for {
		if ctx.Err() != nil || !p.poll(ctx) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// poll reads the run once; false means its streams have ended. Whether it
// ended is decided from the cache's Run alone: a read that finds no
// counters ends nothing. A Run the cache does not hold is gone once the
// cache has held it, or once grace has passed since p started; before
// that the cache may not have caught up with a Run just created.
func (p *livePoller) poll(ctx context.Context) bool {
	lv := p.reg
	var run v1alpha1.Run
	switch err := lv.cache.Get(ctx, client.ObjectKey{Namespace: p.key.ns, Name: p.name}, &run); {
	case apierrors.IsNotFound(err) && !p.seen && time.Since(p.started) < lv.grace:
		return true
	case apierrors.IsNotFound(err):
		p.send(message{event: "end", data: []byte("{}")}, true)
		return false
	case err != nil:
		return true // the cache is stopping or not synced: tried again next tick
	case string(run.UID) != p.key.uid || run.Status.Phase.Terminal():
		p.send(message{event: "end", data: []byte("{}")}, true)
		return false
	}
	p.seen = true
	// The cache trims status.resolved; it is written once, with the
	// nodes, when the run starts, and read whole then.
	if len(p.resolved) == 0 && len(run.Status.Nodes) > 0 {
		var full v1alpha1.Run
		if err := lv.reader.Get(ctx, client.ObjectKeyFromObject(&run), &full); err == nil && full.UID == run.UID {
			p.resolved = full.Status.Resolved
		}
	}
	run.Status.Resolved = p.resolved

	pctx, cancel := context.WithTimeout(ctx, livePollTimeout)
	cs, found, err := lv.progress.Progress(pctx, p.key.ns, p.key.uid)
	cancel()
	switch {
	case ctx.Err() != nil:
		return false
	case err != nil:
		p.failures++
		if p.failures >= maxLiveFailures {
			if lv.logErr != nil {
				lv.logErr("live: run "+p.key.uid+" in "+p.key.ns, err)
			}
			p.send(message{event: "error", data: liveErrorData}, true)
			return false
		}
		return true
	case !found:
		p.failures = 0
		return true
	}
	p.failures = 0
	ev := liveEventOf(&run, cs, time.Now())
	if reflect.DeepEqual(ev.Nodes, p.sentNodes) {
		return true
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return true
	}
	p.sentNodes = ev.Nodes
	p.send(message{event: "progress", data: b}, false)
	return true
}

// --- the stream ---

// runLive is GET /api/envs/{p}/{e}/runs/{run}/live: Server-Sent Events of
// a running run's counters, a progress event per change, then end (the
// run ended or is gone) or error (maxLiveFailures failed reads). A run
// that has ended, or has no Run any more, gets one end at once.
func (a *api) runLive(w http.ResponseWriter, r *http.Request) {
	if a.progress == nil {
		writeError(w, http.StatusServiceUnavailable, "this console has no coordinator configured")
		return
	}
	h := a.hub
	ctx := r.Context()
	// The cache must be synced (and h.ctx set) before a poller reads it.
	if !h.awaitReady(w, r) {
		return
	}
	ref, ok := a.findRun(w, r)
	if !ok {
		return
	}
	if ref.live == nil || ref.live.Status.Phase.Terminal() {
		if s, err := openSSE(w); err == nil {
			_ = s.event("end", []byte("{}"))
		}
		return
	}
	run := ref.live
	sub, err := a.live.subscribe(h.ctx, liveKey{ns: run.Namespace, uid: string(run.UID)}, run.Name, run.Status.Resolved)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	}
	defer a.live.unsubscribe(sub)
	s, err := openSSE(w)
	if err != nil {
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
			// Written above.
		case <-ping.C:
			if s.write([]byte(": ping\n\n")) != nil {
				return
			}
		case m := <-sub.ch:
			if s.event(m.event, m.data) != nil || m.event != "progress" {
				return
			}
		}
	}
}
