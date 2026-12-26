// Package readapi serves the streams and checkpoints of runs over HTTP,
// read-only and from the object store alone: any coordinator replica can
// answer, whichever holds the run. Who may read is decided by an
// Authorizer; this package knows HTTP only.
package readapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

var (
	ErrUnauthenticated = errors.New("readapi: not authenticated")
	ErrForbidden       = errors.New("readapi: forbidden")
	ErrNoRun           = errors.New("readapi: no such run")
	// ErrBusy is what an Authorizer returns when it would have to review
	// the caller afresh but has no room for that now; the request is
	// refused with 503 and Retry-After, not queued.
	ErrBusy = errors.New("readapi: authorization busy")
)

// Runs finds a live run by namespace and name (or UID).
type Runs interface {
	Lookup(ctx context.Context, namespace, name string) (coord.RunTopology, error) // ErrNoRun; coord.ErrUnavailable
}

// HistoryRuns is what a Runs may also do: find a run that is no longer
// live, from the run history. The handler asks it only for a caller its
// HistoryAuthorizer allows (the console), after Lookup found no run.
type HistoryRuns interface {
	LookupHistory(ctx context.Context, namespace, nameOrUID string) (coord.RunTopology, error) // ErrNoRun; coord.ErrUnavailable
}

// Authorizer decides whether the bearer of token may read the streams of
// the run named run in namespace. It returns nil, ErrUnauthenticated,
// ErrForbidden, ErrBusy, or an error wrapping coord.ErrUnavailable.
type Authorizer func(ctx context.Context, token, namespace, run string) error

// Read limits per request, and the caps of authorised requests doing
// store work at once in one handler (one coordinator process), in all and
// for one namespace: the read API shares its process with every tenant's
// data plane, so a burst of readers is refused, not queued. writeTimeout
// bounds every write of a segment to the client, so that a reader that
// stops reading gives its slot back.
const (
	defaultLimit         = 1 << 20
	maxLimit             = 16 << 20
	maxInFlight          = 32
	maxInFlightNamespace = 8
	writeTimeout         = 30 * time.Second
)

// route is a parsed request path.
type route int

const (
	routeStreams     route = iota + 1 // /streams
	routeRead                         // /streams/{node}/{port}
	routeCheckpoints                  // /nodes/{node}/checkpoints
	routeCheckpoint                   // /nodes/{node}/checkpoints/{seq}
)

// request is what a path names, every name checked with coord.SafeName.
type request struct {
	route                route
	namespace, run, node string
	port                 string
	seq                  uint64
}

// NewHandler serves, all GET, under names.ReadAPIPrefix +
// /namespaces/{ns}/runs/{run}, where run is the Run's name:
//
//	/streams                        → {"streams":[{node,port,mode,length,released,sealed,trimmed}]}
//	/streams/{node}/{port}?offset=N&limit=M
//	                                → the bytes [N, min(N+M, released)),
//	                                  headers names.HeaderReleased and HeaderSealed;
//	                                  416 when N > released; 410 Gone with
//	                                  {"trimmed":T} when N < T, the trim point
//	/nodes/{node}/checkpoints       → {"checkpoints":[seq,…]}
//	/nodes/{node}/checkpoints/{seq} → the stored checkpoint
//
// limit defaults to 1 MiB and is cut to 16 MiB; limit=0 is valid and reads
// nothing. Checks run in this order: a malformed path or name → 400 (an
// unknown route → 404, another method → 405); no bearer token → 401;
// authz → 401, 403 or 503; runs.Lookup → 404 or 503 (every 503 with
// Retry-After: 1); a malformed offset or limit → 400; 32 requests
// already doing store work, or 8 for the namespace → 503 with Retry-After:
// 1, at once; a run that has ended (RunTopology.Ended) and has no object
// left under its prefix, which the retention sweep deleted → 404, as an
// unknown run; an unknown node or port → 404; a range that begins below
// the stream's trim point → 410 (a range that begins at or above it is
// served, whatever lies below). Only a valid, authorised
// request takes a slot, so a refused caller never holds one. Every object
// key is built from the namespace of the URL, the one authz approved, and
// the run's UID.
//
// A parallel node (NodeSpec.Parallel) has no segments: its ports are its
// released output (batch.Output), listed with mode names.ModeParallel and
// its length as both length and released, read one part at a time where a stream is read one segment at
// a time; it has no checkpoints. Once its records are trimmed its ports
// begin at the trim marker (trimmed, and 410 below it, as for a stream; a
// part a trim deleted since the listing is 410 too, before the first byte
// went out). Answers are otherwise the same.
//
// Segments and parts the coordinator's cache holds (cache, nil for none)
// are served from it without asking the store; others are fetched from the
// store and do not enter the cache, so a person reading old data cannot
// push out what the data plane needs.
//
// Every answer is written within writeTimeout. A read streams: one
// segment is held at a time (the store returns whole objects), written
// within writeTimeout and flushed before the next is fetched. When the store fails after the first byte went out, the
// response is aborted, so the client sees a body shorter than its
// Content-Length, never a complete one. A segment that is gone when it is
// fetched before the first byte went out (a trim or a dead-epoch deletion
// since the listing) makes the handler list the stream once more: a range
// now below the trim point is 410, one still in the stream is served from
// the new listing, and only a segment still missing is a server error.
// Every server error (500) is logged with its cause through logf, once.
//
// A run is named by its name or its UID (Runs.Lookup decides; the
// coordinator's finds a Run that is gone from its newest full history
// record). A run's kept head, the bytes below a trim point that
// retention.recordBytes keeps (RunTopology.RecordBytes), is served too:
// a range that begins inside it is read from it, resolved as the stream's
// view is (stream.HeadView, batch.OpenHead), and an answer that begins
// there ends where the head ends when that is below the trim point; a
// range that begins between the head's end and the trim point is 410.
func NewHandler(store objstore.Store, cache *segcache.Cache, prefix string, runs Runs, authz Authorizer, logf func(string, ...any)) http.Handler {
	return http.HandlerFunc(newHandler(store, cache, prefix, runs, authz, nil, logf).serve)
}

// NewHandlerWithHistory is NewHandler that also serves the history routes
// to the callers hist allows (see serveHistory).
func NewHandlerWithHistory(store objstore.Store, cache *segcache.Cache, prefix string, runs Runs, authz Authorizer,
	hist HistoryAuthorizer, logf func(string, ...any)) http.Handler {
	return http.HandlerFunc(newHandler(store, cache, prefix, runs, authz, hist, logf).serve)
}

func newHandler(store objstore.Store, cache *segcache.Cache, prefix string, runs Runs, authz Authorizer,
	hist HistoryAuthorizer, logf func(string, ...any)) *handler {
	objects := store
	if cache != nil {
		objects = peekStore{Store: store, cache: cache}
	}
	return &handler{store: store, objects: objects, prefix: prefix, runs: runs, authz: authz, history: hist, logf: logf,
		writeTimeout: writeTimeout, perNS: map[string]int{}, objectReads: make(chan struct{}, historyObjectReads)}
}

// peekStore reads an object from the cache when it holds it, else from the
// store, without filling the cache.
type peekStore struct {
	objstore.Store
	cache *segcache.Cache
}

func (s peekStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if data, ok := s.cache.Peek(key); ok {
		return data, wire.CRC32C(data), nil
	}
	return s.Store.Get(ctx, key)
}

type handler struct {
	store objstore.Store
	// objects is store, reading through the coordinator's cache for hits:
	// for segments, parts and release records, whose bytes the handler
	// never modifies (see package segcache).
	objects      objstore.Store
	prefix       string
	runs         Runs
	authz        Authorizer
	history      HistoryAuthorizer // nil: no history routes
	logf         func(string, ...any)
	writeTimeout time.Duration
	objectReads  chan struct{} // the history object reads in progress

	// The slots held: in all, and per namespace.
	mu    sync.Mutex
	total int
	perNS map[string]int
}

// acquire takes a slot for a request of namespace, unless 32 are held in
// all or 8 for namespace; release gives it back.
func (h *handler) acquire(namespace string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.total >= maxInFlight || h.perNS[namespace] >= maxInFlightNamespace {
		return false
	}
	h.total++
	h.perNS[namespace]++
	return true
}

func (h *handler) release(namespace string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.total--
	if h.perNS[namespace]--; h.perNS[namespace] == 0 {
		delete(h.perNS, namespace)
	}
}

// httpError is an error with its status and, for a server error, its
// cause, which is logged and never sent.
type httpError struct {
	code  int
	msg   string
	cause error
	retry bool // answered with Retry-After: 1
	body  any  // sent as JSON instead of msg, when set
}

func (e *httpError) Error() string { return e.msg }

func fail(code int, format string, args ...any) *httpError {
	return &httpError{code: code, msg: fmt.Sprintf(format, args...)}
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request) {
	// Every answer is written under the write deadline, so that a client
	// that stops reading never holds the handler (and, later, a slot) for
	// longer: armed here for the small answers written without a slot,
	// armed again once a slot is taken, and again by read before each
	// segment. The deadline is the connection's: clear it for the next
	// request on it.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(h.writeTimeout))
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	if h.history != nil && strings.HasPrefix(r.URL.EscapedPath(), historyPrefix) {
		h.serveHistory(w, r)
		return
	}
	req, herr := parse(r)
	if herr == nil && r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		herr = fail(http.StatusMethodNotAllowed, "only GET")
	}
	if herr == nil {
		herr = h.authorize(r, req)
	}
	if herr != nil {
		h.writeError(w, r, herr)
		return
	}
	var rt coord.RunTopology
	if rt, herr = h.lookup(r, req); herr != nil {
		h.writeError(w, r, herr)
		return
	}
	var rng span
	if req.route == routeRead {
		if rng, herr = parseSpan(r.URL.Query()); herr != nil {
			h.writeError(w, r, herr)
			return
		}
	}
	if !h.acquire(req.namespace) {
		h.writeError(w, r, busy("too many read requests"))
		return
	}
	defer h.release(req.namespace) // the one release: also on a panic or a client gone
	_ = rc.SetWriteDeadline(time.Now().Add(h.writeTimeout))
	if rt.Ended {
		if herr = h.deleted(r.Context(), req, rt); herr != nil {
			h.writeError(w, r, herr)
			return
		}
	}
	switch req.route {
	case routeStreams:
		herr = h.listStreams(w, r, req, rt)
	case routeRead:
		herr = h.read(w, r, req, rt, rng)
	case routeCheckpoints:
		herr = h.listCheckpoints(w, r, req, rt)
	case routeCheckpoint:
		herr = h.checkpoint(w, r, req, rt)
	}
	if herr != nil {
		h.writeError(w, r, herr)
	}
}

// writeError answers e; a server error is logged first, with its cause
// quoted (it may hold names a tenant chose). Neither the token nor a body
// is logged.
func (h *handler) writeError(w http.ResponseWriter, r *http.Request, e *httpError) {
	if e.code == http.StatusInternalServerError {
		h.logServerError(r, e)
	}
	if e.code == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	if e.retry {
		w.Header().Set("Retry-After", "1")
	}
	if e.body != nil {
		if body, err := json.Marshal(e.body); err == nil {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(e.code)
			_, _ = w.Write(append(body, '\n'))
			return
		}
	}
	http.Error(w, e.msg, e.code)
}

// gone is the answer to a read that begins below the trim point of its
// stream: 410, the trim point in the body.
func gone(offset, trimmed uint64) *httpError {
	e := fail(http.StatusGone, "offset %d is below the trim point %d", offset, trimmed)
	e.body = struct {
		Trimmed uint64 `json:"trimmed"`
	}{trimmed}
	return e
}

// busy is a temporary refusal (no room, or an answer not available now),
// which the client retries after a second.
func busy(msg string) *httpError {
	e := fail(http.StatusServiceUnavailable, "%s", msg)
	e.retry = true
	return e
}

// logServerError logs e; its message holds only checked names, its cause
// is quoted.
func (h *handler) logServerError(r *http.Request, e *httpError) {
	if e.cause == nil {
		h.logf("read api: GET %q: %s", r.URL.EscapedPath(), e.msg)
		return
	}
	h.logf("read api: GET %q: %s: %q", r.URL.EscapedPath(), e.msg, e.cause.Error())
}

// parse reads the route, the names and the numbers of r. It looks at the
// escaped path, so an escaped slash stays inside its name and is refused.
func parse(r *http.Request) (request, *httpError) {
	rest, ok := strings.CutPrefix(r.URL.EscapedPath(), names.ReadAPIPrefix+"/")
	if !ok {
		return request{}, fail(http.StatusNotFound, "not found")
	}
	parts := strings.Split(rest, "/")
	if len(parts) < 5 || parts[0] != "namespaces" || parts[2] != "runs" {
		return request{}, fail(http.StatusNotFound, "not found")
	}
	var req request
	tail := parts[4:]
	switch {
	case len(tail) == 1 && tail[0] == "streams":
		req.route = routeStreams
	case len(tail) == 3 && tail[0] == "streams":
		req.route = routeRead
	case len(tail) == 3 && tail[0] == "nodes" && tail[2] == "checkpoints":
		req.route = routeCheckpoints
	case len(tail) == 4 && tail[0] == "nodes" && tail[2] == "checkpoints":
		req.route = routeCheckpoint
	default:
		return request{}, fail(http.StatusNotFound, "not found")
	}
	var herr *httpError
	if req.namespace, herr = name("namespace", parts[1]); herr != nil {
		return request{}, herr
	}
	if req.run, herr = name("run", parts[3]); herr != nil {
		return request{}, herr
	}
	if req.route != routeStreams {
		if req.node, herr = name("node", tail[1]); herr != nil {
			return request{}, herr
		}
	}
	switch req.route {
	case routeRead:
		if req.port, herr = name("port", tail[2]); herr != nil {
			return request{}, herr
		}
	case routeCheckpoint:
		seq, err := strconv.ParseUint(tail[3], 10, 64)
		if err != nil {
			return request{}, fail(http.StatusBadRequest, "checkpoint %q is not a sequence number", tail[3])
		}
		req.seq = seq
	}
	return req, nil
}

// name unescapes one path element and checks it with coord.SafeName.
func name(what, escaped string) (string, *httpError) {
	s, err := url.PathUnescape(escaped)
	if err != nil || !coord.SafeName(s) {
		return "", fail(http.StatusBadRequest, "invalid %s %q", what, escaped)
	}
	return s, nil
}

// authorize checks the bearer token for the request's namespace and run.
func (h *handler) authorize(r *http.Request, req request) *httpError {
	return checkToken(r, func(ctx context.Context, tok string) error { return h.authz(ctx, tok, req.namespace, req.run) })
}

// checkToken checks the bearer token of r with check, which returns what
// an Authorizer returns.
func checkToken(r *http.Request, check func(ctx context.Context, token string) error) *httpError {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		return fail(http.StatusUnauthorized, "unauthorized")
	}
	err := check(r.Context(), tok)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrBusy):
		return busy("authorization busy")
	case errors.Is(err, coord.ErrUnavailable):
		return busy("authorization unavailable")
	case errors.Is(err, ErrForbidden):
		return fail(http.StatusForbidden, "forbidden")
	case errors.Is(err, ErrUnauthenticated):
		return fail(http.StatusUnauthorized, "unauthorized")
	}
	herr := fail(http.StatusInternalServerError, "authorization failed")
	herr.cause = err
	return herr
}

// lookup finds the run and checks the names its topology adds to keys. A
// run Lookup does not find is looked for in the history (HistoryRuns)
// only when the caller is one the history authorizer allows, decided by
// the identity its token authenticates as; for anyone else it stays not
// found: namespace names are reused, and today's RoleBindings say nothing
// about a former namespace of the same name.
func (h *handler) lookup(r *http.Request, req request) (coord.RunTopology, *httpError) {
	ctx := r.Context()
	rt, err := h.runs.Lookup(ctx, req.namespace, req.run)
	if hr, ok := h.runs.(HistoryRuns); ok && errors.Is(err, ErrNoRun) && h.history != nil {
		switch herr := checkToken(r, h.history); {
		case herr == nil:
			rt, err = hr.LookupHistory(ctx, req.namespace, req.run)
		case herr.code == http.StatusServiceUnavailable:
			return rt, herr
		}
	}
	switch {
	case errors.Is(err, ErrNoRun):
		return rt, fail(http.StatusNotFound, "run %s/%s not found", req.namespace, req.run)
	case errors.Is(err, coord.ErrUnavailable):
		return rt, busy("run lookup unavailable")
	case err != nil:
		herr := fail(http.StatusInternalServerError, "run lookup failed")
		herr.cause = err
		return rt, herr
	}
	if !coord.SafeName(rt.RunUID) {
		return rt, fail(http.StatusInternalServerError, "run %s/%s has an invalid UID", req.namespace, req.run)
	}
	for _, n := range rt.Nodes {
		if !coord.SafeName(n.ID) || slices.ContainsFunc(n.Outputs, func(p string) bool { return !coord.SafeName(p) }) {
			return rt, fail(http.StatusInternalServerError, "run %s/%s has an invalid topology", req.namespace, req.run)
		}
	}
	return rt, nil
}

// errFound stops the listing of deleted at its first object.
var errFound = errors.New("readapi: the run has an object")

// deleted answers 404 for a run that has ended (rt.Ended) and whose
// prefix holds no object: the retention sweep has deleted it, and it is
// answered as an unknown run is. It costs one listing page, stopped at the
// first key.
func (h *handler) deleted(ctx context.Context, req request, rt coord.RunTopology) *httpError {
	err := h.store.ListPages(ctx, coord.RunPrefix(h.prefix, req.namespace, rt.RunUID), "", func([]objstore.ObjectInfo) error {
		return errFound
	})
	switch {
	case errors.Is(err, errFound):
		return nil
	case err != nil:
		return storeError(err)
	}
	return fail(http.StatusNotFound, "run %s/%s not found", req.namespace, req.run)
}

// node returns the node of rt the request names.
func node(rt coord.RunTopology, req request) (coord.NodeSpec, *httpError) {
	i := slices.IndexFunc(rt.Nodes, func(n coord.NodeSpec) bool { return n.ID == req.node })
	if i < 0 {
		return coord.NodeSpec{}, fail(http.StatusNotFound, "node %q not found", req.node)
	}
	return rt.Nodes[i], nil
}

func writeJSON(w http.ResponseWriter, v any) *httpError {
	body, err := json.Marshal(v)
	if err != nil {
		herr := fail(http.StatusInternalServerError, "encoding the answer")
		herr.cause = err
		return herr
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(append(body, '\n'))
	return nil
}

func storeError(cause error) *httpError {
	herr := fail(http.StatusInternalServerError, "object store error")
	herr.cause = cause
	return herr
}

type streamInfo struct {
	Node     string      `json:"node"`
	Port     string      `json:"port"`
	Mode     stream.Mode `json:"mode"`
	Length   uint64      `json:"length"`
	Released uint64      `json:"released"`
	Sealed   bool        `json:"sealed"`
	Trimmed  uint64      `json:"trimmed"` // where the stream begins: its trim point
}

func (h *handler) listStreams(w http.ResponseWriter, r *http.Request, req request, rt coord.RunTopology) *httpError {
	streams := []streamInfo{}
	for _, n := range rt.Nodes {
		if len(n.Outputs) == 0 {
			continue
		}
		if n.Parallel != nil {
			for _, p := range n.Outputs {
				o, err := h.output(r.Context(), req, rt, n, p)
				if err != nil {
					return storeError(err)
				}
				_, sealed := o.SealedLength()
				streams = append(streams, streamInfo{Node: n.ID, Port: p, Mode: names.ModeParallel,
					Length: o.Released(), Released: o.Released(), Sealed: sealed, Trimmed: o.TrimPoint()})
			}
			continue
		}
		ports, err := stream.StoredNode(r.Context(), h.store, h.prefix, req.namespace, rt.RunUID, n.ID, n.Outputs, n.Mode)
		if err != nil {
			return storeError(err)
		}
		for _, p := range n.Outputs {
			sp := ports[p]
			streams = append(streams, streamInfo{Node: n.ID, Port: p, Mode: n.Mode,
				Length: sp.Index.End, Released: sp.Released, Sealed: sp.Sealed, Trimmed: sp.Index.Start})
		}
	}
	return writeJSON(w, struct {
		Streams []streamInfo `json:"streams"`
	}{streams})
}

// query reads the unsigned number param of q, def when absent.
func query(q url.Values, param string, def uint64) (uint64, *httpError) {
	vs, ok := q[param]
	if !ok {
		return def, nil
	}
	if len(vs) != 1 {
		return 0, fail(http.StatusBadRequest, "%s given %d times", param, len(vs))
	}
	v, err := strconv.ParseUint(vs[0], 10, 64)
	if err != nil {
		return 0, fail(http.StatusBadRequest, "%s %q is not an unsigned number", param, vs[0])
	}
	return v, nil
}

// span is the offset and limit of a read, the limit already cut.
type span struct{ offset, limit uint64 }

// parseSpan reads the offset and limit of a read.
func parseSpan(q url.Values) (span, *httpError) {
	offset, herr := query(q, "offset", 0)
	if herr != nil {
		return span{}, herr
	}
	limit, herr := query(q, "limit", defaultLimit)
	if herr != nil {
		return span{}, herr
	}
	return span{offset, min(limit, maxLimit)}, nil
}

// read serves the released bytes of a port in the requested range,
// fetching only the segments (of a parallel node: the parts) that overlap
// it, one at a time: each is
// written, within writeTimeout, and flushed before the next is fetched, so
// a request holds one segment at most whatever its limit, and a reader
// that stops reading ends its request. The status and headers go out with
// the first segment; an error before it is an ordinary error answer, an
// error after it aborts the response (see abort).
func (h *handler) read(w http.ResponseWriter, r *http.Request, req request, rt coord.RunTopology, rng span) *httpError {
	offset, limit := rng.offset, rng.limit
	n, herr := node(rt, req)
	if herr != nil {
		return herr
	}
	if !slices.Contains(n.Outputs, req.port) {
		return fail(http.StatusNotFound, "port %q of node %q not found", req.port, req.node)
	}
	var (
		released uint64
		sealed   bool
		trimmed  uint64
		headEnd  uint64                                    // the end of the kept head below trimmed (0: none)
		started  bool                                      // the status and some bytes are out
		next     func(at, end uint64) ([]byte, *httpError) // the bytes from at, at most to end
	)
	if n.Parallel != nil {
		o, err := h.output(r.Context(), req, rt, n, req.port)
		if err != nil {
			return storeError(err)
		}
		released, trimmed = o.Released(), o.TrimPoint()
		_, sealed = o.SealedLength()
		var head *batch.Output // the kept head below the trim point
		if offset < trimmed && rt.RecordBytes > 0 {
			k := batch.Key{Prefix: h.prefix, Namespace: req.namespace, RunUID: rt.RunUID, Node: n.ID}
			if head, err = batch.OpenHead(r.Context(), h.objects, k, req.port, rt.RecordBytes, nil); err != nil {
				return storeError(err)
			}
			headEnd = min(head.End(), trimmed)
		}
		next = func(at, end uint64) ([]byte, *httpError) {
			if at < trimmed && at < headEnd {
				data, err := head.ReadAt(r.Context(), at, int(min(end, headEnd)-at))
				if errors.Is(err, stream.ErrTrimmed) || errors.Is(err, objstore.ErrNotFound) {
					return nil, gone(offset, trimmed)
				}
				if err != nil {
					return nil, storeError(err)
				}
				return data, nil
			}
			// Below Released: never blocks; one part at most. A part a trim
			// deleted since the listing is ErrTrimmed, and the output then
			// begins at the new marker.
			data, err := o.ReadAt(r.Context(), at, int(end-at))
			if errors.Is(err, stream.ErrTrimmed) {
				return nil, gone(offset, o.TrimPoint())
			}
			if err != nil {
				return nil, storeError(err)
			}
			return data, nil
		}
	} else {
		stored := func() (stream.StoredPort, *httpError) {
			ports, err := stream.StoredNode(r.Context(), h.store, h.prefix, req.namespace, rt.RunUID, n.ID, n.Outputs, n.Mode)
			if err != nil {
				return stream.StoredPort{}, storeError(err)
			}
			return ports[req.port], nil
		}
		sp, herr := stored()
		if herr != nil {
			return herr
		}
		released, sealed, trimmed = sp.Released, sp.Sealed, sp.Index.Start
		var head stream.Index // the kept head below the trim point
		if offset < trimmed && rt.RecordBytes > 0 {
			k := stream.Key{Namespace: req.namespace, RunUID: rt.RunUID, Node: n.ID, Port: req.port}
			objs, err := h.store.List(r.Context(), stream.PortPrefix(h.prefix, k))
			if err != nil {
				return storeError(err)
			}
			if head, err = stream.HeadView(objs, rt.RecordBytes); err != nil {
				return storeError(err)
			}
			headEnd = head.End
		}
		relisted := false
		next = func(at, end uint64) ([]byte, *httpError) {
			for {
				if at < sp.Index.Start && at < head.End {
					return h.headSegment(r.Context(), head, at, end, started, offset, sp.Index.Start)
				}
				if at < sp.Index.Start {
					return nil, gone(offset, sp.Index.Start)
				}
				seg, within, ok := sp.Index.Locate(at)
				if !ok {
					return nil, fail(http.StatusInternalServerError, "released %d beyond the stream's end %d", sp.Released, sp.Index.End)
				}
				data, _, err := h.objects.Get(r.Context(), seg.Key)
				if errors.Is(err, objstore.ErrNotFound) && !started && !relisted {
					// Gone since the listing (trimmed, or dead in a
					// newer epoch): list once more and decide from that.
					relisted = true
					if sp, herr = stored(); herr != nil {
						return nil, herr
					}
					continue
				}
				if err != nil {
					return nil, storeError(err)
				}
				if uint64(len(data)) != seg.Len {
					return nil, fail(http.StatusInternalServerError, "segment holds %d bytes, its listing %d", len(data), seg.Len)
				}
				return data[within:min(seg.ValidLen, end-seg.Start)], nil
			}
		}
	}
	w.Header().Set(names.HeaderReleased, strconv.FormatUint(released, 10))
	w.Header().Set(names.HeaderSealed, strconv.FormatBool(sealed))
	if offset < trimmed && offset >= headEnd {
		return gone(offset, trimmed)
	}
	if offset > released {
		return fail(http.StatusRequestedRangeNotSatisfiable, "offset %d is beyond released %d", offset, released)
	}
	end := offset + min(limit, released-offset)
	if offset < headEnd && headEnd < trimmed {
		// The head ends in a gap below the trim point: the answer ends
		// with it, and a read from there on is 410.
		end = min(end, headEnd)
	}
	rc := http.NewResponseController(w) // serve clears the deadline
	start := func() {
		if !started {
			started = true
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.FormatUint(end-offset, 10))
			w.WriteHeader(http.StatusOK)
		}
	}
	for at := offset; at < end; {
		data, herr := next(at, end)
		if herr != nil {
			return h.abort(r, started, herr)
		}
		_ = rc.SetWriteDeadline(time.Now().Add(h.writeTimeout))
		start()
		if _, err := w.Write(data); err != nil {
			return nil // the client is gone, or too slow
		}
		if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return nil // the client is gone, or too slow
		}
		at += uint64(len(data))
	}
	start()
	return nil
}

// headSegment returns the bytes from at, at most to end, of the kept head
// head of a stream whose trim point is trimmed, from the one segment
// holding at. A head segment gone before the first byte went out (the
// run's data deleted meanwhile) is 410, as the range below the trim
// point it now is.
func (h *handler) headSegment(ctx context.Context, head stream.Index, at, end uint64, started bool, offset, trimmed uint64) ([]byte, *httpError) {
	seg, within, ok := head.Locate(at)
	if !ok {
		return nil, fail(http.StatusInternalServerError, "offset %d is not in the kept head [0, %d)", at, head.End)
	}
	data, _, err := h.objects.Get(ctx, seg.Key)
	if errors.Is(err, objstore.ErrNotFound) && !started {
		return nil, gone(offset, trimmed)
	}
	if err != nil {
		return nil, storeError(err)
	}
	if uint64(len(data)) != seg.Len {
		return nil, fail(http.StatusInternalServerError, "segment holds %d bytes, its listing %d", len(data), seg.Len)
	}
	return data[within:min(seg.ValidLen, end-seg.Start)], nil
}

// output opens the released output of port of n, a parallel node, from
// the store alone (batch.OpenOutput: two LISTs and at most three GETs).
func (h *handler) output(ctx context.Context, req request, rt coord.RunTopology, n coord.NodeSpec, port string) (*batch.Output, error) {
	k := batch.Key{Prefix: h.prefix, Namespace: req.namespace, RunUID: rt.RunUID, Node: n.ID}
	return batch.OpenOutput(ctx, h.objects, k, port, nil)
}

// abort returns e when nothing was written yet. Once the status and some
// bytes are out, it logs e and aborts the response with
// http.ErrAbortHandler: the server closes the connection (HTTP/1) or
// resets the stream (HTTP/2), so the client gets fewer bytes than the
// Content-Length it was given and sees an error, never a short body that
// looks complete.
func (h *handler) abort(r *http.Request, started bool, e *httpError) *httpError {
	if !started {
		return e
	}
	h.logServerError(r, e)
	panic(http.ErrAbortHandler)
}

func (h *handler) listCheckpoints(w http.ResponseWriter, r *http.Request, req request, rt coord.RunTopology) *httpError {
	n, herr := node(rt, req)
	if herr != nil {
		return herr
	}
	var seqs []uint64
	if n.Parallel == nil { // a parallel node has no checkpoints
		var err error
		if seqs, err = stream.ListCheckpoints(r.Context(), h.store, h.prefix, req.namespace, rt.RunUID, req.node); err != nil {
			return storeError(err)
		}
	}
	if seqs == nil {
		seqs = []uint64{}
	}
	return writeJSON(w, struct {
		Checkpoints []uint64 `json:"checkpoints"`
	}{seqs})
}

func (h *handler) checkpoint(w http.ResponseWriter, r *http.Request, req request, rt coord.RunTopology) *httpError {
	n, herr := node(rt, req)
	if herr != nil {
		return herr
	}
	if n.Parallel != nil { // a parallel node has no checkpoints
		return fail(http.StatusNotFound, "checkpoint %d of node %q not found", req.seq, req.node)
	}
	data, _, err := h.store.Get(r.Context(), stream.CheckpointKey(h.prefix, req.namespace, rt.RunUID, req.node, req.seq))
	switch {
	case errors.Is(err, objstore.ErrNotFound):
		return fail(http.StatusNotFound, "checkpoint %d of node %q not found", req.seq, req.node)
	case err != nil:
		return storeError(err)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data) // within the deadline serve armed
	return nil
}
