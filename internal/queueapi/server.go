package queueapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

// The defaults of Options' caps, and the time a request has to send its
// body and to read its answer once it holds a slot, so that a slow client
// gives its slot back.
const (
	defaultMaxInFlight          = 32
	defaultMaxInFlightNamespace = 8
	ioTimeout                   = 30 * time.Second
	// minDropKeep is the keep of a drop for a Queue whose keepFinished is
	// not positive: the storage needs a positive one.
	minDropKeep = time.Second
)

// The verbs on queues/items a route needs.
const (
	verbCreate = "create"
	verbGet    = "get"
	verbUpdate = "update"
	verbDelete = "delete"
)

// route is a parsed request.
type route int

const (
	routePush    route = iota + 1 // POST /items
	routeList                     // GET /items
	routeGet                      // GET /items/{id}
	routeStats                    // GET /stats
	routeRequeue                  // POST /items/{id}/requeue
	routeDrop                     // DELETE /items/{id}
)

// verbOf is the verb each route needs.
var verbOf = map[route]string{
	routePush: verbCreate, routeList: verbGet, routeGet: verbGet, routeStats: verbGet,
	routeRequeue: verbUpdate, routeDrop: verbDelete,
}

// request is what a request names, every name checked.
type request struct {
	route            route
	namespace, queue string
	id               string      // routeGet, routeRequeue, routeDrop
	state            queue.State // routeList
	after            string
	limit            int
}

// NewHandler serves the queue API of people and programs under
// names.QueueAPIPrefix + /namespaces/{ns}/queues/{queue}, where queue is
// the Queue's name:
//
//	POST   /items               create  push: JSON Lines of {"key","params"} (params
//	                                     absent: {}); answers 200 with one JSON line
//	                                     (queue.PushResult) per line, in order
//	GET    /items?state=&after=&limit=
//	                            get     {"items":[ItemView],"next":""}; state required,
//	                                     limit 100 by default and cut to 1000
//	GET    /items/{id}          get     ItemView with its history
//	GET    /stats               get     queue.Stats
//	POST   /items/{id}/requeue  update  204
//	DELETE /items/{id}          delete  204; the record is kept the Queue's keepFinished
//
// Checks run in this order: a malformed query → 400 (an unknown route, a
// namespace or queue that is not a DNS label, or an id that is not one →
// 404; another method → 405);
// no bearer token → 401; authz for the route's verb → 401, 403 or 503;
// queues.Lookup → 404 or 503; no free slot (MaxInFlight requests doing
// store work, or MaxInFlightNamespace for the namespace) → 503, counted
// by Recorder.QueueRefused; then the store call. Every 503 carries
// Retry-After: 1. A caller who may not use a queue is never told whether
// it exists: authz comes before the lookup.
//
// A push is read whole before any item is stored: a body over 8 MiB is
// 413, more than 1000 lines 400. A line that is empty, not one JSON
// object of key and params, or whose item queue.ValidatePush refuses, is
// answered error with its message, and the other lines go on. Store
// errors: queue.ErrNoItem → 404, queue.ErrWrongState → 409,
// queue.ErrConflict → 409 (the caller may repeat), queue.ErrBusy → 503;
// any other → 500, its cause logged through Logf and never sent. Every
// error answer is JSON {"error","reason"}, where reason is no_queue,
// no_item, wrong_state or conflict when the client must tell them apart.
//
// Every key is built from the namespace of the path, the one authz
// approved, and the UID Lookup returned.
func NewHandler(st queue.Storage, queues Queues, authz Authorizer, o Options) http.Handler {
	if o.MaxInFlight <= 0 {
		o.MaxInFlight = defaultMaxInFlight
	}
	if o.MaxInFlightNamespace <= 0 {
		o.MaxInFlightNamespace = defaultMaxInFlightNamespace
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	return &server{st: st, queues: queues, authz: authz, o: o, perNS: map[string]int{}}
}

type server struct {
	st     queue.Storage
	queues Queues
	authz  Authorizer
	o      Options

	// The slots held: in all, and per namespace.
	mu    sync.Mutex
	total int
	perNS map[string]int
}

// acquire takes a slot for a request of namespace, unless every slot is
// held in all or for namespace; release gives it back.
func (s *server) acquire(namespace string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.total >= s.o.MaxInFlight || s.perNS[namespace] >= s.o.MaxInFlightNamespace {
		return false
	}
	s.total++
	s.perNS[namespace]++
	return true
}

func (s *server) release(namespace string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.total--
	if s.perNS[namespace]--; s.perNS[namespace] == 0 {
		delete(s.perNS, namespace)
	}
}

// httpError is an error with its status and, for a server error, its
// cause, which is logged and never sent.
type httpError struct {
	code   int
	msg    string
	reason string // errorBody.Reason
	cause  error  // logged when set
	retry  bool   // answered with Retry-After: 1
	allow  string // the Allow header of a 405
}

func (e *httpError) Error() string { return e.msg }

func fail(code int, format string, args ...any) *httpError {
	return &httpError{code: code, msg: fmt.Sprintf(format, args...)}
}

// busy is a temporary refusal, which the client retries after a second.
func busy(msg string) *httpError {
	e := fail(http.StatusServiceUnavailable, "%s", msg)
	e.retry = true
	return e
}

// serverError is a 500 whose cause is logged.
func serverError(msg string, cause error) *httpError {
	e := fail(http.StatusInternalServerError, "%s", msg)
	e.cause = cause
	return e
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The answer is written under a deadline, so that a client that stops
	// reading does not hold the handler (or a slot) for longer; it is
	// armed again once a slot is taken. The deadlines are the
	// connection's: clear them for the next request on it.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(ioTimeout))
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	req, herr := parse(r)
	if herr == nil {
		herr = s.authorize(r, req)
	}
	var info QueueInfo
	if herr == nil {
		info, herr = s.lookup(r.Context(), req)
	}
	if herr != nil {
		s.writeError(w, r, herr)
		return
	}
	if !s.acquire(req.namespace) {
		if s.o.Recorder != nil {
			s.o.Recorder.QueueRefused(req.namespace, req.queue)
		}
		s.writeError(w, r, busy("too many queue requests"))
		return
	}
	defer s.release(req.namespace) // the one release: also on a panic or a client gone
	// arm gives the answer its full write time from now: called once a
	// slot is taken, and again when the store call returns, so that a
	// slow upload and a slow store call together do not lose an answer
	// whose work is done.
	arm := func() { _ = rc.SetWriteDeadline(time.Now().Add(ioTimeout)) }
	arm()
	ref := queue.Ref{Namespace: req.namespace, UID: info.UID, Name: req.queue}
	ctx := r.Context()
	switch req.route {
	case routePush:
		_ = rc.SetReadDeadline(time.Now().Add(ioTimeout))
		defer func() { _ = rc.SetReadDeadline(time.Time{}) }()
		herr = s.push(w, r, req, ref, arm)
	case routeList:
		page, next, err := s.st.List(ctx, ref, req.state, req.after, req.limit)
		arm()
		if err != nil {
			herr = storeError("list", err)
			break
		}
		ans := listAnswer{Items: make([]ItemView, 0, len(page)), Next: next}
		for _, v := range page {
			ans.Items = append(ans.Items, viewOf(v, false))
		}
		herr = writeJSON(w, ans)
	case routeGet:
		v, err := s.st.Get(ctx, ref, req.id)
		arm()
		if err != nil {
			herr = storeError("get", err)
			break
		}
		herr = writeJSON(w, viewOf(v, true))
	case routeStats:
		st, err := s.st.Stats(ctx, ref)
		arm()
		if err != nil {
			herr = storeError("stats", err)
			break
		}
		herr = writeJSON(w, st)
	case routeRequeue:
		err := s.st.Requeue(ctx, ref, req.id)
		arm()
		if err != nil {
			herr = storeError("requeue", err)
			break
		}
		w.WriteHeader(http.StatusNoContent)
	case routeDrop:
		err := s.st.Drop(ctx, ref, req.id, max(info.KeepFinished, minDropKeep))
		arm()
		if err != nil {
			herr = storeError("drop", err)
			break
		}
		w.WriteHeader(http.StatusNoContent)
	}
	if herr != nil {
		s.writeError(w, r, herr)
	}
}

// parse reads the route, the names and the query of r. It looks at the
// escaped path, so an escaped slash stays inside its name and is refused.
func parse(r *http.Request) (request, *httpError) {
	notFound := fail(http.StatusNotFound, "not found")
	rest, ok := strings.CutPrefix(r.URL.EscapedPath(), names.QueueAPIPrefix+"/")
	if !ok {
		return request{}, notFound
	}
	parts := strings.Split(rest, "/")
	if len(parts) < 5 || parts[0] != "namespaces" || parts[2] != "queues" {
		return request{}, notFound
	}
	tail := parts[4:]
	method := func(byMethod map[string]route, allow string) (route, *httpError) {
		if rt, ok := byMethod[r.Method]; ok {
			return rt, nil
		}
		e := fail(http.StatusMethodNotAllowed, "only %s", allow)
		e.allow = allow
		return 0, e
	}
	var req request
	var herr *httpError
	switch {
	case len(tail) == 1 && tail[0] == "items":
		req.route, herr = method(map[string]route{http.MethodPost: routePush, http.MethodGet: routeList}, "GET, POST")
	case len(tail) == 2 && tail[0] == "items":
		req.route, herr = method(map[string]route{http.MethodGet: routeGet, http.MethodDelete: routeDrop}, "GET, DELETE")
	case len(tail) == 3 && tail[0] == "items" && tail[2] == "requeue":
		req.route, herr = method(map[string]route{http.MethodPost: routeRequeue}, http.MethodPost)
	case len(tail) == 1 && tail[0] == "stats":
		req.route, herr = method(map[string]route{http.MethodGet: routeStats}, http.MethodGet)
	default:
		return request{}, notFound
	}
	if herr != nil {
		return request{}, herr
	}
	var ok1, ok2 bool
	req.namespace, ok1 = dnsLabel(parts[1])
	req.queue, ok2 = dnsLabel(parts[3])
	if !ok1 || !ok2 {
		return request{}, notFound
	}
	if len(tail) >= 2 {
		id, err := url.PathUnescape(tail[1])
		if err != nil || !queue.ValidID(id) {
			e := fail(http.StatusNotFound, "no item %q", tail[1])
			e.reason = reasonNoItem
			return request{}, e
		}
		req.id = id
	}
	if req.route == routeList {
		if herr = parseList(r.URL.Query(), &req); herr != nil {
			return request{}, herr
		}
	}
	return req, nil
}

// parseList reads the state, after and limit of a listing.
func parseList(q url.Values, req *request) *httpError {
	switch st := queue.State(q.Get("state")); st {
	case queue.StateWaiting, queue.StateRetrying, queue.StateRunning, queue.StateDone, queue.StateFailed, queue.StateDropped:
		req.state = st
	case "":
		return fail(http.StatusBadRequest, "state is required: waiting, retrying, running, done, failed or dropped")
	default:
		return fail(http.StatusBadRequest, "no state %q: waiting, retrying, running, done, failed or dropped", st)
	}
	req.after = q.Get("after")
	if len(req.after) > maxAfter {
		return fail(http.StatusBadRequest, "after of %d bytes, at most %d", len(req.after), maxAfter)
	}
	req.limit = defaultLimit
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n <= 0 {
			return fail(http.StatusBadRequest, "limit %q is not a positive number", l)
		}
		req.limit = min(n, maxLimit)
	}
	return nil
}

// dnsLabel reports whether a path element is a DNS label, as Kubernetes
// names namespaces and Queues: at most 63 lower-case alphanumerics and
// '-', beginning and ending with an alphanumeric. Such a name needs no
// escaping, so the element is taken as it is.
func dnsLabel(s string) (string, bool) {
	if len(s) == 0 || len(s) > 63 {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '-' && i > 0 && i < len(s)-1:
		default:
			return "", false
		}
	}
	return s, true
}

// authorize checks the bearer token for the route's verb on the queue.
func (s *server) authorize(r *http.Request, req request) *httpError {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		return fail(http.StatusUnauthorized, "unauthorized")
	}
	err := s.authz(r.Context(), tok, req.namespace, req.queue, verbOf[req.route])
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrUnauthenticated):
		return fail(http.StatusUnauthorized, "unauthorized")
	case errors.Is(err, ErrForbidden):
		return fail(http.StatusForbidden, "forbidden")
	case errors.Is(err, ErrBusy):
		return busy("authorization busy")
	case errors.Is(err, coord.ErrUnavailable):
		return busy("authorization unavailable")
	}
	e := busy("authorization unavailable")
	e.cause = err
	return e
}

// lookup finds the queue's UID and keep.
func (s *server) lookup(ctx context.Context, req request) (QueueInfo, *httpError) {
	info, err := s.queues.Lookup(ctx, req.namespace, req.queue)
	switch {
	case errors.Is(err, ErrNoQueue):
		e := fail(http.StatusNotFound, "queue %s/%s not found", req.namespace, req.queue)
		e.reason = reasonNoQueue
		return info, e
	case errors.Is(err, coord.ErrUnavailable):
		return info, busy("queue lookup unavailable")
	case err != nil:
		e := busy("queue lookup unavailable")
		e.cause = err
		return info, e
	}
	if !coord.SafeName(info.UID) {
		return info, serverError(fmt.Sprintf("queue %s/%s has an invalid UID", req.namespace, req.queue), nil)
	}
	return info, nil
}

// storeError is the answer to an error of the store call op.
func storeError(op string, err error) *httpError {
	var e *httpError
	switch {
	case errors.Is(err, queue.ErrNoItem):
		e = fail(http.StatusNotFound, "no such item")
		e.reason = reasonNoItem
	case errors.Is(err, queue.ErrWrongState):
		e = fail(http.StatusConflict, "the item is not in a state that allows this")
		e.reason = reasonWrongState
	case errors.Is(err, queue.ErrConflict):
		e = fail(http.StatusConflict, "the item changed meanwhile; retry")
		e.reason = reasonConflict
	case errors.Is(err, queue.ErrBusy):
		e = busy("the queue is busy")
	default:
		e = serverError(op+" failed", err)
	}
	return e
}

// push reads the whole body, answers each line it cannot push, pushes the
// others in one store call and answers every line in order.
func (s *server) push(w http.ResponseWriter, r *http.Request, req request, ref queue.Ref, arm func()) *httpError {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPushBytes))
	if err != nil {
		if mbe := (*http.MaxBytesError)(nil); errors.As(err, &mbe) {
			return fail(http.StatusRequestEntityTooLarge, "a push is at most %d bytes", maxPushBytes)
		}
		return fail(http.StatusBadRequest, "reading the body: %v", err)
	}
	lines := bytes.Split(body, []byte("\n"))
	if n := len(lines); len(lines[n-1]) == 0 {
		lines = lines[:n-1] // after the last newline, or an empty body
	}
	if len(lines) > queue.MaxPushItems {
		return fail(http.StatusBadRequest, "a push of %d lines, at most %d", len(lines), queue.MaxPushItems)
	}
	results := make([]queue.PushResult, len(lines))
	items := make([]queue.PushItem, 0, len(lines))
	at := make([]int, 0, len(lines)) // the line of each item
	for i, l := range lines {
		it, res, ok := parseLine(l)
		if !ok {
			results[i] = res
			continue
		}
		items = append(items, it)
		at = append(at, i)
	}
	if len(items) > 0 {
		got, err := s.st.Push(r.Context(), ref, items)
		arm()
		if len(got) != len(items) {
			if err == nil {
				err = fmt.Errorf("%d results for %d items", len(got), len(items))
			}
			return storeError("push", err)
		}
		// With results, an error is the request's end (its context): the
		// items not pushed are answered error, and the answer goes out.
		for j, res := range got {
			results[at[j]] = res
		}
	}
	if rec := s.o.Recorder; rec != nil {
		counts := map[string]int{}
		for _, res := range results {
			counts[res.Result]++
		}
		for result, n := range counts {
			rec.QueuePush(req.namespace, req.queue, result, n)
		}
	}
	var out bytes.Buffer
	for _, res := range results {
		b, err := json.Marshal(res)
		if err != nil {
			return serverError("encoding the answer", err)
		}
		out.Write(b)
		out.WriteByte('\n')
	}
	w.Header().Set("Content-Type", "application/jsonl")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out.Bytes())
	return nil
}

// parseLine reads one line of a push: one JSON object of key and params,
// params {} when absent, checked with queue.ValidatePush. A line it
// refuses is answered by res, ok false.
func parseLine(l []byte) (it queue.PushItem, res queue.PushResult, ok bool) {
	refuse := func(id, format string, args ...any) (queue.PushItem, queue.PushResult, bool) {
		return queue.PushItem{}, queue.PushResult{ID: id, Result: "error", Error: fmt.Sprintf(format, args...)}, false
	}
	l = bytes.TrimSpace(l)
	if len(l) == 0 {
		return refuse("", "empty line")
	}
	if l[0] != '{' {
		return refuse("", `a line is one JSON object {"key":…,"params":{…}}`)
	}
	if name, ok := foldedRepeat(l); ok {
		return refuse("", "a line repeats the member %q (names are matched in any letter case)", name)
	}
	dec := json.NewDecoder(bytes.NewReader(l))
	dec.DisallowUnknownFields()
	var pl pushLine
	if err := dec.Decode(&pl); err != nil {
		return refuse("", "invalid line: %v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return refuse("", "a line holds one JSON object only")
	}
	if pl.Key != nil {
		it.Key = *pl.Key
	}
	id := ""
	if it.Key != "" {
		id = queue.ItemID(it.Key)
	}
	it.Params = pl.Params
	if len(it.Params) == 0 {
		it.Params = json.RawMessage(`{}`)
	}
	if err := queue.ValidatePush(it.Key, it.Params); err != nil {
		return refuse(id, "%v", err)
	}
	return it, queue.PushResult{}, true
}

// writeJSON answers 200 with v.
func writeJSON(w http.ResponseWriter, v any) *httpError {
	b, err := json.Marshal(v)
	if err != nil {
		return serverError("encoding the answer", err)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(append(b, '\n'))
	return nil
}

// writeError answers e as JSON; a cause is logged first, quoted (it may
// hold names a tenant chose). Neither the token nor a body is logged.
func (s *server) writeError(w http.ResponseWriter, r *http.Request, e *httpError) {
	if e.cause != nil || e.code == http.StatusInternalServerError {
		cause := ""
		if e.cause != nil {
			cause = e.cause.Error()
		}
		s.o.Logf("queue api: %s %q: %s: %q", r.Method, r.URL.EscapedPath(), e.msg, cause)
	}
	h := w.Header()
	if e.code == http.StatusUnauthorized {
		h.Set("WWW-Authenticate", "Bearer")
	}
	if e.retry {
		h.Set("Retry-After", "1")
	}
	if e.allow != "" {
		h.Set("Allow", e.allow)
	}
	b, _ := json.Marshal(errorBody{Error: e.msg, Reason: e.reason})
	h.Set("Content-Type", "application/json")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(e.code)
	_, _ = w.Write(append(b, '\n'))
}

// foldedRepeat finds a top-level member name of the JSON object l that
// another member repeats in any letter case: encoding/json matches
// "key" and "Key" alike, and would silently keep one of them. A line that
// is not valid JSON reports nothing (the decoder refuses it).
func foldedRepeat(l []byte) (string, bool) {
	dec := json.NewDecoder(bytes.NewReader(l))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return "", false
	}
	seen := map[string]bool{}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return "", false
		}
		name, _ := t.(string)
		f := fold(name)
		if seen[f] {
			return name, true
		}
		seen[f] = true
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return "", false
		}
	}
	return "", false
}

// fold maps every rune of s to the smallest rune of its case-folding
// orbit, so that two names encoding/json would match fold alike (K and
// the Kelvin sign, s and the long s included).
func fold(s string) string {
	return strings.Map(func(r rune) rune {
		lo := r
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			lo = min(lo, f)
		}
		return lo
	}, s)
}
