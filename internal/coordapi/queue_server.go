package coordapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// NewDispatchHandler serves the calls of the operator's queue dispatcher
// under queuePath(ns, queue) (names.DispatchAPIPrefix +
// /namespaces/{ns}/queues/{queue}, queue being the Queue's name):
//
//	POST /lease    LeaseRequest  → 200 LeaseAnswer
//	POST /finish   FinishRequest → 204
//	GET  /running?uid=&after=    → 200 RunningAnswer, at most 100 attempts
//	GET  /stats?uid=             → 200 queue.Stats
//
// IT HAS NO AUTHENTICATION OF ITS OWN. It MUST be served only inside
// Authenticated, with the operator's check: served bare, it gives lease
// and finish of every queue to anyone who can reach the port.
//
// Checks run in this order: a namespace or queue that is not a DNS label
// → 404 (they become parts of object keys); a body over 1 MiB → 413; a
// malformed body or query, or a value out of range → 400 (unknown fields
// of a body are ignored: the operator and the coordinator are rolled out
// separately, and a newer operator's extra field must not stop dispatch);
// queues.Lookup: no Queue → 404 reason no_queue, cannot tell → 503; the
// request's uid not the Queue's UID → 412; then the store call. Store
// errors: queue.ErrNoItem → 404 reason no_item, queue.ErrConflict → 409
// (the attempt is not the item's current one), queue.ErrBusy and
// coord.ErrUnavailable → 503, any other → 500 (a Finish whose ended event
// was recorded but whose index work failed is one: the dispatcher repeats
// it). Every error answer is JSON {"error","reason"} with a fixed message;
// the cause of a 5xx is never sent but logged through logf (nil: silent)
// with the route, namespace and queue.
//
// rec, when not nil, is told of every first start a lease made, of every
// finish the store accepted, and of every stats answer.
func NewDispatchHandler(st queue.Storage, queues queueapi.Queues, rec QueueRecorder, logf func(format string, args ...any)) http.Handler {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	d := &dispatcher{st: st, queues: queues, rec: rec, logf: logf}
	mux := http.NewServeMux()
	route := queuePath("{ns}", "{queue}")
	mux.Handle("POST "+route+"/lease", d.handle(d.lease))
	mux.Handle("POST "+route+"/finish", d.handle(d.finish))
	mux.Handle("GET "+route+"/running", d.handle(d.running))
	mux.Handle("GET "+route+"/stats", d.handle(d.stats))
	return mux
}

type dispatcher struct {
	st     queue.Storage
	queues queueapi.Queues
	rec    QueueRecorder
	logf   func(format string, args ...any)
}

// dispatchError is an error answer; its cause, when set, is logged and
// never sent.
type dispatchError struct {
	code   int
	msg    string
	reason string
	cause  error
}

// internal is a 5xx with a fixed message whose cause is logged.
func internal(code int, msg string, cause error) *dispatchError {
	return &dispatchError{code: code, msg: msg, cause: cause}
}

func dfail(code int, format string, args ...any) *dispatchError {
	return &dispatchError{code: code, msg: fmt.Sprintf(format, args...)}
}

// call is one dispatch request, its names checked.
type call struct {
	w         http.ResponseWriter
	r         *http.Request
	namespace string
	name      string
}

// handle checks the path's names and answers what serve returns: a value
// to encode (nil: 204) or an error.
func (d *dispatcher) handle(serve func(c call) (any, *dispatchError)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := call{w: w, r: r, namespace: r.PathValue("ns"), name: r.PathValue("queue")}
		if !dnsLabel(c.namespace) || !dnsLabel(c.name) {
			d.writeError(c, dfail(http.StatusNotFound, "no such queue route"))
			return
		}
		v, e := serve(c)
		if e != nil {
			d.writeError(c, e)
			return
		}
		if v == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		b, err := json.Marshal(v)
		if err != nil {
			d.writeError(c, internal(http.StatusInternalServerError, "internal error", err))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(append(b, '\n'))
	})
}

// ref finds the Queue and checks that uid is its UID.
func (d *dispatcher) ref(ctx context.Context, c call, uid string) (queue.Ref, *dispatchError) {
	if uid == "" {
		return queue.Ref{}, dfail(http.StatusBadRequest, "uid is required")
	}
	info, err := d.queues.Lookup(ctx, c.namespace, c.name)
	switch {
	case errors.Is(err, queueapi.ErrNoQueue):
		e := dfail(http.StatusNotFound, "queue %s/%s not found", c.namespace, c.name)
		e.reason = reasonNoQueue
		return queue.Ref{}, e
	case err != nil:
		return queue.Ref{}, internal(http.StatusServiceUnavailable, "queue lookup unavailable", err)
	case !coord.SafeName(info.UID):
		return queue.Ref{}, internal(http.StatusInternalServerError, "queue lookup: internal error",
			fmt.Errorf("queue %s/%s has an invalid UID %q", c.namespace, c.name, info.UID))
	case info.UID != uid:
		return queue.Ref{}, dfail(http.StatusPreconditionFailed, "queue %s/%s has UID %s, not %s", c.namespace, c.name, info.UID, uid)
	}
	return queue.Ref{Namespace: c.namespace, UID: info.UID, Name: c.name}, nil
}

// body decodes the request's body, at most 1 MiB and one JSON value, into
// v; unknown fields are ignored (see NewDispatchHandler).
func body(c call, v any) *dispatchError {
	data, err := io.ReadAll(http.MaxBytesReader(c.w, c.r.Body, maxDispatchBody))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return dfail(http.StatusRequestEntityTooLarge, "body exceeds %d bytes", maxDispatchBody)
	case err != nil:
		return dfail(http.StatusBadRequest, "reading body: %v", err)
	}
	if err := decodeOne(data, v); err != nil {
		return dfail(http.StatusBadRequest, "malformed body: %v", err)
	}
	return nil
}

// decodeOne decodes exactly one JSON value, ignoring unknown fields.
func decodeOne(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("data after the JSON value")
	}
	return nil
}

// storeFailure is the answer to an error of the store call op.
func storeFailure(op string, err error) *dispatchError {
	switch {
	case errors.Is(err, queue.ErrNoItem):
		e := dfail(http.StatusNotFound, "%s: no such item", op)
		e.reason = reasonNoItem
		return e
	case errors.Is(err, queue.ErrConflict):
		return dfail(http.StatusConflict, "%s: the attempt is not the item's current one", op)
	case errors.Is(err, queue.ErrBusy), errors.Is(err, coord.ErrUnavailable):
		return internal(http.StatusServiceUnavailable, op+": unavailable", err)
	}
	return internal(http.StatusInternalServerError, op+": internal error", err)
}

func (d *dispatcher) lease(c call) (any, *dispatchError) {
	var req LeaseRequest
	if e := body(c, &req); e != nil {
		return nil, e
	}
	if req.MaxConcurrent < 0 || req.MaxConcurrent > maxLeaseConcurrent {
		return nil, dfail(http.StatusBadRequest, "maxConcurrent must be 0..%d", maxLeaseConcurrent)
	}
	if req.Limit < 1 || req.Limit > maxLeaseLimit {
		return nil, dfail(http.StatusBadRequest, "limit must be 1..%d", maxLeaseLimit)
	}
	ref, e := d.ref(c.r.Context(), c, req.UID)
	if e != nil {
		return nil, e
	}
	leased, running, err := d.st.Lease(c.r.Context(), ref, req.MaxConcurrent, req.Limit)
	if err != nil {
		return nil, storeFailure("lease", err)
	}
	if d.rec != nil {
		for _, a := range leased {
			if a.Attempt == 1 && a.Try == 1 {
				d.rec.QueueStarted(c.namespace, c.name, max(a.StartedAt.Sub(a.PushedAt), 0))
			}
		}
	}
	if leased == nil {
		leased = []queue.Attempt{}
	}
	return LeaseAnswer{Leased: leased, Running: running}, nil
}

// knownOutcome reports whether o is one of the queue's outcomes.
// keep in step with bucket.knownOutcome
func knownOutcome(o queue.Outcome) bool {
	switch o {
	case queue.OutcomeSucceeded, queue.OutcomeFailed, queue.OutcomeStartFailed,
		queue.OutcomeCancelled, queue.OutcomeDeleted, queue.OutcomeTimeout:
		return true
	}
	return false
}

// duration parses a duration of a FinishRequest: empty is zero, negative
// is refused.
func duration(what, s string) (time.Duration, *dispatchError) {
	if s == "" {
		return 0, nil
	}
	v, err := time.ParseDuration(s)
	if err != nil || v < 0 {
		return 0, dfail(http.StatusBadRequest, "%s %q is not a non-negative duration", what, s)
	}
	return v, nil
}

func (d *dispatcher) finish(c call) (any, *dispatchError) {
	var req FinishRequest
	if e := body(c, &req); e != nil {
		return nil, e
	}
	if !knownOutcome(req.Outcome) {
		return nil, dfail(http.StatusBadRequest, "unknown outcome %q", req.Outcome)
	}
	// A client's bug must not come back as queue.ErrNoItem ("nothing to
	// report"): an id that cannot be one, or no attempt, is refused here.
	if !queue.ValidID(req.ID) {
		return nil, dfail(http.StatusBadRequest, "invalid item id %q", req.ID)
	}
	if req.Attempt < 1 {
		return nil, dfail(http.StatusBadRequest, "attempt must be at least 1")
	}
	// The storage checks a life only when one is given; the dispatcher
	// always has it (queue.Attempt.Life), so it must send it.
	if !queue.ValidLife(req.Life) {
		return nil, dfail(http.StatusBadRequest, "invalid life %q", req.Life)
	}
	retry, e := duration("retryAfter", req.RetryAfter)
	if e != nil {
		return nil, e
	}
	keep, e := duration("keep", req.Keep)
	if e != nil {
		return nil, e
	}
	ref, e := d.ref(c.r.Context(), c, req.UID)
	if e != nil {
		return nil, e
	}
	f := queue.Finish{ID: req.ID, Life: req.Life, Attempt: req.Attempt, Outcome: req.Outcome, Message: req.Message,
		RetryAfter: retry, Final: req.Final, Keep: keep}
	if err := d.st.Finish(c.r.Context(), ref, f); err != nil {
		return nil, storeFailure("finish", err)
	}
	// A repeat of a finish already recorded also answers nil, and the
	// storage does not say which it was: a repeated finish is counted
	// twice. Accepted: the metric is a gauge of activity, not the truth,
	// which is the item's history.
	if d.rec != nil {
		d.rec.QueueAttempt(c.namespace, c.name, req.Outcome)
	}
	return nil, nil
}

func (d *dispatcher) running(c call) (any, *dispatchError) {
	q := c.r.URL.Query()
	ref, e := d.ref(c.r.Context(), c, q.Get("uid"))
	if e != nil {
		return nil, e
	}
	page, next, err := d.st.Running(c.r.Context(), ref, q.Get("after"), runningPageSize)
	if err != nil {
		return nil, storeFailure("running", err)
	}
	if page == nil {
		page = []queue.Attempt{}
	}
	return RunningAnswer{Attempts: page, Next: next}, nil
}

func (d *dispatcher) stats(c call) (any, *dispatchError) {
	ref, e := d.ref(c.r.Context(), c, c.r.URL.Query().Get("uid"))
	if e != nil {
		return nil, e
	}
	s, err := d.st.Stats(c.r.Context(), ref)
	if err != nil {
		return nil, storeFailure("stats", err)
	}
	if d.rec != nil {
		d.rec.QueueItems(c.namespace, c.name, s)
	}
	return s, nil
}

// writeError answers e as JSON; its cause is logged first, quoted, with
// the request's method, path, namespace and queue (never a header, so
// never the token).
func (d *dispatcher) writeError(c call, e *dispatchError) {
	if e.cause != nil {
		d.logf("dispatch api: %s %q (queue %s/%s): %s: %q",
			c.r.Method, c.r.URL.EscapedPath(), c.namespace, c.name, e.msg, e.cause.Error())
	}
	w := c.w
	b, _ := json.Marshal(errorBody{Error: e.msg, Reason: e.reason})
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(e.code)
	_, _ = w.Write(append(b, '\n'))
}

// dnsLabel reports whether s is a DNS label (RFC 1123): 1..63 lower-case
// letters, digits and '-', starting and ending with a letter or digit.
func dnsLabel(s string) bool {
	if len(s) == 0 || len(s) > maxDispatchNameSize {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		alnum := ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9'
		if !alnum && (ch != '-' || i == 0 || i == len(s)-1) {
			return false
		}
	}
	return true
}
