package coord

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/tracing"
)

// runTrace is what the session spans of a run share: the run's trace id
// (its UID) and the attributes that find them without their root.
type runTrace struct {
	tr    trace.Tracer
	id    trace.TraceID
	attrs []attribute.KeyValue // namespace, pipeline, run
}

// newRunTrace is the trace of t's run; nil without a tracer or when the
// run's UID is not a UUID (tracing.RunTraceID).
func newRunTrace(tr trace.Tracer, t RunTopology) *runTrace {
	if tr == nil {
		return nil
	}
	id, ok := tracing.RunTraceID(t.RunUID)
	if !ok {
		return nil
	}
	return &runTrace{tr: tr, id: id, attrs: []attribute.KeyValue{
		attribute.String(names.TraceAttrNamespace, t.Namespace),
		attribute.String(names.TraceAttrPipeline, t.Pipeline),
		attribute.String(names.TraceAttrRun, t.Run),
	}}
}

// sessionTrace is the span of one session: from the accepted HELLO to the
// end of the connection, under its attempt's span, with the bytes received
// from and delivered to the shim, the reason it ended, and the events
// batch failed and lease lapsed. It is exported once the connection has
// ended and no lease in its grace still names it (a lease that lapses
// adds its event first); a session whose HELLO was refused exports
// nothing. A nil *sessionTrace (no tracing) does nothing.
type sessionTrace struct {
	tr   trace.Tracer
	span tracing.Span // ids, name and the identity's attributes

	received, delivered atomic.Uint64

	mu       sync.Mutex
	accepted bool
	ended    bool
	held     int // leases in their grace that name this span
	emitted  bool
	// The events kept: the first half of maxSpanEvents in first, the
	// newest half in the ring newest (from newestAt, newestLen of them);
	// dropped counts the ones in between that were let go.
	first     []tracing.Event
	newest    [maxSpanEvents / 2]tracing.Event
	newestAt  int
	newestLen int
	dropped   int
	reason    string
}

// newSessionTrace is the span of a session of id in r; nil when r is not
// traced. A replica session of a parallel node is under its slot's attempt
// span, any other under the attempt span of slot -1.
func newSessionTrace(r *runState, n *nodeState, id Identity) *sessionTrace {
	rt := r.trace
	if rt == nil {
		return nil
	}
	slot := -1
	if n.par != nil {
		slot = id.Slot
	}
	attrs := append(append([]attribute.KeyValue(nil), rt.attrs...),
		attribute.String(names.TraceAttrNode, id.Node),
		attribute.Int(names.TraceAttrSlot, slot),
		attribute.Int(names.TraceAttrAttempt, id.Attempt))
	var sid trace.SpanID
	for !sid.IsValid() {
		binary.BigEndian.PutUint64(sid[:], rand.Uint64())
	}
	return &sessionTrace{tr: rt.tr, span: tracing.Span{
		Trace: rt.id, ID: sid, Parent: tracing.AttemptSpanID(id.RunUID, id.Node, slot, id.Attempt),
		Name: names.SpanSession, Attrs: attrs,
	}}
}

// attrUint is an attribute of a count or offset, which OpenTelemetry holds
// as an int64.
func attrUint(key string, v uint64) attribute.KeyValue {
	return attribute.Int64(key, int64(min(v, math.MaxInt64)))
}

// accept starts the span: the HELLO was accepted at now.
func (t *sessionTrace) accept(now time.Time) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.accepted, t.span.Start = true, now
}

// receivedBytes counts n bytes of DATA taken from the shim.
func (t *sessionTrace) receivedBytes(n int) {
	if t != nil && n > 0 {
		t.received.Add(uint64(n))
	}
}

// deliveredBytes counts n bytes of input DATA queued for the shim.
func (t *sessionTrace) deliveredBytes(n int) {
	if t != nil && n > 0 {
		t.delivered.Add(uint64(n))
	}
}

// event adds an event at now, unless the span is exported already.
func (t *sessionTrace) event(name string, now time.Time, attrs ...attribute.KeyValue) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.emitted {
		t.keepLocked(tracing.Event{Name: name, Time: now, Attrs: attrs})
	}
}

// batchFailed adds the event of failure f charged to the batch at start.
func (t *sessionTrace) batchFailed(now time.Time, start uint64, f batch.Failure) {
	t.event(names.EventBatchFailed, now, attrUint(names.TraceAttrBatch, start),
		attribute.Int(names.TraceAttrExitCode, f.ExitCode), attribute.String(names.TraceAttrMessage, f.Message))
}

// leaseLapsed adds the event of the lease on the batch at start ending by
// its grace.
func (t *sessionTrace) leaseLapsed(now time.Time, start uint64) {
	t.event(names.EventLeaseLapsed, now, attrUint(names.TraceAttrBatch, start))
}

// end ends the span at now: the connection ended for reason, failed when
// it ended with an error either side reported.
func (t *sessionTrace) end(now time.Time, reason string, failed bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.ended, t.span.End, t.reason, t.span.Failed = true, now, reason, failed
	t.mu.Unlock()
	t.maybeEmit()
}

// hold keeps the span from being exported while a lease in its grace
// names it; release lets it go.
func (t *sessionTrace) hold() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.held++
	t.mu.Unlock()
}

func (t *sessionTrace) release() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.held--
	t.mu.Unlock()
	t.maybeEmit()
}

// maybeEmit exports the span once it has ended and nothing holds it.
func (t *sessionTrace) maybeEmit() {
	t.mu.Lock()
	if t.emitted || !t.ended || t.held > 0 {
		t.mu.Unlock()
		return
	}
	t.emitted = true
	if !t.accepted {
		t.mu.Unlock()
		return
	}
	s := t.span
	s.Attrs = append(append([]attribute.KeyValue(nil), s.Attrs...),
		attrUint(names.TraceAttrBytesReceived, t.received.Load()),
		attrUint(names.TraceAttrBytesDelivered, t.delivered.Load()),
		attribute.String(names.TraceAttrReason, t.reason))
	if s.Failed {
		s.ErrType, s.ErrMessage = sessionErrType, t.reason
	}
	s.Events = t.eventsLocked()
	if t.dropped > 0 {
		s.Attrs = append(s.Attrs, attribute.Int(names.TraceAttrEventsDropped, t.dropped))
	}
	t.mu.Unlock()
	tracing.Emit(t.tr, s)
}

// endReason is why the session ended and whether that is a failure: the
// ERROR the coordinator closed it with, an ERROR the shim reported, or the
// connection closing.
func (s *session) endReason() (string, bool) {
	s.closeMu.Lock()
	final := s.final
	s.closeMu.Unlock()
	switch {
	case final != nil:
		return final.Kind + ": " + final.Message, true
	case s.shimFailed:
		return endShimError, true
	}
	return endClosed, false
}

// sessionErrType is the error.type of a failed session's span; its end
// reason is the error.message.
const sessionErrType = "error"

// Reasons a session span ended, besides an ERROR the coordinator sent.
const (
	endShimError = "the shim reported an error"
	endClosed    = "connection closed"
)

// holderTrace is the span of the session that holds l, or held it last
// while l is in its grace; nil if none. The caller holds runState.mu.
func (l *lease) holderTrace() *sessionTrace {
	if l.sess != nil {
		return l.sess.trace
	}
	return l.trace
}

// maxSpanEvents bounds the events a session span holds, as the SDK's
// default EventCountLimit bounds what it exports: a replica that fails
// batch after batch for as long as its pod lives must not grow the span
// without limit. The first half are kept, which show how the trouble
// began, and the newest half, which show how the session ended (a lease
// that lapsed after its connection comes last); the ones between are
// counted (TraceAttrEventsDropped).
const maxSpanEvents = 128

// keepLocked keeps e among the span's events. t.mu is held.
func (t *sessionTrace) keepLocked(e tracing.Event) {
	if len(t.first) < len(t.newest) {
		t.first = append(t.first, e)
		return
	}
	if t.newestLen == len(t.newest) {
		t.dropped++ // the oldest of the newest is let go
		t.newest[t.newestAt] = e
		t.newestAt = (t.newestAt + 1) % len(t.newest)
		return
	}
	t.newest[(t.newestAt+t.newestLen)%len(t.newest)] = e
	t.newestLen++
}

// eventsLocked is the kept events in order. t.mu is held.
func (t *sessionTrace) eventsLocked() []tracing.Event {
	out := make([]tracing.Event, 0, len(t.first)+t.newestLen)
	out = append(out, t.first...)
	for i := range t.newestLen {
		out = append(out, t.newest[(t.newestAt+i)%len(t.newest)])
	}
	return out
}
