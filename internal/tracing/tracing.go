// Package tracing is the API side of Runnel's traces: the ids of a run's
// trace and its spans, which the operator and the coordinator derive alike
// without storing or exchanging anything, and Emit, which exports a span
// that has already ended. It imports only the OpenTelemetry API, so that
// internal/coord and internal/operator can use it; the SDK side (the
// provider, and the id generator that makes Emit's ids the span's) lives
// in internal/telemetry.
//
// The trace id of a run is its UID: a UUID is 16 bytes, as a trace id is.
// Span ids are FNV-1a 64 hashes of the run's UID and, for a node attempt,
// its node, slot and attempt.
package tracing

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"hash/fnv"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"runnel.stream/runnel/internal/names"
)

// RunTraceID is the trace id of a run: the 16 bytes of its UID. ok is false
// when uid is not a UUID (or is the nil UUID); such a run is not traced.
func RunTraceID(uid string) (id trace.TraceID, ok bool) {
	if len(uid) != 36 {
		return id, false
	}
	var digits [32]byte
	n := 0
	for i := 0; i < len(uid); i++ {
		c := uid[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return id, false
			}
			continue
		}
		digits[n] = c
		n++
	}
	if _, err := hex.Decode(id[:], digits[:]); err != nil {
		return trace.TraceID{}, false
	}
	return id, id.IsValid()
}

// SpanID derives a span id from its parts (FNV-1a 64 over the parts joined
// by 0x00, big-endian; an all-zero result becomes 1).
func SpanID(parts ...string) trace.SpanID {
	h := fnv.New64a()
	for i, p := range parts {
		if i > 0 {
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte(p))
	}
	v := h.Sum64()
	if v == 0 {
		v = 1
	}
	var id trace.SpanID
	binary.BigEndian.PutUint64(id[:], v)
	return id
}

// RunSpanID is the id of a run's span: SpanID(uid).
func RunSpanID(uid string) trace.SpanID { return SpanID(uid) }

// AttemptSpanID is the id of a node attempt's span: SpanID(uid, node, slot,
// attempt), slot -1 for a node that is not parallel.
func AttemptSpanID(uid, node string, slot, attempt int) trace.SpanID {
	return SpanID(uid, node, strconv.Itoa(slot), strconv.Itoa(attempt))
}

// Span is a span that has ended, with ids and times chosen by the caller.
type Span struct {
	Trace      trace.TraceID
	ID, Parent trace.SpanID // Parent zero: a root
	Name       string
	Start, End time.Time
	Attrs      []attribute.KeyValue
	Events     []Event
	// Failed sets the span's status to error, with ErrMessage as its
	// description, and adds the attributes names.TraceAttrErrorType
	// (ErrType, "error" when empty) and names.TraceAttrErrorMessage
	// (ErrMessage, when not empty). Both are ignored on a span that did
	// not fail.
	Failed              bool
	ErrType, ErrMessage string
}

// Event is an event of a Span.
type Event struct {
	Name  string
	Time  time.Time
	Attrs []attribute.KeyValue
}

// Emit exports one finished span with the given ids and times. tr is a
// tracer of telemetry.Setup: its provider takes the ids from the context
// Emit passes (IDs) and samples by the trace id alone, so every process
// samples the same runs. A nil tracer, or a span without a valid trace or
// span id, exports nothing; with a no-op tracer nothing is exported either.
func Emit(tr trace.Tracer, s Span) {
	if tr == nil || !s.Trace.IsValid() || !s.ID.IsValid() {
		return
	}
	ctx := context.WithValue(context.Background(), idsKey{}, ids{s.Trace, s.ID})
	if s.Parent.IsValid() {
		ctx = trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: s.Trace, SpanID: s.Parent, Remote: true}))
	}
	_, span := tr.Start(ctx, s.Name, trace.WithTimestamp(s.Start), trace.WithAttributes(s.Attrs...))
	for _, e := range s.Events {
		span.AddEvent(e.Name, trace.WithTimestamp(e.Time), trace.WithAttributes(e.Attrs...))
	}
	if s.Failed {
		typ := s.ErrType
		if typ == "" {
			typ = defaultErrType
		}
		span.SetAttributes(attribute.String(names.TraceAttrErrorType, typ))
		if s.ErrMessage != "" {
			span.SetAttributes(attribute.String(names.TraceAttrErrorMessage, s.ErrMessage))
		}
		span.SetStatus(codes.Error, s.ErrMessage)
	}
	span.End(trace.WithTimestamp(s.End))
}

// defaultErrType is the error.type of a failed span whose ErrType is
// empty.
const defaultErrType = "error"

type idsKey struct{}

type ids struct {
	trace trace.TraceID
	span  trace.SpanID
}

// IDs returns the trace and span id Emit put into ctx for the span it
// starts; ok is false for any other context. The id generator of
// telemetry.Setup's provider answers with them.
func IDs(ctx context.Context) (trace.TraceID, trace.SpanID, bool) {
	v, ok := ctx.Value(idsKey{}).(ids)
	return v.trace, v.span, ok
}
