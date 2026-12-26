// Package spans turns the spans of an OTLP export request into the spans
// kept in the run history (history.Span). It does not import the
// OpenTelemetry SDK, as the operator depends on it through coordapi:
// the SDK's spans are converted by package spanexport.
package spans

import (
	"encoding/base64"
	"encoding/hex"
	"math"
	"time"

	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"runnel.stream/runnel/internal/history"
)

// Count is the number of spans of an OTLP export request, nil entries not
// counted.
func Count(req *colltrace.ExportTraceServiceRequest) int {
	n := 0
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				if sp != nil {
					n++
				}
			}
		}
	}
	return n
}

// FromOTLP converts the first max spans of an OTLP export request (every
// span when max is not positive), coming from from, as spanexport.FromSDK converts
// the same spans: ids in lower hex (no parent id when it is absent, not 8
// bytes or all zero), times from Unix nanoseconds in UTC (the zero time
// past MaxInt64), the status code "unset", "ok" or "error" (a message
// only with "error"), attribute values through otlpValue, events in order.
// A span whose trace id is not 16 bytes or is all zero, or whose span id
// is not 8 bytes or is all zero, is skipped: the caller counts what it
// asked for and did not get as dropped. As the request comes from the
// network, the conversion is bounded as history.LimitSpan bounds a span:
// at most history.MaxSpanAttrs attributes of a span or an event, and
// history.MaxSpanEvents events, are converted, and lists and key-value
// lists inside values are cut while converting (otlpValue). Resources and
// scopes are not kept; nil entries are skipped.
func FromOTLP(req *colltrace.ExportTraceServiceRequest, from string, max int) []history.Span {
	n := Count(req)
	if max > 0 && n > max {
		n = max
	}
	out := make([]history.Span, 0, n)
	taken := 0
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				if sp == nil {
					continue
				}
				if max > 0 && taken >= max {
					return out
				}
				taken++
				if validID(sp.GetTraceId(), 16) && validID(sp.GetSpanId(), 8) {
					out = append(out, fromOTLPSpan(sp, from))
				}
			}
		}
	}
	return out
}

// fromOTLPSpan is one span of FromOTLP.
func fromOTLPSpan(sp *tracepb.Span, from string) history.Span {
	out := history.Span{
		V:       1,
		TraceID: hex.EncodeToString(sp.GetTraceId()),
		SpanID:  hex.EncodeToString(sp.GetSpanId()),
		Name:    sp.GetName(),
		Start:   unixNano(sp.GetStartTimeUnixNano()),
		End:     unixNano(sp.GetEndTimeUnixNano()),
		Status:  otlpStatus(sp.GetStatus()),
		Attrs:   otlpAttrs(sp.GetAttributes()),
		From:    from,
	}
	if p := sp.GetParentSpanId(); validID(p, 8) {
		out.ParentSpanID = hex.EncodeToString(p)
	}
	if evs := sp.GetEvents(); len(evs) > 0 {
		out.Events = make([]history.SpanEvent, 0, min(len(evs), history.MaxSpanEvents))
		for _, e := range evs {
			if len(out.Events) >= history.MaxSpanEvents {
				break
			}
			if e == nil {
				continue
			}
			out.Events = append(out.Events, history.SpanEvent{
				TS: unixNano(e.GetTimeUnixNano()), Name: e.GetName(), Attrs: otlpAttrs(e.GetAttributes())})
		}
	}
	return out
}

// validID reports whether id is n bytes, not all zero, as
// trace.TraceID.IsValid and trace.SpanID.IsValid.
func validID(id []byte, n int) bool {
	if len(id) != n {
		return false
	}
	for _, b := range id {
		if b != 0 {
			return true
		}
	}
	return false
}

// unixNano is n Unix nanoseconds in UTC, the zero time past MaxInt64.
func unixNano(n uint64) time.Time {
	if n > math.MaxInt64 {
		return time.Time{}
	}
	return time.Unix(0, int64(n)).UTC()
}

// otlpStatus is st as kept in history, as spanexport keeps an SDK status.
func otlpStatus(st *tracepb.Status) history.SpanStatus {
	switch st.GetCode() {
	case tracepb.Status_STATUS_CODE_ERROR:
		return history.SpanStatus{Code: "error", Message: st.GetMessage()}
	case tracepb.Status_STATUS_CODE_OK:
		return history.SpanStatus{Code: "ok"}
	default:
		return history.SpanStatus{Code: "unset"}
	}
}

// otlpAttrs is the first history.MaxSpanAttrs entries of kvs as a map of
// JSON values (otlpValue at depth 1); nil when there are none. A nil entry
// is skipped.
func otlpAttrs(kvs []*commonpb.KeyValue) map[string]any {
	if len(kvs) == 0 {
		return nil
	}
	m := otlpMap(kvs, history.MaxSpanAttrs, 1)
	if len(m) == 0 {
		return nil
	}
	return m
}

// otlpMap is the first n entries of kvs, nil ones skipped, as a map of
// values at depth.
func otlpMap(kvs []*commonpb.KeyValue, n, depth int) map[string]any {
	m := make(map[string]any, min(len(kvs), n))
	taken := 0
	for _, kv := range kvs {
		if taken >= n {
			break
		}
		if kv != nil {
			m[kv.GetKey()] = otlpValue(kv.GetValue(), depth)
			taken++
		}
	}
	return m
}

// otlpValue is v, a value at depth, as a JSON value, as spanexport maps an SDK
// value: a scalar, a list for an array, a map for a key-value list, bytes
// as standard base64, nil for a missing or empty value. A list or map
// keeps its first history.MaxSpanListLen entries, and one deeper than
// history.MaxSpanValueDepth is history.SpanValueCut.
func otlpValue(v *commonpb.AnyValue, depth int) any {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue
	case *commonpb.AnyValue_IntValue:
		return x.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return x.DoubleValue
	case *commonpb.AnyValue_ArrayValue:
		if depth > history.MaxSpanValueDepth {
			return history.SpanValueCut
		}
		vs := x.ArrayValue.GetValues()
		if len(vs) > history.MaxSpanListLen {
			vs = vs[:history.MaxSpanListLen]
		}
		out := make([]any, len(vs))
		for i, e := range vs {
			out[i] = otlpValue(e, depth+1)
		}
		return out
	case *commonpb.AnyValue_KvlistValue:
		if depth > history.MaxSpanValueDepth {
			return history.SpanValueCut
		}
		return otlpMap(x.KvlistValue.GetValues(), history.MaxSpanListLen, depth+1)
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(x.BytesValue)
	default:
		return nil
	}
}
