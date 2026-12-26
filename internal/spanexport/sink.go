package spanexport

import (
	"context"
	"encoding/base64"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"runnel.stream/runnel/internal/history"
)

// Sink takes spans without blocking on the store: *history.SpanWriter.
type Sink interface{ Put(spans []history.Span) }

// FromSDK converts an ended SDK span, coming from from
// (history.SpanFromOperator or history.SpanFromCoordinator): ids in lower
// hex (no parent id when the parent is absent or invalid), status code
// "unset", "ok" or "error", attribute values as JSON values (value),
// events in order. Limits are left to the
// writer (history.LimitSpan).
func FromSDK(s sdktrace.ReadOnlySpan, from string) history.Span {
	sc := s.SpanContext()
	out := history.Span{
		V:       1,
		TraceID: sc.TraceID().String(),
		SpanID:  sc.SpanID().String(),
		Name:    s.Name(),
		Start:   s.StartTime(),
		End:     s.EndTime(),
		Status:  status(s.Status()),
		Attrs:   attrs(s.Attributes()),
		From:    from,
	}
	if p := s.Parent(); p.SpanID().IsValid() {
		out.ParentSpanID = p.SpanID().String()
	}
	if evs := s.Events(); len(evs) > 0 {
		out.Events = make([]history.SpanEvent, len(evs))
		for i, e := range evs {
			out.Events[i] = history.SpanEvent{TS: e.Time, Name: e.Name, Attrs: attrs(e.Attributes)}
		}
	}
	return out
}

// status is st as kept in history.
func status(st sdktrace.Status) history.SpanStatus {
	switch st.Code {
	case codes.Error:
		return history.SpanStatus{Code: "error", Message: st.Description}
	case codes.Ok:
		return history.SpanStatus{Code: "ok"}
	default:
		return history.SpanStatus{Code: "unset"}
	}
}

// attrs is kvs as a map of JSON values; nil when there are none.
func attrs(kvs []attribute.KeyValue) map[string]any {
	if len(kvs) == 0 {
		return nil
	}
	m := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		m[string(kv.Key)] = value(kv.Value)
	}
	return m
}

// value is v as a JSON value: a scalar, a list for the slice kinds (a
// slice of values through value), bytes as standard base64, nil for an
// empty value, and the value's String for a kind unknown here.
func value(v attribute.Value) any {
	switch v.Type() {
	case attribute.BOOL:
		return v.AsBool()
	case attribute.INT64:
		return v.AsInt64()
	case attribute.FLOAT64:
		return v.AsFloat64()
	case attribute.STRING:
		return v.AsString()
	case attribute.BOOLSLICE:
		return list(v.AsBoolSlice())
	case attribute.INT64SLICE:
		return list(v.AsInt64Slice())
	case attribute.FLOAT64SLICE:
		return list(v.AsFloat64Slice())
	case attribute.STRINGSLICE:
		return list(v.AsStringSlice())
	case attribute.SLICE:
		vs := v.AsSlice()
		out := make([]any, len(vs))
		for i, x := range vs {
			out[i] = value(x)
		}
		return out
	case attribute.BYTESLICE:
		return base64.StdEncoding.EncodeToString(v.AsByteSlice())
	case attribute.EMPTY:
		return nil
	default:
		return v.String()
	}
}

func list[T any](s []T) []any {
	out := make([]any, len(s))
	for i, x := range s {
		out[i] = x
	}
	return out
}

// sinkExporter hands every exported span to its sink.
type sinkExporter struct {
	sink Sink
	from string
}

// NewSinkExporter is a span exporter that hands every exported span, converted
// by FromSDK with from, to sink. It never fails and never blocks on the
// store (Sink.Put does not); its Shutdown does nothing, as the sink is
// closed by its owner.
func NewSinkExporter(sink Sink, from string) sdktrace.SpanExporter {
	return sinkExporter{sink: sink, from: from}
}

func (e sinkExporter) ExportSpans(_ context.Context, ss []sdktrace.ReadOnlySpan) error {
	if len(ss) == 0 {
		return nil
	}
	out := make([]history.Span, len(ss))
	for i, s := range ss {
		out[i] = FromSDK(s, e.from)
	}
	e.sink.Put(out)
	return nil
}

func (sinkExporter) Shutdown(context.Context) error { return nil }
