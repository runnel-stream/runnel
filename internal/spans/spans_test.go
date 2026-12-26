package spans

import (
	"bytes"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"runnel.stream/runnel/internal/history"
)

// TestFromOTLPKinds: the AnyValue kinds the SDK does not make (a key-value
// list) and malformed input: a key-value list is a map, a missing value
// nil, a parent id of zeros or of the wrong length no parent, a span
// without status unset, a nil resource or scope skipped.
func TestFromOTLPKinds(t *testing.T) {
	tid := []byte{0xAB, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	sid := []byte{0xCD, 1, 2, 3, 4, 5, 6, 7}
	str := func(s string) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
	}
	req := &colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{
		nil,
		{ScopeSpans: []*tracepb.ScopeSpans{nil, {Spans: []*tracepb.Span{
			nil,
			{
				TraceId: tid, SpanId: sid, ParentSpanId: make([]byte, 8), Name: "s",
				StartTimeUnixNano: 1_000_000_001, EndTimeUnixNano: 2_000_000_002,
				Attributes: []*commonpb.KeyValue{
					{Key: "kv", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{
						Values: []*commonpb.KeyValue{{Key: "a", Value: str("x")}, {Key: "b"}, nil},
					}}}},
					{Key: "missing"},
					nil,
				},
				Status: &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK, Message: "dropped"},
			},
			{TraceId: tid, SpanId: sid, ParentSpanId: []byte{1, 2}, Name: "t"},
		}}}},
	}}
	got := FromOTLP(req, history.SpanFromOperator, 0)
	require.Len(t, got, 2)
	require.Equal(t, history.Span{
		V: 1, TraceID: "ab0102030405060708090a0b0c0d0e0f", SpanID: "cd01020304050607", Name: "s",
		Start: time.Unix(1, 1).UTC(), End: time.Unix(2, 2).UTC(),
		Status: history.SpanStatus{Code: "ok"},
		Attrs:  map[string]any{"kv": map[string]any{"a": "x", "b": nil}, "missing": nil},
		From:   history.SpanFromOperator,
	}, got[0])
	require.Empty(t, got[1].ParentSpanID)
	require.Equal(t, history.SpanStatus{Code: "unset"}, got[1].Status)
	require.Nil(t, got[1].Attrs)
	require.Empty(t, FromOTLP(nil, history.SpanFromOperator, 0))
}

// TestFromOTLPHostile: spans with ids that are not 8 and 16 bytes, or are
// all zero, are skipped; attributes, key-value lists, lists, depth and
// events are bounded while converting; a time past MaxInt64 nanoseconds is
// the zero time; at most max spans are taken.
func TestFromOTLPHostile(t *testing.T) {
	tid := bytes.Repeat([]byte{0xab}, 16)
	sid := bytes.Repeat([]byte{0xcd}, 8)
	str := func(s string) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
	}
	many := func(n int) []*commonpb.KeyValue {
		kvs := make([]*commonpb.KeyValue, n)
		for i := range kvs {
			kvs[i] = &commonpb.KeyValue{Key: fmt.Sprintf("k%04d", i), Value: str("v")}
		}
		return kvs
	}
	arr := make([]*commonpb.AnyValue, 1000)
	for i := range arr {
		arr[i] = str("x")
	}
	deep := str("leaf")
	for i := 0; i < 10; i++ {
		deep = &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{
			Values: []*commonpb.AnyValue{deep}}}}
	}
	events := make([]*tracepb.Span_Event, 1000)
	for i := range events {
		events[i] = &tracepb.Span_Event{Name: "e", TimeUnixNano: 1}
	}
	good := &tracepb.Span{TraceId: tid, SpanId: sid, Name: "good",
		StartTimeUnixNano: math.MaxUint64, EndTimeUnixNano: uint64(math.MaxInt64),
		Attributes: append(many(1000),
			&commonpb.KeyValue{Key: "a-list", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{
				ArrayValue: &commonpb.ArrayValue{Values: arr}}}}),
		Events: events,
	}
	nested := &tracepb.Span{TraceId: tid, SpanId: bytes.Repeat([]byte{0xce}, 8), Name: "nested",
		Attributes: []*commonpb.KeyValue{
			{Key: "deep", Value: deep},
			{Key: "kv", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{
				KvlistValue: &commonpb.KeyValueList{Values: many(1000)}}}},
			{Key: "list", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{
				ArrayValue: &commonpb.ArrayValue{Values: arr}}}},
		}}
	bad := []*tracepb.Span{
		{TraceId: tid[:15], SpanId: sid},
		{TraceId: make([]byte, 16), SpanId: sid},
		{TraceId: tid, SpanId: sid[:7]},
		{TraceId: tid, SpanId: make([]byte, 8)},
		{TraceId: append(tid, 1), SpanId: sid},
	}
	req := &colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: append(append([]*tracepb.Span{good, nested}, bad...), good)}}}}}
	require.Equal(t, 8, Count(req))

	got := FromOTLP(req, history.SpanFromOperator, 0)
	require.Len(t, got, 3, "the five with bad ids are skipped")
	g := got[0]
	require.Len(t, g.Attrs, history.MaxSpanAttrs, "attributes past the limit are not converted")
	require.Contains(t, g.Attrs, "k0000")
	require.NotContains(t, g.Attrs, "a-list", "past the limit")
	require.Len(t, g.Events, history.MaxSpanEvents)
	require.True(t, g.Start.IsZero(), "past MaxInt64 nanoseconds")
	require.Equal(t, time.Unix(0, math.MaxInt64).UTC(), g.End)

	n := got[1]
	require.Len(t, n.Attrs["kv"].(map[string]any), history.MaxSpanListLen)
	require.Len(t, n.Attrs["list"].([]any), history.MaxSpanListLen)
	v := n.Attrs["deep"]
	for d := 1; d <= history.MaxSpanValueDepth; d++ {
		lv, ok := v.([]any)
		require.True(t, ok, "depth %d kept", d)
		v = lv[0]
	}
	require.Equal(t, history.SpanValueCut, v)

	require.Len(t, FromOTLP(req, history.SpanFromOperator, 2), 2, "the first two")
	require.Len(t, FromOTLP(req, history.SpanFromOperator, 3), 2, "of the first three, one has bad ids")
}
