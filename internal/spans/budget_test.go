package spans

import (
	"bytes"
	"errors"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// str is a string AnyValue.
func str(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

// kv is a key-value of v.
func kv(k string, v *commonpb.AnyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: v}
}

// arr is an array AnyValue of vs.
func arr(vs ...*commonpb.AnyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: vs}}}
}

// kvl is a key-value list AnyValue of kvs.
func kvl(kvs ...*commonpb.KeyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: kvs}}}
}

// fullRequest is an export request using every repeated field the walker
// counts: resource attributes and entity refs, scope attributes, span
// attributes with nested arrays and key-value lists, events and links
// with attributes.
func fullRequest() *colltrace.ExportTraceServiceRequest {
	nested := []*commonpb.KeyValue{
		kv("a", str("x")),
		kv("arr", arr(str("1"), str("2"), arr(str("3"), kvl(kv("deep", str("4")))))),
		kv("kvl", kvl(kv("k1", str("v")), kv("k2", arr(str("a"), str("b"))))),
		kv("empty", nil),
	}
	span := func(i byte) *tracepb.Span {
		return &tracepb.Span{
			TraceId: bytes.Repeat([]byte{0xab}, 16), SpanId: []byte{1, 0, 0, 0, 0, 0, 0, i}, Name: "s",
			Attributes: nested,
			Events: []*tracepb.Span_Event{
				{Name: "e1", Attributes: []*commonpb.KeyValue{kv("ea", arr(str("x"), str("y")))}},
				{Name: "e2"},
			},
			Links: []*tracepb.Span_Link{
				{TraceId: bytes.Repeat([]byte{1}, 16), Attributes: []*commonpb.KeyValue{kv("la", str("z")), kv("lb", kvl())}},
				{},
			},
			Status: &tracepb.Status{Message: "m"},
		}
	}
	return &colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{
		{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{kv("service.name", str("op")), kv("r", arr(str("1")))},
				EntityRefs: []*commonpb.EntityRef{{Type: "t", IdKeys: []string{"a", "b"}, DescriptionKeys: []string{"c"}}},
			},
			ScopeSpans: []*tracepb.ScopeSpans{
				{Scope: &commonpb.InstrumentationScope{Name: "sc", Attributes: []*commonpb.KeyValue{kv("sa", kvl(kv("x", str("y"))))}},
					Spans: []*tracepb.Span{span(1), span(2)}},
				{Spans: []*tracepb.Span{span(3)}},
			},
		},
		{ScopeSpans: []*tracepb.ScopeSpans{{}}},
		{},
	}}
}

// countValue is the elements of v: the entries of its arrays and
// key-value lists, as Budget counts them.
func countValue(v *commonpb.AnyValue) int {
	n := 0
	for _, x := range v.GetArrayValue().GetValues() {
		n += 1 + countValue(x)
	}
	for _, x := range v.GetKvlistValue().GetValues() {
		n += 1 + countValue(x.GetValue())
	}
	return n
}

// countKVs is the elements of kvs, each key-value one and its value's.
func countKVs(kvs []*commonpb.KeyValue) int {
	n := 0
	for _, x := range kvs {
		n += 1 + countValue(x.GetValue())
	}
	return n
}

// countElements is the elements of a decoded request as Budget counts
// them on the wire.
func countElements(req *colltrace.ExportTraceServiceRequest) int {
	n := 0
	for _, rs := range req.GetResourceSpans() {
		n++
		n += countKVs(rs.GetResource().GetAttributes())
		for _, er := range rs.GetResource().GetEntityRefs() {
			n += 1 + len(er.GetIdKeys()) + len(er.GetDescriptionKeys())
		}
		for _, ss := range rs.GetScopeSpans() {
			n++
			n += countKVs(ss.GetScope().GetAttributes())
			for _, sp := range ss.GetSpans() {
				n++
				n += countKVs(sp.GetAttributes())
				for _, e := range sp.GetEvents() {
					n += 1 + countKVs(e.GetAttributes())
				}
				for _, l := range sp.GetLinks() {
					n += 1 + countKVs(l.GetAttributes())
				}
			}
		}
	}
	return n
}

// TestBudgetMatchesDecoded: the walker's counts of a fully populated
// request are those of the decoded request; this guards the OTLP field
// numbers the walker uses. A budget one short of either count is over.
func TestBudgetMatchesDecoded(t *testing.T) {
	b, err := proto.Marshal(fullRequest())
	require.NoError(t, err)
	dec := &colltrace.ExportTraceServiceRequest{}
	require.NoError(t, proto.Unmarshal(b, dec))
	wantSpans, wantElems := Count(dec), countElements(dec)
	require.Equal(t, 3, wantSpans)
	require.Greater(t, wantElems, 60, "the request uses every counted field")

	n, err := Budget(b, wantSpans, wantElems)
	require.NoError(t, err)
	require.Equal(t, wantSpans, n)

	_, err = Budget(b, wantSpans-1, wantElems)
	require.ErrorIs(t, err, ErrOverBudget)
	_, err = Budget(b, wantSpans, wantElems-1)
	require.ErrorIs(t, err, ErrOverBudget, "exactly %d elements counted", wantElems)
	n, err = Budget(b, MaxRequestSpans, MaxRequestElements)
	require.NoError(t, err)
	require.Equal(t, wantSpans, n)
}

// emptySpans is a request of one resource and scope holding n empty spans
// (two bytes each on the wire).
func emptySpans(n int) []byte {
	var spans []byte
	for i := 0; i < n; i++ {
		spans = protowire.AppendTag(spans, 2, protowire.BytesType)
		spans = protowire.AppendVarint(spans, 0)
	}
	ss := protowire.AppendTag(nil, 2, protowire.BytesType)
	ss = protowire.AppendBytes(ss, spans)
	rs := protowire.AppendTag(nil, 1, protowire.BytesType)
	return protowire.AppendBytes(rs, ss)
}

// TestBudgetHostileSpans: two million empty spans are over budget at the
// span past the limit, and the walk allocates (almost) nothing, where
// proto.Unmarshal of the same body took some 580 MiB.
func TestBudgetHostileSpans(t *testing.T) {
	b := emptySpans(2_000_000)
	require.Less(t, len(b), 4<<20+16)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	n, err := Budget(b, MaxRequestSpans, MaxRequestElements)
	runtime.ReadMemStats(&after)
	require.ErrorIs(t, err, ErrOverBudget)
	require.Equal(t, MaxRequestSpans+1, n, "the spans seen up to the one past the limit")
	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("Budget of %d bytes allocated %d bytes", len(b), alloc)
	require.Less(t, alloc, uint64(1<<20))
	require.Zero(t, testing.AllocsPerRun(5, func() { _, _ = Budget(b, MaxRequestSpans, MaxRequestElements) }))
}

// TestBudgetHostileAttributes: one span of 300,000 empty attributes is
// over the element budget.
func TestBudgetHostileAttributes(t *testing.T) {
	var sp []byte
	for i := 0; i < 300_000; i++ {
		sp = protowire.AppendTag(sp, 9, protowire.BytesType)
		sp = protowire.AppendVarint(sp, 0)
	}
	ss := protowire.AppendBytes(protowire.AppendTag(nil, 2, protowire.BytesType), sp)
	rs := protowire.AppendBytes(protowire.AppendTag(nil, 2, protowire.BytesType), ss)
	b := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), rs)
	n, err := Budget(b, MaxRequestSpans, MaxRequestElements)
	require.ErrorIs(t, err, ErrOverBudget)
	require.Equal(t, 1, n)
}

// nestedRequest is a request of one span whose one attribute's value is
// depth AnyValues deep (arrays in arrays, the innermost a string).
func nestedRequest(depth int) []byte {
	v := str("x")
	for i := 1; i < depth; i++ {
		v = arr(v)
	}
	b, err := proto.Marshal(&colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{Attributes: []*commonpb.KeyValue{kv("n", v)}}}}}}}})
	if err != nil {
		panic(err)
	}
	return b
}

// TestBudgetDepth: AnyValues nested MaxValueDepth deep are within budget;
// one deeper is over it (413, not malformed: it is valid OTLP).
func TestBudgetDepth(t *testing.T) {
	_, err := Budget(nestedRequest(MaxValueDepth), MaxRequestSpans, MaxRequestElements)
	require.NoError(t, err)
	_, err = Budget(nestedRequest(MaxValueDepth+1), MaxRequestSpans, MaxRequestElements)
	require.ErrorIs(t, err, ErrOverBudget)
	require.Equal(t, 8, MaxValueDepth)
}

// TestBudgetMalformed: truncated or garbage wire data is malformed, not
// over budget; an empty body is an empty request.
func TestBudgetMalformed(t *testing.T) {
	good, err := proto.Marshal(fullRequest())
	require.NoError(t, err)
	for name, b := range map[string][]byte{
		"garbage":       []byte("garbage\xff\xff"),
		"truncated":     good[:len(good)-3],
		"field zero":    {0x00, 0x00},
		"long length":   {0x0a, 0x7f, 0x00},
		"bad varint":    {0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		"inner garbage": protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), []byte{0x12, 0x05, 0x01}),
	} {
		_, err := Budget(b, MaxRequestSpans, MaxRequestElements)
		require.ErrorIs(t, err, ErrMalformed, name)
		require.False(t, errors.Is(err, ErrOverBudget), name)
	}
	n, err := Budget(nil, MaxRequestSpans, MaxRequestElements)
	require.NoError(t, err)
	require.Zero(t, n)
}

// TestBudgetLimits: the request limits as the docs state them.
func TestBudgetLimits(t *testing.T) {
	require.Equal(t, 4096, MaxRequestSpans)
	require.Equal(t, 262_144, MaxRequestElements)
}
