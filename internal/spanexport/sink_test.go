package spanexport

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/spans"
)

// record ends the spans do makes with a tracer of a recorder and returns
// them.
func record(t *testing.T, do func(tr trace.Tracer)) []sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	do(tp.Tracer("test"))
	return rec.Ended()
}

func TestFromSDK(t *testing.T) {
	start := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	evAt := start.Add(time.Second)
	end := start.Add(2 * time.Second)
	ended := record(t, func(tr trace.Tracer) {
		ctx, parent := tr.Start(context.Background(), "parent", trace.WithTimestamp(start))
		_, sp := tr.Start(ctx, "session", trace.WithTimestamp(start), trace.WithAttributes(
			attribute.String("namespace", "team-a"),
			attribute.Int("slot", -1),
			attribute.Bool("failed", true),
			attribute.Float64("ratio", 0.5),
			attribute.StringSlice("ports", []string{"a", "b"}),
		))
		sp.AddEvent("lease lapsed", trace.WithTimestamp(evAt), trace.WithAttributes(attribute.Int64("batch", 7)))
		sp.SetStatus(codes.Error, "boom")
		sp.End(trace.WithTimestamp(end))
		parent.End(trace.WithTimestamp(end))
	})
	require.Len(t, ended, 2)
	ro := ended[0]
	require.Equal(t, "session", ro.Name())

	s := FromSDK(ro, history.SpanFromCoordinator)
	require.Equal(t, ro.SpanContext().TraceID().String(), s.TraceID)
	require.Equal(t, ro.SpanContext().SpanID().String(), s.SpanID)
	require.Equal(t, ro.Parent().SpanID().String(), s.ParentSpanID)
	require.Len(t, s.TraceID, 32)
	require.Len(t, s.SpanID, 16)
	require.Equal(t, "session", s.Name)
	require.True(t, s.Start.Equal(start))
	require.True(t, s.End.Equal(end))
	require.Equal(t, history.SpanStatus{Code: "error", Message: "boom"}, s.Status)
	require.Equal(t, map[string]any{
		"namespace": "team-a",
		"slot":      int64(-1),
		"failed":    true,
		"ratio":     0.5,
		"ports":     []any{"a", "b"},
	}, s.Attrs)
	require.Len(t, s.Events, 1)
	require.Equal(t, "lease lapsed", s.Events[0].Name)
	require.True(t, s.Events[0].TS.Equal(evAt))
	require.Equal(t, map[string]any{"batch": int64(7)}, s.Events[0].Attrs)
	require.Equal(t, history.SpanFromCoordinator, s.From)
	require.Equal(t, 1, s.V)

	root := FromSDK(ended[1], history.SpanFromOperator)
	require.Empty(t, root.ParentSpanID, "no parent")
	require.Equal(t, history.SpanFromOperator, root.From)
	require.Empty(t, root.Attrs)
	require.Empty(t, root.Events)
}

func TestFromSDKStatus(t *testing.T) {
	ended := record(t, func(tr trace.Tracer) {
		_, unset := tr.Start(context.Background(), "unset")
		unset.End()
		_, ok := tr.Start(context.Background(), "ok")
		ok.SetStatus(codes.Ok, "")
		ok.End()
	})
	require.Len(t, ended, 2)
	require.Equal(t, history.SpanStatus{Code: "unset"}, FromSDK(ended[0], history.SpanFromCoordinator).Status)
	require.Equal(t, history.SpanStatus{Code: "ok"}, FromSDK(ended[1], history.SpanFromCoordinator).Status)
}

func TestFromSDKListKinds(t *testing.T) {
	ended := record(t, func(tr trace.Tracer) {
		_, sp := tr.Start(context.Background(), "lists", trace.WithAttributes(
			attribute.BoolSlice("bools", []bool{true, false}),
			attribute.Int64Slice("ints", []int64{1, 2}),
			attribute.Float64Slice("floats", []float64{1.5}),
		))
		sp.End()
	})
	s := FromSDK(ended[0], history.SpanFromCoordinator)
	require.Equal(t, map[string]any{
		"bools":  []any{true, false},
		"ints":   []any{int64(1), int64(2)},
		"floats": []any{1.5},
	}, s.Attrs)
}

// fakeSink records what it is given.
type fakeSink struct {
	mu    sync.Mutex
	spans []history.Span
}

func (f *fakeSink) Put(spans []history.Span) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spans = append(f.spans, spans...)
}

func (f *fakeSink) Dropped(int) {}

func (f *fakeSink) got() []history.Span {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]history.Span(nil), f.spans...)
}

func TestSinkExporter(t *testing.T) {
	ended := record(t, func(tr trace.Tracer) {
		for _, n := range []string{"a", "b", "c"} {
			_, sp := tr.Start(context.Background(), n)
			sp.End()
		}
	})
	sink := &fakeSink{}
	e := NewSinkExporter(sink, history.SpanFromCoordinator)
	require.NoError(t, e.ExportSpans(context.Background(), ended))
	require.Len(t, sink.spans, 3)
	for i, n := range []string{"a", "b", "c"} {
		require.Equal(t, n, sink.spans[i].Name)
		require.Equal(t, history.SpanFromCoordinator, sink.spans[i].From)
	}
	require.NoError(t, e.ExportSpans(context.Background(), nil))
	require.Len(t, sink.spans, 3, "an empty batch puts nothing")
	require.NoError(t, e.Shutdown(context.Background()))
}

func TestValueKinds(t *testing.T) {
	require.Nil(t, value(attribute.Value{}), "empty")
	require.Equal(t, "aGk=", value(attribute.ByteSliceValue([]byte("hi"))), "bytes as base64")
	require.Equal(t, []any{"a", int64(2), []any{true}, nil},
		value(attribute.SliceValue(attribute.StringValue("a"), attribute.Int64Value(2),
			attribute.SliceValue(attribute.BoolValue(true)), attribute.Value{})), "a slice, through value")

	ended := record(t, func(tr trace.Tracer) {
		_, sp := tr.Start(context.Background(), "kinds", trace.WithAttributes(
			attribute.ByteSlice("bytes", []byte("hi")),
			attribute.Slice("mixed", attribute.StringValue("a"), attribute.Int64Value(2)),
		))
		sp.End()
	})
	s := FromSDK(ended[0], history.SpanFromCoordinator)
	require.Equal(t, "aGk=", s.Attrs["bytes"])
	require.Equal(t, []any{"a", int64(2)}, s.Attrs["mixed"])
}

// exportOTLP sends ss through the OTLP/HTTP exporter, as the operator does,
// and returns the request the receiver decoded.
func exportOTLP(t *testing.T, ss []sdktrace.ReadOnlySpan) *colltrace.ExportTraceServiceRequest {
	t.Helper()
	got := make(chan *colltrace.ExportTraceServiceRequest, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		req := &colltrace.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(body, req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		got <- req
	}))
	t.Cleanup(srv.Close)
	exp, err := otlptracehttp.New(t.Context(), otlptracehttp.WithEndpointURL(srv.URL+"/v1/traces"))
	require.NoError(t, err)
	require.NoError(t, exp.ExportSpans(t.Context(), ss))
	require.NoError(t, exp.Shutdown(t.Context()))
	return <-got
}

// TestFromOTLPMatchesFromSDK: spans of two resources, with an attribute of
// every kind, a parent, events and each status, sent over OTLP/HTTP and
// converted by spans.FromOTLP are the spans FromSDK makes of them.
func TestFromOTLPMatchesFromSDK(t *testing.T) {
	start := time.Date(2026, 12, 16, 10, 0, 0, 123456789, time.UTC)
	kinds := trace.WithAttributes(
		attribute.String("namespace", "team-a"),
		attribute.Bool("failed", true),
		attribute.Int64("slot", -1),
		attribute.Float64("ratio", 0.25),
		attribute.StringSlice("strs", []string{"a", "b"}),
		attribute.BoolSlice("bools", []bool{true, false}),
		attribute.Int64Slice("ints", []int64{1, 2}),
		attribute.Float64Slice("floats", []float64{1.5}),
		attribute.StringSlice("none", []string{}),
		attribute.ByteSlice("bytes", []byte("hi")),
		attribute.Slice("mixed", attribute.StringValue("a"), attribute.Int64Value(2),
			attribute.SliceValue(attribute.BoolValue(true))),
		attribute.KeyValue{Key: "empty", Value: attribute.Value{}},
	)
	var ended []sdktrace.ReadOnlySpan
	for i, svc := range []string{"runnel-operator", "other"} {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec),
			sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", svc))))
		tr := tp.Tracer("test")
		at := start.Add(time.Duration(i) * time.Minute)
		ctx, parent := tr.Start(context.Background(), "run", trace.WithTimestamp(at))
		_, child := tr.Start(ctx, "node attempt", trace.WithTimestamp(at.Add(time.Second)), kinds)
		child.AddEvent("lapsed", trace.WithTimestamp(at.Add(2*time.Second)), trace.WithAttributes(attribute.Int64("batch", 7)))
		child.AddEvent("bare", trace.WithTimestamp(at.Add(3*time.Second)))
		child.SetStatus(codes.Error, "boom")
		child.End(trace.WithTimestamp(at.Add(4 * time.Second)))
		parent.SetStatus(codes.Ok, "ignored")
		parent.End(trace.WithTimestamp(at.Add(5 * time.Second)))
		_, unset := tr.Start(context.Background(), "unset", trace.WithTimestamp(at))
		unset.End(trace.WithTimestamp(at))
		ended = append(ended, rec.Ended()...)
		require.NoError(t, tp.Shutdown(context.Background()))
	}
	require.Len(t, ended, 6)

	req := exportOTLP(t, ended)
	require.Len(t, req.ResourceSpans, 2)

	want := make([]history.Span, len(ended))
	for i, s := range ended {
		want[i] = FromSDK(s, history.SpanFromOperator)
	}
	got := spans.FromOTLP(req, history.SpanFromOperator, 0)
	bySpanID := func(ss []history.Span) {
		sort.Slice(ss, func(i, j int) bool { return ss[i].SpanID < ss[j].SpanID })
	}
	bySpanID(want)
	bySpanID(got)
	require.Equal(t, want, got)
	// Not vacuous: the conversion kept what the input had.
	var attempt history.Span
	for _, s := range got {
		if s.Name == "node attempt" && s.Start.Equal(start.Add(time.Second)) {
			attempt = s
		}
	}
	require.Equal(t, history.SpanStatus{Code: "error", Message: "boom"}, attempt.Status)
	require.Len(t, attempt.TraceID, 32)
	require.Len(t, attempt.ParentSpanID, 16)
	require.Len(t, attempt.Events, 2)
	require.Equal(t, "aGk=", attempt.Attrs["bytes"])
	require.Equal(t, []any{}, attempt.Attrs["none"])
	require.Nil(t, attempt.Attrs["empty"])
	require.Contains(t, attempt.Attrs, "empty")
	require.Equal(t, time.UTC, attempt.Start.Location())
}
