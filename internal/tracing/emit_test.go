package tracing

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"runnel.stream/runnel/internal/names"
)

// emitted emits s through a recording provider and returns what ended.
func emitted(t *testing.T, s Span) sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	tid, ok := RunTraceID("0f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e80")
	require.True(t, ok)
	s.Trace, s.ID, s.Name = tid, SpanID("s"), "s"
	s.Start = time.Unix(1_000_000, 0)
	s.End = s.Start.Add(time.Second)
	Emit(tp.Tracer("test"), s)
	ended := rec.Ended()
	require.Len(t, ended, 1)
	return ended[0]
}

func attrs(sp sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	out := map[attribute.Key]attribute.Value{}
	for _, kv := range sp.Attributes() {
		out[kv.Key] = kv.Value
	}
	return out
}

// TestEmitSpanError: a failed span has status error with its message as
// the description, and the attributes error.type and error.message; the
// type defaults to "error"; a span that did not fail has neither.
func TestEmitSpanError(t *testing.T) {
	sp := emitted(t, Span{Failed: true, ErrType: "oom", ErrMessage: "killed"})
	require.Equal(t, codes.Error, sp.Status().Code)
	require.Equal(t, "killed", sp.Status().Description)
	a := attrs(sp)
	require.Equal(t, "oom", a[names.TraceAttrErrorType].AsString())
	require.Equal(t, "killed", a[names.TraceAttrErrorMessage].AsString())

	sp = emitted(t, Span{Failed: true})
	require.Equal(t, codes.Error, sp.Status().Code)
	a = attrs(sp)
	require.Equal(t, "error", a[names.TraceAttrErrorType].AsString(), "the default type")
	_, ok := a[names.TraceAttrErrorMessage]
	require.False(t, ok, "no message, no attribute")

	sp = emitted(t, Span{ErrType: "oom", ErrMessage: "killed"})
	require.Equal(t, codes.Unset, sp.Status().Code)
	a = attrs(sp)
	for _, k := range []attribute.Key{names.TraceAttrErrorType, names.TraceAttrErrorMessage} {
		_, ok := a[k]
		require.False(t, ok, "%s on a span that did not fail", k)
	}
}
