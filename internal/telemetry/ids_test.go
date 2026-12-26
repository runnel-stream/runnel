package telemetry

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"

	"runnel.stream/runnel/internal/tracing"
	"runnel.stream/runnel/test/progs/otlpsink/sink"
)

// startSink starts an OTLP/HTTP sink in process and returns it with its
// URL.
func startSink(t *testing.T) (*sink.Sink, string) {
	t.Helper()
	s := sink.New()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return s, srv.URL
}

func TestEmitUsesGivenIDsAndTimes(t *testing.T) {
	s, url := startSink(t)
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1,
		Getenv: env(map[string]string{EnvOTLPEndpoint: url})})
	require.NoError(t, err)

	const uid = "0f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e80"
	tid, ok := tracing.RunTraceID(uid)
	require.True(t, ok)
	start := time.Date(2026, 11, 18, 10, 0, 0, 123456789, time.UTC)
	end := start.Add(90 * time.Second)
	tracing.Emit(p.Tracer, tracing.Span{
		Trace: tid, ID: tracing.AttemptSpanID(uid, "b", -1, 2), Parent: tracing.RunSpanID(uid),
		Name: "node attempt", Start: start, End: end,
		Attrs:  []attribute.KeyValue{attribute.String("node", "b"), attribute.Int("attempt", 2), attribute.Bool("counted", false)},
		Events: []tracing.Event{{Name: "lease lapsed", Time: start.Add(time.Second), Attrs: []attribute.KeyValue{attribute.Int("batch", 7)}}},
		Failed: true,
	})
	tracing.Emit(p.Tracer, tracing.Span{Trace: tid, ID: tracing.RunSpanID(uid), Name: "run", Start: start, End: end.Add(time.Second)})
	// An ordinary span of the same tracer keeps random ids.
	_, other := p.Tracer.Start(context.Background(), "other")
	other.End()
	shutdown(t, p)

	got := map[string]sink.Span{}
	for _, sp := range s.Spans() {
		got[sp.Name] = sp
	}
	require.Len(t, got, 3)
	a := got["node attempt"]
	require.Equal(t, tid.String(), a.TraceID)
	require.Equal(t, tracing.AttemptSpanID(uid, "b", -1, 2).String(), a.SpanID)
	require.Equal(t, tracing.RunSpanID(uid).String(), a.ParentID)
	require.True(t, start.Equal(a.Start), "start %s", a.Start)
	require.True(t, end.Equal(a.End), "end %s", a.End)
	require.Equal(t, map[string]any{"node": "b", "attempt": float64(2), "counted": false, "error.type": "error"}, roundTrip(a.Attributes))
	require.Len(t, a.Events, 1)
	require.Equal(t, "lease lapsed", a.Events[0].Name)
	require.True(t, start.Add(time.Second).Equal(a.Events[0].Time))
	require.True(t, a.Failed)
	require.Equal(t, "runnel-test", a.Service)

	r := got["run"]
	require.Equal(t, tid.String(), r.TraceID)
	require.Equal(t, tracing.RunSpanID(uid).String(), r.SpanID)
	require.Empty(t, r.ParentID, "a root")
	require.False(t, r.Failed)

	o := got["other"]
	require.NotEqual(t, tid.String(), o.TraceID)
	require.Len(t, o.TraceID, 32)
	require.Len(t, o.SpanID, 16)
}

// roundTrip makes the attribute values what JSON gives (numbers float64),
// as the sink's /spans serves them.
func roundTrip(m map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		if n, ok := v.(int64); ok {
			out[k] = float64(n)
			continue
		}
		out[k] = v
	}
	return out
}

// TestRatioSamplesByTraceID: two providers that share nothing sample the
// same runs, about half of them at ratio 0.5.
func TestRatioSamplesByTraceID(t *testing.T) {
	const runs = 1000
	uids := make([]string, runs)
	for i := range uids {
		uids[i] = uuid.New().String() // as the API server makes a Run's UID
	}
	sampled := func() map[string]bool {
		s, url := startSink(t)
		p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 0.5,
			Getenv: env(map[string]string{EnvOTLPEndpoint: url})})
		require.NoError(t, err)
		now := time.Now()
		for _, uid := range uids {
			tid, ok := tracing.RunTraceID(uid)
			require.True(t, ok, uid)
			// A child span: the sampler decides by the trace id, not by a
			// parent's flags.
			tracing.Emit(p.Tracer, tracing.Span{Trace: tid, ID: tracing.AttemptSpanID(uid, "a", -1, 1),
				Parent: tracing.RunSpanID(uid), Name: "node attempt", Start: now, End: now})
		}
		shutdown(t, p)
		out := map[string]bool{}
		for _, sp := range s.Spans() {
			out[sp.TraceID] = true
		}
		return out
	}
	a, b := sampled(), sampled()
	require.Equal(t, a, b)
	require.InDelta(t, runs/2, len(a), runs/10, "about half sampled")
}
