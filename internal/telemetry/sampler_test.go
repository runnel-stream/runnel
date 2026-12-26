package telemetry

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"runnel.stream/runnel/internal/tracing"
)

// runTraceIDs returns n trace ids of Runs: their UIDs are UUIDv4, made as
// the API server makes them, whose variant bits are fixed.
func runTraceIDs(t *testing.T, n int) []trace.TraceID {
	t.Helper()
	ids := make([]trace.TraceID, n)
	for i := range ids {
		tid, ok := tracing.RunTraceID(uuid.New().String())
		require.True(t, ok)
		ids[i] = tid
	}
	return ids
}

// TestRatioSamplerOnRunUIDs: over 10 000 Run UIDs the sampler takes about
// the stated fraction, at every ratio, 1 all and 0 none; it is a function
// of the trace id alone (the same id is decided the same way again, by a
// sampler built apart, also for a child span under a remote parent).
func TestRatioSamplerOnRunUIDs(t *testing.T) {
	const n = 10_000
	ids := runTraceIDs(t, n)
	decide := func(s sdktrace.Sampler, tid trace.TraceID, parent bool) bool {
		ctx := context.Background()
		if parent {
			ctx = trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
				TraceID: tid, SpanID: trace.SpanID{1}, Remote: true}))
		}
		r := s.ShouldSample(sdktrace.SamplingParameters{ParentContext: ctx, TraceID: tid, Name: "x"})
		return r.Decision == sdktrace.RecordAndSample
	}
	for _, ratio := range []float64{0, 0.1, 0.25, 0.5, 0.75, 0.9, 1} {
		s, again := newRatioSampler(ratio), newRatioSampler(ratio)
		took := 0
		for _, tid := range ids {
			yes := decide(s, tid, false)
			require.Equal(t, yes, decide(again, tid, false), "ratio %v: decided twice alike", ratio)
			require.Equal(t, yes, decide(s, tid, true), "ratio %v: a child span is decided by the trace id", ratio)
			if yes {
				took++
			}
		}
		t.Logf("ratio %.2f: %d of %d sampled", ratio, took, n)
		switch ratio {
		case 0:
			require.Zero(t, took)
		case 1:
			require.Equal(t, n, took)
		default:
			require.InDelta(t, ratio*n, took, 0.02*n, "ratio %v", ratio)
		}
	}
}
