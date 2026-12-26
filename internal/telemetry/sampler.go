package telemetry

import (
	"fmt"
	"hash/fnv"
	"math"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// ratioSampler samples the fraction ratio of traces, deciding by a hash of
// all 16 bytes of the trace id alone (not by a parent's flags), so every
// process decides a trace alike. The SDK's TraceIDRatioBased reads the
// low 8 bytes as a number, and a run's trace id is its UID, a UUIDv4 whose
// byte 8 carries fixed variant bits: it would sample no run below a ratio
// of 0.5 and every run from 0.75 on.
type ratioSampler struct {
	ratio float64
	all   bool   // ratio >= 1
	bound uint64 // sampled when the hash is below it
}

func newRatioSampler(ratio float64) sdktrace.Sampler {
	s := ratioSampler{ratio: ratio}
	switch {
	case ratio >= 1:
		s.all = true
	case ratio > 0:
		s.bound = uint64(math.Ldexp(ratio, 64))
	}
	return s
}

// sampled decides tid.
func (s ratioSampler) sampled(tid trace.TraceID) bool {
	if s.all {
		return true
	}
	h := fnv.New64a()
	_, _ = h.Write(tid[:])
	return h.Sum64() < s.bound
}

func (s ratioSampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	d := sdktrace.Drop
	if s.sampled(p.TraceID) {
		d = sdktrace.RecordAndSample
	}
	return sdktrace.SamplingResult{Decision: d,
		Tracestate: trace.SpanContextFromContext(p.ParentContext).TraceState()}
}

func (s ratioSampler) Description() string {
	return fmt.Sprintf("TraceIDHashRatio{%g}", s.ratio)
}
