package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/otlptranslator"
	"github.com/stretchr/testify/require"
)

// TestPromTranslation: the constant is the library's strategy.
func TestPromTranslation(t *testing.T) {
	require.Equal(t, otlptranslator.UnderscoreEscapingWithSuffixes, PromTranslation)
}

// stalledMetrics never answers a metrics push; it answers a traces push and
// counts it.
type stalledMetrics struct {
	traces  atomic.Int32
	release chan struct{} // closed at the end of the test
}

func (s *stalledMetrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == otlpMetricsPath {
		select {
		case <-r.Context().Done():
		case <-s.release:
		}
		return
	}
	s.traces.Add(1)
	w.WriteHeader(http.StatusOK)
}

// TestShutdownFlushesTracesWhileMetricsStall: with the metrics push
// stalled, Shutdown still pushes the pending spans: both providers are shut
// down at once on the caller's context, which bounds the whole.
func TestShutdownFlushesTracesWhileMetricsStall(t *testing.T) {
	h := &stalledMetrics{release: make(chan struct{})}
	srv := httptest.NewServer(h)
	defer srv.Close()
	defer close(h.release)
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1,
		Getenv: env(map[string]string{EnvOTLPEndpoint: srv.URL})})
	require.NoError(t, err)
	c, err := p.Meter.Int64Counter("runnel_test_stalled")
	require.NoError(t, err)
	c.Add(context.Background(), 1)
	_, span := p.Tracer.Start(context.Background(), "pending")
	span.End()

	const bound = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	start := time.Now()
	err = p.Shutdown(ctx)
	took := time.Since(start)
	t.Logf("Shutdown took %v: %v", took.Round(time.Millisecond), err)
	require.Error(t, err, "the metrics push did not complete")
	require.Less(t, took, bound+500*time.Millisecond, "bounded by the caller's context")
	require.Positive(t, h.traces.Load(), "the spans were pushed")
}

// TestExportedTracer: without an OTLP endpoint there is no tracer to give a
// span to (nil: the coordinator and the operator then build no span);
// with one, it is the provider's tracer.
func TestExportedTracer(t *testing.T) {
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1, Getenv: env(nil)})
	require.NoError(t, err)
	require.Nil(t, p.ExportedTracer())
	require.NotNil(t, p.Tracer, "the no-op tracer stays for callers that want one")
	shutdown(t, p)

	srv := httptest.NewServer(&recorder{})
	defer srv.Close()
	p, err = Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1,
		Getenv: env(map[string]string{EnvOTLPEndpoint: srv.URL})})
	require.NoError(t, err)
	require.Equal(t, p.Tracer, p.ExportedTracer())
	shutdown(t, p)
}
