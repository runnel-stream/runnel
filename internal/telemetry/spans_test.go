package telemetry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/tracing"
)

// fakeExporter keeps the spans it is given, or refuses them with err.
type fakeExporter struct {
	mu        sync.Mutex
	err       error
	spans     []sdktrace.ReadOnlySpan
	shutdowns int
}

func (f *fakeExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.spans = append(f.spans, spans...)
	return nil
}

func (f *fakeExporter) Shutdown(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shutdowns++
	return nil
}

func (f *fakeExporter) got() []sdktrace.ReadOnlySpan {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sdktrace.ReadOnlySpan(nil), f.spans...)
}

// spanUID is the run whose trace the tests emit spans of.
const spanUID = "0f8b2c4e-91d3-4a6b-b7e2-5c1d9a3f6e80"

// emitSpan emits a finished span of the run spanUID named name.
func emitSpan(t *testing.T, p *Providers, name string) {
	t.Helper()
	tid, ok := tracing.RunTraceID(spanUID)
	require.True(t, ok)
	start := time.Now()
	tracing.Emit(p.ExportedTracer(), tracing.Span{Trace: tid, ID: tracing.SpanID(spanUID, name), Name: name,
		Start: start, End: start.Add(time.Millisecond)})
}

// droppedSpans reads runnel_spans_dropped_total{component=service} from
// reg; ok is false when the series is absent.
func droppedSpans(t *testing.T, reg *prometheus.Registry, service string) (v float64, ok bool) {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != "runnel_spans_dropped_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == names.MetricLabelComponent && l.GetValue() == service {
					return m.GetCounter().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

// dropped is droppedSpans' value, the series required.
func dropped(t *testing.T, reg *prometheus.Registry, service string) float64 {
	t.Helper()
	v, ok := droppedSpans(t, reg, service)
	require.True(t, ok, "runnel_spans_dropped_total{component=%q}", service)
	return v
}

// TestHistorySpansWithoutEndpoint: History alone builds the provider, and
// an emitted span reaches the history exporter by the history batcher's
// timeout, without a flush.
func TestHistorySpansWithoutEndpoint(t *testing.T) {
	f := &fakeExporter{}
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1, Getenv: env(nil), History: f})
	require.NoError(t, err)
	defer shutdown(t, p)
	require.NotNil(t, p.ExportedTracer())
	emitSpan(t, p, "run")
	require.Eventually(t, func() bool { return len(f.got()) == 1 }, 2*time.Second, 10*time.Millisecond,
		"the span reaches the history within the batch timeout")
	require.Equal(t, "run", f.got()[0].Name())
}

// TestHistorySpansDropped: a batch the history exporter refuses is counted
// whole in runnel_spans_dropped_total, labelled with the service, and
// DroppedSpans adds to the same series. The series is there, at 0, before
// any drop.
func TestHistorySpansDropped(t *testing.T) {
	reg := prometheus.NewRegistry()
	f := &fakeExporter{err: errors.New("refused")}
	p, err := Setup(context.Background(), Options{Service: "runnel-test", Registerer: reg, TraceRatio: 1,
		Getenv: env(nil), History: f})
	require.NoError(t, err)
	defer shutdown(t, p)
	require.Zero(t, dropped(t, reg, "runnel-test"), "the series exists before any drop")

	for _, n := range []string{"a", "b", "c"} {
		emitSpan(t, p, n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = p.FlushSpans(ctx) // the export's error, which is counted
	require.Equal(t, float64(3), dropped(t, reg, "runnel-test"), "the batch's size")

	p.DroppedSpans(3)
	require.Equal(t, float64(6), dropped(t, reg, "runnel-test"))
}

// TestSpansDroppedWithoutHistory: every process has the counter, at 0,
// with neither an endpoint nor History.
func TestSpansDroppedWithoutHistory(t *testing.T) {
	reg := prometheus.NewRegistry()
	p, err := Setup(context.Background(), Options{Service: "runnel-other", Registerer: reg, Getenv: env(nil)})
	require.NoError(t, err)
	defer shutdown(t, p)
	require.Zero(t, dropped(t, reg, "runnel-other"))
	require.Nil(t, p.ExportedTracer(), "today's behaviour: no provider, no span built")
	require.NoError(t, p.FlushSpans(context.Background()), "nothing to flush")
}

// TestHistorySpansRatioZero: a trace ratio of 0 samples nothing, so
// nothing reaches the history.
func TestHistorySpansRatioZero(t *testing.T) {
	f := &fakeExporter{}
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 0, Getenv: env(nil), History: f})
	require.NoError(t, err)
	defer shutdown(t, p)
	emitSpan(t, p, "run")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, p.FlushSpans(ctx))
	require.Empty(t, f.got())
}

// stalledTraces never answers a traces push until the test ends; it
// answers anything else.
type stalledTraces struct{ release chan struct{} }

func (s stalledTraces) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == otlpTracesPath {
		select {
		case <-r.Context().Done():
		case <-s.release:
		}
		return
	}
	w.WriteHeader(http.StatusOK)
}

// failingTraces answers every traces push 500.
type failingTraces struct{}

func (failingTraces) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == otlpTracesPath {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// flushUnderEndpoint has an endpoint served by h and History, emits one
// span and flushes: the span must reach the history whatever the endpoint
// does. The flush's bound is below the history's batch timeout, so the
// span can only have come by the flush, not by the batcher's timer.
// release, when not nil, lets h's pending requests go before the server
// closes.
func flushUnderEndpoint(t *testing.T, h http.Handler, release func()) {
	t.Helper()
	srv := httptest.NewServer(h)
	defer srv.Close()
	if release != nil {
		defer release()
	}
	f := &fakeExporter{}
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1,
		Getenv: env(map[string]string{EnvOTLPEndpoint: srv.URL}), History: f})
	require.NoError(t, err)
	emitSpan(t, p, "run")
	ctx, cancel := context.WithTimeout(context.Background(), historyBatchTimeout/3)
	defer cancel()
	_ = p.FlushSpans(ctx) // the endpoint's side may fail
	require.Len(t, f.got(), 1, "the history's flush does not wait for the endpoint's")
	sctx, scancel := context.WithTimeout(context.Background(), time.Second)
	defer scancel()
	_ = p.Shutdown(sctx) // the endpoint's side may fail here too
}

// TestFlushSpansEndpointStalled: an endpoint that does not answer does not
// hold up the history's flush.
func TestFlushSpansEndpointStalled(t *testing.T) {
	h := stalledTraces{release: make(chan struct{})}
	flushUnderEndpoint(t, h, func() { close(h.release) })
}

// TestFlushSpansEndpointFailing: an endpoint that refuses does not keep
// the spans from the history.
func TestFlushSpansEndpointFailing(t *testing.T) {
	flushUnderEndpoint(t, failingTraces{}, nil)
}

// TestRelaySetAfterShutdown: an exporter given to a relay already shut
// down is shut down at once, as the relay's Shutdown would have.
func TestRelaySetAfterShutdown(t *testing.T) {
	r := NewRelay()
	require.NoError(t, r.Shutdown(context.Background()))
	f := &fakeExporter{}
	r.Set(f)
	require.Equal(t, 1, f.shutdowns)
	require.Error(t, r.ExportSpans(context.Background(), nil))
}

// TestHistoryAndEndpointSpans: with both, a span goes to each.
func TestHistoryAndEndpointSpans(t *testing.T) {
	s, url := startSink(t)
	f := &fakeExporter{}
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1,
		Getenv: env(map[string]string{EnvOTLPEndpoint: url}), History: f})
	require.NoError(t, err)
	require.Equal(t, p.Tracer, p.ExportedTracer())
	emitSpan(t, p, "run")
	shutdown(t, p) // flushes both
	require.Len(t, f.got(), 1)
	require.Len(t, s.Spans(), 1)
	require.Equal(t, 1, f.shutdowns, "Shutdown reaches the history exporter")
}

// TestRelay: before Set the relay refuses every batch (it is then counted
// as dropped); after, it forwards; Shutdown reaches the exporter once.
func TestRelay(t *testing.T) {
	r := NewRelay()
	ctx := context.Background()
	require.Error(t, r.ExportSpans(ctx, nil), "no exporter yet")
	f := &fakeExporter{}
	r.Set(f)
	rec := tracetestSpans(t, 2)
	require.NoError(t, r.ExportSpans(ctx, rec))
	require.Len(t, f.got(), 2)
	require.NoError(t, r.Shutdown(ctx))
	require.NoError(t, r.Shutdown(ctx))
	require.Equal(t, 1, f.shutdowns)

	require.NoError(t, NewRelay().Shutdown(ctx), "a relay never set shuts down")
}

// TestRelayCountedBeforeSet: spans that reach a relay not yet set are
// counted as dropped; once set, they reach its exporter.
func TestRelayCountedBeforeSet(t *testing.T) {
	reg := prometheus.NewRegistry()
	r := NewRelay()
	p, err := Setup(context.Background(), Options{Service: "runnel-test", Registerer: reg, TraceRatio: 1,
		Getenv: env(nil), History: r})
	require.NoError(t, err)
	defer shutdown(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	emitSpan(t, p, "early")
	_ = p.FlushSpans(ctx)
	require.Equal(t, float64(1), dropped(t, reg, "runnel-test"))

	f := &fakeExporter{}
	r.Set(f)
	emitSpan(t, p, "late")
	require.NoError(t, p.FlushSpans(ctx))
	require.Len(t, f.got(), 1)
	require.Equal(t, "late", f.got()[0].Name())
	require.Equal(t, float64(1), dropped(t, reg, "runnel-test"))
}

// tracetestSpans makes n ended spans.
func tracetestSpans(t *testing.T, n int) []sdktrace.ReadOnlySpan {
	t.Helper()
	f := &fakeExporter{}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(f))
	for range n {
		_, sp := tp.Tracer("test").Start(context.Background(), "s")
		sp.End()
	}
	require.NoError(t, tp.Shutdown(context.Background()))
	return f.got()
}
