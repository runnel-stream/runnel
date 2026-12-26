package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// recorder is an OTLP/HTTP endpoint that records the paths it was sent.
type recorder struct {
	mu    sync.Mutex
	paths []string
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	_, _ = io.Copy(io.Discard, req.Body)
	r.mu.Lock()
	r.paths = append(r.paths, req.URL.Path)
	r.mu.Unlock()
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
}

func (r *recorder) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.paths...)
}

func env(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

func shutdown(t *testing.T, p *Providers) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, p.Shutdown(ctx))
}

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	return rec.Body.String()
}

func TestPrometheusHandlerServesInstruments(t *testing.T) {
	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1, Getenv: env(nil)})
	require.NoError(t, err)
	defer shutdown(t, p)
	require.NotNil(t, p.Handler)
	require.NotNil(t, p.Tracer)

	c, err := p.Meter.Int64Counter("runnel_test_things")
	require.NoError(t, err)
	c.Add(context.Background(), 3)

	out := scrape(t, p.Handler)
	require.Contains(t, out, `runnel_test_things_total{otel_scope_name="runnel-test",otel_scope_schema_url="",otel_scope_version=""} 3`,
		"series carry their scope, so that one metric of several scopes stays valid")
}

// With a Registerer of the caller's, the instruments go there and no
// Handler is made.
func TestRegistererGiven(t *testing.T) {
	reg := prometheus.NewRegistry()
	p, err := Setup(context.Background(), Options{Service: "runnel-test", Registerer: reg, Getenv: env(nil)})
	require.NoError(t, err)
	defer shutdown(t, p)
	require.Nil(t, p.Handler)

	c, err := p.Meter.Int64Counter("runnel_test_given")
	require.NoError(t, err)
	c.Add(context.Background(), 1)
	mfs, err := reg.Gather()
	require.NoError(t, err)
	var found bool
	for _, mf := range mfs {
		found = found || mf.GetName() == "runnel_test_given_total"
	}
	require.True(t, found)
}

// Getenv decides: the process environment names an endpoint, Getenv does
// not, and nothing is pushed, not even at Shutdown.
func TestNoPushWithoutEndpoint(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec)
	defer srv.Close()
	t.Setenv(EnvOTLPEndpoint, srv.URL)

	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1, Getenv: env(nil)})
	require.NoError(t, err)
	c, err := p.Meter.Int64Counter("runnel_test_unpushed")
	require.NoError(t, err)
	c.Add(context.Background(), 1)
	_, span := p.Tracer.Start(context.Background(), "unpushed")
	span.End()
	require.False(t, span.SpanContext().IsValid(), "a no-op tracer")
	shutdown(t, p)
	require.Empty(t, rec.seen())
}

func TestPushWhenEndpointSet(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec)
	defer srv.Close()

	p, err := Setup(context.Background(), Options{Service: "runnel-test", TraceRatio: 1,
		Getenv: env(map[string]string{EnvOTLPEndpoint: srv.URL + "/"})})
	require.NoError(t, err)
	require.NotNil(t, p.Handler, "the scrape endpoint stays")
	c, err := p.Meter.Int64Counter("runnel_test_pushed")
	require.NoError(t, err)
	c.Add(context.Background(), 1)
	_, span := p.Tracer.Start(context.Background(), "pushed")
	span.End()
	require.True(t, span.SpanContext().IsValid(), "a recording tracer")
	shutdown(t, p) // flushes both

	seen := strings.Join(rec.seen(), " ")
	require.Contains(t, seen, "/v1/metrics")
	require.Contains(t, seen, "/v1/traces")
}

// TestPrometheusTextWithTwoNamespaces: two meters (two namespaces' scopes)
// export the same metric names, one beyond the series limit: the text
// parses, every family has one HELP and one TYPE, no series repeats, and
// the handler reports no collect error. The overflow series of each scope
// stay apart by their scope label.
func TestPrometheusTextWithTwoNamespaces(t *testing.T) {
	const limit = 10
	p, err := Setup(context.Background(), Options{Service: "runnel-test", SeriesLimit: limit, Getenv: env(nil)})
	require.NoError(t, err)
	defer shutdown(t, p)
	for ns, series := range map[string]int{"a": 3 * limit, "b": limit + 5} {
		m := p.MeterProvider.Meter("runnel.stream/namespace/" + ns)
		c, err := m.Int64Counter("runnel_stream_received", metric.WithUnit("By"))
		require.NoError(t, err)
		g, err := m.Float64Gauge("runnel_ext_gauge")
		require.NoError(t, err)
		for i := range series {
			attrs := metric.WithAttributes(attribute.String("namespace", ns), attribute.Int("i", i))
			c.Add(context.Background(), 1, attrs)
			g.Record(context.Background(), 1, attrs)
		}
	}
	out := scrape(t, p.Handler)
	require.Equal(t, 1, strings.Count(out, "# HELP runnel_stream_received_bytes_total "), out)
	require.Equal(t, 1, strings.Count(out, "# TYPE runnel_stream_received_bytes_total "), out)
	require.Equal(t, 1, strings.Count(out, "# TYPE runnel_ext_gauge "), out)

	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(out))
	require.NoError(t, err)
	overflow := 0
	for name, f := range families {
		seen := map[string]bool{}
		for _, m := range f.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
				if l.GetName() == "otel_metric_overflow" {
					overflow++
				}
			}
			key := strings.Join(labels, ",")
			require.False(t, seen[key], "%s: series %s twice", name, key)
			seen[key] = true
		}
	}
	require.Equal(t, 4, overflow, "an overflow series per scope and metric")
	errs := families["promhttp_metric_handler_errors_total"]
	if errs != nil {
		for _, m := range errs.GetMetric() {
			require.Zero(t, m.GetCounter().GetValue(), "collect errors")
		}
	}
}

// SeriesLimit 0 is the SDK's usual 2000.
func TestSeriesLimitDefault(t *testing.T) {
	require.Equal(t, 2000, Options{}.seriesLimit())
	require.Equal(t, 50, Options{SeriesLimit: 50}.seriesLimit())
}
