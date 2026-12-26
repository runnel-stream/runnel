package spanexport

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/history"
)

// spansRoute is the coordinator's history handler with the spans route
// over sink, taking only the operator's tokens.
func spansRoute(sink coordapi.SpanSink, tokens ...string) http.Handler {
	const operator = "operator"
	return coordapi.NewHistoryHandler(nil, func(_ context.Context, tok string) (string, error) {
		if !slices.Contains(tokens, tok) {
			return "", errors.New("not authenticated")
		}
		return operator, nil
	}, coordapi.HistoryCallers{Runs: operator}, sink)
}

// oneSpan is one ended SDK span of the run trace (namespace team-a).
func oneSpan(t *testing.T) []sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	_, sp := tp.Tracer("test").Start(context.Background(), "run")
	sp.SetAttributes(attribute.String("namespace", "team-a"))
	sp.End()
	require.NoError(t, tp.Shutdown(context.Background()))
	return rec.Ended()
}

// spanTLSServer is an httptest TLS server of h and a TLS config func that
// trusts it, counting its calls.
func spanTLSServer(t *testing.T, h http.Handler) (*httptest.Server, func(context.Context) (*tls.Config, error), *atomic.Int32) {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	calls := &atomic.Int32{}
	return srv, func(context.Context) (*tls.Config, error) {
		calls.Add(1)
		return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}, nil
	}, calls
}

// TestCoordinatorExporter: the exporter posts to the spans route over TLS with
// the token read for each request, and the coordinator keeps the span as
// the operator's.
func TestCoordinatorExporter(t *testing.T) {
	sink := &fakeSink{}
	var mu sync.Mutex
	var auths []string
	h := spansRoute(sink, "op", "op2")
	srv, tlsConfig, tlsCalls := spanTLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		h.ServeHTTP(w, r)
	}))
	var n atomic.Int32
	token := func() (string, error) {
		if n.Add(1) == 1 {
			return "op", nil
		}
		return "op2", nil
	}
	exp, err := NewCoordinatorExporter(t.Context(), srv.URL, token, tlsConfig)
	require.NoError(t, err)
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

	require.NoError(t, exp.ExportSpans(t.Context(), oneSpan(t)))
	require.NoError(t, exp.ExportSpans(t.Context(), oneSpan(t)))
	require.Equal(t, []string{"Bearer op", "Bearer op2"}, auths, "the token is read for every request")
	require.Positive(t, tlsCalls.Load(), "the TLS config func is used")
	got := sink.got()
	require.Len(t, got, 2)
	require.Equal(t, "run", got[0].Name)
	require.Equal(t, history.SpanFromOperator, got[0].From)
	require.Equal(t, "team-a", got[0].Attrs["namespace"])
}

// TestCoordinatorExporterUnavailable: a 503 fails the export at once, without
// retrying.
func TestCoordinatorExporterUnavailable(t *testing.T) {
	var hits atomic.Int32
	srv, tlsConfig, _ := spanTLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	exp, err := NewCoordinatorExporter(t.Context(), srv.URL, func() (string, error) { return "op", nil }, tlsConfig)
	require.NoError(t, err)
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
	start := time.Now()
	require.Error(t, exp.ExportSpans(t.Context(), oneSpan(t)))
	require.Less(t, time.Since(start), 6*time.Second)
	require.Equal(t, int32(1), hits.Load(), "not retried")
}

// TestCoordinatorExporterNoRedirect: a 307 is not followed, so neither the spans
// nor the token go elsewhere.
func TestCoordinatorExporterNoRedirect(t *testing.T) {
	var elsewhere atomic.Int32
	other, _, _ := spanTLSServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	srv, tlsConfig, _ := spanTLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+coordapi.HistorySpansPath, http.StatusTemporaryRedirect)
	}))
	exp, err := NewCoordinatorExporter(t.Context(), srv.URL, func() (string, error) { return "op", nil }, tlsConfig)
	require.NoError(t, err)
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
	require.Error(t, exp.ExportSpans(t.Context(), oneSpan(t)))
	require.Zero(t, elsewhere.Load(), "the redirect is not followed")
}

// TestCoordinatorExporterTokenError: a token that cannot be read fails the
// export without a request.
func TestCoordinatorExporterTokenError(t *testing.T) {
	var hits atomic.Int32
	srv, tlsConfig, _ := spanTLSServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	exp, err := NewCoordinatorExporter(t.Context(), srv.URL, func() (string, error) { return "", io.ErrUnexpectedEOF }, tlsConfig)
	require.NoError(t, err)
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
	require.Error(t, exp.ExportSpans(t.Context(), oneSpan(t)))
	require.Zero(t, hits.Load())
}

// TestCoordinatorExporterIgnoresCertificateEnv: a CA file named by
// OTEL_EXPORTER_OTLP_CERTIFICATE or OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE
// does not stop the exporter of a plain http coordinator URL (the SDK's
// TLS config of an insecure endpoint fails its start).
func TestCoordinatorExporterIgnoresCertificateEnv(t *testing.T) {
	tlsSrv := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(tlsSrv.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw}), 0o600))
	for _, env := range []string{"OTEL_EXPORTER_OTLP_CERTIFICATE", "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, ca)
			sink := &fakeSink{}
			srv := httptest.NewServer(spansRoute(sink, "op"))
			t.Cleanup(srv.Close)
			exp, err := NewCoordinatorExporter(t.Context(), srv.URL, func() (string, error) { return "op", nil }, nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
			require.NoError(t, exp.ExportSpans(t.Context(), oneSpan(t)))
			require.Len(t, sink.got(), 1)
		})
	}
}
