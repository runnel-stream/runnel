// Package spanexport holds the span exporters of the run history, which
// need the OpenTelemetry SDK: the coordinator's, straight to its history
// writer (NewSinkExporter), and the operator's, to the coordinator's spans
// route (NewCoordinatorExporter). Only the binaries import it: the
// packages that emit spans import the OpenTelemetry API alone.
package spanexport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"runnel.stream/runnel/internal/coordapi"
)

// spanExportTimeout bounds one request of the operator's span exporter,
// as the telemetry bounds one export of the history.
const spanExportTimeout = 5 * time.Second

// NewCoordinatorExporter is the operator's exporter of its spans to the
// coordinator at baseURL (POST coordapi.HistorySpansPath, OTLP/HTTP protobuf),
// which keeps them in the run history. token is called for every request,
// and tlsConfig for every new connection to an https baseURL, as
// coordapi.NewClient takes them, but given the dial's context (nil tlsConfig: plain HTTP).
// The requests are not compressed, each is bounded by 5 s, use no proxy
// and follow no redirect, and a failed export is not retried: the batch is
// dropped (and counted by the telemetry), so that the reconcile loop is
// never held up. Headers and CA files of the OTEL_EXPORTER_OTLP_*
// environment are not used.
func NewCoordinatorExporter(ctx context.Context, baseURL string, token func() (string, error), tlsConfig func(context.Context) (*tls.Config, error)) (sdktrace.SpanExporter, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	if tlsConfig != nil {
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			cfg, err := tlsConfig(ctx)
			if err != nil {
				return nil, err
			}
			d := &tls.Dialer{Config: cfg}
			return d.DialContext(ctx, network, addr)
		}
	}
	hc := &http.Client{
		Transport: bearerTransport{token: token, next: tr},
		// The exporter's own timeout is not applied to a client it is
		// given.
		Timeout:       spanExportTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(strings.TrimSuffix(baseURL, "/")+coordapi.HistorySpansPath),
		otlptracehttp.WithHTTPClient(hc),
		otlptracehttp.WithTimeout(spanExportTimeout),
		otlptracehttp.WithCompression(otlptracehttp.NoCompression),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
		otlptracehttp.WithHeaders(map[string]string{}),
		// A CA file of the environment would set a TLS config, which the
		// SDK refuses with an http URL; the client above does the TLS.
		otlptracehttp.WithTLSClientConfig(nil),
		otlptracehttp.WithMaxRequestSize(coordapi.MaxSpansBody),
	)
}

// bearerTransport adds "Authorization: Bearer <token()>" to every request
// it sends through next; a token that cannot be read fails the request.
type bearerTransport struct {
	token func() (string, error)
	next  http.RoundTripper
}

func (b bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	tok, err := b.token()
	if err != nil {
		// A RoundTripper closes the body, even on an error.
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, fmt.Errorf("spanexport: reading token: %w", err)
	}
	// A RoundTripper does not change the request it is given; the clone
	// shares its body, which next closes.
	r2 := r.Clone(r.Context())
	r2.Header.Set("Authorization", "Bearer "+tok)
	return b.next.RoundTrip(r2)
}
