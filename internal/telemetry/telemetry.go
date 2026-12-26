// Package telemetry owns the OpenTelemetry SDK and its exporters: it builds
// the meter and tracer a process instruments itself with. Metrics are served
// in Prometheus text format, from a registry of the package's own (its
// Handler) or from one the caller gives, such as controller-runtime's. When
// OTEL_EXPORTER_OTLP_ENDPOINT is set, metrics and traces are also pushed to
// it by OTLP over HTTP. Spans also go to the run history when the caller
// gives a history exporter (Options.History), with or without an endpoint.
// With neither, nothing is pushed and the tracer is a no-op. Instrumented
// packages import only the OpenTelemetry API, and
// internal/tracing for the spans of a run's trace, whose ids the tracer's
// provider takes from tracing.Emit.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/otlptranslator"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// EnvOTLPEndpoint is the standard variable whose value, the base URL of an
// OTLP/HTTP receiver, turns the push on; metrics go to /v1/metrics and
// traces to /v1/traces under it.
const EnvOTLPEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"

// Paths of the OTLP/HTTP signals under EnvOTLPEndpoint.
const (
	otlpMetricsPath = "/v1/metrics"
	otlpTracesPath  = "/v1/traces"
)

// PromTranslation is how the Prometheus endpoint names an instrument:
// underscores for other characters, and the unit and _total suffixes
// (runnel_stream_received with unit By, a counter, is
// runnel_stream_received_bytes_total). The operations guide's test names the
// registered instruments with it. It is otlptranslator's
// UnderscoreEscapingWithSuffixes, which the library declares a variable;
// spelled out here so it cannot be changed (TestPromTranslation).
const PromTranslation otlptranslator.TranslationStrategyOption = "UnderscoreEscapingWithSuffixes"

// attrServiceName is the resource attribute that names the process.
const attrServiceName = "service.name"

// Options configures Setup.
type Options struct {
	Service    string                // "runnel-coordinator" | "runnel-operator"
	Registerer prometheus.Registerer // nil: a registry of its own
	// TraceRatio is the fraction of traces sampled when traces are
	// exported (to the endpoint, the history or both), decided by the
	// trace id alone, so that every process samples the same traces (a
	// run's trace id is its UID: tracing.RunTraceID).
	TraceRatio float64
	Getenv     func(string) string // nil: os.Getenv
	// SeriesLimit is the most series one instrument holds; measurements of
	// further attribute sets go to its single overflow series
	// (otel_metric_overflow="true"). 0: DefaultSeriesLimit.
	SeriesLimit int
	// History is where spans are kept in the run history, beside the
	// endpoint's export, with batching of its own (historyBatchTimeout,
	// historyMaxBatch, historyExportTimeout); the spans of a batch it
	// fails to export are counted in names.SpansDroppedMetric. nil: no
	// history export.
	History sdktrace.SpanExporter
}

// DefaultSeriesLimit is the SeriesLimit 0 stands for, the SDK's own
// default.
const DefaultSeriesLimit = 2000

func (o Options) seriesLimit() int {
	if o.SeriesLimit <= 0 {
		return DefaultSeriesLimit
	}
	return o.SeriesLimit
}

// Providers are what Setup built.
type Providers struct {
	Meter metric.Meter // on the scope Options.Service, for process-level instruments
	// MeterProvider gives meters of other scopes, such as one per namespace
	// (internal/nsmeter).
	MeterProvider metric.MeterProvider
	Tracer        trace.Tracer // a no-op tracer when neither an OTLP endpoint nor History is configured
	Handler       http.Handler // Prometheus text format; nil when Registerer was given
	// Shutdown exports what is pending (to the endpoint and the history)
	// and stops the providers, all at once, within the context given.
	Shutdown func(context.Context) error

	tp      *sdktrace.TracerProvider // nil: spans are exported nowhere
	sps     []sdktrace.SpanProcessor // tp's, one per destination
	dropped spansDropped
}

// Setup builds the providers. OTLP push (metrics and traces, over HTTP) is
// on only when OTEL_EXPORTER_OTLP_ENDPOINT is set; the tracer provider is
// built when it is or Options.History is given, with a batch span
// processor per destination.
func Setup(ctx context.Context, o Options) (*Providers, error) {
	getenv := o.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	p := &Providers{}
	reg := o.Registerer
	if reg == nil {
		own := prometheus.NewRegistry()
		// The runtime and process series a Prometheus client usually has;
		// a given registry (controller-runtime's) has its own.
		if err := own.Register(collectors.NewGoCollector()); err != nil {
			return nil, fmt.Errorf("telemetry: %w", err)
		}
		if err := own.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})); err != nil {
			return nil, fmt.Errorf("telemetry: %w", err)
		}
		reg = own
		p.Handler = promhttp.HandlerFor(own, promhttp.HandlerOpts{Registry: own})
	}
	prom, err := otelprom.New(
		otelprom.WithRegisterer(reg),
		otelprom.WithTranslationStrategy(PromTranslation),
		// Series keep their scope labels (otel_scope_name, ...): one metric
		// is exported from several scopes (a meter per namespace), and
		// without them two scopes' overflow series would be one series twice,
		// which fails the whole scrape.
		otelprom.WithoutTargetInfo(),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: prometheus exporter: %w", err)
	}
	res := resource.NewSchemaless(attribute.String(attrServiceName, o.Service))
	mopts := []sdkmetric.Option{sdkmetric.WithResource(res), sdkmetric.WithReader(prom),
		sdkmetric.WithCardinalityLimit(o.seriesLimit())}

	endpoint := strings.TrimRight(getenv(EnvOTLPEndpoint), "/")
	var sps []sdktrace.SpanProcessor
	if endpoint != "" {
		mexp, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(endpoint+otlpMetricsPath))
		if err != nil {
			return nil, fmt.Errorf("telemetry: otlp metrics: %w", err)
		}
		mopts = append(mopts, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(mexp)))
		texp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint+otlpTracesPath))
		if err != nil {
			return nil, fmt.Errorf("telemetry: otlp traces: %w", err)
		}
		sps = append(sps, sdktrace.NewBatchSpanProcessor(texp)) // the SDK's defaults
	}
	mp := sdkmetric.NewMeterProvider(mopts...)
	p.Meter = mp.Meter(o.Service)
	p.MeterProvider = mp
	// Every process has the counter, at 0 without a history export.
	if p.dropped, err = newSpansDroppedSeries(p.Meter, o.Service); err != nil {
		return nil, fmt.Errorf("telemetry: %w", err)
	}
	if o.History != nil {
		sps = append(sps, sdktrace.NewBatchSpanProcessor(countingExporter{o.History, p.dropped},
			sdktrace.WithBatchTimeout(historyBatchTimeout),
			sdktrace.WithMaxExportBatchSize(historyMaxBatch),
			sdktrace.WithExportTimeout(historyExportTimeout)))
	}
	var tp *sdktrace.TracerProvider
	if len(sps) > 0 {
		topts := []sdktrace.TracerProviderOption{
			sdktrace.WithResource(res),
			// By the trace id alone, not by a parent's flags: a span
			// tracing.Emit exports names a parent another process may have
			// exported, and every process samples the same runs.
			sdktrace.WithSampler(newRatioSampler(o.TraceRatio)),
			sdktrace.WithIDGenerator(newIDGenerator()),
		}
		for _, sp := range sps {
			topts = append(topts, sdktrace.WithSpanProcessor(sp))
		}
		tp = sdktrace.NewTracerProvider(topts...)
	}
	if tp != nil {
		p.Tracer = tp.Tracer(o.Service)
	} else {
		p.Tracer = noop.NewTracerProvider().Tracer(o.Service)
	}
	p.tp, p.sps = tp, sps
	p.Shutdown = func(ctx context.Context) error {
		// At once, on the one context: a stalled metrics push must not use
		// up the time the pending spans need, nor a stalled push to the
		// endpoint the time the history's spans need (the provider would
		// shut its processors down one after the other).
		merr := make(chan error, 1)
		go func() { merr <- mp.Shutdown(ctx) }()
		err := allAtOnce(ctx, sps, sdktrace.SpanProcessor.Shutdown)
		err = errors.Join(<-merr, err)
		if tp != nil {
			// Its processors are stopped already; this marks it shut down.
			err = errors.Join(err, tp.Shutdown(ctx))
		}
		return err
	}
	return p, nil
}

// ExportedTracer is Tracer when spans are exported (an OTLP endpoint or
// History is configured), and nil otherwise, so that a caller builds no
// span that would be thrown away.
func (p *Providers) ExportedTracer() trace.Tracer {
	if p.tp == nil {
		return nil
	}
	return p.Tracer
}
