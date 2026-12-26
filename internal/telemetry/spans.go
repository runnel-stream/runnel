package telemetry

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"runnel.stream/runnel/internal/names"
)

// The batching of the history export (Options.History): tighter than the
// SDK's defaults (5 s, 512, 30 s), which the export to an OTLP endpoint
// keeps, so that a run's spans are in its history soon after they end and
// a slow history write does not hold up the next batch for long.
const (
	historyBatchTimeout  = time.Second
	historyMaxBatch      = 512
	historyExportTimeout = 5 * time.Second
)

// newSpansDropped is the counter of spans not kept in the run history
// (names.SpansDroppedMetric), on m.
func newSpansDropped(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(names.SpansDroppedMetric, metric.WithDescription(
		"spans of a run's trace not kept in the run history, by component (the process's service): "+
			"the history export failed for their batch, or the history's writer refused them"))
}

// spansDropped counts dropped spans in one series, labelled with the
// process's service.
type spansDropped struct {
	c     metric.Int64Counter
	attrs metric.AddOption
}

func newSpansDroppedSeries(m metric.Meter, service string) (spansDropped, error) {
	c, err := newSpansDropped(m)
	if err != nil {
		return spansDropped{}, err
	}
	d := spansDropped{c: c, attrs: metric.WithAttributeSet(attribute.NewSet(
		attribute.String(names.MetricLabelComponent, service)))}
	d.add(0) // the series exists from the start, at 0
	return d, nil
}

func (d spansDropped) add(n int) {
	if n < 0 {
		return
	}
	d.c.Add(context.Background(), int64(n), d.attrs)
}

// countingExporter is the history exporter, counting the spans of every
// batch it fails to export as dropped. Spans the batch processor's own
// queue lets go are not counted: the SDK gives no hook for them.
type countingExporter struct {
	sdktrace.SpanExporter
	dropped spansDropped
}

func (e countingExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	err := e.SpanExporter.ExportSpans(ctx, spans)
	if err != nil {
		e.dropped.add(len(spans))
	}
	return err
}

// errNoExporter is a Relay's answer before Set.
var errNoExporter = errors.New("telemetry: the history span exporter is not set yet")

// Relay is a span exporter that forwards to one given later (Set): the
// process gives Setup its history exporter before the exporter's target
// exists. Before Set, every batch is refused (and so counted as dropped
// by Setup's history export); after, batches go to the exporter set.
// Shutdown forwards once.
type Relay struct {
	mu   sync.Mutex
	e    sdktrace.SpanExporter
	shut bool
}

// NewRelay is a Relay with no exporter yet.
func NewRelay() *Relay { return &Relay{} }

// Set gives r the exporter it forwards to from now on. On a relay that is
// shut down already, e is shut down at once (with no deadline but its
// own) and never used.
func (r *Relay) Set(e sdktrace.SpanExporter) {
	r.mu.Lock()
	shut := r.shut
	if !shut {
		r.e = e
	}
	r.mu.Unlock()
	if shut && e != nil {
		_ = e.Shutdown(context.Background())
	}
}

func (r *Relay) exporter() (sdktrace.SpanExporter, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.e, r.shut
}

// ExportSpans forwards spans to the exporter set; an error before Set or
// after Shutdown.
func (r *Relay) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	e, shut := r.exporter()
	switch {
	case shut:
		return errors.New("telemetry: the history span relay is shut down")
	case e == nil:
		return errNoExporter
	}
	return e.ExportSpans(ctx, spans)
}

// Shutdown shuts down the exporter set, the first time only; nil when
// none was set.
func (r *Relay) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	if r.shut {
		r.mu.Unlock()
		return nil
	}
	r.shut = true
	e := r.e
	r.mu.Unlock()
	if e == nil {
		return nil
	}
	return e.Shutdown(ctx)
}

// DroppedSpans counts n spans not kept in the run history that the
// history export did not see fail, such as those the history's writer
// refused (names.SpansDroppedMetric).
func (p *Providers) DroppedSpans(n int) { p.dropped.add(n) }

// FlushSpans exports the spans that have ended and not been exported yet,
// to every destination at once, within ctx, and joins their errors; nil
// when no tracer provider was built. Not the provider's ForceFlush, which
// flushes one destination after the other: a stalled endpoint would use
// up the time the history's flush needs.
func (p *Providers) FlushSpans(ctx context.Context) error {
	return allAtOnce(ctx, p.sps, sdktrace.SpanProcessor.ForceFlush)
}

// allAtOnce calls do on every processor at the same time on ctx and joins
// the errors.
func allAtOnce(ctx context.Context, sps []sdktrace.SpanProcessor,
	do func(sdktrace.SpanProcessor, context.Context) error) error {
	errs := make(chan error, len(sps))
	for _, sp := range sps {
		go func() { errs <- do(sp, ctx) }()
	}
	var err error
	for range sps {
		err = errors.Join(err, <-errs)
	}
	return err
}
