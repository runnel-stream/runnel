package telemetry_test

import (
	"bufio"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/otlptranslator"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"runnel.stream/runnel/internal/broker"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/operator"
	"runnel.stream/runnel/internal/telemetry"
)

// guidePath is the operations guide, whose section guideSection lists
// every metric of the coordinator, the operator and the broker, one per
// table row;
// readmePath is the deployment README, whose metric rows must name
// registered metrics of the kind they say.
const (
	guidePath    = "../../docs/guide/operations.md"
	guideSection = "## Metrics reference"
	readmePath   = "../../deploy/README.md"
)

// instrument is what an instrument was created with.
type instrument struct {
	name, unit string
	kind       otlptranslator.MetricType
}

// recorder is a MeterProvider whose meters record every instrument created
// on them, of every scope, and otherwise do nothing.
type recorder struct {
	noop.MeterProvider
	mu   sync.Mutex
	seen []instrument
}

func (r *recorder) Meter(string, ...metric.MeterOption) metric.Meter {
	return &recMeter{Meter: noop.Meter{}, r: r}
}

func (r *recorder) add(name, unit string, kind otlptranslator.MetricType) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, instrument{name, unit, kind})
}

type recMeter struct {
	noop.Meter
	r *recorder
}

const (
	sum   = otlptranslator.MetricTypeMonotonicCounter
	upDn  = otlptranslator.MetricTypeNonMonotonicCounter
	gauge = otlptranslator.MetricTypeGauge
	hist  = otlptranslator.MetricTypeHistogram
)

func (m *recMeter) Int64Counter(n string, o ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	m.r.add(n, metric.NewInt64CounterConfig(o...).Unit(), sum)
	return m.Meter.Int64Counter(n, o...)
}

func (m *recMeter) Int64UpDownCounter(n string, o ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	m.r.add(n, metric.NewInt64UpDownCounterConfig(o...).Unit(), upDn)
	return m.Meter.Int64UpDownCounter(n, o...)
}

func (m *recMeter) Int64Histogram(n string, o ...metric.Int64HistogramOption) (metric.Int64Histogram, error) {
	m.r.add(n, metric.NewInt64HistogramConfig(o...).Unit(), hist)
	return m.Meter.Int64Histogram(n, o...)
}

func (m *recMeter) Int64Gauge(n string, o ...metric.Int64GaugeOption) (metric.Int64Gauge, error) {
	m.r.add(n, metric.NewInt64GaugeConfig(o...).Unit(), gauge)
	return m.Meter.Int64Gauge(n, o...)
}

func (m *recMeter) Int64ObservableCounter(n string, o ...metric.Int64ObservableCounterOption) (metric.Int64ObservableCounter, error) {
	m.r.add(n, metric.NewInt64ObservableCounterConfig(o...).Unit(), sum)
	return m.Meter.Int64ObservableCounter(n, o...)
}

func (m *recMeter) Int64ObservableUpDownCounter(n string, o ...metric.Int64ObservableUpDownCounterOption) (metric.Int64ObservableUpDownCounter, error) {
	m.r.add(n, metric.NewInt64ObservableUpDownCounterConfig(o...).Unit(), upDn)
	return m.Meter.Int64ObservableUpDownCounter(n, o...)
}

func (m *recMeter) Int64ObservableGauge(n string, o ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	m.r.add(n, metric.NewInt64ObservableGaugeConfig(o...).Unit(), gauge)
	return m.Meter.Int64ObservableGauge(n, o...)
}

func (m *recMeter) Float64Counter(n string, o ...metric.Float64CounterOption) (metric.Float64Counter, error) {
	m.r.add(n, metric.NewFloat64CounterConfig(o...).Unit(), sum)
	return m.Meter.Float64Counter(n, o...)
}

func (m *recMeter) Float64UpDownCounter(n string, o ...metric.Float64UpDownCounterOption) (metric.Float64UpDownCounter, error) {
	m.r.add(n, metric.NewFloat64UpDownCounterConfig(o...).Unit(), upDn)
	return m.Meter.Float64UpDownCounter(n, o...)
}

func (m *recMeter) Float64Histogram(n string, o ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	m.r.add(n, metric.NewFloat64HistogramConfig(o...).Unit(), hist)
	return m.Meter.Float64Histogram(n, o...)
}

func (m *recMeter) Float64Gauge(n string, o ...metric.Float64GaugeOption) (metric.Float64Gauge, error) {
	m.r.add(n, metric.NewFloat64GaugeConfig(o...).Unit(), gauge)
	return m.Meter.Float64Gauge(n, o...)
}

func (m *recMeter) Float64ObservableCounter(n string, o ...metric.Float64ObservableCounterOption) (metric.Float64ObservableCounter, error) {
	m.r.add(n, metric.NewFloat64ObservableCounterConfig(o...).Unit(), sum)
	return m.Meter.Float64ObservableCounter(n, o...)
}

func (m *recMeter) Float64ObservableUpDownCounter(n string, o ...metric.Float64ObservableUpDownCounterOption) (metric.Float64ObservableUpDownCounter, error) {
	m.r.add(n, metric.NewFloat64ObservableUpDownCounterConfig(o...).Unit(), upDn)
	return m.Meter.Float64ObservableUpDownCounter(n, o...)
}

func (m *recMeter) Float64ObservableGauge(n string, o ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	m.r.add(n, metric.NewFloat64ObservableGaugeConfig(o...).Unit(), gauge)
	return m.Meter.Float64ObservableGauge(n, o...)
}

// kindWord is the word the guide's Kind column uses for an instrument kind.
var kindWord = map[otlptranslator.MetricType]string{sum: "counter", upDn: "updown counter", gauge: "gauge", hist: "histogram"}

// registeredMetrics returns the Prometheus names of every instrument the
// coordinator, the operator and the broker create, process instruments and
// those of a namespace alike, and the one telemetry.Setup creates in each, as the Prometheus endpoint (Setup) names them, with the
// word for their kind.
func registeredMetrics(t *testing.T) map[string]string {
	t.Helper()
	r := &recorder{}
	cm, err := coord.NewMetrics(r, false)
	require.NoError(t, err)
	cm.Namespace("ns")
	om, err := operator.NewMetrics(r)
	require.NoError(t, err)
	om.Namespace("ns")
	_ = broker.New(broker.Config{MeterProvider: r}) // registers its counter
	_, err = broker.NewMintSender(nil, nil, r)      // and the count of mint audits dropped
	require.NoError(t, err)
	_, err = telemetry.NewSpansDropped(r.Meter("")) // every process's (telemetry.Setup)
	require.NoError(t, err)
	namer := otlptranslator.NewMetricNamer("", telemetry.PromTranslation)
	out := map[string]string{}
	for _, in := range r.seen {
		n, err := namer.Build(otlptranslator.Metric{Name: in.name, Unit: in.unit, Type: in.kind})
		require.NoError(t, err)
		if k, ok := out[n]; ok {
			require.Equal(t, k, kindWord[in.kind], "%s registered with two kinds", n)
		}
		out[n] = kindWord[in.kind]
	}
	return out
}

// metricRow is a table row whose first cell is one backquoted metric name
// and whose second is its kind.
var metricRow = regexp.MustCompile("^\\| `(runnel_[a-z0-9_]+)` \\| ([a-z ]+) \\|")

// tableMetrics returns name, kind and subsection (the "### " heading it is
// under, empty before any) of the metric rows of the file at path, within
// section (every row when section is empty), in the order listed; a name
// listed twice appears in twice.
func tableMetrics(t *testing.T, path, section string) (rows [][3]string) {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	in := section == ""
	sub := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "### ") {
			sub = line
		}
		switch {
		case section != "" && line == section:
			in = true
		case section != "" && in && strings.HasPrefix(line, "## "):
			in = false
		case in:
			if m := metricRow.FindStringSubmatch(line); m != nil {
				rows = append(rows, [3]string{m[1], m[2], sub})
			}
		}
	}
	require.NoError(t, sc.Err())
	return rows
}

// everyProcess are the metrics telemetry.Setup registers in every process,
// listed once in the subsection of each process (never twice in one).
var everyProcess = map[string]bool{"runnel_spans_dropped_total": true}

// TestOperationsGuideListsEveryMetric: the operations guide's metrics
// reference lists exactly the metrics the coordinator, the operator and
// the broker register, each once (one of every process's once per
// process) and with its kind: none is missing, none is listed
// that no longer exists. The metric rows of deploy/README.md name
// registered metrics with their kinds too.
func TestOperationsGuideListsEveryMetric(t *testing.T) {
	registered := registeredMetrics(t)
	require.NotEmpty(t, registered)
	rows := tableMetrics(t, guidePath, guideSection)
	listed := map[string]bool{}
	listedIn := map[[2]string]bool{} // name, subsection
	var missing, gone, twice, wrongKind []string
	for _, r := range rows {
		name, kind, sub := r[0], r[1], r[2]
		if listed[name] && (!everyProcess[name] || listedIn[[2]string{name, sub}]) {
			twice = append(twice, name)
		}
		listed[name] = true
		listedIn[[2]string{name, sub}] = true
		want, ok := registered[name]
		switch {
		case !ok:
			gone = append(gone, name)
		case want != kind:
			wrongKind = append(wrongKind, name+": listed "+kind+", registered "+want)
		}
	}
	for n := range registered {
		if !listed[n] {
			missing = append(missing, n)
		}
	}
	slices.Sort(missing)
	require.Empty(t, missing, "registered but not in %s (%s)", guidePath, guideSection)
	require.Empty(t, gone, "in %s (%s) but no longer registered", guidePath, guideSection)
	require.Empty(t, twice, "listed more than once in %s", guidePath)
	require.Empty(t, wrongKind, "kind in %s", guidePath)

	readme := tableMetrics(t, readmePath, "")
	require.NotEmpty(t, readme, "metric rows in %s", readmePath)
	for _, r := range readme {
		want, ok := registered[r[0]]
		require.True(t, ok, "%s lists %s, which is not registered", readmePath, r[0])
		require.Equal(t, want, r[1], "kind of %s in %s", r[0], readmePath)
	}
}

// metricToken is a metric name anywhere in a document's text: in prose,
// in an alert expression, in a code block.
var metricToken = regexp.MustCompile(`runnel_[a-z0-9_]+`)

// TestGuidesNameOnlyRegisteredMetrics: every runnel_… name anywhere in the
// operations guide and deploy/README.md (alert expressions and prose
// included, not only the metrics tables) is a registered metric, or one of
// the series a registered histogram is shown as (_bucket, _sum, _count). A
// family written with a wildcard (runnel_stream_*, runnel_batch*) is not a
// name and is skipped. Label names and values are not checked: an
// instrument does not declare its labels.
func TestGuidesNameOnlyRegisteredMetrics(t *testing.T) {
	registered := registeredMetrics(t)
	for _, path := range []string{guidePath, readmePath} {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		var unknown []string
		for _, loc := range metricToken.FindAllIndex(data, -1) {
			name := string(data[loc[0]:loc[1]])
			if loc[1] < len(data) && data[loc[1]] == '*' {
				continue // a family, not a name
			}
			base := name
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				if b, ok := strings.CutSuffix(name, suffix); ok && registered[b] == kindWord[hist] {
					base = b
				}
			}
			if _, ok := registered[base]; !ok && !slices.Contains(unknown, name) {
				unknown = append(unknown, name)
			}
		}
		require.Empty(t, unknown, "%s names metrics that are not registered", path)
	}
}
