// Package sink is an OTLP/HTTP receiver for tests: it accepts traces and
// metrics as protobuf, keeps what it received in memory and serves it as
// JSON. The otlpsink command serves it on a port; tests start it in
// process.
package sink

import (
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	collmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// Paths the Sink serves.
const (
	PathTraces      = "/v1/traces"
	PathMetrics     = "/v1/metrics"
	PathSpans       = "/spans"
	PathMetricNames = "/metrics/names"
)

// maxBody bounds one OTLP request.
const maxBody = 64 << 20

// DefaultMaxSpans is how many spans New keeps; older ones are dropped
// first. One run of a kind test makes at most a few hundred spans (its
// run, an attempt span per pod, a session span per HELLO) and a whole
// suite some thousands, so the trace a test has just made is always still
// kept, while a sink that lives across many suites stays bounded (a span
// takes well under 2 KiB here: about 100 MiB at most).
const DefaultMaxSpans = 50_000

// QueryTrace is the query parameter of PathSpans that selects one trace
// (its id in lowercase hex).
const QueryTrace = "trace"

// Span is a received span as /spans serves it. Ids are lowercase hex;
// ParentID is empty for a root.
type Span struct {
	TraceID    string         `json:"traceId"`
	SpanID     string         `json:"spanId"`
	ParentID   string         `json:"parentId"`
	Name       string         `json:"name"`
	Service    string         `json:"service"` // the resource's service.name
	Start      time.Time      `json:"start"`
	End        time.Time      `json:"end"`
	Attributes map[string]any `json:"attributes"`
	Events     []Event        `json:"events"`
	Failed     bool           `json:"failed"` // status error
}

// Event is a received span event.
type Event struct {
	Name       string         `json:"name"`
	Time       time.Time      `json:"time"`
	Attributes map[string]any `json:"attributes"`
}

// Sink receives OTLP/HTTP protobuf. The zero value is not usable; use New.
type Sink struct {
	mux      *http.ServeMux
	mu       sync.Mutex
	spans    []Span
	maxSpans int
	metrics  map[string]bool
}

// New returns an empty Sink that keeps the newest DefaultMaxSpans spans.
func New() *Sink { return NewWithLimit(DefaultMaxSpans) }

// NewWithLimit returns an empty Sink that keeps the newest maxSpans spans
// (at least 1).
func NewWithLimit(maxSpans int) *Sink {
	s := &Sink{mux: http.NewServeMux(), metrics: map[string]bool{}, maxSpans: max(maxSpans, 1)}
	s.mux.HandleFunc("POST "+PathTraces, s.traces)
	s.mux.HandleFunc("POST "+PathMetrics, s.metricsIn)
	s.mux.HandleFunc("GET "+PathSpans, func(w http.ResponseWriter, r *http.Request) {
		if id := r.URL.Query().Get(QueryTrace); id != "" {
			writeJSON(w, s.SpansOf(id))
			return
		}
		writeJSON(w, s.Spans())
	})
	s.mux.HandleFunc("GET "+PathMetricNames, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, s.MetricNames()) })
	return s
}

func (s *Sink) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// Spans returns the spans received so far, in the order received.
func (s *Sink) Spans() []Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Span{}, s.spans...)
}

// SpansOf returns the spans kept of the trace with id traceID (lowercase
// hex), in the order received.
func (s *Sink) SpansOf(traceID string) []Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []Span{}
	for _, sp := range s.spans {
		if sp.TraceID == traceID {
			out = append(out, sp)
		}
	}
	return out
}

// MetricNames returns the sorted names of the metrics received so far.
func (s *Sink) MetricNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.metrics))
	for n := range s.metrics {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

func (s *Sink) traces(w http.ResponseWriter, r *http.Request) {
	var req colltrace.ExportTraceServiceRequest
	if !decode(w, r, &req) {
		return
	}
	var got []Span
	for _, rs := range req.GetResourceSpans() {
		service := serviceName(rs.GetResource())
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				got = append(got, spanOf(sp, service))
			}
		}
	}
	s.mu.Lock()
	s.spans = append(s.spans, got...)
	if over := len(s.spans) - s.maxSpans; over > 0 {
		s.spans = slices.Delete(s.spans, 0, over)
	}
	s.mu.Unlock()
	reply(w, &colltrace.ExportTraceServiceResponse{})
}

func (s *Sink) metricsIn(w http.ResponseWriter, r *http.Request) {
	var req collmetrics.ExportMetricsServiceRequest
	if !decode(w, r, &req) {
		return
	}
	s.mu.Lock()
	for _, rm := range req.GetResourceMetrics() {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				s.metrics[m.GetName()] = true
			}
		}
	}
	s.mu.Unlock()
	reply(w, &collmetrics.ExportMetricsServiceResponse{})
}

// decode reads a protobuf request body, gzip or not, into m; on failure it
// answers 400 and returns false.
func decode(w http.ResponseWriter, r *http.Request, m proto.Message) bool {
	var body io.Reader = http.MaxBytesReader(w, r.Body, maxBody)
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return false
		}
		defer zr.Close()
		body = io.LimitReader(zr, maxBody)
	}
	b, err := io.ReadAll(body)
	if err == nil {
		err = proto.Unmarshal(b, m)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func reply(w http.ResponseWriter, m proto.Message) {
	b, err := proto.Marshal(m)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(b)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func serviceName(r *resourcepb.Resource) string {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == "service.name" {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

func spanOf(sp *tracepb.Span, service string) Span {
	out := Span{
		TraceID: hex.EncodeToString(sp.GetTraceId()), SpanID: hex.EncodeToString(sp.GetSpanId()),
		ParentID: hex.EncodeToString(sp.GetParentSpanId()), Name: sp.GetName(), Service: service,
		Start: unixNano(sp.GetStartTimeUnixNano()), End: unixNano(sp.GetEndTimeUnixNano()),
		Attributes: attrs(sp.GetAttributes()), Events: []Event{},
		Failed: sp.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR,
	}
	for _, e := range sp.GetEvents() {
		out.Events = append(out.Events, Event{Name: e.GetName(), Time: unixNano(e.GetTimeUnixNano()), Attributes: attrs(e.GetAttributes())})
	}
	return out
}

func unixNano(n uint64) time.Time { return time.Unix(0, int64(n)).UTC() }

func attrs(kvs []*commonpb.KeyValue) map[string]any {
	out := map[string]any{}
	for _, kv := range kvs {
		out[kv.GetKey()] = value(kv.GetValue())
	}
	return out
}

func value(v *commonpb.AnyValue) any {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue
	case *commonpb.AnyValue_IntValue:
		return x.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return x.DoubleValue
	case *commonpb.AnyValue_ArrayValue:
		var out []any
		for _, e := range x.ArrayValue.GetValues() {
			out = append(out, value(e))
		}
		return out
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(x.BytesValue)
	}
	return nil
}
