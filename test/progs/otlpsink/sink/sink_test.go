package sink

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// post sends one export of spans, each of trace trace[i] and span id i+1.
func post(t *testing.T, s *Sink, traces ...byte) {
	t.Helper()
	var spans []*tracepb.Span
	for i, tr := range traces {
		tid := make([]byte, 16)
		tid[15] = tr
		sid := make([]byte, 8)
		sid[7] = byte(i + 1)
		spans = append(spans, &tracepb.Span{TraceId: tid, SpanId: sid, Name: "s"})
	}
	b, err := proto.Marshal(&colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}},
	}}})
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, PathTraces, bytes.NewReader(b)))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

// get is GET path's spans.
func get(t *testing.T, s *Sink, path string) []Span {
	t.Helper()
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var out []Span
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	return out
}

func traceHex(b byte) string {
	id := make([]byte, 16)
	id[15] = b
	return hex.EncodeToString(id)
}

// TestSpansFilteredByTrace: /spans?trace=<id> returns only that trace's
// spans, in order; /spans without it returns all.
func TestSpansFilteredByTrace(t *testing.T) {
	s := New()
	post(t, s, 1, 2, 1, 3)
	require.Len(t, get(t, s, PathSpans), 4)
	one := get(t, s, PathSpans+"?"+QueryTrace+"="+traceHex(1))
	require.Len(t, one, 2)
	for _, sp := range one {
		require.Equal(t, traceHex(1), sp.TraceID)
	}
	require.Equal(t, "0000000000000001", one[0].SpanID)
	require.Equal(t, "0000000000000003", one[1].SpanID)
	require.Empty(t, get(t, s, PathSpans+"?"+QueryTrace+"="+traceHex(9)))
}

// TestSpansBounded: a sink keeps only its newest maxSpans spans, dropping
// the oldest first, across exports.
func TestSpansBounded(t *testing.T) {
	s := NewWithLimit(3)
	post(t, s, 1, 1)
	post(t, s, 2, 2, 3)
	got := s.Spans()
	require.Len(t, got, 3)
	require.Equal(t, []string{traceHex(2), traceHex(2), traceHex(3)}, []string{got[0].TraceID, got[1].TraceID, got[2].TraceID})
	require.Empty(t, s.SpansOf(traceHex(1)))
	require.Equal(t, 50_000, New().maxSpans)
}
