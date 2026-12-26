package coordapi

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"runnel.stream/runnel/internal/history"
)

const protobufType = "application/x-protobuf"

// spanRequest is an OTLP request of one span of the run of traceID.
func spanRequest(t *testing.T) []byte {
	t.Helper()
	req := &colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
			TraceId: bytes.Repeat([]byte{0xab}, 16), SpanId: bytes.Repeat([]byte{0xcd}, 8), Name: "run",
			StartTimeUnixNano: 1, EndTimeUnixNano: 2,
			Attributes: []*commonpb.KeyValue{{Key: "namespace", Value: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{StringValue: "team-a"}}}},
		}}}},
	}}}
	b, err := proto.Marshal(req)
	require.NoError(t, err)
	return b
}

// postSpans posts body to the spans route with token (none when empty),
// the content type ctype and the encoding enc (none when empty).
func postSpans(t *testing.T, url, token, ctype, enc string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	if enc != "" {
		req.Header.Set("Content-Encoding", enc)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// TestSpansRoute: the operator's OTLP request is answered 200 with an
// empty protobuf answer and its spans go to the sink as the operator's;
// any other caller, content type, encoding, size or body is refused.
func TestSpansRoute(t *testing.T) {
	sink := &fakeSpans{}
	srv := httptest.NewServer(NewHistoryHandler(&fakeHistory{}, tokenUsers(testUsers), testCallers, sink))
	t.Cleanup(srv.Close)
	u := srv.URL + HistorySpansPath
	body := spanRequest(t)

	resp := postSpans(t, u, "op", protobufType, "", body)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, protobufType, resp.Header.Get("Content-Type"))
	answer, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, proto.Unmarshal(answer, &colltrace.ExportTraceServiceResponse{}))
	require.Empty(t, answer, "an empty ExportTraceServiceResponse")
	got := sink.got()
	require.Len(t, got, 1)
	require.Equal(t, history.SpanFromOperator, got[0].From)
	require.Equal(t, strings.Repeat("ab", 16), got[0].TraceID)
	require.Equal(t, "team-a", got[0].Attrs["namespace"])

	require.Equal(t, http.StatusForbidden, postSpans(t, u, "broker", protobufType, "", body).StatusCode)
	require.Equal(t, http.StatusUnauthorized, postSpans(t, u, "", protobufType, "", body).StatusCode)
	require.Equal(t, http.StatusServiceUnavailable, postSpans(t, u, "down", protobufType, "", body).StatusCode)
	require.Equal(t, http.StatusUnsupportedMediaType, postSpans(t, u, "op", "application/json", "", body).StatusCode)
	require.Equal(t, http.StatusUnsupportedMediaType, postSpans(t, u, "op", "", "", body).StatusCode)
	require.Equal(t, http.StatusUnsupportedMediaType, postSpans(t, u, "op", protobufType, "gzip", body).StatusCode)
	require.Equal(t, http.StatusOK, postSpans(t, u, "op", protobufType, "identity", body).StatusCode)
	require.Equal(t, http.StatusRequestEntityTooLarge,
		postSpans(t, u, "op", protobufType, "", make([]byte, MaxSpansBody+1)).StatusCode)
	require.Equal(t, http.StatusBadRequest, postSpans(t, u, "op", protobufType, "", []byte("garbage\xff\xff")).StatusCode)
	require.Equal(t, http.StatusMethodNotAllowed, get405(t, u))
	require.Len(t, sink.got(), 2, "only the two accepted requests")
}

// TestSpansRouteWithoutSink: with no sink the route is absent.
func TestSpansRouteWithoutSink(t *testing.T) {
	srv := httptest.NewServer(NewHistoryHandler(&fakeHistory{}, tokenUsers(testUsers), testCallers, nil))
	t.Cleanup(srv.Close)
	require.Equal(t, http.StatusNotFound,
		postSpans(t, srv.URL+HistorySpansPath, "op", protobufType, "", spanRequest(t)).StatusCode)
}

// countingReader counts the reads of its body.
type countingReader struct{ reads atomic.Int32 }

func (c *countingReader) Read([]byte) (int, error) {
	c.reads.Add(1)
	return 0, io.EOF
}

// TestSpansRouteAuthBeforeBody: a request refused for its caller or its
// headers is answered before its body is read.
func TestSpansRouteAuthBeforeBody(t *testing.T) {
	h := NewHistoryHandler(&fakeHistory{}, tokenUsers(testUsers), testCallers, &fakeSpans{})
	for name, tc := range map[string]struct {
		token, ctype string
		want         int
	}{
		"no token": {"", protobufType, http.StatusUnauthorized},
		"broker":   {"broker", protobufType, http.StatusForbidden},
		"json":     {"op", "application/json", http.StatusUnsupportedMediaType},
	} {
		body := &countingReader{}
		req := httptest.NewRequest(http.MethodPost, HistorySpansPath, body)
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		req.Header.Set("Content-Type", tc.ctype)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, tc.want, rec.Code, name)
		require.Zero(t, body.reads.Load(), "%s: body not read", name)
	}
}

// blockingBody blocks its first read until release is closed, telling
// started when it begins.
type blockingBody struct {
	started chan<- struct{}
	release <-chan struct{}
	r       io.Reader
	once    sync.Once
}

func (b *blockingBody) Read(p []byte) (int, error) {
	b.once.Do(func() {
		b.started <- struct{}{}
		<-b.release
	})
	return b.r.Read(p)
}

// TestSpansRouteInFlight: at most four spans requests are served at
// once; a fifth is 503 until one ends.
func TestSpansRouteInFlight(t *testing.T) {
	sink := &fakeSpans{}
	h := NewHistoryHandler(&fakeHistory{}, tokenUsers(testUsers), testCallers, sink)
	body := spanRequest(t)
	post := func(r io.Reader) int {
		req := httptest.NewRequest(http.MethodPost, HistorySpansPath, r)
		req.Header.Set("Authorization", "Bearer op")
		req.Header.Set("Content-Type", protobufType)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	started, release := make(chan struct{}), make(chan struct{})
	codes := make(chan int, maxSpansRequests)
	for range maxSpansRequests {
		go func() {
			codes <- post(&blockingBody{started: started, release: release, r: bytes.NewReader(body)})
		}()
		<-started
	}
	require.Equal(t, http.StatusServiceUnavailable, post(bytes.NewReader(body)), "a fifth at once")
	close(release)
	for range maxSpansRequests {
		require.Equal(t, http.StatusOK, <-codes)
	}
	require.Equal(t, http.StatusOK, post(bytes.NewReader(body)), "a slot is free again")
	require.Equal(t, 4, maxSpansRequests)
}

// spanList is a request of n spans of the run trace, the first of an
// invalid (all zero) trace id, each with attrs key-values.
func spanList(t *testing.T, n, attrs int) []byte {
	t.Helper()
	var kvs []*commonpb.KeyValue
	kvs = append(kvs, &commonpb.KeyValue{Key: "namespace", Value: &commonpb.AnyValue{
		Value: &commonpb.AnyValue_StringValue{StringValue: "team-a"}}})
	for i := 1; i < attrs; i++ {
		kvs = append(kvs, &commonpb.KeyValue{Key: fmt.Sprintf("k%d", i), Value: &commonpb.AnyValue{
			Value: &commonpb.AnyValue_IntValue{IntValue: int64(i)}}})
	}
	list := []*tracepb.Span{{TraceId: make([]byte, 16), SpanId: []byte{1, 2, 3, 4, 5, 6, 7, 8}}} // bad
	for i := 1; i < n; i++ {
		sid := []byte{1, 0, 0, 0, byte(i >> 24), byte(i >> 16), byte(i >> 8), byte(i)}
		list = append(list, &tracepb.Span{TraceId: bytes.Repeat([]byte{0xab}, 16), SpanId: sid,
			Name: "session", Attributes: kvs})
	}
	b, err := proto.Marshal(&colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: list}}}}})
	require.NoError(t, err)
	require.Less(t, len(b), MaxSpansBody)
	return b
}

// TestSpansRoutePerRequestLimit: a request of maxRequestSpans spans is
// kept, less those of invalid ids, which are counted as dropped; one of
// more spans is refused whole (413) before it is decoded, and the spans
// seen up to the one past the limit are counted as dropped.
func TestSpansRoutePerRequestLimit(t *testing.T) {
	sink := &fakeSpans{}
	srv := httptest.NewServer(NewHistoryHandler(&fakeHistory{}, tokenUsers(testUsers), testCallers, sink))
	t.Cleanup(srv.Close)
	u := srv.URL + HistorySpansPath
	require.Equal(t, http.StatusOK, postSpans(t, u, "op", protobufType, "", spanList(t, maxRequestSpans, 1)).StatusCode)
	require.Len(t, sink.got(), maxRequestSpans-1, "all 4096, less the bad one")
	require.Equal(t, 1, sink.droppedN(), "the bad one")

	require.Equal(t, http.StatusRequestEntityTooLarge,
		postSpans(t, u, "op", protobufType, "", spanList(t, maxRequestSpans+10, 1)).StatusCode)
	require.Len(t, sink.got(), maxRequestSpans-1, "nothing of the refused request")
	require.Equal(t, 1+maxRequestSpans+1, sink.droppedN(), "the spans seen up to the one past the limit")
	require.Equal(t, 4096, maxRequestSpans)
}

// TestSpansRouteNormalBatch: a batch as the operator's exporter sends it
// (512 spans of 10 attributes) is accepted.
func TestSpansRouteNormalBatch(t *testing.T) {
	sink := &fakeSpans{}
	srv := httptest.NewServer(NewHistoryHandler(&fakeHistory{}, tokenUsers(testUsers), testCallers, sink))
	t.Cleanup(srv.Close)
	require.Equal(t, http.StatusOK,
		postSpans(t, srv.URL+HistorySpansPath, "op", protobufType, "", spanList(t, 512, 10)).StatusCode)
	require.Len(t, sink.got(), 511)
	require.Len(t, sink.got()[0].Attrs, 10)
	require.Equal(t, 1, sink.droppedN())
}

// wrapField is inner as the length-delimited field num.
func wrapField(num protowire.Number, inner []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), inner)
}

// TestSpansRouteHostileBodies: bodies within 4 MiB whose decoded form
// would be far larger (2,000,000 empty spans, a span of 300,000 empty
// attributes, values nested past spans.MaxValueDepth) are refused 413
// without being decoded and counted as dropped (at least one); truncated
// wire data is 400. The handler's allocation for the 2,000,000 spans is
// that of reading the body.
func TestSpansRouteHostileBodies(t *testing.T) {
	sink := &fakeSpans{}
	h := NewHistoryHandler(&fakeHistory{}, tokenUsers(testUsers), testCallers, sink)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	u := srv.URL + HistorySpansPath

	var spansB []byte
	for i := 0; i < 2_000_000; i++ {
		spansB = protowire.AppendTag(spansB, 2, protowire.BytesType)
		spansB = protowire.AppendVarint(spansB, 0)
	}
	manySpans := wrapField(1, wrapField(2, spansB))
	require.LessOrEqual(t, len(manySpans), MaxSpansBody)

	var attrsB []byte
	for i := 0; i < 300_000; i++ {
		attrsB = protowire.AppendTag(attrsB, 9, protowire.BytesType)
		attrsB = protowire.AppendVarint(attrsB, 0)
	}
	manyAttrs := wrapField(1, wrapField(2, wrapField(2, attrsB)))

	v := &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "x"}}
	for i := 1; i < 9; i++ {
		v = &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{v}}}}
	}
	deep, err := proto.Marshal(&colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{Attributes: []*commonpb.KeyValue{{Key: "n", Value: v}}}}}}}}})
	require.NoError(t, err)

	require.Equal(t, http.StatusRequestEntityTooLarge, postSpans(t, u, "op", protobufType, "", manySpans).StatusCode)
	require.Equal(t, maxRequestSpans+1, sink.droppedN())
	require.Equal(t, http.StatusRequestEntityTooLarge, postSpans(t, u, "op", protobufType, "", manyAttrs).StatusCode)
	require.Equal(t, maxRequestSpans+2, sink.droppedN())
	require.Equal(t, http.StatusRequestEntityTooLarge, postSpans(t, u, "op", protobufType, "", deep).StatusCode)
	require.Equal(t, maxRequestSpans+3, sink.droppedN())
	good := spanRequest(t)
	require.Equal(t, http.StatusBadRequest, postSpans(t, u, "op", protobufType, "", good[:len(good)-2]).StatusCode)
	require.Equal(t, maxRequestSpans+3, sink.droppedN(), "a malformed body is not counted")
	require.Empty(t, sink.got())

	// The handler called directly: its allocation for the hostile body is
	// that of reading the body (io.ReadAll's growth to 4 MiB allocates
	// some 21 MiB in all, most of it garbage at once), not the 600 MiB
	// decoding it took.
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, HistorySpansPath, bytes.NewReader(manySpans))
	req.Header.Set("Authorization", "Bearer op")
	req.Header.Set("Content-Type", protobufType)
	h.ServeHTTP(rec, req)
	runtime.ReadMemStats(&after)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("handler allocated %d bytes for a %d-byte hostile body", alloc, len(manySpans))
	require.Less(t, alloc, uint64(32<<20))
}
