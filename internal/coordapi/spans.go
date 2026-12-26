package coordapi

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/spans"
)

// SpanSink takes the spans the spans route receives without blocking on
// the store, and counts those the route drops itself:
// *history.SpanWriter.
type SpanSink interface {
	Put(spans []history.Span)
	Dropped(n int)
}

// protobufContentType is the content type of OTLP/HTTP in protobuf.
const protobufContentType = "application/x-protobuf"

// maxSpansRequests bounds the spans requests served at once, and
// maxRequestSpans the spans of one request: with the 4 MiB body cap and
// the element budget of spans.Budget they bound what a caller holding the
// operator's token makes the coordinator hold.
const (
	maxSpansRequests = 4
	maxRequestSpans  = spans.MaxRequestSpans
)

// serveSpans answers a spans request of a caller already allowed: a
// Content-Type other than application/x-protobuf, or a Content-Encoding
// other than identity, is 415; past those checks a request finding
// maxSpansRequests others in progress (slots) is 503; a body over 4 MiB
// is 413; a body that is not an ExportTraceServiceRequest 400. Before it
// is decoded the body is walked on the wire (spans.Budget): one of more
// than maxRequestSpans spans, more than spans.MaxRequestElements elements
// or AnyValues nested deeper than spans.MaxValueDepth is 413, its spans
// seen so far (at least one) counted by sink.Dropped, and wire data the
// walk finds malformed is 400. Otherwise its spans, converted by
// spans.FromOTLP as the operator's, go to sink, which does not wait on
// the bucket, and the answer is 200 with an empty
// ExportTraceServiceResponse. The spans FromOTLP skips for their ids are
// counted by sink.Dropped; a span the sink cannot keep (of no run, past a
// run's limit) is dropped and counted by the sink. Neither is reported
// back.
func serveSpans(w http.ResponseWriter, r *http.Request, sink SpanSink, slots chan struct{}) {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != protobufContentType {
		http.Error(w, "content type must be "+protobufContentType, http.StatusUnsupportedMediaType)
		return
	}
	if enc := r.Header.Get("Content-Encoding"); enc != "" && !strings.EqualFold(enc, "identity") {
		http.Error(w, "content encoding not supported", http.StatusUnsupportedMediaType)
		return
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		http.Error(w, "too many spans requests at once", http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxSpansBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "reading body: "+err.Error(), http.StatusBadRequest)
		return
	}
	// Decoding allocates some hundred bytes for every span, key-value or
	// list entry however short on the wire, so the request is sized on the
	// wire first: past its budget it is refused whole, undecoded.
	if seen, err := spans.Budget(body, maxRequestSpans, spans.MaxRequestElements); err != nil {
		if errors.Is(err, spans.ErrOverBudget) {
			sink.Dropped(max(seen, 1))
			http.Error(w, "request over budget: more than "+strconv.Itoa(maxRequestSpans)+" spans, "+
				strconv.Itoa(spans.MaxRequestElements)+" elements or values nested deeper than "+
				strconv.Itoa(spans.MaxValueDepth), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "malformed body: "+err.Error(), http.StatusBadRequest)
		return
	}
	// The decoded request copies what it keeps: past this point the body,
	// and past FromOTLP the request, are no longer live.
	req := &colltrace.ExportTraceServiceRequest{}
	if err := proto.Unmarshal(body, req); err != nil {
		http.Error(w, "malformed body: "+err.Error(), http.StatusBadRequest)
		return
	}
	body = nil
	total := spans.Count(req)
	out := spans.FromOTLP(req, history.SpanFromOperator, maxRequestSpans)
	req = nil
	if len(out) > 0 {
		sink.Put(out)
	}
	if n := total - len(out); n > 0 {
		sink.Dropped(n)
	}
	answer, err := proto.Marshal(&colltrace.ExportTraceServiceResponse{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", protobufContentType)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(answer)
}
