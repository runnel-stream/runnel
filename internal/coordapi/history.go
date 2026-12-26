package coordapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history"
)

// The history routes. Any replica serves them: nothing about a run's
// owner matters to a create-only write into the bucket.
const (
	HistoryPrefix    = "/v1/history/"
	HistoryRunsPath  = HistoryPrefix + "runs"
	HistoryMintsPath = HistoryPrefix + "mints"
	HistoryCostPath  = HistoryPrefix + "cost"
	HistorySpansPath = HistoryPrefix + "spans"
)

// Body caps of the history routes. A full run record carries the
// pipeline's spec, the resolved nodes and the params: a few hundred KiB
// at most for a Run that fits in etcd (1.5 MiB). Cost points take the
// same cap.
const (
	maxRunRecordBody = 4 << 20
	maxMintsBody     = 1 << 20
	maxCostBody      = 4 << 20

	// MaxSpansBody is also the largest request the operator's span
	// exporter sends (spanexport.NewCoordinatorExporter).
	MaxSpansBody = 4 << 20
)

// historyWait bounds a history write, below the client's requestTimeout
// like evictWait.
const historyWait = evictWait

// HistoryWriter is where the history routes write (history.Writer).
type HistoryWriter interface {
	PutRun(ctx context.Context, r history.Record) error
	PutMints(ctx context.Context, mints []history.Mint) error
	PutCost(ctx context.Context, points []history.CostPoint) error
}

// Identify returns the user a bearer token belongs to
// (system:serviceaccount:<ns>:<name> for a service account). An error
// wrapping coord.ErrUnavailable means it could not tell.
type Identify func(ctx context.Context, token string) (user string, err error)

// HistoryCallers are the only users allowed on each history route.
type HistoryCallers struct {
	// Runs may post run records, spans and cost points: the operator.
	Runs string
	// Mints may post mint audits: the credential broker.
	Mints string
}

// NewHistoryHandler serves the history routes over hw:
//
//	POST /v1/history/runs  history.Record → 204 | 400 a body (at most
//	     4 MiB) that does not decode or a record that cannot make a key
//	POST /v1/history/mints []history.Mint → 204 | 400 a body (at most
//	     1 MiB) that does not decode or a mint without a time
//	POST /v1/history/cost  []history.CostPoint → 204 | 400 a body (at most
//	     4 MiB) that does not decode or a point without a time or with a
//	     line other than the four of package cost
//	POST /v1/history/spans an OTLP ExportTraceServiceRequest (protobuf) →
//	     200, see serveSpans (at most 4 at once, 4096 spans each); 404
//	     when spans is nil
//
// Every request must carry "Authorization: Bearer <token>" that identify
// accepts: a missing token or an identify error is 401, one wrapping
// coord.ErrUnavailable 503; a user other than callers.Runs (runs) or
// callers.Mints (mints) is 403; the spans and cost routes take
// callers.Runs. The caller is checked before the body is read. A failed
// write is 503.
// Unknown fields of a body are ignored, so that a newer sender is
// understood. No request is redirected to a run's owner: every replica
// writes.
func NewHistoryHandler(hw HistoryWriter, identify Identify, callers HistoryCallers, spans SpanSink) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+HistoryRunsPath, func(w http.ResponseWriter, r *http.Request) {
		if !allowedCaller(w, r, identify, callers.Runs) {
			return
		}
		var rec history.Record
		if !decodeBody(w, r, maxRunRecordBody, &rec) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), historyWait)
		defer cancel()
		writeAnswer(w, hw.PutRun(ctx, rec))
	})
	mux.HandleFunc("POST "+HistoryMintsPath, func(w http.ResponseWriter, r *http.Request) {
		if !allowedCaller(w, r, identify, callers.Mints) {
			return
		}
		var mints []history.Mint
		if !decodeBody(w, r, maxMintsBody, &mints) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), historyWait)
		defer cancel()
		writeAnswer(w, hw.PutMints(ctx, mints))
	})
	mux.HandleFunc("POST "+HistoryCostPath, func(w http.ResponseWriter, r *http.Request) {
		if !allowedCaller(w, r, identify, callers.Runs) {
			return
		}
		var points []history.CostPoint
		if !decodeBody(w, r, maxCostBody, &points) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), historyWait)
		defer cancel()
		writeAnswer(w, hw.PutCost(ctx, points))
	})
	if spans != nil {
		slots := make(chan struct{}, maxSpansRequests)
		mux.HandleFunc("POST "+HistorySpansPath, func(w http.ResponseWriter, r *http.Request) {
			if !allowedCaller(w, r, identify, callers.Runs) {
				return
			}
			serveSpans(w, r, spans, slots)
		})
	}
	return mux
}

// allowedCaller answers a request whose token is missing (401), not
// accepted (401, or 503 when identify wraps coord.ErrUnavailable) or of a
// user not in want (403), and reports whether the request may go on. An
// empty string in want matches nobody: it stands for a caller left unset.
func allowedCaller(w http.ResponseWriter, r *http.Request, identify Identify, want ...string) bool {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		unauthorized(w)
		return false
	}
	user, err := identify(r.Context(), tok)
	switch {
	case errors.Is(err, coord.ErrUnavailable):
		http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
		return false
	case err != nil:
		unauthorized(w)
		return false
	case user == "" || !slices.Contains(want, user):
		http.Error(w, "forbidden", http.StatusForbidden)
		return false
	}
	return true
}

// decodeBody decodes one JSON value of at most limit bytes into v,
// ignoring unknown fields, or answers 400 and reports false.
func decodeBody(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		http.Error(w, "reading body: "+err.Error(), http.StatusBadRequest)
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(v); err != nil {
		http.Error(w, "malformed body: "+err.Error(), http.StatusBadRequest)
		return false
	}
	if dec.More() {
		http.Error(w, "malformed body: data after the JSON value", http.StatusBadRequest)
		return false
	}
	return true
}

// writeAnswer answers a history write: 204, 400 for history.ErrInvalid,
// 503 for any other error.
func writeAnswer(w http.ResponseWriter, err error) {
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, history.ErrInvalid):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		http.Error(w, "history write failed: "+err.Error(), http.StatusServiceUnavailable)
	}
}
