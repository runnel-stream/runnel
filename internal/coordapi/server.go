package coordapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"runnel.stream/runnel/internal/coord"
)

// evictWait bounds how long a DELETE waits for the eviction. It is shorter
// than the client's requestTimeout, so the 503 reaches the client before
// the client gives up on the request.
const evictWait = 8 * time.Second

// chargeWait bounds how long a replica failure waits for its record to be
// stored, below the client's requestTimeout like evictWait.
const chargeWait = evictWait

// maxFailureBody caps the body of a replica failure.
const maxFailureBody = 16 << 10

// maxReleaseBody caps the body of a release (a coord.Ended).
const maxReleaseBody = 16 << 10

// runPath is the route of one run; client and server both build it here.
// The client passes path-escaped values, the server pattern wildcards.
func runPath(namespace, runUID string) string {
	return "/v1/namespaces/" + namespace + "/runs/" + runUID
}

// failuresPath is the route of a node's replica failures, built like
// runPath.
func failuresPath(namespace, runUID, node string) string {
	return runPath(namespace, runUID) + "/nodes/" + node + "/replica-failures"
}

// Owner tells which replica owns a run: the API address of the owner and
// whether that is this replica; ok is false while the membership is not
// known yet.
type Owner func(namespace, runUID string) (apiAddr string, self, ok bool)

// NewHandler serves the API over b:
//
//	GET    /v1/namespaces/{ns}/runs/{uid} → 200 RunStatus | 404 when not held,
//	       with a RunStatus of Waiting alone when it waits for room
//	DELETE /v1/namespaces/{ns}/runs/{uid} [coord.Ended] → 204 | 400 a
//	       body (at most 16 KiB) that does not decode or is refused | 503
//	       when the run is not gone and its ended object not written within
//	       8 s or before the request ends. Without a body the run is only
//	       dropped from memory, as an operator of the previous version
//	       asks; with one, the run's ended object is written once it is
//	       dropped (coord.Server.Release). Unknown fields of the body are
//	       ignored, so that a newer operator is understood.
//	POST   /v1/namespaces/{ns}/runs/{uid}/nodes/{node}/replica-failures
//	       ReplicaFailure → 200 ReplicaFailed | 400 a malformed body (at
//	       most 16 KiB) or invalid values | 404 a run the topology does not
//	       know, a node not in it, or a node that is not parallel | 409 the
//	       replica is still connected | 503 the topology cannot tell
//	       whether the run exists (the Kubernetes topology answers so for
//	       an unknown run), the server is shutting down, the record is not
//	       stored within 8 s, or the store is unavailable. Unlike GET and
//	       DELETE, which answer only from memory, this route loads the run.
//
// Every request must carry "Authorization: Bearer <token>" that authz
// accepts (Authenticated): a missing token or an authz error is 401,
// except an authz error wrapping coord.ErrUnavailable, which is 503. For a
// run another replica owns, both routes answer 307 to the same request URI
// at the owner's API address, with the scheme of the request; while the
// membership is not known they answer 503. A nil owner: this replica owns every run.
func NewHandler(b Backend, authz func(ctx context.Context, token string) error, owner Owner) http.Handler {
	route := runPath("{ns}", "{uid}")
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+route, func(w http.ResponseWriter, r *http.Request) {
		serveRunStatus(w, r, b, owner)
	})
	mux.HandleFunc("DELETE "+route, func(w http.ResponseWriter, r *http.Request) {
		// The body is read first, so a redirect or an error never leaves
		// it unread.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxReleaseBody))
		if err != nil {
			http.Error(w, "reading body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if redirected(w, r, owner) {
			return
		}
		var e *coord.Ended
		if len(bytes.TrimSpace(body)) > 0 {
			e = new(coord.Ended)
			if err := json.Unmarshal(body, e); err != nil {
				http.Error(w, "malformed body: "+err.Error(), http.StatusBadRequest)
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), evictWait)
		defer cancel()
		if err := b.Release(ctx, r.PathValue("ns"), r.PathValue("uid"), e); err != nil {
			if errors.Is(err, coord.ErrInvalid) {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			http.Error(w, "release unfinished: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST "+failuresPath("{ns}", "{uid}", "{node}"), func(w http.ResponseWriter, r *http.Request) {
		// The body is read first, so a redirect or an error never leaves
		// it unread.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxFailureBody))
		if err != nil {
			http.Error(w, "reading body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if redirected(w, r, owner) {
			return
		}
		var f ReplicaFailure
		if err := decodeStrict(body, &f); err != nil {
			http.Error(w, "malformed body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if f.Slot < 0 || f.Attempt < 1 {
			http.Error(w, "slot must be at least 0 and attempt at least 1", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), chargeWait)
		defer cancel()
		charged, err := b.ReplicaFailed(ctx, r.PathValue("ns"), r.PathValue("uid"), r.PathValue("node"),
			f.Slot, f.Attempt, f.ExitCode, f.Message, f.Start)
		if err != nil {
			http.Error(w, err.Error(), failureCode(err))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ReplicaFailed{Charged: charged})
	})
	return Authenticated(authz, mux)
}

// Authenticated serves h only to a request carrying "Authorization: Bearer
// <token>" that authz accepts: a missing token or an authz error is 401
// (with WWW-Authenticate: Bearer), except an authz error wrapping
// coord.ErrUnavailable, which is 503. It is the check of NewHandler, for
// every handler the operator alone may call.
func Authenticated(authz func(ctx context.Context, token string) error, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || tok == "" {
			unauthorized(w)
			return
		}
		if err := authz(r.Context(), tok); err != nil {
			if errors.Is(err, coord.ErrUnavailable) {
				http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
				return
			}
			unauthorized(w)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// serveRunStatus answers a GET of a run's status, the body of both the
// status route and the progress route: 307 or 503 as redirected does, 404
// when b does not hold the run (with a body when it waits for room), else 200 with its RunStatus as JSON.
func serveRunStatus(w http.ResponseWriter, r *http.Request, b Backend, owner Owner) {
	if redirected(w, r, owner) {
		return
	}
	nodes, ok := b.RunStatus(r.PathValue("ns"), r.PathValue("uid"))
	if !ok {
		if why := b.RunWaiting(r.PathValue("ns"), r.PathValue("uid")); why != "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(RunStatus{Waiting: why})
			return
		}
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(runStatusOf(nodes))
}

// redirected answers a request for a run this replica does not own, 307 to
// the owner or 503 while the membership is not known, and reports whether
// it did.
func redirected(w http.ResponseWriter, r *http.Request, owner Owner) bool {
	if owner == nil {
		return false
	}
	addr, self, ok := owner(r.PathValue("ns"), r.PathValue("uid"))
	switch {
	case !ok:
		http.Error(w, "membership not known yet", http.StatusServiceUnavailable)
		return true
	case self:
		return false
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	w.Header().Set("Location", scheme+"://"+addr+r.URL.RequestURI())
	w.WriteHeader(http.StatusTemporaryRedirect)
	return true
}

// decodeStrict decodes exactly one JSON value without unknown fields.
func decodeStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("data after the JSON value")
	}
	return nil
}

// failureCode is the status of a ReplicaFailed error.
func failureCode(err error) int {
	switch {
	case errors.Is(err, coord.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, coord.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, coord.ErrReplicaConnected):
		return http.StatusConflict
	case errors.Is(err, coord.ErrNoRoom):
		// Not 503, which says that the coordinator is unwell. An operator
		// of an earlier release takes it as any 4xx: refused, for this run.
		return http.StatusTooManyRequests
	default:
		return http.StatusServiceUnavailable
	}
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}
