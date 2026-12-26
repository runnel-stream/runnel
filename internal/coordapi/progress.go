package coordapi

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// progressPath is the route of a run's progress, built like runPath.
func progressPath(namespace, runUID string) string {
	return runPath(namespace, runUID) + "/progress"
}

// NewProgressHandler serves a run's progress over b to callers:
//
//	GET /v1/namespaces/{ns}/runs/{uid}/progress → 200 RunStatus, the body
//	    of NewHandler's GET /v1/namespaces/{ns}/runs/{uid} | 404 when not
//	    held
//
// Every request must carry "Authorization: Bearer <token>" that identify
// accepts: a missing token or an identify error is 401 (with
// WWW-Authenticate: Bearer), one wrapping coord.ErrUnavailable 503; a user
// not in callers is 403, and an empty string in callers matches nobody.
// A token's acceptance is remembered for 30 s: within that time the same
// token is not given to identify again (the console polls this route once
// a second per watched run). A refusal is never remembered. Only then, for
// a run another replica owns, it answers 307 to the same request URI at
// the owner's API address, with the scheme of the request, or 503 while
// the membership is not known. A nil owner: this replica owns every run.
func NewProgressHandler(b Backend, identify Identify, callers []string, owner Owner) http.Handler {
	return newProgressHandler(b, identify, callers, owner, time.Now)
}

// newProgressHandler is NewProgressHandler with the clock of its identity
// cache given.
func newProgressHandler(b Backend, identify Identify, callers []string, owner Owner, now func() time.Time) http.Handler {
	callers = append([]string(nil), callers...)
	cached := newIdentityCache(identify, now).Identify
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+progressPath("{ns}", "{uid}"), func(w http.ResponseWriter, r *http.Request) {
		if !allowedCaller(w, r, cached, callers...) {
			return
		}
		serveRunStatus(w, r, b, owner)
	})
	return mux
}

// ProgressClient reads a run's progress from a coordinator.
type ProgressClient interface {
	// Progress returns the coordinator's view of a run; found is false
	// when it holds none.
	Progress(ctx context.Context, namespace, runUID string) (st RunStatus, found bool, err error)
}

// NewProgressClient returns a ProgressClient for the coordinator at
// baseURL, with token and tlsConfig as NewClient takes them. Like
// NewClient's, it follows one 307 or 308 to a run's owner, only with a
// tlsConfig and to an https URL whose host is an IP literal; every request
// is bounded by requestTimeout.
func NewProgressClient(baseURL string, token func() (string, error), tlsConfig func() (*tls.Config, error)) ProgressClient {
	c := newClient(baseURL, token, tlsConfig, nil)
	c.follow = true
	return c
}

func (c *client) Progress(ctx context.Context, namespace, runUID string) (st RunStatus, found bool, err error) {
	code, body, err := c.do(ctx, http.MethodGet, c.base+progressPath(url.PathEscape(namespace), url.PathEscape(runUID)), nil)
	switch {
	case err != nil:
		return st, false, err
	case code == http.StatusNotFound:
		return st, false, nil
	case code != http.StatusOK:
		return st, false, statusErr(http.MethodGet, code, body)
	}
	if err := json.Unmarshal(body, &st); err != nil {
		return st, false, fmt.Errorf("coordapi: decoding run progress: %w", err)
	}
	return st, true, nil
}
