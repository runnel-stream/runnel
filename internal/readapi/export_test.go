package readapi

import (
	"net/http"
	"time"

	"runnel.stream/runnel/internal/objstore"
)

// NewHandlerWriteTimeout is NewHandler with another write deadline, so
// that a test need not wait 30 s.
func NewHandlerWriteTimeout(store objstore.Store, prefix string, runs Runs, authz Authorizer, logf func(string, ...any), d time.Duration) http.Handler {
	h := newHandler(store, nil, prefix, runs, authz, nil, logf)
	h.writeTimeout = d
	return http.HandlerFunc(h.serve)
}
