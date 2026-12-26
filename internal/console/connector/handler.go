// Package connector serves the console to a hosted platform over a tunnel
// the console dials out.
package connector

import (
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"runnel.stream/runnel/internal/names"
)

// localHost is the Host the console's guard accepts: its own loopback
// listener, as the local runnel console proxy reaches it.
var localHost = "127.0.0.1:" + strconv.Itoa(names.ConsoleUIPort)

// frameNone is the CSP directive the console sets; frameOrigin replaces it
// so the platform may frame the UI.
const frameNone = "frame-ancestors 'none'"

// Local wraps next (the console's guarded handler) so a request relayed by
// the platform looks like one from the local proxy: a loopback Host, no
// Origin, Sec-Fetch-* or Cookie, and the bearer token from token() in
// place of any Authorization sent. The tunnel is the platform's own,
// authenticated by the cluster's credential; the browser markers are the
// platform page's, which the platform has already checked. On the response
// a CSP frame-ancestors 'none' becomes frame-ancestors frameOrigin (left
// as it is when frameOrigin is empty). Each request is logged at Info with
// the platform user it names; the token never is.
func Local(next http.Handler, token func() string, frameOrigin string, log *slog.Logger) http.Handler {
	log = log.With("component", "platform")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Host = localHost
		h := r.Header
		h.Del("Origin")
		h.Del("Cookie")
		for k := range h {
			if strings.HasPrefix(http.CanonicalHeaderKey(k), "Sec-Fetch-") {
				h.Del(k)
			}
		}
		h.Set("Authorization", "Bearer "+token())

		lw := &localWriter{ResponseWriter: w, frameOrigin: frameOrigin}
		next.ServeHTTP(lw, r)
		lw.header() // a handler that wrote nothing: net/http sends 200 after this
		log.Info("platform request", "method", r.Method, "path", r.URL.Path,
			"status", lw.status, "user", h.Get(names.HeaderPlatformUser))
	})
}

// localWriter rewrites the CSP once, just before the headers go out, and
// records the status. It forwards Flush, and Unwrap lets
// http.ResponseController reach the underlying writer.
type localWriter struct {
	http.ResponseWriter
	frameOrigin string
	status      int // 0 until the headers are written
}

// header fixes the headers, once, as status 200 unless WriteHeader set one.
func (w *localWriter) header() {
	if w.status != 0 {
		return
	}
	w.status = http.StatusOK
	if w.frameOrigin == "" {
		return
	}
	hdr := w.ResponseWriter.Header()
	if csp := hdr.Get("Content-Security-Policy"); strings.Contains(csp, frameNone) {
		hdr.Set("Content-Security-Policy", strings.Replace(csp, frameNone, "frame-ancestors "+w.frameOrigin, 1))
	}
}

func (w *localWriter) WriteHeader(code int) {
	if w.status == 0 && code >= 200 { // a 1xx is informational; the final status follows
		w.header()
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *localWriter) Write(b []byte) (int, error) {
	w.header()
	return w.ResponseWriter.Write(b)
}

func (w *localWriter) Flush() {
	w.header()
	http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *localWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
