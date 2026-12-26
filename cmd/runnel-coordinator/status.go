package main

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"

	"runnel.stream/runnel/internal/coord"
)

// checkLoopback accepts host:port addresses whose host is localhost or a
// loopback IP (127.0.0.0/8, ::1).
func checkLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return errors.New("must be a loopback address (127.0.0.0/8, ::1 or localhost)")
}

// statusHandler serves GET /status?namespace=<ns>&run=<uid>&node=<id> with
// the JSON of the node's coord.NodeStatus, or 404 when the coordinator
// holds no such node in memory. It has no other routes.
func statusHandler(lookup func(namespace, runUID, node string) (coord.NodeStatus, bool)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		st, ok := lookup(q.Get("namespace"), q.Get("run"), q.Get("node"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	})
}
