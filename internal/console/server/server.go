// Package server is the console's HTTP listener for its UI and API. It
// listens on the pod's loopback only (names.ConsoleUIPort), never behind a
// Service: it is reached by a port-forward, through the local proxy of
// `runnel console`. Every request needs the bearer token kept in the Secret
// names.ConsoleTokenSecret, mounted as a file and read again when it
// changes, and passes the browser-attack checks of guard (auth.go).
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// shutdownTimeout bounds the graceful stop of the listener.
const shutdownTimeout = 5 * time.Second

// Config is a Server's configuration.
type Config struct {
	Addr      string        // listen address, a loopback one
	TokenFile string        // file holding the bearer token
	Client    client.Client // the manager's client, for the API's routes
	Log       *slog.Logger  // nil discards
	Version   string        // reported by /api/ping; empty: the build's
}

// Server is the listener. It is a manager Runnable that needs no leader
// election: every replica serves its own loopback.
type Server struct {
	cfg    Config
	log    *slog.Logger
	mux    *http.ServeMux
	tokens *tokenSource
}

// New returns a Server with GET /api/ping registered.
func New(cfg Config) *Server {
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.Version == "" {
		cfg.Version = BuildVersion()
	}
	s := &Server{cfg: cfg, log: log, mux: http.NewServeMux(), tokens: &tokenSource{file: cfg.TokenFile, log: log}}
	s.Handle("GET /api/ping", http.HandlerFunc(s.ping))
	return s
}

// Handle registers h for pattern (http.ServeMux syntax) behind the checks.
func (s *Server) Handle(pattern string, h http.Handler) { s.mux.Handle(pattern, h) }

// Client is the client the routes use.
func (s *Server) Client() client.Client { return s.cfg.Client }

// Handler is the whole chain: the checks, then the routes.
func (s *Server) Handler() http.Handler { return guard(s.tokens, s.mux) }

// Token is the bearer token the checks want now, read through the same
// source (the token file, read again at most every second); "" while the
// file is missing or empty. In-process callers of Handler (the MCP tools)
// send it, so every check runs for them as for a remote client.
func (s *Server) Token() string {
	return strings.TrimPrefix(string(s.tokens.header()), "Bearer ")
}

// NeedLeaderElection is false: every replica serves its own loopback.
func (s *Server) NeedLeaderElection() bool { return false }

// Start serves until ctx ends, then stops gracefully.
func (s *Server) Start(ctx context.Context) error {
	l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	s.log.Info("UI listener serving", "address", l.Addr().String())
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) ping(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"version": s.cfg.Version})
}

// BuildVersion is the module version the binary was built at, or its VCS
// revision for a development build, or "dev".
func BuildVersion() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	if v := bi.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			return s.Value
		}
	}
	return "dev"
}
