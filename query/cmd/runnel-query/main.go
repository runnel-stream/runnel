// Command runnel-query is the console's sidecar that answers read-only SQL
// over the run history (package query). It mirrors history/runs/,
// history/mints/ and history/cost/ from the coordinator's read API
// (--coordinator-url, as the console's service account: the projected
// token in --token-file and the CA bundle in --ca-file, both read afresh)
// into --cache-dir, and serves on --listen, the pod's loopback:
//
//	POST /query   {"sql": "..."} → {"columns", "rows", "truncated"}
//	GET  /healthz 200 once the first full sync is done, else 503
//
// The cache directory is emptied at start (an emptyDir outlives a
// container restart); the first sync reads everything again. SIGTERM or
// SIGINT stops it with exit 0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"runnel.stream/runnel/query"
)

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2

	shutdownTimeout = 15 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

type config struct {
	listen, coordinatorURL, tokenFile, caFile, cacheDir, memoryLimit string
}

func parse(args []string, stderr io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet("runnel-query", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.listen, "listen", "127.0.0.1:8091", "address of the SQL API (the pod's loopback)")
	fs.StringVar(&c.coordinatorURL, "coordinator-url", "", "the coordinator's API, https://host:port")
	fs.StringVar(&c.tokenFile, "token-file", "", "the projected token of the coordinator's audience")
	fs.StringVar(&c.caFile, "ca-file", "", "the CA bundle of the coordinator's certificate (empty: the system's roots)")
	fs.StringVar(&c.cacheDir, "cache-dir", "/var/cache/runnel-history", "where the history is mirrored (emptied at start)")
	fs.StringVar(&c.memoryLimit, "memory-limit", "512MB", "DuckDB's memory_limit (empty: DuckDB's default)")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	switch {
	case fs.NArg() > 0:
		return c, fmt.Errorf("unexpected arguments %q", fs.Args())
	case c.coordinatorURL == "":
		return c, errors.New("--coordinator-url is required")
	case c.tokenFile == "":
		return c, errors.New("--token-file is required")
	case c.cacheDir == "":
		return c, errors.New("--cache-dir is required")
	}
	return c, nil
}

func run(ctx context.Context, args []string, stderr io.Writer) int {
	c, err := parse(args, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stderr, "runnel-query:", err)
		}
		return exitUsage
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	slog.SetDefault(log)

	client, err := query.NewClient(c.coordinatorURL, c.tokenFile, c.caFile)
	if err != nil {
		fmt.Fprintln(stderr, "runnel-query:", err)
		return exitUsage
	}
	if err := emptyDir(c.cacheDir); err != nil {
		log.Error("emptying the cache", "dir", c.cacheDir, "err", err)
		return exitError
	}
	db, err := query.OpenDB(c.cacheDir, c.memoryLimit)
	if err != nil {
		log.Error("opening DuckDB", "err", err)
		return exitError
	}
	defer db.Close()
	m := &query.Mirror{Client: client, Dir: c.cacheDir, Apply: db.Apply, Log: log}
	s := &query.Server{DB: db, Ready: m.Synced, Failing: m.Failing}

	ln, err := net.Listen("tcp", c.listen)
	if err != nil {
		log.Error("listening", "addr", c.listen, "err", err)
		return exitError
	}
	srv := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: query.DefaultTimeout + 30*time.Second, IdleTimeout: time.Minute}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	mirrored := make(chan struct{})
	go func() {
		defer close(mirrored)
		m.Run(ctx)
	}()
	log.Info("serving", "addr", ln.Addr().String(), "cache", c.cacheDir)

	code := exitOK
	select {
	case <-ctx.Done():
	case err := <-served:
		log.Error("serving", "err", err)
		code = exitError
	}
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	_ = srv.Shutdown(sctx)
	if code == exitOK {
		<-mirrored // ctx is done: the mirror stops
	}
	return code
}

// emptyDir removes everything in dir, making it when absent.
func emptyDir(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}
