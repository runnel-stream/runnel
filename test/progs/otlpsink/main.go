// Command otlpsink is an OTLP/HTTP receiver for the end-to-end tests. It
// listens on -listen, accepts traces and metrics as protobuf on /v1/traces
// and /v1/metrics, and serves what it received as JSON on /spans (the
// newest sink.DefaultMaxSpans; /spans?trace=<hex id> for one trace) and
// /metrics/names.
//
// With -get <url> it instead fetches the URL once, prints the body to
// stdout and exits non-zero on any failure, including an answer other than
// 2xx: the kind tests read /metrics and /spans from inside the cluster
// with it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"runnel.stream/runnel/test/progs/otlpsink/sink"
)

// getTimeout bounds -get.
const getTimeout = 30 * time.Second

func main() {
	listen := flag.String("listen", ":4318", "address to receive OTLP/HTTP on and serve /spans and /metrics/names")
	get := flag.String("get", "", "fetch this URL once, print its body and exit (non-zero on failure)")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "otlpsink: unexpected arguments %q\n", flag.Args())
		os.Exit(2)
	}
	if *get != "" {
		if err := fetch(*get, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "otlpsink: %v\n", err)
			os.Exit(1)
		}
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	srv := &http.Server{Addr: *listen, Handler: sink.New(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "otlpsink: %v\n", err)
		os.Exit(1)
	}
}

// fetch GETs url and copies the body to out; an answer other than 2xx is
// an error, after the body is copied.
func fetch(url string, out io.Writer) error {
	ctx, cancel := context.WithTimeout(context.Background(), getTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(out, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return nil
}
