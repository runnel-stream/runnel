// Command runnel-broker runs the credential broker (package broker): node
// pods present their projected service-account token (audience
// names.BrokerAudience) on POST /v1/mint and get a short-lived credential
// of one kind; GET /healthz answers ok.
//
// It reads Pods, Runs, Namespaces, Credentials and their Secrets (in
// names.CredentialsNamespace) straight from the API server, never through
// a cache, with the in-cluster config or the kubeconfig named by
// --kubeconfig; no other kubeconfig is ever read.
//
// With --tls-dir it serves TLS with the certificate and key in that
// directory (the broker's serving certificate the operator issues, Secret
// names.BrokerTLSSecret, for the broker's Service only), reloaded when
// they change; --plaintext serves HTTP, for tests with the
// operator's --tls=false. One of the two is required.
//
// The server bounds every request (see newServer) and serves at most
// --max-in-flight mints at once; more are answered 503 with Retry-After,
// since each costs a TokenReview before the caller is known.
//
// Every mint's audit also goes to the run history: with --coordinator-url
// the broker sends them, in batches, to the coordinator's
// /v1/history/mints, as its own service account (a projected token of the
// coordinator's audience in --coordinator-token-file, the CA bundle in
// --ca-file, both read afresh); a mint never waits for it (see
// broker.MintSender). Without --coordinator-url the audit line is all.
//
// The process metrics, runnel_broker_mints_total among them, are served in
// Prometheus text format on --metrics, path /metrics, in plain HTTP; when
// OTEL_EXPORTER_OTLP_ENDPOINT is set they are also pushed there. SIGTERM or
// SIGINT shuts the servers down and exits 0.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/broker"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/telemetry"
	"runnel.stream/runnel/internal/tlsutil"
)

// Exit codes.
const (
	exitOK    = 0
	exitError = 1 // a listener or the telemetry failed
	exitUsage = 2 // invalid flags
)

// Defaults of --listen, --metrics and --max-in-flight.
var (
	defaultListen  = ":" + strconv.Itoa(names.BrokerPort)
	defaultMetrics = ":" + strconv.Itoa(names.BrokerMetricsPort)
)

const defaultMaxInFlight = 64

// The server's bounds. A mint makes a TokenReview and a few reads of the
// API server, then one request to a source, which may take 30 s (the
// sources' own timeout); mintTimeout ends its context before WriteTimeout
// cuts the connection, so the caller gets an answer.
const (
	readHeaderTimeout = 10 * time.Second
	readTimeout       = 15 * time.Second // a mint's body is at most 4 KiB
	writeTimeout      = 45 * time.Second
	idleTimeout       = 2 * time.Minute
	maxHeaderBytes    = 16 << 10 // a projected token is about 1 KiB
	mintTimeout       = 40 * time.Second
)

// shutdownTimeout bounds Server.Shutdown after a signal; with the
// telemetry's last push it stays within the pod's 30 s grace period. A
// mint still going then is cut: its shim asks again.
const shutdownTimeout = 20 * time.Second

// telemetryShutdownTimeout bounds the last push of the telemetry.
const telemetryShutdownTimeout = 5 * time.Second

// defaultRESTConfig is how the API server is reached; restConfig is a
// variable for the tests.
var (
	defaultRESTConfig = kube.RESTConfig
	restConfig        = defaultRESTConfig
)

// netListen is net.Listen on TCP.
func netListen(addr string) (net.Listener, error) { return net.Listen("tcp", addr) }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

// config is the parsed command line.
type config struct {
	listen      string
	metrics     string
	tlsDir      string
	plaintext   bool
	kubeconfig  string
	kubeQPS     float64
	kubeBurst   int
	maxInFlight int
	// The coordinator's API, where mint audits go ("" URL: nowhere).
	coordinatorURL       string
	coordinatorTokenFile string
	caFile               string
	// testMinters, in a build with the tag brokerfake only (fake.go), are
	// the minters its test flags ask for, nil for the real sources; nil
	// itself in every other build.
	testMinters func() map[string]broker.Minter
}

// testFlags, set by fake.go in a build with the tag brokerfake, adds that
// build's test-only flags to fs and returns what config.testMinters is;
// nil in every other build, which has no such flag.
var testFlags func(fs *flag.FlagSet) (minters func() map[string]broker.Minter, check func() error)

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet(names.BrokerName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.listen, "listen", defaultListen, "address serving POST /v1/mint and GET /healthz")
	fs.StringVar(&c.metrics, "metrics", defaultMetrics,
		"address serving the metrics in Prometheus text format on "+names.MetricsPath+", plain HTTP; empty turns it off")
	fs.StringVar(&c.tlsDir, "tls-dir", "", "directory holding "+names.TLSCertKey+" and "+names.TLSKeyKey+
		", served on --listen and reloaded when they change; this or --plaintext is required")
	fs.BoolVar(&c.plaintext, "plaintext", false, "serve HTTP, without TLS: for tests only, with the operator's --tls=false")
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "kubeconfig file to use instead of the in-cluster config")
	fs.Float64Var(&c.kubeQPS, "kube-api-qps", kube.DefaultQPS, "client-side limit of Kubernetes API requests per second")
	fs.IntVar(&c.kubeBurst, "kube-api-burst", kube.DefaultBurst, "burst allowed above --kube-api-qps")
	fs.IntVar(&c.maxInFlight, "max-in-flight", defaultMaxInFlight,
		"most mints served at once; more are answered 503 with Retry-After")
	fs.StringVar(&c.coordinatorURL, "coordinator-url", "",
		"the coordinator's API, where every mint's audit is sent for the run history (https, or http for a coordinator without TLS); empty: the audit line only")
	fs.StringVar(&c.coordinatorTokenFile, "coordinator-token-file", names.BrokerCoordinatorTokenFile,
		"file holding the broker's token of the audience "+names.TokenAudience+", read again for every request")
	fs.StringVar(&c.caFile, "ca-file", names.BrokerCAFile,
		"the CA bundle the coordinator's certificate is checked against, read again for every connection; empty: the system's roots")
	var checkTest func() error
	if testFlags != nil {
		c.testMinters, checkTest = testFlags(fs)
	}
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if checkTest != nil {
		if err := checkTest(); err != nil {
			return c, err
		}
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	switch {
	case c.tlsDir == "" && !c.plaintext:
		return c, errors.New("one of --tls-dir and --plaintext is required")
	case c.tlsDir != "" && c.plaintext:
		return c, errors.New("--tls-dir cannot be used with --plaintext")
	case c.listen == "":
		return c, errors.New("--listen is required")
	case c.maxInFlight < 1:
		return c, fmt.Errorf("--max-in-flight %d is below 1", c.maxInFlight)
	case c.kubeQPS <= 0:
		return c, fmt.Errorf("--kube-api-qps %v is not positive", c.kubeQPS)
	case c.kubeBurst < 1:
		return c, fmt.Errorf("--kube-api-burst %d is below 1", c.kubeBurst)
	}
	if c.coordinatorURL != "" {
		u, err := url.Parse(c.coordinatorURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || strings.Trim(u.Path, "/") != "" ||
			u.RawQuery != "" || u.Fragment != "" || u.User != nil {
			return c, fmt.Errorf("--coordinator-url %q is not http(s)://host:port", c.coordinatorURL)
		}
		if c.coordinatorTokenFile == "" {
			return c, errors.New("--coordinator-token-file is required with --coordinator-url")
		}
	}
	return c, nil
}

// fileToken reads the token in path, afresh for every request.
func fileToken(path string) func() (string, error) {
	return func() (string, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return "", fmt.Errorf("the token file %s is empty", path)
		}
		return tok, nil
	}
}

// coordinatorTLS is the client configuration of the coordinator's API at
// rawURL: nil for http; for https, the bundle in caFile (the system's
// roots when empty), the certificate checked under the URL's host.
func coordinatorTLS(rawURL, caFile string) func() (*tls.Config, error) {
	u, _ := url.Parse(rawURL) // checked by parseFlags
	if u.Scheme != "https" {
		return nil
	}
	if caFile == "" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS13, ServerName: u.Hostname()}
		return func() (*tls.Config, error) { return cfg.Clone(), nil }
	}
	return tlsutil.ClientConfig(caFile, u.Hostname())
}

// run is the whole command; it returns the exit code.
func run(ctx context.Context, args []string, stderr io.Writer) int {
	logf := func(format string, a ...any) {
		fmt.Fprintf(stderr, names.BrokerName+": "+format+"\n", a...)
	}
	c, err := parseFlags(args, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			logf("%v", err)
		}
		return exitUsage
	}
	var tlsConfig *tls.Config
	if c.tlsDir != "" {
		if tlsConfig, err = tlsutil.ServerConfig(c.tlsDir, logf); err != nil {
			logf("--tls-dir: %v", err)
			return exitUsage
		}
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))

	cfg, err := restConfig(c.kubeconfig, float32(c.kubeQPS), c.kubeBurst)
	if err != nil {
		logf("%v", err)
		return exitError
	}
	scheme, err := kube.NewScheme()
	if err != nil {
		logf("%v", err)
		return exitError
	}
	// No cache: a pod's uid, a Run's phase and a grant are checked as they
	// are now, and Secrets are never cached.
	kc, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		logf("kubernetes client: %v", err)
		return exitError
	}

	tel, err := telemetry.Setup(ctx, telemetry.Options{Service: names.BrokerService})
	if err != nil {
		logf("%v", err)
		return exitError
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), telemetryShutdownTimeout)
		defer cancel()
		if err := tel.Shutdown(sctx); err != nil {
			logf("telemetry shutdown: %v", err)
		}
	}()

	minters := broker.NewMinters(broker.Sources{})
	if c.testMinters != nil {
		if m := c.testMinters(); m != nil {
			minters = m
			logf("TEST BUILD: minting fake credentials, never real ones")
		}
	}
	// The mint audits' sender runs until the servers have stopped, then
	// sends what is left.
	var mints *broker.MintSender
	senderCtx, stopSender := context.WithCancel(context.Background())
	senderDone := make(chan struct{})
	defer func() {
		stopSender()
		<-senderDone
	}()
	if c.coordinatorURL != "" {
		rec := coordapi.NewClient(c.coordinatorURL, fileToken(c.coordinatorTokenFile), coordinatorTLS(c.coordinatorURL, c.caFile))
		if mints, err = broker.NewMintSender(rec, log, tel.MeterProvider); err != nil {
			logf("%v", err)
			close(senderDone)
			return exitError
		}
		go func() {
			defer close(senderDone)
			mints.Run(senderCtx)
		}()
		logf("sending mint audits to the run history at %s", c.coordinatorURL)
	} else {
		close(senderDone)
		logf("mint audits are not sent to the run history: no --coordinator-url")
	}
	h := broker.New(broker.Config{
		Client:        kc,
		Minters:       minters,
		Reviewer:      broker.NewTokenReviewer(kc),
		Log:           log,
		MeterProvider: tel.MeterProvider,
		Mints:         mints,
	})
	srv := newServer(limitInFlight(withTimeout(h, mintTimeout), c.maxInFlight))

	l, err := netListen(c.listen)
	if err != nil {
		logf("--listen: %v", err)
		return exitError
	}
	if tlsConfig != nil {
		l = tls.NewListener(l, tlsConfig)
		logf("serving mints on %s (TLS)", l.Addr())
	} else {
		logf("serving mints on %s (plaintext: tokens and credentials cross the network unencrypted)", l.Addr())
	}
	servers := []*http.Server{srv}
	listeners := []net.Listener{l}
	if c.metrics != "" {
		ml, err := netListen(c.metrics)
		if err != nil {
			_ = l.Close()
			logf("--metrics: %v", err)
			return exitError
		}
		mux := http.NewServeMux()
		mux.Handle("GET "+names.MetricsPath, tel.Handler)
		servers = append(servers, &http.Server{Handler: mux, ReadHeaderTimeout: readHeaderTimeout,
			ReadTimeout: readTimeout, WriteTimeout: writeTimeout, IdleTimeout: idleTimeout, MaxHeaderBytes: maxHeaderBytes})
		listeners = append(listeners, ml)
		logf("metrics on %s", ml.Addr())
	}

	errs := make(chan error, len(servers))
	for i, s := range servers {
		go func() { errs <- s.Serve(listeners[i]) }()
	}
	code := exitOK
	select {
	case <-ctx.Done():
	case err := <-errs:
		logf("serving: %v", err)
		code = exitError
	}
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	for _, s := range servers {
		if err := s.Shutdown(sctx); err != nil {
			logf("shutdown: %v", err)
		}
	}
	return code
}

// newServer is the mint server of h: every phase of a request is bounded,
// so a slow or hostile client cannot hold a connection, and headers are
// at most maxHeaderBytes.
func newServer(h http.Handler) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}
}

// withTimeout ends each request's context after d: the TokenReview, the
// reads and the source's request are abandoned and the caller answered
// before the server's WriteTimeout.
func withTimeout(h http.Handler, d time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), d)
		defer cancel()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

// limitInFlight serves at most n requests at once, /healthz aside; any
// more is answered 503 with Retry-After: 1 at once, without reaching h.
func limitInFlight(h http.Handler, n int) http.Handler {
	slots := make(chan struct{}, n)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			h.ServeHTTP(w, r)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			h.ServeHTTP(w, r)
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":"the broker is busy; try again"}`+"\n")
		}
	})
}
