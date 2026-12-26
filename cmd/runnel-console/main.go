// Command runnel-console runs the in-cluster console. In this version it
// runs only the project controller (see package projects): each
// environment of a Project becomes an enrolled namespace with its own
// applier. Its replicas elect a leader through the Lease
// names.ConsoleLeaderLease in the system namespace, so two are safe.
//
// At start and every five minutes it checks that the admission policy
// names.ConsoleNamespaceGuard and its binding exist (deploy/base ships
// them); while either is missing it finds leftover environment namespaces
// only from each Project's status, never by their labels, and says so in
// its log.
//
// It uses the in-cluster config, or the kubeconfig named by --kubeconfig;
// no other kubeconfig is ever read. One address (--bind-address) serves
// the metrics (/metrics) and the probes (/healthz, /readyz). A second, on
// the pod's loopback only (--ui-address), serves the UI and API (packages
// server and api), with a live event stream fed by the manager's cache, to
// whoever holds the bearer token in --token-file; every replica serves it,
// leader or not. The same listener serves an MCP server at /mcp (package
// mcptools) whose tools call the API in process, behind the same checks. While the Secret names.PlatformSecret names a
// hosted platform, the leader dials out to it and serves the same handler
// over that tunnel (package connector). Its stream samples and queue pushes go to the
// coordinator's API at --coordinator-url, with the console's own token in
// --coordinator-token-file and the CA bundle in --ca-file. SIGTERM or SIGINT stops it with exit
// 0.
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
	"strconv"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/internal/console/api"
	"runnel.stream/runnel/internal/console/connector"
	"runnel.stream/runnel/internal/console/mcptools"
	"runnel.stream/runnel/internal/console/projects"
	"runnel.stream/runnel/internal/console/server"
	consoleui "runnel.stream/runnel/internal/console/ui"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/kube/placement"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/registry"
)

// Exit codes.
const (
	exitOK    = 0
	exitError = 1 // the manager could not be built or failed
	exitUsage = 2 // invalid flags
)

// readyTimeout bounds the cache check of one readiness probe.
const readyTimeout = time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

// config is the parsed command line.
type config struct {
	kubeconfig      string
	applierImage    string
	systemNamespace string
	bindAddr        string
	uiAddr          string
	tokenFile       string
	// The coordinator's API, reached as the console's service account.
	coordinatorURL       string
	coordinatorTokenFile string
	caFile               string
	// The run history's SQL: the sidecar runnel-query on the pod's
	// loopback.
	queryURL    string
	leaderElect bool
	kubeQPS     float64
	kubeBurst   int
	// Placement of each environment's applier.
	applierNodeSelector map[string]string
	applierTolerations  []corev1.Toleration
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet(names.ConsoleName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "kubeconfig file to use instead of the in-cluster config")
	fs.StringVar(&c.applierImage, "applier-image", "", "image of the applier run in each environment namespace (required)")
	applierPlacement := placement.AddFlags(fs, placement.ApplierSelectorFlag, placement.ApplierTolerationFlag, "each environment's applier")
	fs.StringVar(&c.systemNamespace, "system-namespace", names.SystemNamespace,
		"namespace of the operator, the coordinator and the console, and of the leader-election Lease")
	fs.StringVar(&c.bindAddr, "bind-address", ":8080", "address serving /metrics, /healthz and /readyz")
	fs.StringVar(&c.uiAddr, "ui-address", net.JoinHostPort("127.0.0.1", strconv.Itoa(names.ConsoleUIPort)),
		"loopback address serving the UI and API, reached by a port-forward")
	fs.StringVar(&c.tokenFile, "token-file", names.ConsoleTokenFile,
		"file holding the bearer token of the UI and API, read again when it changes")
	fs.StringVar(&c.coordinatorURL, "coordinator-url", names.ConsoleCoordinatorURL,
		"the coordinator's API (stream samples, queue pushes); https, or http for a coordinator without TLS")
	fs.StringVar(&c.coordinatorTokenFile, "coordinator-token-file", names.ConsoleCoordinatorTokenFile,
		"file holding the console's token of the audience "+names.TokenAudience+", read again for every request")
	fs.StringVar(&c.caFile, "ca-file", names.ConsoleCAFile,
		"the CA bundle the coordinator's certificate is checked against, read again for every connection; empty: the system's roots")
	fs.StringVar(&c.queryURL, "query-url", api.DefaultQueryURL,
		"the run history's SQL: the sidecar runnel-query (http://host:port); runs, logs and stats read from it")
	fs.BoolVar(&c.leaderElect, "leader-elect", true, "elect a leader through the Lease "+names.ConsoleLeaderLease+" in --system-namespace")
	fs.Float64Var(&c.kubeQPS, "kube-api-qps", kube.DefaultQPS, "client-side limit of Kubernetes API requests per second")
	fs.IntVar(&c.kubeBurst, "kube-api-burst", kube.DefaultBurst, "burst allowed above --kube-api-qps")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	switch {
	case c.applierImage == "":
		return c, errors.New("--applier-image is required")
	case len(validation.IsDNS1123Label(c.systemNamespace)) > 0:
		return c, fmt.Errorf("--system-namespace %q is not a namespace name", c.systemNamespace)
	case c.bindAddr == "" || c.bindAddr == "0":
		return c, errors.New("--bind-address is required: it serves the probes")
	case !loopbackAddr(c.uiAddr):
		return c, fmt.Errorf("--ui-address %q is not a loopback host:port", c.uiAddr)
	case c.tokenFile == "":
		return c, errors.New("--token-file is required")
	case c.coordinatorTokenFile == "":
		return c, errors.New("--coordinator-token-file is required")
	case c.kubeQPS <= 0:
		return c, fmt.Errorf("--kube-api-qps %v is not positive", c.kubeQPS)
	case c.kubeBurst < 1:
		return c, fmt.Errorf("--kube-api-burst %d is below 1", c.kubeBurst)
	}
	if _, err := api.NewCoordinator(c.coordinatorURL, c.coordinatorTokenFile, c.caFile); err != nil {
		return c, fmt.Errorf("--coordinator-url: %w", err)
	}
	if _, err := api.NewHistory(c.queryURL); err != nil {
		return c, fmt.Errorf("--query-url: %w", err)
	}
	var err error
	if c.applierNodeSelector, c.applierTolerations, err = applierPlacement.Parse(); err != nil {
		return c, err
	}
	return c, nil
}

// loopbackAddr reports whether addr is host:port with a loopback host.
func loopbackAddr(addr string) bool {
	h, p, err := net.SplitHostPort(addr)
	if err != nil || p == "" {
		return false
	}
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// run is the whole command; it returns the exit code.
func run(ctx context.Context, args []string, stderr io.Writer) int {
	logf := func(format string, a ...any) {
		fmt.Fprintf(stderr, names.ConsoleName+": "+format+"\n", a...)
	}
	c, err := parseFlags(args, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			logf("%v", err)
		}
		return exitUsage
	}
	handler := slog.NewTextHandler(stderr, nil)
	logger := logr.FromSlogHandler(handler)
	ctrl.SetLogger(logger)
	mgr, err := newManager(c, logger, slog.New(handler))
	if err != nil {
		logf("%v", err)
		return exitError
	}
	if err := mgr.Start(ctx); err != nil {
		logf("%v", err)
		return exitError
	}
	return exitOK
}

// newManager builds the manager with the project controller, the UI
// listener and the probes.
func newManager(c config, logger logr.Logger, slogger *slog.Logger) (ctrl.Manager, error) {
	cfg, err := kube.RESTConfig(c.kubeconfig, float32(c.kubeQPS), c.kubeBurst)
	if err != nil {
		return nil, err
	}
	scheme, err := kube.NewScheme()
	if err != nil {
		return nil, err
	}
	// The manager is needed by the readiness check, which is part of the
	// options: it is filled in once the manager exists.
	var mgr ctrl.Manager
	ready := func(r *http.Request) error {
		ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
		defer cancel()
		if !mgr.GetCache().WaitForCacheSync(ctx) {
			return errors.New("caches not synced")
		}
		return nil
	}
	opts := managerOptions(c, scheme, ready)
	opts.Logger = logger
	if mgr, err = ctrl.NewManager(cfg, opts); err != nil {
		return nil, fmt.Errorf("manager: %w", err)
	}
	if err := projects.Setup(mgr, &projects.Reconciler{
		Client:              mgr.GetClient(),
		ApplierImage:        c.applierImage,
		ApplierNodeSelector: c.applierNodeSelector,
		ApplierTolerations:  c.applierTolerations,
		SystemNamespace:     c.systemNamespace,
	}); err != nil {
		return nil, fmt.Errorf("projects: %w", err)
	}
	coordinator, err := api.NewCoordinator(c.coordinatorURL, c.coordinatorTokenFile, c.caFile)
	if err != nil {
		return nil, fmt.Errorf("coordinator: %w", err)
	}
	hist, err := api.NewHistory(c.queryURL)
	if err != nil {
		return nil, fmt.Errorf("run history: %w", err)
	}
	pods, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("ui listener: %w", err)
	}
	ui := server.New(server.Config{
		Addr:      c.uiAddr,
		TokenFile: c.tokenFile,
		Client:    mgr.GetClient(),
		Log:       slogger.With("component", "ui"),
	})
	// The event stream watches Projects, Bundles, Pipelines, Queues,
	// Schedules, Notifiers and Runs through the manager's cache
	// (cluster-wide list and watch of these kinds only; never pods or
	// Events).
	events := api.Register(ui, api.Config{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), Pods: pods.CoreV1(),
		Cache: mgr.GetCache(), Log: slogger.With("component", "ui-events"), Coordinator: coordinator, History: hist,
		// Rill registries are read through the address guard of package
		// registry; every rill and registry change is logged as audit.
		Images: registry.New(registry.Options{}), Audit: slogger.With("component", "audit")})
	// The browser UI at /, behind the same checks as the API.
	consoleui.Register(ui)
	// The MCP server at /mcp for a coding agent; its tools call the API
	// through the same checks.
	mcptools.Register(ui)
	if err := mgr.Add(ui); err != nil {
		return nil, fmt.Errorf("ui listener: %w", err)
	}
	if err := mgr.Add(events); err != nil {
		return nil, fmt.Errorf("ui events: %w", err)
	}
	// The tunnel to a hosted platform, on the leader only, while the
	// Secret names.PlatformSecret names one (read uncached, by name).
	if err := mgr.Add(connector.New(connector.Config{Reader: mgr.GetAPIReader(), Namespace: c.systemNamespace,
		Handler: ui.Handler(), Token: ui.Token, Version: server.BuildVersion(), Log: slogger})); err != nil {
		return nil, fmt.Errorf("platform connector: %w", err)
	}
	return mgr, nil
}

// managerOptions are the manager's options for c: the project controller's
// cache and client options with the event stream's cache transforms,
// leader election in the system namespace, and the probes served beside
// the metrics (ready is the readiness check).
func managerOptions(c config, scheme *runtime.Scheme, ready healthz.Checker) ctrl.Options {
	// healthz.Handler serves the aggregate of its checks at its root.
	probe := func(path string, check healthz.Checker) http.Handler {
		return http.StripPrefix(path, &healthz.Handler{Checks: map[string]healthz.Checker{"check": check}})
	}
	// The event stream's cache holds every Run, Pipeline, Queue, Schedule
	// and Notifier in the cluster: each keeps only what the stream reads.
	cacheOpts := projects.CacheOptions()
	api.AddCacheTransforms(&cacheOpts)
	return ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{BindAddress: c.bindAddr, ExtraHandlers: map[string]http.Handler{
			"/healthz": probe("/healthz", healthz.Ping),
			"/readyz":  probe("/readyz", ready),
		}},
		HealthProbeBindAddress:        "0",
		LeaderElection:                c.leaderElect,
		LeaderElectionID:              names.ConsoleLeaderLease,
		LeaderElectionNamespace:       c.systemNamespace,
		LeaderElectionReleaseOnCancel: true,
		Cache:                         cacheOpts,
		Client:                        projects.ClientOptions(),
	}
}
