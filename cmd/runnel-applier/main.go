// Command runnel-applier makes one environment namespace match its Bundle
// (see package applier). One replica runs in each environment namespace,
// without leader election; its cache holds that namespace only, so a
// namespaced Role is all it needs.
//
// It uses the in-cluster config, or the kubeconfig named by --kubeconfig;
// no other kubeconfig is ever read. One address (--bind-address) serves
// the metrics (/metrics) and the probes (/healthz, /readyz). SIGTERM or
// SIGINT stops it with exit 0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/internal/applier"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
)

// Exit codes.
const (
	exitOK    = 0
	exitError = 1 // the manager could not be built or failed
	exitUsage = 2 // invalid flags
)

// envNamespace is the environment variable --namespace defaults to; the
// Deployment sets it from the pod's own namespace (the downward API).
const envNamespace = names.EnvPodNamespace

// defaultBindAddr is --bind-address's default: the port the console's
// applier Deployment names (internal/console/projects).
var defaultBindAddr = ":" + strconv.Itoa(names.ApplierPort)

// readyTimeout bounds the cache check of one readiness probe.
const readyTimeout = time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

// config is the parsed command line.
type config struct {
	kubeconfig string
	namespace  string
	bindAddr   string
	kubeQPS    float64
	kubeBurst  int
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet(names.ApplierName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "kubeconfig file to use instead of the in-cluster config")
	fs.StringVar(&c.namespace, "namespace", os.Getenv(envNamespace),
		"the environment namespace whose Bundle "+names.BundleName+" is applied; default $"+envNamespace)
	fs.StringVar(&c.bindAddr, "bind-address", defaultBindAddr,
		"address serving /metrics, "+names.ApplierHealthzPath+" and "+names.ApplierReadyzPath)
	fs.Float64Var(&c.kubeQPS, "kube-api-qps", kube.DefaultQPS, "client-side limit of Kubernetes API requests per second")
	fs.IntVar(&c.kubeBurst, "kube-api-burst", kube.DefaultBurst, "burst allowed above --kube-api-qps")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	switch {
	case c.namespace == "":
		return c, fmt.Errorf("--namespace is required (or $%s)", envNamespace)
	case len(validation.IsDNS1123Label(c.namespace)) > 0:
		return c, fmt.Errorf("--namespace %q is not a namespace name", c.namespace)
	case c.bindAddr == "" || c.bindAddr == "0":
		return c, errors.New("--bind-address is required: it serves the probes")
	case c.kubeQPS <= 0:
		return c, fmt.Errorf("--kube-api-qps %v is not positive", c.kubeQPS)
	case c.kubeBurst < 1:
		return c, fmt.Errorf("--kube-api-burst %d is below 1", c.kubeBurst)
	}
	return c, nil
}

// run is the whole command; it returns the exit code.
func run(ctx context.Context, args []string, stderr io.Writer) int {
	logf := func(format string, a ...any) {
		fmt.Fprintf(stderr, names.ApplierName+": "+format+"\n", a...)
	}
	c, err := parseFlags(args, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			logf("%v", err)
		}
		return exitUsage
	}
	logger := logr.FromSlogHandler(slog.NewTextHandler(stderr, nil))
	ctrl.SetLogger(logger)
	mgr, err := newManager(c, logger)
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

// newManager builds the manager with the applier and the probes.
func newManager(c config, logger logr.Logger) (ctrl.Manager, error) {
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
	if err := applier.Setup(mgr, c.namespace); err != nil {
		return nil, fmt.Errorf("applier: %w", err)
	}
	return mgr, nil
}

// managerOptions are the manager's options for c: a cache of c.namespace
// only, no leader election, and the probes served beside the metrics
// (ready is the readiness check).
func managerOptions(c config, scheme *runtime.Scheme, ready healthz.Checker) ctrl.Options {
	// healthz.Handler serves the aggregate of its checks at its root.
	probe := func(path string, check healthz.Checker) http.Handler {
		return http.StripPrefix(path, &healthz.Handler{Checks: map[string]healthz.Checker{"check": check}})
	}
	return ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{BindAddress: c.bindAddr, ExtraHandlers: map[string]http.Handler{
			names.ApplierHealthzPath: probe(names.ApplierHealthzPath, healthz.Ping),
			names.ApplierReadyzPath:  probe(names.ApplierReadyzPath, ready),
		}},
		HealthProbeBindAddress: "0",
		LeaderElection:         false,
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{c.namespace: {}}},
	}
}
