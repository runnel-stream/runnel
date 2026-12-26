// Command runnel-operator runs the operator: it validates Pipelines and runs
// Runs as node pods, talking to the coordinator's API.
//
// It uses the in-cluster config, or the kubeconfig named by --kubeconfig;
// no other kubeconfig is ever read. SIGTERM or SIGINT stops it with exit 0.
//
// Its metrics endpoint (--metrics-bind-address) serves controller-runtime's
// metrics and Runnel's own. When OTEL_EXPORTER_OTLP_ENDPOINT is set, the
// spans of runs and node attempts are pushed there by OTLP over HTTP, a
// --trace-ratio of the runs (see package telemetry).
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
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/internal/allowlist"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/imagemirror"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/notify"
	"runnel.stream/runnel/internal/operator"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/registry"
	"runnel.stream/runnel/internal/spanexport"
	"runnel.stream/runnel/internal/telemetry"
)

// Exit codes.
const (
	exitOK    = 0
	exitError = 1 // the manager could not be built or failed
	exitUsage = 2 // invalid flags
)

// defaultTokenFile is where the projected token for the coordinator's API
// is mounted.
const defaultTokenFile = "/var/run/secrets/" + names.Product + "/token"

// defaultDeniedNamespaces are the namespaces where Runs are refused unless
// --deny-namespace is given: the platform's own and Kubernetes' own.
var defaultDeniedNamespaces = []string{names.SystemNamespace, "kube-system", "kube-public", "kube-node-lease"}

// readyTimeout bounds the cache check of one readiness probe.
const readyTimeout = time.Second

const (
	// defaultTraceRatio is the default of --trace-ratio.
	defaultTraceRatio = 1.0
	// minSeriesLimit is the least --metrics-series-limit.
	minSeriesLimit = 100
	// telemetryShutdownTimeout bounds the last push of the telemetry.
	telemetryShutdownTimeout = 5 * time.Second
	// defaultQueuePoll and minQueuePoll are the default and the least of
	// --queue-poll; defaultQueueConcurrency is that of --queue-concurrency.
	defaultQueuePoll        = 2 * time.Second
	minQueuePoll            = 100 * time.Millisecond
	defaultQueueConcurrency = 4
)

// Seams of the tests; zero keeps the defaults: controller-runtime's for
// the controllers (a cache sync timeout of 2 min, unique names) and the
// start check of the queue dispatcher, the schedule controller and the
// cost meter (every 10 s).
var (
	controllerDefaults ctrlconfig.Controller
	queueStartCheck    time.Duration
)

// Defaults of the certificate authority's flags.
const (
	defaultCAValidity    = 8760 * time.Hour
	defaultCertValidity  = 720 * time.Hour
	defaultCAPropagation = time.Hour
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

// config is the parsed command line.
type config struct {
	kubeconfig              string
	coordinatorURL          string
	tokenFile               string
	concurrency             int
	queuePoll               time.Duration // the queue dispatcher's poll interval
	queueConcurrency        int           // Queues dispatched at once
	metricsAddr, healthAddr string
	leaderElect             bool
	leaderElectionNamespace string
	allowHosts              []string
	kubeQPS                 float64
	kubeBurst               int
	// tls makes the operator the certificate authority and the
	// coordinator's API https; the validities configure the CA.
	tls                                     bool
	caValidity, certValidity, caPropagation time.Duration
	// traceRatio is the fraction of runs whose spans are pushed.
	traceRatio float64
	// seriesLimit is the most series of one metric per namespace.
	seriesLimit int
	// notifyAnyAddress is --notify-allow-any-address-for-tests: notifiers
	// may call any address, http included. For kind tests only.
	notifyAnyAddress bool
	// notifyRefuse are the --notify-refuse-cidr ranges no notifier may
	// reach besides the built-in ones, masked, IPv4 in plain form.
	notifyRefuse []netip.Prefix
	// costMeter is --cost-meter: the leader meters what the machines
	// cost, once a minute (operator.CostMeter).
	costMeter bool
	// operator holds every operator.Config field set by flags; the
	// clients are filled in by run.
	operator operator.Config
	// coordTLS is the TLS config of the span exporter to the coordinator,
	// set by newManager once it has built the certificate authority; nil
	// without --tls.
	coordTLS *laterTLS
}

// laterTLS is a TLS config func set after it is handed out: the span
// exporter is built before the telemetry, which comes before newManager
// and the certificate authority that holds the coordinator's CA bundle.
// Until it is set a connection waits for it, at most wait (5 s) and no
// longer than the dial's context, then fails: no connection is made
// without it, and the spans of that batch are dropped and counted.
type laterTLS struct {
	f     atomic.Pointer[func() (*tls.Config, error)]
	ready chan struct{} // closed by the first set
	once  sync.Once
	wait  time.Duration
}

// laterTLSWait bounds how long a connection waits for the TLS config.
const laterTLSWait = 5 * time.Second

func newLaterTLS() *laterTLS { return &laterTLS{ready: make(chan struct{}), wait: laterTLSWait} }

func (l *laterTLS) set(f func() (*tls.Config, error)) {
	l.f.Store(&f)
	l.once.Do(func() { close(l.ready) })
}

func (l *laterTLS) config(ctx context.Context) (*tls.Config, error) {
	if f := l.f.Load(); f != nil {
		return (*f)()
	}
	t := time.NewTimer(l.wait)
	defer t.Stop()
	select {
	case <-l.ready:
		return (*l.f.Load())()
	case <-ctx.Done():
		return nil, fmt.Errorf("no CA bundle yet: %w", ctx.Err())
	case <-t.C:
		return nil, fmt.Errorf("no CA bundle after %s", l.wait)
	}
}

// spanExporter is the exporter of the operator's spans to the run history,
// through the coordinator of c (spanexport.NewCoordinatorExporter) with the token
// of its token file. With --tls it sets c.coordTLS, which newManager sets
// in its turn.
func spanExporter(ctx context.Context, c *config) (sdktrace.SpanExporter, error) {
	var tlsConfig func(context.Context) (*tls.Config, error)
	if c.tls {
		c.coordTLS = newLaterTLS()
		tlsConfig = c.coordTLS.config
	}
	return spanexport.NewCoordinatorExporter(ctx, c.coordinatorURL, fileToken(c.tokenFile), tlsConfig)
}

// stringList is a repeatable string flag.
type stringList []string

func (l *stringList) String() string { return strings.Join(*l, ",") }

func (l *stringList) Set(v string) error {
	if v == "" {
		return errors.New("empty value")
	}
	*l = append(*l, v)
	return nil
}

// prefixList is the repeatable --notify-refuse-cidr flag: each value a
// CIDR, kept masked, an IPv4-mapped one (::ffff:a.b.c.d/n, n >= 96) as the
// IPv4 prefix it means; a mapped one shorter than /96 is refused.
type prefixList []netip.Prefix

func (l *prefixList) String() string {
	ss := make([]string, len(*l))
	for i, p := range *l {
		ss[i] = p.String()
	}
	return strings.Join(ss, ",")
}

func (l *prefixList) Set(v string) error {
	p, err := netip.ParsePrefix(v)
	if err != nil {
		return fmt.Errorf("%q is not a CIDR such as 10.0.0.0/8 or 2600:1900::/28", v)
	}
	if p.Addr().Is4In6() {
		if p.Bits() < 96 {
			return fmt.Errorf("%q is IPv4-mapped but shorter than /96: write the IPv4 or IPv6 range meant", v)
		}
		p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
	}
	*l = append(*l, p.Masked())
	return nil
}

// notifyTestOnlyWarning is logged, at error level, at every start with
// --notify-allow-any-address-for-tests.
const notifyTestOnlyWarning = "TEST ONLY: --" + names.NotifyAnyAddressFlag + " is set: notifiers may call any address, " +
	"the cluster's own services and the cloud metadata service included; never set it outside a test cluster"

// notifyRefuseIgnoredWarning follows it when --notify-refuse-cidr is
// given too.
const notifyRefuseIgnoredWarning = "TEST ONLY: --notify-refuse-cidr has no effect while --" + names.NotifyAnyAddressFlag + " is set"

// testOnlyWarnings are the lines logged at error level at start for the
// test-only flags set in c; none in production.
func testOnlyWarnings(c config) []string {
	if !c.notifyAnyAddress {
		return nil
	}
	w := []string{notifyTestOnlyWarning}
	if len(c.notifyRefuse) > 0 {
		w = append(w, notifyRefuseIgnoredWarning)
	}
	return w
}

// notifyOptions are the rules of the one client every notifier delivery
// goes through.
func notifyOptions(c config) notify.Options {
	return notify.Options{AllowAnyAddress: c.notifyAnyAddress, Refuse: slices.Clone(c.notifyRefuse)}
}

// namespaceList is the repeatable --deny-namespace flag. The first use
// replaces the default; an empty value adds nothing, so
// --deny-namespace= denies no namespace.
type namespaceList struct {
	list  *[]string
	given bool
}

func (l *namespaceList) String() string {
	if l.list == nil {
		return ""
	}
	return strings.Join(*l.list, ",")
}

func (l *namespaceList) Set(v string) error {
	if !l.given {
		*l.list, l.given = nil, true
	}
	if v != "" {
		*l.list = append(*l.list, v)
	}
	return nil
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var c config
	o := &c.operator
	fs := flag.NewFlagSet(names.OperatorName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "kubeconfig file to use instead of the in-cluster config")
	fs.StringVar(&o.ShimImage, "shim-image", "", "image of the shim's init container in node pods (required)")
	fs.StringVar(&o.CoordinatorAddr, "coordinator-addr", "", "host:port of the coordinator as node pods reach it (required)")
	fs.StringVar(&c.coordinatorURL, "coordinator-url", "", "base URL of the coordinator's API, e.g. https://host:8045 (required); https with --tls, http without")
	fs.StringVar(&c.tokenFile, "coordinator-token-file", defaultTokenFile, "file holding the token presented to the coordinator's API; read on every request")
	fs.IntVar(&c.concurrency, "concurrency", 16, "Runs reconciled at once")
	fs.DurationVar(&c.queuePoll, "queue-poll", defaultQueuePoll,
		"how often a Queue with a free slot is asked for work; a second longer per 100 Queues, at most a minute; at least 100ms")
	fs.IntVar(&c.queueConcurrency, "queue-concurrency", defaultQueueConcurrency, "Queues dispatched at once")
	fs.StringVar(&c.metricsAddr, "metrics-bind-address", ":8080", "address of the metrics endpoint; 0 disables it")
	fs.StringVar(&c.healthAddr, "health-probe-bind-address", ":8081", "address serving /healthz and /readyz")
	fs.BoolVar(&c.leaderElect, "leader-elect", true, "elect a leader through a Lease in the operator's own namespace (see --leader-election-namespace)")
	fs.StringVar(&c.leaderElectionNamespace, "leader-election-namespace", "",
		"namespace of the leader-election Lease; empty: the operator's own namespace, or "+names.SystemNamespace+" with --kubeconfig")
	fs.DurationVar(&o.BackoffMin, "backoff-min", operator.DefaultBackoffMin, "shortest restart and retry backoff")
	fs.DurationVar(&o.BackoffMax, "backoff-max", operator.DefaultBackoffMax, "longest restart and retry backoff")
	fs.DurationVar(&o.ProgressTimeout, "progress-timeout", operator.DefaultProgressTimeout, "bound of each read of a run's state from the coordinator")
	fs.DurationVar(&o.PullDeadline, "pull-deadline", operator.DefaultPullDeadline, "how long a node's image may keep failing to pull, from its first failed pull, before the run fails")
	var mirrors stringList
	fs.Var(&mirrors, "image-mirror",
		"FROM=TO: pull the images of nodes under the registry path FROM from TO instead, tag and digest kept, e.g. "+
			"ghcr.io/team=mirror.example.com/team; the longest FROM wins; an image TO lacks fails to pull, FROM is not tried; "+
			"never the shim's image; repeatable")
	fs.DurationVar(&o.ProgressSettle, "progress-settle", operator.DefaultProgressSettle, "how long to wait for the coordinator to settle a failed attempt's progress")
	fs.Float64Var(&c.kubeQPS, "kube-api-qps", kube.DefaultQPS, "client-side limit of Kubernetes API requests per second")
	fs.IntVar(&c.kubeBurst, "kube-api-burst", kube.DefaultBurst, "burst allowed above --kube-api-qps")
	fs.IntVar(&o.KeepFinishedPods, "keep-finished-pods", operator.DefaultKeepFinishedPods, "finished pods kept per node")
	fs.DurationVar(&o.KeepEndedRuns, "keep-ended-runs", operator.DefaultKeepEndedRuns,
		"how long after its end a plain Run (not a Queue's) is deleted, once its final record is in the run history; 0 never deletes one")
	fs.DurationVar(&o.ScaleDownDelay, "scale-down-delay", operator.DefaultScaleDownDelay,
		"how long the desired replicas of a parallel node must stay lower before they drop; 0 drops them at once")
	fs.Var((*stringList)(&c.allowHosts), "registry-allow-host",
		"registry host image metadata may be read from: an exact host, or a suffix starting with a dot; repeatable; "+
			"none allows any host. It restricts which registries a pipeline author may name, rill registries included, and is recommended in "+
			"production; token realms and redirects are covered by the operator's address guard, not by this list")
	fs.BoolVar(&c.tls, "tls", true, "run the certificate authority: the coordinator and the credential broker serve TLS with certificates the operator issues, "+
		"node pods and the operator verify the coordinator's under "+names.CoordinatorServerName+" and the broker's under its Service's name")
	fs.DurationVar(&c.caValidity, "ca-validity", defaultCAValidity, "validity of a CA certificate; a new CA is made at half of it")
	fs.DurationVar(&c.certValidity, "cert-validity", defaultCertValidity, "validity of the serving certificates of the coordinator and the broker; renewed at half of it")
	fs.DurationVar(&c.caPropagation, "ca-propagation", defaultCAPropagation, "how long a new CA is published before it signs; below half of --ca-validity")
	fs.StringVar(&o.BrokerAddr, "broker-addr", operator.DefaultBrokerAddr,
		"URL of the credential broker as node pods reach it: the "+names.EnvBrokerAddr+" of the pods of nodes with credentials; "+
			"https with --tls, http without (default with --tls=false: "+operator.DefaultPlaintextBrokerAddr+")")
	fs.StringVar(&o.RedirectAllow, "redirect-allow", "", "the node pods' "+names.EnvRedirectAllow+
		": where a coordinator's redirect may lead the shim, comma-separated host names, host suffixes starting with a dot, IPs or CIDRs")
	fs.Float64Var(&c.traceRatio, "trace-ratio", defaultTraceRatio,
		"fraction of runs whose spans are pushed (OTEL_EXPORTER_OTLP_ENDPOINT), from 0 to 1")
	fs.IntVar(&c.seriesLimit, "metrics-series-limit", telemetry.DefaultSeriesLimit,
		fmt.Sprintf("most series of one metric per namespace (per process for the process's own metrics); further ones go to that metric's overflow series of the namespace; at least %d", minSeriesLimit))
	fs.BoolVar(&c.notifyAnyAddress, names.NotifyAnyAddressFlag, false,
		"TEST ONLY: notifiers may call any address, http included; never outside a test cluster")
	fs.Var((*prefixList)(&c.notifyRefuse), "notify-refuse-cidr",
		"a range no notifier may reach besides the built-in private and reserved ones, e.g. the cluster's IPv6 or publicly "+
			"routable pod, Service and node ranges; repeatable")
	fs.BoolVar(&c.costMeter, "cost-meter", true,
		"meter what the cluster's machines cost each minute and send it to the run history; needs get, list and watch on nodes and pricelists, and on pods in "+
			names.SystemNamespace)
	o.DeniedNamespaces = slices.Clone(defaultDeniedNamespaces)
	fs.Var(&namespaceList{list: &o.DeniedNamespaces}, "deny-namespace",
		"namespace where Runs and Pipelines are refused; repeatable; replaces the default "+
			strings.Join(defaultDeniedNamespaces, ",")+"; an empty value denies none")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	for _, req := range []struct{ name, val string }{
		{"--shim-image", o.ShimImage}, {"--coordinator-addr", o.CoordinatorAddr},
		{"--coordinator-url", c.coordinatorURL}, {"--coordinator-token-file", c.tokenFile},
	} {
		if req.val == "" {
			return c, fmt.Errorf("%s is required", req.name)
		}
	}
	if host, port, err := net.SplitHostPort(o.CoordinatorAddr); err != nil || host == "" || port == "" {
		return c, fmt.Errorf("--coordinator-addr %q is not host:port", o.CoordinatorAddr)
	}
	if u, err := url.Parse(c.coordinatorURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return c, fmt.Errorf("--coordinator-url %q is not an http(s) URL", c.coordinatorURL)
	} else if c.tls && u.Scheme != "https" {
		return c, fmt.Errorf("--coordinator-url %q must be https with --tls", c.coordinatorURL)
	} else if !c.tls && u.Scheme != "http" {
		return c, fmt.Errorf("--coordinator-url %q must be http with --tls=false", c.coordinatorURL)
	}
	var err error
	if o.ImageMirrors, err = imagemirror.Parse(mirrors); err != nil {
		return c, err
	}
	brokerAddrSet := false
	fs.Visit(func(f *flag.Flag) { brokerAddrSet = brokerAddrSet || f.Name == "broker-addr" })
	if !c.tls && !brokerAddrSet {
		o.BrokerAddr = operator.DefaultPlaintextBrokerAddr
	}
	if u, err := url.Parse(o.BrokerAddr); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return c, fmt.Errorf("--broker-addr %q is not an http(s) URL", o.BrokerAddr)
	} else if c.tls && u.Scheme != "https" {
		// Node pods verify the broker with the CA bundle, as they verify
		// the coordinator: both serve the certificate the operator issues.
		return c, fmt.Errorf("--broker-addr %q must be https with --tls", o.BrokerAddr)
	} else if !c.tls && u.Scheme != "http" {
		// Without the certificate authority node pods get no CA bundle.
		return c, fmt.Errorf("--broker-addr %q must be http with --tls=false", o.BrokerAddr)
	}
	if _, err := allowlist.Parse(o.RedirectAllow); err != nil {
		return c, fmt.Errorf("--redirect-allow: %w", err)
	}
	switch {
	case c.concurrency < 1:
		return c, fmt.Errorf("--concurrency %d is below 1", c.concurrency)
	case c.queuePoll < minQueuePoll:
		return c, fmt.Errorf("--queue-poll %s is below %s", c.queuePoll, minQueuePoll)
	case c.queueConcurrency < 1:
		return c, fmt.Errorf("--queue-concurrency %d is below 1", c.queueConcurrency)
	case c.kubeQPS <= 0:
		return c, fmt.Errorf("--kube-api-qps %v is not positive", c.kubeQPS)
	case c.kubeBurst < 1:
		return c, fmt.Errorf("--kube-api-burst %d is below 1", c.kubeBurst)
	case o.BackoffMin <= 0:
		return c, fmt.Errorf("--backoff-min %s is not positive", o.BackoffMin)
	case o.BackoffMax < o.BackoffMin:
		return c, fmt.Errorf("--backoff-max %s is below --backoff-min %s", o.BackoffMax, o.BackoffMin)
	case o.PullDeadline <= 0:
		return c, fmt.Errorf("--pull-deadline %s is not positive", o.PullDeadline)
	case o.ProgressSettle <= 0:
		return c, fmt.Errorf("--progress-settle %s is not positive", o.ProgressSettle)
	case o.ProgressTimeout <= 0:
		return c, fmt.Errorf("--progress-timeout %s is not positive", o.ProgressTimeout)
	case o.KeepFinishedPods < 1:
		return c, fmt.Errorf("--keep-finished-pods %d is below 1", o.KeepFinishedPods)
	case o.ScaleDownDelay < 0:
		return c, fmt.Errorf("--scale-down-delay %s is negative", o.ScaleDownDelay)
	case o.KeepEndedRuns < 0:
		return c, fmt.Errorf("--keep-ended-runs %s is negative", o.KeepEndedRuns)
	case c.caValidity <= 0:
		return c, fmt.Errorf("--ca-validity %s is not positive", c.caValidity)
	case c.certValidity <= 0:
		return c, fmt.Errorf("--cert-validity %s is not positive", c.certValidity)
	case c.caPropagation <= 0:
		return c, fmt.Errorf("--ca-propagation %s is not positive", c.caPropagation)
	case c.caPropagation >= c.caValidity/2:
		return c, fmt.Errorf("--ca-propagation %s is not below half of --ca-validity %s", c.caPropagation, c.caValidity)
	case !(c.traceRatio >= 0 && c.traceRatio <= 1):
		return c, fmt.Errorf("--trace-ratio %v is not between 0 and 1", c.traceRatio)
	case c.seriesLimit < minSeriesLimit:
		return c, fmt.Errorf("--metrics-series-limit %d is below %d", c.seriesLimit, minSeriesLimit)
	}
	return c, nil
}

// fileToken returns a token source reading path on every call, so a
// rotated projected token is picked up.
func fileToken(path string) func() (string, error) {
	return func() (string, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(b)), nil
	}
}

// run is the whole command; it returns the exit code.
func run(ctx context.Context, args []string, stderr io.Writer) int {
	logf := func(format string, a ...any) {
		fmt.Fprintf(stderr, names.OperatorName+": "+format+"\n", a...)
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
	for _, w := range testOnlyWarnings(c) {
		logger.Error(nil, w)
	}
	// The run and attempt spans are kept in the run history through the
	// coordinator, whose URL is required, whether or not they also go to
	// an OTLP endpoint.
	hist, err := spanExporter(ctx, &c)
	if err != nil {
		logf("span exporter: %v", err)
		return exitError
	}
	// Runnel's metrics join controller-runtime's on its registry, which the
	// manager's metrics endpoint serves.
	tel, err := telemetry.Setup(ctx, telemetry.Options{Service: names.OperatorService, Registerer: ctrlmetrics.Registry,
		TraceRatio: c.traceRatio, SeriesLimit: c.seriesLimit, History: hist})
	if err != nil {
		logf("%v", err)
		return exitError
	}
	defer shutdownTelemetry(tel, logf)
	c.operator.Tracer = tel.ExportedTracer() // never nil: the history always takes the spans
	if c.operator.Metrics, err = operator.NewMetrics(tel.MeterProvider); err != nil {
		logf("metrics: %v", err)
		return exitError
	}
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

// shutdownTelemetry pushes what is pending, within
// telemetryShutdownTimeout, and stops the providers.
func shutdownTelemetry(tel *telemetry.Providers, logf func(string, ...any)) {
	ctx, cancel := context.WithTimeout(context.Background(), telemetryShutdownTimeout)
	defer cancel()
	if err := tel.Shutdown(ctx); err != nil {
		logf("telemetry: %v", err)
	}
}

// newManager builds the manager with its controllers (Pipelines,
// projects, Runs, Queues, Schedules, Notifiers), the cost meter unless
// --cost-meter=false, and its probes. /readyz waits for
// every informer of the manager's cache: Pipelines, Runs and the labelled
// Namespaces; Queues (Schedules, Notifiers) only once the queue dispatcher
// (the schedule controller, the notifier controller) has started, which it
// does only when its kind is servable (operator.QueueReconciler.SetupWithManager,
// operator.ScheduleReconciler.SetupWithManager,
// operator.NotifierReconciler.SetupWithManager); and Nodes, PriceLists
// and the pods of the system namespace only once the cost meter has
// started, which it does only when it may list and watch them, its
// informers removed again if its start fails
// (operator.CostMeter.SetupWithManager). So an operator upgraded before
// deploy/base becomes ready and runs Runs.
func newManager(c config, logger logr.Logger) (ctrl.Manager, error) {
	cfg, err := kube.RESTConfig(c.kubeconfig, float32(c.kubeQPS), c.kubeBurst)
	if err != nil {
		return nil, err
	}
	scheme, err := kube.NewScheme()
	if err != nil {
		return nil, err
	}
	opts := managerOptions(c, scheme)
	opts.Logger = logger
	mgr, err := ctrl.NewManager(cfg, opts)
	if err != nil {
		return nil, fmt.Errorf("manager: %w", err)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return nil, err
	}
	if err := mgr.AddReadyzCheck("readyz", func(r *http.Request) error {
		ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
		defer cancel()
		if !mgr.GetCache().WaitForCacheSync(ctx) {
			return errors.New("caches not synced")
		}
		return nil
	}); err != nil {
		return nil, err
	}

	oc := c.operator
	oc.Images = registry.New(registry.Options{AllowHosts: c.allowHosts})
	oc.RegistryAllowHosts = c.allowHosts
	pipelines := &operator.PipelineReconciler{Client: mgr.GetClient(), DeniedNamespaces: oc.DeniedNamespaces,
		AllowHosts: c.allowHosts}
	if err := pipelines.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("pipeline controller: %w", err)
	}
	projects := &operator.Projects{Config: cfg, Scheme: scheme, HTTPClient: mgr.GetHTTPClient(),
		Mapper: mgr.GetRESTMapper(), Denied: oc.DeniedNamespaces}
	if err := projects.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("project controller: %w", err)
	}
	var tlsConfig func() (*tls.Config, error)
	if c.tls {
		// Secrets and ConfigMaps are read and written without a cache: the
		// operator may not watch them cluster-wide.
		direct, err := client.New(cfg, client.Options{Scheme: scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()})
		if err != nil {
			return nil, fmt.Errorf("pki client: %w", err)
		}
		oc.PKI = &operator.PKI{Client: direct, Namespace: names.SystemNamespace, Projects: projects, Options: pkiOptions(c)}
		if err := mgr.Add(oc.PKI); err != nil {
			return nil, fmt.Errorf("pki: %w", err)
		}
		tlsConfig = bundleTLS(oc.PKI)
		if c.coordTLS != nil {
			c.coordTLS.set(tlsConfig)
		}
	}
	oc.Coord = coordapi.NewClient(c.coordinatorURL, fileToken(c.tokenFile), tlsConfig,
		coordapi.WithObserver(oc.Metrics.ObserveCoordinator))
	if err := (&operator.RunReconciler{Client: mgr.GetClient(), Cfg: oc, Projects: projects}).SetupWithManager(mgr, c.concurrency); err != nil {
		return nil, fmt.Errorf("run controller: %w", err)
	}
	queues := coordapi.NewQueueClient(c.coordinatorURL, fileToken(c.tokenFile), tlsConfig,
		coordapi.WithObserver(oc.Metrics.ObserveCoordinator))
	dispatcher := &operator.QueueReconciler{Client: mgr.GetClient(), Queues: queues, Projects: projects,
		Poll: c.queuePoll, Metrics: oc.Metrics, Recorder: mgr.GetEventRecorder(names.OperatorName), Now: time.Now,
		StartCheck: queueStartCheck}
	if err := dispatcher.SetupWithManager(mgr, c.queueConcurrency); err != nil {
		return nil, fmt.Errorf("queue controller: %w", err)
	}
	schedules := &operator.ScheduleReconciler{Client: mgr.GetClient(), Projects: projects, Now: time.Now,
		Recorder: mgr.GetEventRecorder(names.OperatorName), StartCheck: queueStartCheck}
	if err := schedules.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("schedule controller: %w", err)
	}
	// Every notifier delivery goes through this one client: its options
	// decide what may be dialled and whether a URL may be http.
	notifyClient := notify.NewClient(notifyOptions(c))
	notifiers := &operator.NotifierReconciler{Client: mgr.GetClient(), Projects: projects, Now: time.Now,
		Recorder: mgr.GetEventRecorder(names.OperatorName), StartCheck: queueStartCheck,
		AllowAny: c.notifyAnyAddress, Refuse: c.notifyRefuse, Notify: notifyClient}
	if err := notifiers.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("notifier controller: %w", err)
	}
	deliveries := &operator.DeliveryReconciler{Client: mgr.GetClient(), Projects: projects, Now: time.Now,
		Recorder: mgr.GetEventRecorder(names.OperatorName), StartCheck: queueStartCheck,
		AllowAny: c.notifyAnyAddress, Notify: notifyClient}
	if err := deliveries.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("delivery controller: %w", err)
	}
	if c.costMeter {
		meter := &operator.CostMeter{Client: mgr.GetClient(), Projects: projects, Coord: oc.Coord,
			SystemNamespace: names.SystemNamespace, Now: time.Now, Metrics: oc.Metrics, StartCheck: queueStartCheck}
		if err := meter.SetupWithManager(mgr); err != nil {
			return nil, fmt.Errorf("cost meter: %w", err)
		}
	}
	return mgr, nil
}

// pkiOptions are the certificate authority's options for c: a serving
// certificate for the coordinator's Service and one, with its own key, for
// the broker's.
func pkiOptions(c config) pki.Options {
	return pki.Options{
		CAValidity: c.caValidity, LeafValidity: c.certValidity, Propagation: c.caPropagation,
		DNSNames: pki.CoordinatorDNSNames(), BrokerDNSNames: pki.BrokerDNSNames(),
	}
}

// bundleTLS is the client configuration of the coordinator's API: it
// trusts the CA bundle p holds, under the coordinator's server name. Before
// p's first pass there is none, and it fails.
func bundleTLS(p *operator.PKI) func() (*tls.Config, error) {
	return func() (*tls.Config, error) {
		b := p.Bundle()
		if b == nil {
			return nil, errors.New("no CA bundle yet")
		}
		pool, err := pki.Pool(b)
		if err != nil {
			return nil, err
		}
		return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: names.CoordinatorServerName}, nil
	}
}

// managerOptions are the manager's options for c.
func managerOptions(c config, scheme *runtime.Scheme) ctrl.Options {
	// Out of cluster there is no own namespace to hold the Lease.
	leaseNamespace := c.leaderElectionNamespace
	if leaseNamespace == "" && c.kubeconfig != "" {
		leaseNamespace = names.SystemNamespace
	}
	// Of the Namespaces only the labelled ones are cached: they are the
	// candidates for enrolment. Node pods are cached per enrolled namespace
	// by operator.Projects, not here; here only the pods of the operator's
	// own namespace, which the cost meter reads (the operator may not list
	// pods cluster-wide). Nothing else reads pods through this cache.
	projects := labels.SelectorFromSet(labels.Set{names.LabelEnvironment: names.EnvironmentEnabled})
	return ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsserver.Options{BindAddress: c.metricsAddr},
		HealthProbeBindAddress:        c.healthAddr,
		LeaderElection:                c.leaderElect,
		LeaderElectionID:              names.OperatorLeaderLease,
		LeaderElectionNamespace:       leaseNamespace,
		LeaderElectionReleaseOnCancel: true,
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&corev1.Namespace{}: {Label: projects},
			&corev1.Pod{}:       {Namespaces: map[string]cache.Config{names.SystemNamespace: {}}},
		}},
		Controller: controllerDefaults,
	}
}
