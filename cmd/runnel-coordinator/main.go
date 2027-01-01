// Command runnel-coordinator runs the coordinator: it accepts shim
// connections, records every node output port as a durable stream on an
// S3-compatible object store or a GCS bucket and delivers those streams
// downstream.
//
// With --kube it runs in a cluster: node pods are identified by their
// service-account tokens and run topologies are read from Run objects, and
// the HTTP API serves the operator (coordapi) and, under /read/v1, the
// streams and checkpoints of runs to readers RBAC allows (readapi); under
// /queue/v1 it serves the items of Queues to callers RBAC allows
// (queueapi) and under /dispatch/v1 the operator's queue dispatcher, and
// the queue storage is swept every --queue-sweep.
// Without it, for the local test harness, tokens come from a JSON auth
// file and run topologies from a directory of JSON files (see
// coord.NewFileAuth and coord.NewFileTopology), the API, when enabled,
// accepts one static bearer token, and the read API is not served. With
// --tls-dir both the shim port and the API serve TLS with the certificate
// and key in that directory (reloaded when they change); --plaintext serves
// both without, and one of the two is required. Each run is served by the
// one replica that owns it: a HELLO or an API request for a run another
// member owns is redirected there, and the runs that move away when the
// membership changes are evicted. With --kube each replica holds a Lease in
// the system namespace, named after its pod (env POD_NAME, POD_UID) and
// announcing POD_IP with the ports of --listen and --api-listen, and the
// live Leases are the membership (see kube.LeaseMembers); with
// --members-file and --member-id it is read from that file (see
// member.NewFile); with neither this replica owns every run. S3
// credentials come from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
// --gcs-bucket keeps the streams in a GCS bucket instead, through Google's
// client with Application Default Credentials. SIGTERM or SIGINT
// stops the membership (deleting the Lease), evicts every run so that shims
// go to the new owners, shuts the server down (logs are closed, not sealed)
// and exits 0.
//
// The process metrics are served in Prometheus text format on
// --metrics-listen, path /metrics, in plain HTTP whatever --tls-dir says;
// when OTEL_EXPORTER_OTLP_ENDPOINT is set they, and traces, are also pushed
// there by OTLP over HTTP (see package telemetry).
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/objstore/gcs"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/spanexport"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/telemetry"
	"runnel.stream/runnel/internal/tlsutil"
)

const (
	envAccessKey = "AWS_ACCESS_KEY_ID"
	envSecretKey = "AWS_SECRET_ACCESS_KEY"
	// shutdownTimeout bounds Server.Shutdown after a signal.
	shutdownTimeout = 10 * time.Second
	// probeTimeout bounds one startup probe of the object store.
	probeTimeout = 30 * time.Second
	// defaultStoreWait is the default of --store-wait.
	defaultStoreWait = 2 * time.Minute
	// minStoreTimeout is the least --store-timeout.
	minStoreTimeout = time.Second
	// minSeriesLimit is the least --metrics-series-limit.
	minSeriesLimit = 100
	// defaultMetricsListen is the default of --metrics-listen.
	defaultMetricsListen = ":8046"
	// defaultTraceRatio is the default of --trace-ratio.
	defaultTraceRatio = 1.0
	// telemetryShutdownTimeout bounds the last push of the telemetry.
	telemetryShutdownTimeout = 5 * time.Second
	// defaultIdleEvict is the default of --idle-evict.
	defaultIdleEvict = 10 * time.Minute
	// defaultBatchAge, defaultBatchLeaseGrace and defaultBatchRefresh are
	// the defaults of --batch-age, --batch-lease-grace and --batch-refresh.
	defaultBatchAge        = time.Second
	defaultBatchLeaseGrace = 30 * time.Second
	defaultBatchRefresh    = 15 * time.Second
	// defaultRetentionSweep, defaultRetentionAdopt and
	// defaultRetentionDefault are the defaults of --retention-sweep,
	// --retention-adopt and --retention-default.
	defaultRetentionSweep   = 10 * time.Minute
	defaultRetentionAdopt   = 24 * time.Hour
	defaultRetentionDefault = 168 * time.Hour
	// defaultTrimInterval is the default of --trim-interval.
	defaultTrimInterval = time.Minute
	// defaultSegmentCacheBytes is the default of --segment-cache-bytes.
	defaultSegmentCacheBytes = "256Mi"
	// membersPoll is how often --members-file is checked for changes.
	membersPoll = 200 * time.Millisecond
	// reassignTimeout bounds the wait for the evictions of one membership
	// change; a later change is acted on only after it.
	reassignTimeout = 30 * time.Second
	// evictAllTimeout bounds the evictions at shutdown. With the Lease
	// deletion (3 s) and shutdownTimeout it stays within the pod's
	// termination grace period (30 s).
	evictAllTimeout = 10 * time.Second
)

// The downward-API environment of a coordinator pod, required with --kube.
const (
	envPodName = "POD_NAME"
	envPodUID  = "POD_UID"
	envPodIP   = "POD_IP"
)

// defaultKubeAPIListen is where the API listens with --kube.
var defaultKubeAPIListen = fmt.Sprintf(":%d", names.APIPort)

// defaultOperatorUser is the service account of the operator.
var defaultOperatorUser = "system:serviceaccount:" + names.SystemNamespace + ":" + names.OperatorName

// defaultBrokerUser is the service account of the credential broker, the
// only caller of the history route of mint audits.
var defaultBrokerUser = "system:serviceaccount:" + names.SystemNamespace + ":" + names.BrokerName

// defaultConsoleUser is the service account of the console, the only
// reader of the read API's history routes, and of the streams of a
// namespace that is gone; with the operator, the reader of a run's
// progress.
var defaultConsoleUser = "system:serviceaccount:" + names.SystemNamespace + ":" + names.ConsoleName

// Exit codes.
const (
	exitOK    = 0
	exitError = 1 // the store or a listener failed
	exitUsage = 2 // invalid flags
)

// collectorLimitPercent is the share of --memory-limit the Go collector is
// held to; the rest is for what the runtime does not count (stacks,
// fragmentation, the binary).
const collectorLimitPercent = 90

// envGoMemLimit is the Go runtime's own memory limit variable.
const envGoMemLimit = "GOMEMLIMIT"

// collectorLimit is the memory limit to give the Go collector for a process
// limit of limit bytes: collectorLimitPercent of it, or 0 (leave the
// runtime as it is) when limit is 0 or GOMEMLIMIT is set.
func collectorLimit(limit int64, getenv func(string) string) int64 {
	if limit <= 0 || getenv(envGoMemLimit) != "" {
		return 0
	}
	return limit / 100 * collectorLimitPercent
}

// runBudget is the memory c's limit leaves for runs, logged with what it is
// enough for; 0 without a limit.
func runBudget(c config, logf func(string, ...any)) int64 {
	b := coord.RunBudget(int64(c.memoryLimit), int64(c.cacheBytes))
	if b == 0 {
		return 0
	}
	cc := coord.Config{Segment: c.segment}
	per := cc.StreamBytes() + cc.ReaderBytes() + 2*cc.SessionBytes()
	logf("memory for runs: %d MiB, enough for %d output streams with one reader each at once; a run that does not fit waits", b>>20, b/per)
	if b < per {
		logf("--memory-limit %s leaves no room for two runs at once beside a segment cache of %s: runs are loaded one at a time; raise it, or lower --segment-cache-bytes",
			c.memoryLimit.String(), c.cacheBytes.String())
	}
	return b
}

// quantity is a flag of bytes written as a Kubernetes quantity (256Mi,
// 1G, 0), not negative.
type quantity int64

func (q *quantity) String() string {
	return resource.NewQuantity(int64(*q), resource.BinarySI).String()
}

func (q *quantity) Set(s string) error {
	v, err := resource.ParseQuantity(s)
	if err != nil {
		return err
	}
	n, ok := v.AsInt64()
	if !ok || n < 0 {
		return fmt.Errorf("%q is not a whole number of bytes from 0", s)
	}
	*q = quantity(n)
	return nil
}

func mustQuantity(s string) quantity {
	var q quantity
	if err := q.Set(s); err != nil {
		panic(err)
	}
	return q
}

// storeConfig describes the object store: the GCS bucket when gcs.Bucket
// is set, the S3 one otherwise.
type storeConfig struct {
	s3  objstore.S3Config
	gcs gcs.Config
}

// storeFactory opens the object store described by the flags.
type storeFactory func(ctx context.Context, c storeConfig) (objstore.Store, error)

// newStore opens the GCS bucket when one is given, the S3 bucket otherwise.
func newStore(ctx context.Context, c storeConfig) (objstore.Store, error) {
	if c.gcs.Bucket != "" {
		return gcs.New(ctx, c.gcs)
	}
	return objstore.NewS3(ctx, c.s3)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Getenv, os.Stderr, newStore))
}

// namedFlag is a flag's name and value, for the checks of parseFlags.
type namedFlag struct{ name, val string }

// config is the parsed command line.
type config struct {
	listen, debugAddr     string
	metricsListen         string
	metricsRunLabel       bool
	traceRatio            float64
	seriesLimit           int
	tlsDir                string
	plaintext             bool
	s3                    objstore.S3Config
	gcs                   gcs.Config
	prefix                string
	authFile, topologyDir string
	segment               stream.Options
	cacheBytes            quantity
	memoryLimit           quantity
	lagLimit              uint64
	idleEvict             time.Duration
	storeWait             time.Duration
	batchAge              time.Duration
	batchLeaseGrace       time.Duration
	batchRefresh          time.Duration
	retentionSweep        time.Duration
	retentionAdopt        time.Duration
	retentionDefault      time.Duration
	trimInterval          time.Duration
	trimSettle            time.Duration
	historyCompact        time.Duration
	historyCompactSettle  time.Duration
	membersFile, memberID string
	// base: the replica announces names.CapBase.
	base bool

	// With --kube: the queue sweeps' interval and the queue API's caps.
	queueSweep             time.Duration
	queueRequests          int
	queueRequestsNamespace int

	kube         bool
	kubeconfig   string
	kubeQPS      float64
	kubeBurst    int
	apiListen    string
	apiTokenFile string
	operatorUser string
	brokerUser   string
	consoleUser  string
	// historyLookBack bounds the read API's scan of history for a run its
	// index does not name.
	historyLookBack time.Duration

	// With --kube: this replica as a member (ID the pod's name, addresses
	// POD_IP with the ports of --listen and --api-listen), its pod's UID
	// and the timing of its Lease.
	self                      member.Member
	podUID                    string
	leaseDuration, leaseRenew time.Duration
}

func parseFlags(args []string, getenv func(string) string, stderr io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet(names.Product+"-coordinator", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.listen, "listen", ":8044", "address to accept shim connections on")
	fs.StringVar(&c.tlsDir, "tls-dir", "", "directory holding "+names.TLSCertKey+" and "+names.TLSKeyKey+
		": serve TLS on --listen and --api-listen; read again when they change")
	fs.BoolVar(&c.plaintext, "plaintext", false, "serve --listen and --api-listen without TLS")
	fs.StringVar(&c.s3.Endpoint, "s3-endpoint", "", "S3 endpoint URL; empty for AWS")
	fs.StringVar(&c.s3.Bucket, "s3-bucket", "", "S3 bucket holding the streams (this or --gcs-bucket is required)")
	fs.StringVar(&c.s3.Region, "s3-region", "us-east-1", "S3 region")
	fs.BoolVar(&c.s3.PathStyle, "s3-path-style", false, "use path-style S3 addressing")
	fs.StringVar(&c.gcs.Bucket, "gcs-bucket", "", "GCS bucket holding the streams; credentials from Application Default Credentials")
	fs.StringVar(&c.prefix, "prefix", names.Product, "key prefix of every object")
	fs.StringVar(&c.authFile, "auth-file", "", "JSON file mapping tokens to identities (required without --kube)")
	fs.StringVar(&c.topologyDir, "topology-dir", "", "directory of <namespace>/<runUID>.json topologies (required without --kube)")
	fs.BoolVar(&c.kube, "kube", false, "identify node pods and read run topologies through the Kubernetes API (in-cluster config, or --kubeconfig)")
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "kubeconfig file to use with --kube instead of the in-cluster config")
	fs.StringVar(&c.apiListen, "api-listen", "", "address of the HTTP API for the operator; default "+defaultKubeAPIListen+" with --kube, off without")
	fs.StringVar(&c.apiTokenFile, "api-token-file", "", "file holding the static bearer token of the API (required for --api-listen without --kube); read on every request")
	fs.StringVar(&c.operatorUser, "operator-user", defaultOperatorUser, "with --kube: the only user allowed on the run routes (a run's status, its release, replica failures) and to post run records; the progress route admits it and --console-user")
	fs.StringVar(&c.brokerUser, "broker-user", defaultBrokerUser, "the only user allowed to post credential mint audits to the API with --kube")
	fs.StringVar(&c.consoleUser, "console-user", defaultConsoleUser,
		"with --kube: the only user allowed on the read API's history routes, and to read the streams of a namespace that no longer exists; it and --operator-user are the only users allowed to read a run's progress")
	fs.DurationVar(&c.historyLookBack, "history-lookback", history.DefaultLookBack,
		"how far back the read API scans the run history for a run that is gone from Kubernetes and that the history index does not name (records written before the index)")
	fs.DurationVar(&c.s3.Timeout, "store-timeout", objstore.DefaultTimeout,
		"time bound of one attempt of an S3 store call, body included; a whole call, retries included, is bounded by twice it (at least 1s), on GCS too (where nothing bounds one attempt)")
	fs.DurationVar(&c.storeWait, "store-wait", defaultStoreWait, "how long to retry the start-up probe of the object store; 0 tries once")
	fs.DurationVar(&c.idleEvict, "idle-evict", defaultIdleEvict, "evict a run from memory after it has had no live session for this long; 0 never does")
	fs.DurationVar(&c.batchAge, "batch-age", defaultBatchAge,
		"longest time released input of a parallel node waits before a batch shorter than its batchBytes is cut for it")
	fs.DurationVar(&c.batchLeaseGrace, "batch-lease-grace", defaultBatchLeaseGrace,
		"how long a parallel node's batch stays leased after the replica's session ended, and how long a coordinator that loaded a run holds back every cut, uncommitted batch (unless its holder claims it or a pod failure is charged to it)")
	fs.DurationVar(&c.batchRefresh, "batch-refresh", defaultBatchRefresh,
		"how long a parallel node may commit nothing in this process, while it is not done, before its batches are read from the object store again (to learn what another coordinator that also held the run did); 0 never does")
	fs.DurationVar(&c.retentionSweep, "retention-sweep", defaultRetentionSweep,
		"how often the objects of the runs whose retention has passed are deleted, in the namespaces this replica sweeps; 0 never does")
	fs.DurationVar(&c.retentionAdopt, "retention-adopt", defaultRetentionAdopt,
		"how often run directories nobody reported as ended are given a due time, and how long a Run must have been absent before its directory is (on two passes in a row); 0 never does")
	fs.DurationVar(&c.retentionDefault, "retention-default", defaultRetentionDefault,
		"how long after it was found an unreported run is kept when its Run is terminal, its spec sets retention.afterEnd and it records no deleteAfter (other unreported runs are kept)")
	fs.DurationVar(&c.trimInterval, "trim-interval", defaultTrimInterval,
		"how often a run's old checkpoints are deleted and, for a pipeline with retention.trimConsumed, its consumed input trimmed; 0 never does")
	fs.DurationVar(&c.trimSettle, "trim-settle", 0,
		"how long every member must have announced this version before old checkpoints are deleted or input is trimmed; 0 for the default, the larger of 2m and the Lease duration + 30s + twice --store-timeout. A lower value is safe only where every coordinator is known to be of this version")
	fs.DurationVar(&c.historyCompact, "history-compact-interval", defaultHistoryCompactInterval,
		"how often the closed hours of run history (run records and mint audits) are compacted into Parquet; with --kube by the one replica holding the Lease "+names.HistoryCompactorLease+"; 0 never does")
	fs.DurationVar(&c.historyCompactSettle, "history-compact-settle", history.CompactSettle,
		"for tests only: how long after its end an hour of run history is taken for closed and compacted; down to -1h, which compacts the current hour at once")
	fs.DurationVar(&c.queueSweep, "queue-sweep", defaultQueueSweep,
		"with --kube: how often the queue storage of the namespaces this replica sweeps is swept: finished items whose time has come are deleted every time; every sixth pass, the first included, the index is also repaired and the storage of Queues that are gone deleted; 0 never does")
	fs.IntVar(&c.queueRequests, "queue-requests", defaultQueueRequests,
		"with --kube: most requests of the queue API doing store work at once in this replica; more are refused with 503")
	fs.IntVar(&c.queueRequestsNamespace, "queue-requests-namespace", defaultQueueRequestsNamespace,
		"with --kube: most requests of the queue API doing store work at once for one namespace in this replica")
	fs.IntVar(&c.segment.SegmentBytes, "segment-bytes", 0, "segment size; 0 for the default")
	fs.DurationVar(&c.segment.SegmentAge, "segment-age", 0, "longest time bytes wait before a segment is written; 0 for the default")
	c.cacheBytes = mustQuantity(defaultSegmentCacheBytes)
	fs.Var(&c.cacheBytes, "segment-cache-bytes",
		"bytes of segments and parallel nodes' parts kept in memory, shared by every run of the process, as a quantity (256Mi); 0 keeps none")
	fs.Var(&c.memoryLimit, "memory-limit",
		"the memory the process may use (the container's limit), as a quantity; the Go collector is held to 90% of it, unless GOMEMLIMIT is set, and the runs held at once to what 80% of it leaves beside the segment cache, the history queue and the span buffer: a run that does not fit waits; 0 for none")
	fs.Uint64Var(&c.lagLimit, "lag-limit", 0, "default lag limit of an edge in bytes; 0 for the default")
	fs.Float64Var(&c.kubeQPS, "kube-api-qps", kube.DefaultQPS, "client-side limit of Kubernetes API requests per second")
	fs.IntVar(&c.kubeBurst, "kube-api-burst", kube.DefaultBurst, "burst allowed above --kube-api-qps")
	fs.StringVar(&c.membersFile, "members-file", "", "JSON file of the coordinator replicas, each {id, shimAddr, apiAddr, caps}; read again when it changes (needs --member-id; not with --kube)")
	fs.StringVar(&c.memberID, "member-id", "", "this replica's id in --members-file")
	fs.BoolVar(&c.base, "base", false, "announce this replica as the base one: it owns a run only while no replica without --base is a member (with --kube, or alone)")
	fs.DurationVar(&c.leaseDuration, "lease-duration", kube.DefaultLeaseDuration,
		"with --kube: a replica whose Lease has not been seen renewed for this long is no longer a member")
	fs.DurationVar(&c.leaseRenew, "lease-renew", kube.DefaultLeaseRenew,
		"with --kube: how often the own Lease is renewed and the membership listed; below --lease-duration")
	fs.StringVar(&c.metricsListen, "metrics-listen", defaultMetricsListen,
		"address serving the metrics in Prometheus text format on "+names.MetricsPath+", plain HTTP; empty turns it off")
	fs.BoolVar(&c.metricsRunLabel, "metrics-run-label", false,
		"label the series of streams, nodes and batches by run as well (one series per run)")
	fs.IntVar(&c.seriesLimit, "metrics-series-limit", telemetry.DefaultSeriesLimit,
		fmt.Sprintf("most series of one metric per namespace (per process for the process's own metrics); further ones go to that metric's overflow series of the namespace; at least %d", minSeriesLimit))
	fs.Float64Var(&c.traceRatio, "trace-ratio", defaultTraceRatio,
		"fraction of traces sampled when they are pushed (OTEL_EXPORTER_OTLP_ENDPOINT), from 0 to 1")
	fs.StringVar(&c.debugAddr, "debug-status-addr", "",
		"loopback address serving GET /status?namespace=&run=&node= as JSON; a debugging aid for the local test harness, off when empty")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	switch {
	case c.tlsDir == "" && !c.plaintext:
		return c, errors.New("one of --tls-dir and --plaintext is required")
	case c.tlsDir != "" && c.plaintext:
		return c, errors.New("--tls-dir cannot be used with --plaintext")
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if c.kube && !set["api-listen"] {
		c.apiListen = defaultKubeAPIListen
	}
	var required []namedFlag
	if c.kube {
		for _, f := range []namedFlag{{"--auth-file", c.authFile}, {"--topology-dir", c.topologyDir},
			{"--members-file", c.membersFile}, {"--member-id", c.memberID}} {
			if f.val != "" {
				return c, fmt.Errorf("%s cannot be used with --kube", f.name)
			}
		}
		if err := c.kubeMember(getenv); err != nil {
			return c, err
		}
	} else {
		for _, name := range []string{"kubeconfig", "operator-user", "broker-user", "console-user", "lease-duration", "lease-renew",
			"queue-sweep", "queue-requests", "queue-requests-namespace"} {
			if set[name] {
				return c, fmt.Errorf("--%s needs --kube", name)
			}
		}
		required = append(required, namedFlag{"--auth-file", c.authFile},
			namedFlag{"--topology-dir", c.topologyDir})
		switch {
		case c.membersFile != "" && c.memberID == "":
			return c, errors.New("--members-file needs --member-id")
		case c.memberID != "" && c.membersFile == "":
			return c, errors.New("--member-id needs --members-file")
		}
		if c.apiListen != "" {
			required = append(required, namedFlag{"--api-token-file", c.apiTokenFile})
		}
	}
	switch {
	case c.gcs.Bucket != "" && c.s3.Bucket != "":
		return c, errors.New("--gcs-bucket and --s3-bucket are exclusive")
	case c.gcs.Bucket == "" && c.s3.Bucket == "":
		return c, errors.New("one of --s3-bucket and --gcs-bucket is required")
	case c.gcs.Bucket != "":
		for _, name := range []string{"s3-endpoint", "s3-region", "s3-path-style"} {
			if set[name] {
				return c, fmt.Errorf("--%s needs --s3-bucket", name)
			}
		}
	}
	for _, req := range required {
		if req.val == "" {
			return c, fmt.Errorf("%s is required", req.name)
		}
	}
	if c.kubeQPS <= 0 {
		return c, fmt.Errorf("--kube-api-qps %v is not positive", c.kubeQPS)
	}
	if c.kubeBurst < 1 {
		return c, fmt.Errorf("--kube-api-burst %d is below 1", c.kubeBurst)
	}
	if c.storeWait < 0 {
		return c, fmt.Errorf("--store-wait %s is negative", c.storeWait)
	}
	if c.s3.Timeout < minStoreTimeout {
		return c, fmt.Errorf("--store-timeout %s is below %s", c.s3.Timeout, minStoreTimeout)
	}
	if c.idleEvict < 0 {
		return c, fmt.Errorf("--idle-evict %s is negative", c.idleEvict)
	}
	if c.batchAge <= 0 {
		return c, fmt.Errorf("--batch-age %s is not positive", c.batchAge)
	}
	if c.batchLeaseGrace <= 0 {
		return c, fmt.Errorf("--batch-lease-grace %s is not positive", c.batchLeaseGrace)
	}
	if c.batchRefresh < 0 {
		return c, fmt.Errorf("--batch-refresh %s is negative", c.batchRefresh)
	}
	if c.historyCompact < 0 {
		return c, fmt.Errorf("--history-compact-interval %s is negative", c.historyCompact)
	}
	if c.historyCompactSettle < -time.Hour {
		return c, fmt.Errorf("--history-compact-settle %s is below -1h", c.historyCompactSettle)
	}
	if c.retentionSweep < 0 {
		return c, fmt.Errorf("--retention-sweep %s is negative", c.retentionSweep)
	}
	if c.retentionAdopt < 0 {
		return c, fmt.Errorf("--retention-adopt %s is negative", c.retentionAdopt)
	}
	if c.trimSettle < 0 {
		return c, fmt.Errorf("--trim-settle %s is negative", c.trimSettle)
	}
	if c.trimInterval < 0 {
		return c, fmt.Errorf("--trim-interval %s is negative", c.trimInterval)
	}
	if c.retentionDefault <= 0 {
		return c, fmt.Errorf("--retention-default %s is not positive", c.retentionDefault)
	}
	if c.queueSweep < 0 {
		return c, fmt.Errorf("--queue-sweep %s is negative", c.queueSweep)
	}
	if c.queueRequests < 1 {
		return c, fmt.Errorf("--queue-requests %d is below 1", c.queueRequests)
	}
	if c.queueRequestsNamespace < 1 {
		return c, fmt.Errorf("--queue-requests-namespace %d is below 1", c.queueRequestsNamespace)
	}
	if c.seriesLimit < minSeriesLimit {
		return c, fmt.Errorf("--metrics-series-limit %d is below %d", c.seriesLimit, minSeriesLimit)
	}
	if !(c.traceRatio >= 0 && c.traceRatio <= 1) {
		return c, fmt.Errorf("--trace-ratio %v is not between 0 and 1", c.traceRatio)
	}
	if c.debugAddr != "" {
		if err := checkLoopback(c.debugAddr); err != nil {
			return c, fmt.Errorf("--debug-status-addr: %w", err)
		}
	}
	if c.gcs.Bucket == "" {
		c.s3.AccessKey, c.s3.SecretKey = getenv(envAccessKey), getenv(envSecretKey)
	}
	return c, nil
}

// kubeMember sets this replica's member, pod UID and Lease timing from the
// downward-API environment and the flags, or tells what is wrong.
func (c *config) kubeMember(getenv func(string) string) error {
	if c.apiListen == "" {
		return errors.New("--api-listen cannot be off with --kube: other replicas redirect API requests to it")
	}
	switch {
	case c.leaseDuration <= 0:
		return fmt.Errorf("--lease-duration %s is not positive", c.leaseDuration)
	case c.leaseRenew <= 0:
		return fmt.Errorf("--lease-renew %s is not positive", c.leaseRenew)
	case c.leaseRenew >= c.leaseDuration:
		return fmt.Errorf("--lease-renew %s is not below --lease-duration %s", c.leaseRenew, c.leaseDuration)
	}
	env := map[string]string{}
	for _, name := range []string{envPodName, envPodUID, envPodIP} {
		if env[name] = getenv(name); env[name] == "" {
			return fmt.Errorf("--kube needs the environment variable %s (from the downward API)", name)
		}
	}
	ports := map[string]string{}
	for _, f := range []namedFlag{{"--listen", c.listen}, {"--api-listen", c.apiListen}} {
		_, port, err := net.SplitHostPort(f.val)
		if err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
		ports[f.name] = port
	}
	c.podUID = env[envPodUID]
	c.self = member.Member{
		ID:       env[envPodName],
		ShimAddr: net.JoinHostPort(env[envPodIP], ports["--listen"]),
		APIAddr:  net.JoinHostPort(env[envPodIP], ports["--api-listen"]),
		Caps:     c.caps(),
	}
	return nil
}

// run is the whole command; it returns the exit code.
func run(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer, newStore storeFactory) int {
	logf := func(format string, a ...any) {
		fmt.Fprintf(stderr, names.Product+"-coordinator: "+format+"\n", a...)
	}
	c, err := parseFlags(args, getenv, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			logf("%v", err)
		}
		return exitUsage
	}
	if d := defaultTrimSettle(c); c.trimSettle > 0 && c.trimSettle < d {
		logf("--trim-settle %s is below the default %s: safe only where every coordinator is known to be of this version (none of the previous version may serve a run meanwhile, see the operations guide)",
			c.trimSettle, d)
	}
	if c.historyCompactSettle < history.CompactSettle {
		logf("--history-compact-settle %s is below the default %s: for tests only; hours of run history still being written are compacted",
			c.historyCompactSettle, history.CompactSettle)
	}
	if gc := collectorLimit(int64(c.memoryLimit), getenv); gc > 0 {
		debug.SetMemoryLimit(gc)
		logf("memory limit of the collector: %d bytes (%d%% of --memory-limit)", gc, collectorLimitPercent)
	}
	if c.apiListen != "" && !c.kube {
		if _, err := readToken(c.apiTokenFile); err != nil {
			logf("--api-token-file: %v", err)
			return exitUsage
		}
	}
	var tlsConfig *tls.Config
	if c.tlsDir != "" {
		if tlsConfig, err = tlsutil.ServerConfig(c.tlsDir, logf); err != nil {
			logf("--tls-dir: %v", err)
			return exitUsage
		}
	}

	// The session spans are kept in the run history, with or without an
	// OTLP endpoint. Every coordinator has an object store, so the relay
	// always gets its target, once the history writer exists below; no
	// session (and so no span) exists before then.
	relay := telemetry.NewRelay()
	tel, err := telemetry.Setup(ctx, telemetry.Options{Service: names.CoordinatorService, TraceRatio: c.traceRatio, Getenv: getenv,
		SeriesLimit: c.seriesLimit, History: relay})
	if err != nil {
		logf("%v", err)
		return exitError
	}
	// servingStopped is when srv shut down (stopServing): from then on the
	// spans and the telemetry's shutdown share one bound (telemetryBudget).
	// Zero on the paths that never served.
	var servingStopped time.Time
	defer func() { shutdownTelemetry(tel, servingStopped, logf) }()
	budget := runBudget(c, logf)
	metrics, err := coord.NewMetrics(tel.MeterProvider, c.metricsRunLabel)
	if err != nil {
		logf("%v", err)
		return exitError
	}

	sc := storeConfig{s3: c.s3, gcs: c.gcs}
	sc.s3.Logf, sc.gcs.Logf = logf, logf
	store, err := newStore(ctx, sc)
	if err != nil {
		logf("%v", err)
		return exitError
	}
	// The GCS adapter holds a client to close; the S3 store has none.
	if cl, ok := store.(io.Closer); ok {
		defer func() {
			if err := cl.Close(); err != nil {
				logf("closing the object store: %v", err)
			}
		}()
	}
	store = boundStore(store, c.s3.Timeout, metrics)
	err = probeStore(ctx, store, c.prefix+"/", c.storeWait, logf)
	if errors.Is(err, errStoreWaitStopped) {
		logf("%v", err)
		return exitOK
	}
	if errors.Is(err, objstore.ErrNoConditionalCreate) {
		fmt.Fprintln(stderr, "object store does not support conditional create (If-None-Match on S3, ifGenerationMatch=0 on GCS)")
		return exitError
	}
	if err != nil {
		logf("probing the object store: %v", err)
		return exitError
	}

	ctx, cancelBackends := context.WithCancel(ctx)
	defer cancelBackends()
	var b backends
	if c.kube {
		if b, err = kubeBackends(ctx, c, stderr, store); err != nil {
			logf("%v", err)
			return exitError
		}
	} else {
		b = fileBackends(c)
	}

	// The one queue storage of the process, with --kube alone: the queue
	// API, the dispatch routes and the sweeps share it.
	var qst *bucket.Store
	if b.queues != nil {
		if qst, err = newQueueStore(c, store, logf); err != nil {
			logf("queue storage: %v", err)
			return exitError
		}
	}

	cache := segcache.New(int64(c.cacheBytes), metrics)
	cache.SetLogf(logf)
	view, stopView := membership(c, b)
	defer stopView()
	metrics.ObserveMembers(func() int { return len(view.Members()) })
	// The one writer of this replica's history: the shims' logs and
	// samples (coord) and the history routes (coordapi).
	hw := history.NewWriter(store, c.prefix, coordinatorName(c))
	// The writer of this replica's spans in the history, fed by the
	// telemetry's history export; keepSpans writes what is left at the end.
	sw := history.NewSpanWriter(hw, history.SpanOptions{Dropped: tel.DroppedSpans, Logf: logf})
	spanCtx, stopSpanRun := context.WithCancel(context.WithoutCancel(ctx))
	defer stopSpanRun()
	spanRunDone := make(chan struct{})
	go func() {
		defer close(spanRunDone)
		sw.Run(spanCtx)
	}()
	relay.Set(spanexport.NewSinkExporter(sw, history.SpanFromCoordinator))
	srv := coord.New(coord.Config{
		Store:     store,
		Prefix:    c.prefix,
		History:   hw,
		Auth:      b.auth,
		Topology:  b.topology,
		Ownership: ownership{view},
		// Old checkpoints are deleted, and streams trimmed, only while
		// every member is of this version, and has been for
		// coord.Config.TrimSettle, in a fresh view.
		CanTrim:     trimAllowed(view, membersFresh(b), membersRegained(b)),
		TrimChanged: view.Changed,
		TrimSettle:  trimSettle(c),
		// The flag's 0 is never; the Config's 0 would be the default.
		TrimInterval:    zeroNever(c.trimInterval),
		Segment:         c.segment,
		Cache:           cache,
		DefaultLagLimit: c.lagLimit,
		IdleEvict:       c.idleEvict,
		RunBudget:       budget,
		BatchAge:        c.batchAge,
		BatchLeaseGrace: c.batchLeaseGrace,
		BatchRefresh:    batchRefresh(c.batchRefresh),
		// Each namespace is swept by the replica its name hashes to.
		Runs:             b.retention,
		RetentionSweep:   zeroNever(c.retentionSweep),
		RetentionAdopt:   zeroNever(c.retentionAdopt),
		RetentionDefault: c.retentionDefault,
		OwnsNamespace:    ownsNamespace(view),
		// The ceiling of one HELLO's store work (storeBound).
		StoreBound: storeBound(c),
		Logf:       logf,
		Metrics:    metrics,
		Tracer:     tel.ExportedTracer(), // never nil here: History is always given
	})
	// stopServing shuts srv down, then writes the spans still pending into
	// the history, before the deferred Close of the object store runs; the
	// deferred telemetry shutdown then has the rest of the same bound.
	stopServing := func() {
		shutdown(srv, logf)
		servingStopped = time.Now()
		keepSpans(servingStopped, tel, sw, stopSpanRun, spanRunDone, logf)
	}
	// The loops outlive the signal: stopLoops ends them in order.
	reassignCtx, stopReassign := context.WithCancel(context.WithoutCancel(ctx))
	reassignDone := make(chan struct{})
	go func() {
		defer close(reassignDone)
		reassignLoop(reassignCtx, srv, view, logf)
	}()
	leaseCtx, stopLease := context.WithCancel(context.WithoutCancel(ctx))
	leaseDone := make(chan struct{})
	go func() {
		defer close(leaseDone)
		if b.members == nil {
			return
		}
		if err := b.members.Run(leaseCtx); err != nil {
			logf("%v", err)
		}
	}()
	sweepCtx, stopSweep := context.WithCancel(context.WithoutCancel(ctx))
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		if qst == nil || c.queueSweep == 0 {
			return
		}
		w := newQueueSweeper(qst, b.sweepQueues, srv, ownsNamespace(view), c.queueSweep)
		queueSweepLoop(sweepCtx, w, c.queueSweep, logf)
	}()
	compactCtx, stopCompact := context.WithCancel(context.WithoutCancel(ctx))
	compactDone := make(chan struct{})
	go func() {
		defer close(compactDone)
		runCompactor(compactCtx, b, store, c.prefix, c.historyCompact, c.historyCompactSettle, logf)
	}()
	var stopOnce sync.Once
	stopLoops := func() {
		stopOnce.Do(func() {
			// The compactor gives up its Lease and ends after its store
			// call in progress; nothing else waits for it.
			stopCompact()
			// The queue sweeps are told to stop first, and waited for only
			// once the Lease is given up, before srv (whose deleter they
			// use) shuts down: a pass in progress may need up to one
			// bounded store call to end, which must not delay the
			// handover. Nothing needs them ended before the Lease goes:
			// their guards ask the Queue cache, not the ownership, and
			// several replicas may run the same passes at once
			// (bucket.Sweeper).
			stopSweep()
			stopReassign()
			<-reassignDone
			stopLease() // deletes the Lease, within 3 s
			<-leaseDone
			<-sweepDone
			<-compactDone
		})
	}
	defer stopLoops()
	l, err := net.Listen("tcp", c.listen)
	if err != nil {
		logf("%v", err)
		// srv never served: its shutdown is not needed, but the span
		// writer, started above, still writes what it holds.
		stopLoops()
		servingStopped = time.Now()
		keepSpans(servingStopped, tel, sw, stopSpanRun, spanRunDone, logf)
		return exitError
	}
	if tlsConfig != nil {
		// The handshake happens on the first read, within the coordinator's
		// deadline for the HELLO.
		l = tls.NewListener(l, tlsConfig)
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(l) }()
	logf("listening on %s", l.Addr())

	var api *http.Server
	apiServed := make(chan error, 1)
	if c.apiListen != "" {
		al, err := net.Listen("tcp", c.apiListen)
		if err != nil {
			logf("%v", err)
			stopLoops()
			stopServing()
			return exitError
		}
		if tlsConfig != nil {
			// http.Server bounds the handshake by ReadHeaderTimeout.
			al = tls.NewListener(al, tlsConfig)
		}
		var read http.Handler
		if b.runs != nil {
			read = readapi.NewHandlerWithHistory(store, cache, c.prefix, b.runs, b.readAuthz, b.historyAuthz, logf)
		}
		var qr *queueRoutes
		if qst != nil {
			qr = &queueRoutes{st: qst, queues: b.queues, authz: b.queueAuthz, rec: metrics, logf: logf,
				opts: queueapi.Options{MaxInFlight: c.queueRequests, MaxInFlightNamespace: c.queueRequestsNamespace,
					Logf: logf, Recorder: metrics}}
		}
		// Any replica writes history: the routes are never redirected.
		hist := coordapi.NewHistoryHandler(hw, b.identify,
			coordapi.HistoryCallers{Runs: c.operatorUser, Mints: b.brokerUser}, sw)
		// The console polls a run's progress; the operator may too.
		progress := coordapi.NewProgressHandler(srv, b.identify, []string{c.operatorUser, c.consoleUser}, apiOwner(view))
		api = &http.Server{Handler: apiHandler(srv, b.authz, apiOwner(view), b.ready, read, qr, hist, progress), ReadHeaderTimeout: 10 * time.Second}
		go func() { apiServed <- api.Serve(al) }()
		logf("api on %s", al.Addr())
	}

	var debug *http.Server
	debugServed := make(chan error, 1)
	if c.debugAddr != "" {
		dl, err := net.Listen("tcp", c.debugAddr)
		if err != nil {
			logf("%v", err)
			closeServer(api)
			stopLoops()
			stopServing()
			return exitError
		}
		debug = &http.Server{Handler: statusHandler(srv.NodeStatus), ReadHeaderTimeout: 10 * time.Second}
		go func() { debugServed <- debug.Serve(dl) }()
		logf("debug status on %s", dl.Addr())
	}

	var metricsSrv *http.Server
	metricsServed := make(chan error, 1)
	if c.metricsListen != "" {
		ml, err := net.Listen("tcp", c.metricsListen)
		if err != nil {
			logf("%v", err)
			closeServer(api)
			closeServer(debug)
			stopLoops()
			stopServing()
			return exitError
		}
		// Plain HTTP even with --tls-dir: scrapers are admitted by
		// NetworkPolicy (see deploy/README.md).
		mux := http.NewServeMux()
		mux.Handle("GET "+names.MetricsPath, tel.Handler)
		metricsSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() { metricsServed <- metricsSrv.Serve(ml) }()
		logf("metrics on %s", ml.Addr())
	}

	code := exitOK
	select {
	case <-ctx.Done():
	case err := <-served:
		logf("serving: %v", err)
		code = exitError
	case err := <-apiServed:
		logf("serving the api: %v", err)
		code = exitError
	case err := <-debugServed:
		logf("serving debug status: %v", err)
		code = exitError
	case err := <-metricsServed:
		logf("serving metrics: %v", err)
		code = exitError
	case err := <-b.failed:
		logf("%v", err)
		code = exitError
	}
	closeServer(api)
	closeServer(debug)
	closeServer(metricsSrv)
	// Leave the membership first, so that the others take the runs over,
	// then hand every run to its new owner, then stop.
	stopLoops()
	evictAll(srv, logf)
	stopServing()
	return code
}

// membership returns the view of the replicas the flags and b select and a
// func that stops it. The Lease membership of b is run by run itself.
func membership(c config, b backends) (member.View, func()) {
	if b.members != nil {
		return b.members.View(), func() {}
	}
	if c.membersFile != "" {
		return member.NewFile(c.membersFile, c.memberID, membersPoll)
	}
	// Alone, the replica owns every run; its addresses are never handed out.
	return member.Single(member.Member{ID: c.memberID, Caps: c.caps()}), func() {}
}

// trimAllowed is the trim gate's question (coord.Config.CanTrim): does
// every member of view announce names.CapTrim, in a view that is fresh
// (fresh nil: always) and has been since the question was last asked?
//
// A view that is not fresh (with --kube, the last successful Lease list is
// --lease-duration old: the API server cannot be reached) may lack a
// coordinator of the previous version started since, so the answer is no,
// and the gate's settle period starts again once a fresh view says yes.
//
// The gate asks only when something is about to be decided or deleted, and
// when the members change; a view that went stale and fresh again with the
// same members in between would look as if it had been fresh throughout.
// regained (nil: never) counts the times the view became fresh again: when
// it has moved since the last answer, this answer is no, once, which
// restarts the settle period from the next answer.
func trimAllowed(view member.View, fresh func() bool, regained func() uint64) func() bool {
	var mu sync.Mutex
	var seen uint64
	return func() bool {
		if fresh != nil && !fresh() {
			return false
		}
		if regained != nil {
			n := regained()
			mu.Lock()
			moved := n != seen
			seen = n
			mu.Unlock()
			if moved {
				return false
			}
		}
		return member.AllHave(view.Members(), names.CapTrim)
	}
}

// membersFresh is the freshness of b's membership view: the Lease
// membership's with --kube; nil (always fresh) for a members file, which
// is read from the local disk, or a single replica.
func membersFresh(b backends) func() bool {
	if b.members == nil {
		return nil
	}
	return b.members.Fresh
}

// membersRegained is the count of b's membership view becoming fresh
// again (kube.LeaseMembers.Regained); nil where membersFresh is.
func membersRegained(b backends) func() uint64 {
	if b.members == nil {
		return nil
	}
	return b.members.Regained
}

// trimSettle is the trim gate's settle period for c: --trim-settle when
// set, else defaultTrimSettle.
func trimSettle(c config) time.Duration {
	if c.trimSettle > 0 {
		return c.trimSettle
	}
	return defaultTrimSettle(c)
}

// defaultTrimSettle is coord.DefaultTrimSettle of c's Lease duration and
// of the HELLO store bound c gives the server.
func defaultTrimSettle(c config) time.Duration {
	return coord.DefaultTrimSettle(c.leaseDuration, storeBound(c))
}

// storeBound is the ceiling of one HELLO's store work: one store call's
// bound, doubled.
func storeBound(c config) time.Duration { return 2 * c.s3.Timeout }

// capabilities are what a coordinator of this version announces to the
// membership (member.Member.Caps). With --members-file each member's are
// read from the file, which whoever writes it fills in.
var capabilities = []string{names.CapTrim}

// caps are capabilities, and names.CapBase with --base.
func (c config) caps() []string {
	if c.base {
		return append([]string{names.CapBase}, capabilities...)
	}
	return capabilities
}

// reassignLoop evicts the runs that moved away, at start and after every
// change of view, until ctx ends.
func reassignLoop(ctx context.Context, srv *coord.Server, view member.View, logf func(string, ...any)) {
	for {
		changed := view.Changed() // before Reassign reads the view
		rctx, cancel := context.WithTimeout(ctx, reassignTimeout)
		if n := srv.Reassign(rctx); n > 0 {
			logf("membership changed: %d runs moved to another replica", n)
		}
		if rctx.Err() != nil && ctx.Err() == nil {
			logf("membership changed: evictions unfinished after %s", reassignTimeout)
		}
		cancel()
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}

// closeServer closes s unless it is nil.
func closeServer(s *http.Server) {
	if s != nil {
		_ = s.Close()
	}
}

// evictAll evicts every run srv holds, within evictAllTimeout: their
// sessions get ERROR{not_owner} and the shims reconnect to the new owners.
func evictAll(srv *coord.Server, logf func(string, ...any)) {
	ctx, cancel := context.WithTimeout(context.Background(), evictAllTimeout)
	defer cancel()
	if n := srv.EvictAll(ctx); n > 0 {
		logf("leaving: %d runs handed to other replicas", n)
	}
	if ctx.Err() != nil {
		logf("leaving: evictions unfinished after %s", evictAllTimeout)
	}
}

func shutdown(srv *coord.Server, logf func(string, ...any)) {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logf("shutdown: %v", err)
	}
}

// shutdownBudget divides the one bound of the telemetry's last work once
// serving has stopped, all measured from that moment: the span
// processors' flush must end by flush, the span writer's Close (with the
// end of its Run) by spans, and the telemetry's shutdown (the metrics'
// last push) by total. Each step is bounded by its deadline even when it
// does not heed its context, so the telemetry starts at the latest at
// spans and keeps the rest of total.
type shutdownBudget struct{ flush, spans, total time.Duration }

// telemetryBudget is the coordinator's: 1.5 s, 3 s and
// telemetryShutdownTimeout (5 s), which leaves the metrics at least 2 s.
// The whole fits in the bound the pod's terminationGracePeriodSeconds
// counts on, with the srv shutdown before it.
var telemetryBudget = shutdownBudget{flush: 1500 * time.Millisecond, spans: 3 * time.Second,
	total: telemetryShutdownTimeout}

// telemetryContext is the context of the telemetry's shutdown under b,
// started at start: its deadline is start + b.total.
func (b shutdownBudget) telemetryContext(start time.Time) (context.Context, context.CancelFunc) {
	return context.WithDeadline(context.Background(), start.Add(b.total))
}

// within runs f with ctx and returns its error, or ctx's once ctx ends
// first; f is then left to end on its own.
func within(ctx context.Context, f func(context.Context) error) error {
	done := make(chan error, 1)
	go func() { done <- f(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// keepSpans writes the spans still pending into the history, under
// telemetryBudget from start (keepSpansWithin). Called once srv has shut
// down, so that every session span has ended.
func keepSpans(start time.Time, tel *telemetry.Providers, sw *history.SpanWriter, stopRun func(),
	runDone <-chan struct{}, logf func(string, ...any)) {
	keepSpansWithin(telemetryBudget, start, tel.FlushSpans, stopRun, runDone, sw.Close, logf)
}

// keepSpansWithin has the telemetry's span processors export what has
// ended to every destination, the span writer among them (flush), by
// b.flush, so that a stalled OTLP endpoint, which holds the flush to its
// deadline, leaves the writer its time; then stops the writer's Run and
// waits for it, and closes the writer, writing what it holds (closeSpans),
// both by b.spans. A span that ends after the writer is closed is dropped
// and counted.
func keepSpansWithin(b shutdownBudget, start time.Time, flush func(context.Context) error, stopRun func(),
	runDone <-chan struct{}, closeSpans func(context.Context) error, logf func(string, ...any)) {
	flushCtx, cancelFlush := context.WithDeadline(context.Background(), start.Add(b.flush))
	defer cancelFlush()
	if err := within(flushCtx, flush); err != nil {
		logf("telemetry: flushing spans: %v", err)
	}
	spansCtx, cancelSpans := context.WithDeadline(context.Background(), start.Add(b.spans))
	defer cancelSpans()
	stopRun()
	select {
	case <-runDone:
	case <-spansCtx.Done():
	}
	if err := within(spansCtx, closeSpans); err != nil {
		logf("history: writing spans: %v", err)
	}
}

// shutdownTelemetry pushes what is pending and stops the providers: by
// telemetryBudget's total from stopped, the moment serving stopped, or
// within telemetryShutdownTimeout from now when serving never started
// (stopped is zero).
func shutdownTelemetry(tel *telemetry.Providers, stopped time.Time, logf func(string, ...any)) {
	if stopped.IsZero() {
		stopped = time.Now()
	}
	ctx, cancel := telemetryBudget.telemetryContext(stopped)
	defer cancel()
	if err := tel.Shutdown(ctx); err != nil {
		logf("telemetry: %v", err)
	}
}

// batchRefresh is coord.Config.BatchRefresh for --batch-refresh d, whose 0
// turns the refresh off (negative in the Config, where 0 is the default).
func batchRefresh(d time.Duration) time.Duration { return zeroNever(d) }

// zeroNever is the coord.Config value of a flag d whose 0 means never:
// negative in the Config, where 0 selects the default.
func zeroNever(d time.Duration) time.Duration {
	if d == 0 {
		return -1
	}
	return d
}
