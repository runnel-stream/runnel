//go:build kind

package kind

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/tracing"
	otlp "runnel.stream/runnel/test/progs/otlpsink/sink"
)

// Metrics and traces on the cluster. The metrics ports are plain HTTP and
// admitted by NetworkPolicy only from namespaces labelled
// runnel.stream/scrape=enabled, so a test reads them from inside the cluster:
// `otlpsink -get` in a pod of such a namespace, run with the guarded
// `kubectl exec`; nothing is forwarded to the host. Traces are read the same
// way from the OTLP receiver the overlay deploys (otlpsink.yaml).

// The Prometheus names of the series the tests look at: the OpenTelemetry
// names of internal/coord and internal/operator with the unit and _total
// suffixes the Prometheus exporter adds.
const (
	// Coordinator, per stream, node and parallel node.
	promStreamReceived     = "runnel_stream_received_bytes_total"
	promStreamReleased     = "runnel_stream_released_bytes_total"
	promStreamDelivered    = "runnel_stream_delivered_bytes_total"
	promStreamBackpressure = "runnel_stream_backpressure_seconds_total"
	promStreamLag          = "runnel_stream_lag_bytes"
	promStreamStored       = "runnel_stream_stored_bytes"
	promCheckpointAge      = "runnel_node_checkpoint_age_seconds"
	promNodeSessions       = "runnel_node_sessions"
	promNodeReplayed       = "runnel_node_replayed_bytes_total"
	promBatchBacklog       = "runnel_batch_backlog_bytes"
	promBatchesRunning     = "runnel_batches_running"
	promBatchOldest        = "runnel_batch_oldest_running_seconds"
	promBatchesCommitted   = "runnel_batches_committed_total"
	promBatchFailures      = "runnel_batch_failures_total"
	promLeasesLapsed       = "runnel_batch_leases_lapsed_total"
	promBatchesGivenBack   = "runnel_batches_given_back_total"
	promBatchDuration      = "runnel_batch_duration_seconds_count"
	promExtCounter         = "runnel_ext_counter_total"

	// Coordinator, per process.
	promCoordRuns     = "runnel_coordinator_runs"
	promCoordSessions = "runnel_coordinator_sessions"
	promCoordBuffered = "runnel_coordinator_buffered_bytes"
	promCoordMembers  = "runnel_coordinator_members"
	promCoordHellos   = "runnel_coordinator_hellos_total"
	promStoreRequests = "runnel_store_request_duration_seconds_count"
	promSegmentWrite  = "runnel_coordinator_segment_write_duration_seconds_count"
	promPartWrite     = "runnel_coordinator_part_write_duration_seconds_count"

	// Operator.
	promNodeRestarts   = "runnel_node_restarts_total"
	promRuns           = "runnel_runs"
	promReplicas       = "runnel_replicas"
	promOpRequests     = "runnel_operator_coordinator_requests_total"
	promOpRequestTime  = "runnel_operator_coordinator_request_duration_seconds_count"
	promStatusInterval = "runnel_operator_status_interval_seconds"
)

// The metrics ports (deploy/base): the coordinator's --metrics-listen and
// the operator's controller-runtime metrics endpoint.
const (
	coordinatorMetricsPort = "8046"
	operatorMetricsPort    = "8080"
)

// runSeriesFamilies are the prefixes of the coordinator's series about
// streams, nodes and batches: those whose number must not grow with the
// number of runs.
var runSeriesFamilies = []string{"runnel_stream_", "runnel_node_", "runnel_batch"}

// scrapeRetry bounds how long a fetch from the scraper pod is retried: a
// NetworkPolicy change (the namespace's label) takes a moment to apply.
const scrapeRetry = 30 * time.Second

// scraper is a pod of the test programs' image in a namespace labelled
// runnel.stream/scrape=enabled.
type scraper struct{ pod *corev1.Pod }

// newScraper creates a namespace for t labelled as a scraper's and a pod
// in it, and waits until it reaches a coordinator's metrics port.
func newScraper(t *testing.T) *scraper {
	t.Helper()
	ns := newBareNamespace(t)
	args := []string{"label", "namespace", ns, names.LabelScrape + "=" + names.ScrapeEnabled}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
	s := &scraper{pod: toolPod(t, ns, "scraper", false)}
	s.coordinators(t)
	return s
}

// fetch runs `otlpsink -get url` in the scraper pod: the body, or an error.
func (s *scraper) fetch(url string) (string, error) {
	args := []string{"-n", s.pod.Namespace, "exec", s.pod.Name, "-c", s.pod.Spec.Containers[0].Name, "--", "otlpsink", "-get", url}
	cmd := cluster.kubectl(args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("kubectl %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return string(out), nil
}

// get is fetch, retried for scrapeRetry.
func (s *scraper) get(t *testing.T, url string) string {
	t.Helper()
	deadline := time.Now().Add(scrapeRetry)
	for {
		body, err := s.fetch(url)
		if err == nil {
			return body
		}
		if time.Now().After(deadline) {
			t.Fatalf("fetching %s from %s/%s: %v", url, s.pod.Namespace, s.pod.Name, err)
		}
		time.Sleep(time.Second)
	}
}

// metricsOf scrapes pod's metrics endpoint on port.
func (s *scraper) metricsOf(t *testing.T, pod *corev1.Pod, port string) Scrape {
	t.Helper()
	require.NotEmpty(t, pod.Status.PodIP, "pod %s has no IP", pod.Name)
	body := s.get(t, "http://"+pod.Status.PodIP+":"+port+names.MetricsPath)
	sc, err := ParseScrape(body)
	require.NoError(t, err, "scrape of %s", pod.Name)
	return sc
}

// coordinators scrapes every ready coordinator pod, by pod name.
func (s *scraper) coordinators(t *testing.T) map[string]Scrape {
	t.Helper()
	pods := readySystemPods(t, coordinatorApp)
	require.NotEmpty(t, pods, "no ready coordinator pod")
	out := make(map[string]Scrape, len(pods))
	for i := range pods {
		out[pods[i].Name] = s.metricsOf(t, &pods[i], coordinatorMetricsPort)
	}
	return out
}

// coordinator is the samples of every ready coordinator pod together: a run
// is owned by one of them, which one is not known.
func (s *scraper) coordinator(t *testing.T) Scrape {
	t.Helper()
	var all Scrape
	for _, sc := range s.coordinators(t) {
		all = append(all, sc...)
	}
	return all
}

// operator scrapes the operator.
func (s *scraper) operator(t *testing.T) Scrape {
	t.Helper()
	pod := systemPod(t, operatorApp)
	require.NotNil(t, pod, "no ready operator pod")
	return s.metricsOf(t, pod, operatorMetricsPort)
}

// spans is what the OTLP receiver keeps of trace traceID (lowercase hex).
func (s *scraper) spans(t *testing.T, traceID string) []otlp.Span {
	t.Helper()
	var spans []otlp.Span
	body := s.get(t, OTLPSinkURL+otlp.PathSpans+"?"+otlp.QueryTrace+"="+traceID)
	require.NoError(t, json.Unmarshal([]byte(body), &spans))
	return spans
}

// requireSeries asserts that sc has a series of each name with labels want.
func requireSeries(t *testing.T, sc Scrape, want map[string]string, what string, metricNames ...string) {
	t.Helper()
	var missing []string
	for _, n := range metricNames {
		if len(sc.Find(n, want)) == 0 {
			missing = append(missing, n)
		}
	}
	require.Empty(t, missing, "%s: no series with labels %v", what, want)
}

// deleteRun deletes run; one that is gone already is fine.
func deleteRun(t *testing.T, run *v1.Run) {
	t.Helper()
	if err := deleteRunErr(run); err != nil {
		t.Errorf("%v", err)
	}
}

// deleteRunErr deletes run; one that is gone already is fine.
func deleteRunErr(run *v1.Run) error {
	if err := cluster.c.Delete(context.Background(), run); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting %s/%s: %w", run.Namespace, run.Name, err)
	}
	return nil
}

// Metrics.

const (
	// metricsSize is the input of TestMetricsOnCluster's run, written by
	// gen over metricsPace: long enough for a scrape while every stage
	// works and for gen's pod to be deleted.
	metricsSize = (4 << 20) / parLine * parLine
	metricsPace = 30 * time.Second
	// metricsLinger is how long the sink of TestMetricsOnCluster's run
	// stays alive after it consumed its input, so that the run and its
	// gauges are still in memory when the lag has returned to 0.
	metricsLinger = 40 * time.Second
	// churnRuns is how many runs of one pipeline TestMetricsOnCluster
	// passes through the coordinators, churnAtOnce of them at a time.
	churnRuns   = 50
	churnAtOnce = 10
	churnSize   = 64_000
)

// metricsSpec is gen → par → sink: gen writes size bytes over pace, par
// is a parallel node of up to two replicas, and the sink is a checkpoint
// node that keeps running for linger after its input ended.
func metricsSpec(size int64, pace, linger time.Duration) v1.PipelineSpec {
	par := parNode(&v1.Parallel{MaxReplicas: 2, BatchBytes: qty("256Ki"), ScaleAtBacklog: qty("256Ki")}, trUpper...)
	cmd := "ctl ckpt-every=2000"
	if linger > 0 {
		cmd += " && sleep " + strconv.Itoa(int(linger.Seconds()))
	}
	return chain(nil, parGen(size, pace), par, sink("sink", testprogs, v1.RecoveryCheckpoint, "sh", "-c", cmd))
}

// TestMetricsOnCluster (done criterion 1): a scrape of the coordinators and
// the operator during a run of gen → par (parallel) → sink (checkpoint)
// has every series of the stream, node, batch and process metrics that
// applies, and the operator's; at the end the bytes delivered to the sink
// equal par's stream's length and every lag is 0; gen's pod, deleted in the
// middle, is counted as an uncounted restart for its deletion. Then 50 runs
// of one pipeline pass through: no coordinator has more stream, node and
// batch series after them than one run's. A pod of a namespace without the
// scrape label cannot connect to a coordinator's metrics port.
func TestMetricsOnCluster(t *testing.T) {
	sc := newScraper(t)
	ns := newNamespace(t)
	run := startRun(t, ns, "metrics", metricsSpec(metricsSize, metricsPace, metricsLinger), "", nil)
	nsLabel := labels(names.MetricLabelNamespace, ns, names.MetricLabelPipeline, run.Name)

	// While the run works: every gauge shows up, those of positive with a
	// value above 0, and gen's pod is deleted once it has written a
	// megabyte.
	gauges := map[string]map[string]string{
		promStreamLag:      with(nsLabel, "node", parID, "consumer", "sink"),
		promStreamStored:   with(nsLabel, "node", "gen"),
		promNodeSessions:   with(nsLabel, "node", "sink"),
		promCheckpointAge:  with(nsLabel, "node", "sink"),
		promBatchBacklog:   with(nsLabel, "node", parID),
		promBatchesRunning: with(nsLabel, "node", parID),
		promBatchOldest:    with(nsLabel, "node", parID),
	}
	seen, peak := map[string]bool{}, map[string]float64{}
	var replicasSeen bool
	deleted := ""
	deadline := time.Now().Add(3 * time.Minute)
	// positive are the gauges that must have shown a value above 0.
	positive := []string{promStreamStored, promNodeSessions, promBatchesRunning, promCheckpointAge}
	plausible := func() bool {
		for _, name := range positive {
			if peak[name] <= 0 {
				return false
			}
		}
		return len(seen) == len(gauges)
	}
	for !plausible() || !replicasSeen || deleted == "" {
		r := getRun(t, run)
		require.False(t, terminal(r), "the run ended before every gauge was seen (peaks %v, replicas %v, gen deleted %q): %s",
			peak, replicasSeen, deleted, summary(r))
		require.True(t, time.Now().Before(deadline), "gauge peaks %v, replicas %v, gen deleted %q after 3 minutes", peak, replicasSeen, deleted)
		if deleted == "" && released(r, "gen") >= 1<<20 {
			if pod := livePod(t, r, "gen"); pod != nil {
				deletePod(t, ns, pod.Name, true)
				deleted = pod.Name
				t.Logf("deleted gen's pod %s after it released %d bytes", pod.Name, released(r, "gen"))
			}
		}
		coord := sc.coordinator(t)
		for name, want := range gauges {
			if v, ok := coord.Max(name, want); ok {
				if !seen[name] {
					t.Logf("gauge %s: %v", name, coord.Find(name, want))
				}
				seen[name] = true
				peak[name] = max(peak[name], v)
			}
		}
		if op := sc.operator(t); !replicasSeen && len(op.Find(promReplicas, with(nsLabel, "node", parID, "state", "wanted"))) > 0 &&
			op.Sum(promReplicas, with(nsLabel, "node", parID, "state", "live")) > 0 {
			replicasSeen = true
			t.Logf("gauge %s: %v", promReplicas, op.Find(promReplicas, with(nsLabel, "node", parID)))
		}
		time.Sleep(time.Second)
	}

	t.Logf("gauges at their highest while the run worked: %v", peak)

	// Once par is done and the sink has consumed its whole input, while the
	// sink still runs: every lag of the run is 0, and the bytes delivered to
	// the sink equal par's stream.
	waitRun(t, run, 5*time.Minute, "par to succeed", func(r *v1.Run) bool {
		n := nodeOf(r, parID)
		return n != nil && n.Phase == v1.NodeSucceeded
	})
	parLen := float64(parallelDigest(t, run, parID, out).Len)
	require.Equal(t, float64(wholeLines(metricsSize)), parLen, "par's stream")
	delivered := with(nsLabel, "node", parID, "port", out, "consumer", "sink")
	var coord Scrape
	waitFor(t, metricsLinger/2, "every lag of the run to be 0 and the sink to have par's stream", func() bool {
		coord = sc.coordinator(t)
		lags := coord.Find(promStreamLag, nsLabel)
		for _, l := range lags {
			if l.Value != 0 {
				return false
			}
		}
		return len(lags) > 0 && coord.Sum(promStreamDelivered, delivered) == parLen
	})
	require.False(t, terminal(getRun(t, run)), "the run ended before the lag was read; raise metricsLinger")
	t.Logf("lags at the end: %v", coord.Find(promStreamLag, nsLabel))

	r := waitFinished(t, run, 3*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	require.Equal(t, 2, attempt(r, "gen"), "gen's attempts")

	coord = sc.coordinator(t)
	require.Equal(t, parLen, coord.Sum(promStreamDelivered, delivered), "bytes delivered to the sink after the run")
	requireSeries(t, coord, with(nsLabel, "node", "gen", "port", out), "gen's stream",
		promStreamReceived, promStreamReleased)
	requireSeries(t, coord, with(nsLabel, "node", "gen", "port", out, "consumer", parID), "gen's stream to par", promStreamDelivered)
	requireSeries(t, coord, with(nsLabel, "node", parID, "port", out), "par's stream", promStreamReleased)
	requireSeries(t, coord, with(nsLabel, "node", parID), "par", promBatchesCommitted, promBatchDuration)
	require.Equal(t, float64(wholeLines(metricsSize)), coord.Sum(promStreamReleased, with(nsLabel, "node", parID, "port", out)), "par's released bytes")
	requireSeries(t, coord, nil, "the coordinators' own",
		promCoordRuns, promCoordSessions, promCoordBuffered, promCoordMembers, promStoreRequests, promSegmentWrite, promPartWrite)
	requireSeries(t, coord, labels("outcome", "accepted"), "HELLOs", promCoordHellos)
	// Backpressure is counted only when a producer actually had no credit,
	// which this run's timing does not guarantee; it is logged, not required.
	t.Logf("gen's replayed bytes after its deletion: %v; backpressure: %v", coord.Find(promNodeReplayed, nsLabel), coord.Find(promStreamBackpressure, nsLabel))

	op := sc.operator(t)
	restartsDeleted := with(nsLabel, "node", "gen", "counted", "false", "reason", "deleted")
	waitFor(t, 30*time.Second, "the operator to count gen's deletion", func() bool {
		op = sc.operator(t)
		return op.Sum(promNodeRestarts, restartsDeleted) >= 1
	})
	t.Logf("restarts: %v", op.Find(promNodeRestarts, nsLabel))
	require.Equal(t, float64(1), op.Sum(promNodeRestarts, with(nsLabel, "node", "gen")), "gen's restarts")
	requireSeries(t, op, labels(names.MetricLabelNamespace, ns, "phase", string(v1.RunSucceeded)), "runs", promRuns)
	requireSeries(t, op, nil, "the operator's own", promOpRequests, promOpRequestTime, promStatusInterval)

	t.Run("no series per run", func(t *testing.T) { churn(t, sc, ns) })

	t.Run("unlabelled namespace", func(t *testing.T) {
		requireNetworkPolicyEnforced(t)
		other := toolPod(t, newBareNamespace(t), "outsider", false)
		for _, p := range readySystemPods(t, coordinatorApp) {
			require.False(t, connects(t, other, p.Status.PodIP+":"+coordinatorMetricsPort), "a pod of an unlabelled namespace reached %s's metrics port", p.Name)
			require.True(t, connects(t, sc.pod, p.Status.PodIP+":"+coordinatorMetricsPort), "the scraper cannot reach %s's metrics port", p.Name)
		}
		if p := systemPod(t, operatorApp); p != nil {
			require.False(t, connects(t, other, p.Status.PodIP+":"+operatorMetricsPort), "a pod of an unlabelled namespace reached the operator's metrics port")
		}
	})
}

// churn runs churnRuns runs of one small pipeline in ns, churnAtOnce at a
// time, and checks that no coordinator then has more stream, node and batch
// series of it than it had after the first run: each has none or as many as
// the first run's owner had.
func churn(t *testing.T, sc *scraper, ns string) {
	const pipeline = "churn"
	p := &v1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: pipeline, Namespace: ns}, Spec: metricsSpec(churnSize, 2*time.Second, 0)}
	require.NoError(t, cluster.c.Create(ctx(t), p))
	pipeLabel := labels(names.MetricLabelNamespace, ns, names.MetricLabelPipeline, pipeline)
	// counts is each coordinator's number of series of the pipeline, once
	// none of its runs is in memory any more (no session gauge left).
	counts := func() map[string]int {
		var got map[string]int
		waitFor(t, 2*time.Minute, "the churn runs to leave the coordinators' memory", func() bool {
			got = map[string]int{}
			for pod, s := range sc.coordinators(t) {
				if len(s.Find(promNodeSessions, pipeLabel)) > 0 {
					return false
				}
				var mine Scrape
				for _, x := range s {
					if x.matches(pipeLabel) {
						mine = append(mine, x)
					}
				}
				got[pod] = mine.CountSeries(runSeriesFamilies...)
			}
			return true
		})
		return got
	}
	// runOne runs one run to its end and deletes it. It may run on a
	// goroutine of its own: it does not fail t, it returns what went wrong.
	runOne := func(i int) error {
		run := &v1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("churn-%02d", i), Namespace: ns},
			Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipeline}},
		}
		bg := context.Background()
		if err := cluster.c.Create(bg, run); err != nil {
			return err
		}
		defer func() { _ = deleteRunErr(run) }()
		deadline := time.Now().Add(5 * time.Minute)
		for {
			var r v1.Run
			if err := cluster.c.Get(bg, client.ObjectKeyFromObject(run), &r); err != nil {
				return err
			}
			if terminal(&r) {
				if r.Status.Phase != v1.RunSucceeded {
					return fmt.Errorf("run %s: %s", run.Name, summary(&r))
				}
				return nil
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("run %s not finished after 5 minutes: %s", run.Name, summary(&r))
			}
			time.Sleep(pollEvery)
		}
	}

	began := time.Now()
	require.NoError(t, runOne(0))
	first := counts()
	owner, one := "", 0
	for pod, n := range first {
		if n > 0 {
			require.Empty(t, owner, "the first run has series on two coordinators: %v", first)
			owner, one = pod, n
		}
	}
	require.NotEmpty(t, owner, "the first run left no series: %v", first)
	ownerRestarts := coordinatorRestarts(t, owner)
	t.Logf("after the first run: %d series on %s (%v)", one, owner, first)

	var wg sync.WaitGroup
	sem := make(chan struct{}, churnAtOnce)
	errs := make([]error, churnRuns)
	for i := 1; i < churnRuns; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			errs[i] = runOne(i)
		}()
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	after := counts()
	t.Logf("after %d runs (%v): series by coordinator %v", churnRuns, time.Since(began).Round(time.Second), after)
	for pod, n := range after {
		require.Contains(t, []int{0, one}, n, "series of the pipeline on %s after %d runs; after the first: %d", pod, churnRuns, one)
	}
	// Not vacuous: the first run's owner still holds its series, unless it
	// is no longer the same process; then some coordinator holds them.
	if n, ok := after[owner]; ok && coordinatorRestarts(t, owner) == ownerRestarts {
		require.Equal(t, one, n, "series of the pipeline on %s, the first run's owner, after %d runs", owner, churnRuns)
	} else {
		require.Equal(t, one, slices.Max(slices.Collect(maps.Values(after))), "series of the pipeline after %d runs (%s restarted)", churnRuns, owner)
	}
}

// coordinatorRestarts is the restart count of coordinator pod name's
// container, -1 when the pod is gone.
func coordinatorRestarts(t *testing.T, name string) int32 {
	t.Helper()
	var p corev1.Pod
	if err := cluster.c.Get(ctx(t), client.ObjectKey{Namespace: names.SystemNamespace, Name: name}, &p); err != nil {
		require.True(t, apierrors.IsNotFound(err), "reading pod %s: %v", name, err)
		return -1
	}
	var n int32
	for _, cs := range p.Status.ContainerStatuses {
		n += cs.RestartCount
	}
	return n
}

// Extension metrics.

const (
	extSize = 300_000
	extPace = 40 * time.Second
	extName = "lines"
)

// TestExtMetricOnCluster (done criterion 2): a parallel node whose program
// emits the counter "lines" once per record shows it as
// runnel_ext_counter_total{name="lines"} with the sum over its pods' lives:
// its only replica is replaced in the middle (a graceful delete, which lets
// the batch finish), and after the run the counter equals the number of
// records, each processed by exactly one committed batch.
func TestExtMetricOnCluster(t *testing.T) {
	sc := newScraper(t)
	ns := newNamespace(t)
	p := &v1.Parallel{MaxReplicas: 1, BatchBytes: qty("4Ki"), ScaleAtBacklog: qty("1Mi")}
	run := startRun(t, ns, "ext", chain(nil, parGen(extSize, extPace), parNode(p, "ctl", "metric="+extName),
		sink("cat", testprogs, v1.RecoveryReplay, "cat")), "", nil)
	var victim corev1.Pod
	waitRun(t, run, 3*time.Minute, "par's first replica to commit batches", func(r *v1.Run) bool {
		n := nodeOf(r, parID)
		live := liveReplicas(t, run)
		if n == nil || n.Batches == nil || n.Batches.Committed < 3 || len(live) != 1 {
			return false
		}
		victim = live[0]
		return true
	})
	require.Equal(t, 1, podAttempt(&victim), victim.Name)
	ext := labels(names.MetricLabelNamespace, ns, "node", parID, names.LabelExtName, extName)
	t.Logf("before the replacement: %v", sc.coordinator(t).Find(promExtCounter, ext))
	deletePod(t, ns, victim.Name, false)
	t.Logf("deleted %s gracefully", victim.Name)

	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	requireSameBytes(t, GenLines(extSize, parSeed, parLine), streamBytes(t, run, "cat", out), "cat's stream")
	first, second := commitsOf(t, run, 0, 1), commitsOf(t, run, 0, 2)
	t.Logf("batches committed by slot 0: attempt 1 %d, attempt 2 %d", len(first), len(second))
	require.NotEmpty(t, first, "the first replica committed nothing")
	require.NotEmpty(t, second, "the replacement committed nothing")

	want := float64(extSize / parLine)
	var got float64
	waitFor(t, 30*time.Second, fmt.Sprintf("%s to reach %v", promExtCounter, want), func() bool {
		got = sc.coordinator(t).Sum(promExtCounter, ext)
		return got >= want
	})
	require.Equal(t, want, got, "%s of the run", promExtCounter)
}

// Traces.

// TestTraceOnCluster (done criterion 3): a run of gen → tr → cat whose tr
// pod is killed while it works yields one trace whose id is the Run's UID,
// with the run's span, the spans of both attempts of tr under it, and a
// session span under each attempt's span.
func TestTraceOnCluster(t *testing.T) {
	sc := newScraper(t)
	ns := newNamespace(t)
	const size = (4 << 20) / parLine * parLine
	run := startRun(t, ns, "trace", chain(nil, parGen(size, 30*time.Second),
		sink("tr", testprogs, v1.RecoveryReplay, trUpper...), sink("cat", testprogs, v1.RecoveryReplay, "cat")), "", nil)
	// The operator emits an attempt's span only for a pod it has seen: tr's
	// first attempt must show in status, and have released output (its
	// session is up), before it is killed.
	var pod *corev1.Pod
	waitRun(t, run, 3*time.Minute, "tr's first attempt to run and release output", func(r *v1.Run) bool {
		if attempt(r, "tr") != 1 || released(r, "tr") == 0 {
			return false
		}
		pod = livePod(t, r, "tr")
		return pod != nil
	})
	deletePod(t, ns, pod.Name, true)
	t.Logf("killed %s", pod.Name)
	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	require.Equal(t, 2, attempt(r, "tr"), "tr's attempts")

	uid := string(run.UID)
	traceID, ok := tracing.RunTraceID(uid)
	require.True(t, ok, "uid %s", uid)
	runSpan := tracing.RunSpanID(uid).String()
	attempts := []string{tracing.AttemptSpanID(uid, "tr", -1, 1).String(), tracing.AttemptSpanID(uid, "tr", -1, 2).String()}
	var mine []otlp.Span
	waitFor(t, time.Minute, "the run's span and its attempts' sessions", func() bool {
		mine = sc.spans(t, traceID.String())
		sessions := 0
		for _, a := range attempts {
			if slices.ContainsFunc(mine, func(s otlp.Span) bool { return s.Name == names.SpanSession && s.ParentID == a }) {
				sessions++
			}
		}
		return sessions == len(attempts) && slices.ContainsFunc(mine, func(s otlp.Span) bool { return s.Name == names.SpanRun })
	})
	for _, s := range mine {
		t.Logf("span %s %q (%s) parent %s attributes %v", s.SpanID, s.Name, s.Service, s.ParentID, s.Attributes)
		require.Equal(t, traceID.String(), s.TraceID, "span %q of the run is in another trace", s.Name)
	}

	roots := slices.DeleteFunc(slices.Clone(mine), func(s otlp.Span) bool { return s.Name != names.SpanRun })
	require.Len(t, roots, 1, "run spans")
	require.Equal(t, runSpan, roots[0].SpanID)
	require.Empty(t, roots[0].ParentID)
	require.Equal(t, string(v1.RunSucceeded), roots[0].Attributes[names.TraceAttrPhase])
	for i, a := range attempts {
		j := slices.IndexFunc(mine, func(s otlp.Span) bool { return s.SpanID == a })
		require.GreaterOrEqual(t, j, 0, "no span of tr's attempt %d", i+1)
		require.Equal(t, names.SpanNodeAttempt, mine[j].Name)
		require.Equal(t, runSpan, mine[j].ParentID, "the parent of tr's attempt %d", i+1)
		require.Equal(t, "tr", mine[j].Attributes[names.TraceAttrNode])
		require.EqualValues(t, i+1, mine[j].Attributes[names.TraceAttrAttempt])
	}
	for _, n := range []string{"gen", "cat"} {
		a := tracing.AttemptSpanID(uid, n, -1, 1).String()
		require.True(t, slices.ContainsFunc(mine, func(s otlp.Span) bool { return s.SpanID == a && s.ParentID == runSpan }), "no span of %s's attempt", n)
	}
}
