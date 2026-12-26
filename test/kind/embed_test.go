//go:build kind

package kind

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// The measurement of the embedding example (design, done criterion 10):
// examples/embed/pipeline.yaml, as shipped but for its image, maxReplicas
// and record count, is run with 1, 2, 4 and 8 replicas, each undisturbed,
// with a random live replica pod deleted every 20 s, and with the same
// deletions forced. It asserts correctness only; the numbers are logged as
// a table for docs/measurements.

const (
	// embedImage is the placeholder image of pipeline.yaml; the test
	// replaces it with the test image, which holds the model binary.
	embedImage   = "registry.example.com/runnel-embed-model:dev"
	embedNode    = "embed"
	embedSink    = "sink"
	embedDim     = 64
	embedRecords = 20000
	// embedDeleteEvery is the pace of the deletions.
	embedDeleteEvery = 20 * time.Second
	// embedRunDeadline bounds one run; a run that has not finished by then
	// is cancelled and reported as not finished.
	embedRunDeadline = 30 * time.Minute
	// embedFollowSettle is how long a pod's log must have been followed
	// before the pod may be deleted, so that the follower is connected and
	// the pod's lines are not lost with it.
	embedFollowSettle = 3 * time.Second
	// modelCallLine begins a model_calls metric line in a pod's log. Only
	// lines that begin with it count: the shim quotes a worker's last
	// stderr line (here usually such a metric line) inside its own failure
	// messages.
	modelCallLine = `{"runnel":"metric","name":"model_calls"`
)

var (
	envMeasure        = names.EnvPrefix + "KIND_MEASURE"
	envMeasureRecords = names.EnvPrefix + "KIND_MEASURE_RECORDS"
)

type disturbance int

const (
	embedQuiet   disturbance = iota // undisturbed
	embedDeleted                    // ordinary deletion: SIGTERM, drainSeconds
	embedForced                     // --grace-period=0 --force
)

func (d disturbance) String() string {
	return [...]string{"undisturbed", "deleted every 20 s", "force-deleted every 20 s"}[d]
}

// embedResult is what one run measured.
type embedResult struct {
	maxReplicas int
	disturb     disturbance
	records     int
	finished    bool
	reason      string // why the run did not finish, or failed
	wall        time.Duration
	peak        int32         // the highest status.nodes[embed].replicas seen
	peakAfter   time.Duration // from the Run's creation until peak was first seen
	deletions   int
	pods        int // replica pods whose logs were read
	calls       int // model_calls lines in those logs
}

func (e embedResult) row() string {
	redone := float64(e.calls-e.records) / float64(e.records)
	if !e.finished {
		return fmt.Sprintf("| %d | %s | not finished: %s | | %d | %.0f | %d | %d | %.3f |",
			e.maxReplicas, e.disturb, e.reason, e.peak, e.peakAfter.Seconds(), e.deletions, e.calls, redone)
	}
	return fmt.Sprintf("| %d | %s | %.1f | %.1f | %d | %.0f | %d | %d | %.3f |",
		e.maxReplicas, e.disturb, e.wall.Seconds(), float64(e.records)/e.wall.Seconds(),
		e.peak, e.peakAfter.Seconds(), e.deletions, e.calls, redone)
}

const embedTableHead = "| maxReplicas | disturbance | wall s | records/s | peak replicas | s to peak | deletions | model calls | (calls − records) / records |\n" +
	"|---|---|---|---|---|---|---|---|---|"

// TestEmbedMeasure runs the twelve configurations. Skipped unless
// RUNNEL_KIND_MEASURE=1; RUNNEL_KIND_MEASURE_RECORDS overrides the 20 000
// records for a smoke run.
func TestEmbedMeasure(t *testing.T) {
	if os.Getenv(envMeasure) != "1" {
		t.Skipf("a measurement of about 80 minutes; set %s=1 to run it", envMeasure)
	}
	records := embedRecords
	if s := os.Getenv(envMeasureRecords); s != "" {
		var err error
		records, err = strconv.Atoi(s)
		require.NoError(t, err, envMeasureRecords)
		require.Positive(t, records, envMeasureRecords)
	}
	rng := chaosRNG(t)
	var results []embedResult
	defer func() {
		rows := make([]string, len(results))
		for i, r := range results {
			rows[i] = r.row()
		}
		t.Logf("embedding example, %d records:\n%s\n%s", records, embedTableHead, strings.Join(rows, "\n"))
	}()
	for _, replicas := range []int{1, 2, 4, 8} {
		for _, d := range []disturbance{embedQuiet, embedDeleted, embedForced} {
			t.Run(fmt.Sprintf("replicas=%d/%s", replicas, strings.ReplaceAll(d.String(), " ", "_")), func(t *testing.T) {
				res := measureEmbed(t, rng, replicas, d, records)
				results = append(results, res)
				t.Logf("result:\n%s\n%s", embedTableHead, res.row())
			})
		}
	}
}

// embedSpec is examples/embed/pipeline.yaml with the test image, maxReplicas
// and records.
func embedSpec(t *testing.T, maxReplicas, records int) v1.PipelineSpec {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(cluster.root, "examples", "embed", "pipeline.yaml"))
	require.NoError(t, err)
	var p v1.Pipeline
	require.NoError(t, yaml.UnmarshalStrict(b, &p), "pipeline.yaml")
	replaced, gen := 0, false
	for i := range p.Spec.Nodes {
		n := &p.Spec.Nodes[i]
		if n.Image == embedImage {
			n.Image = testprogs
			replaced++
		}
		if n.ID == embedNode {
			require.NotNil(t, n.Parallel, "embed is not parallel")
			n.Parallel.MaxReplicas = int32(maxReplicas)
		}
		if j := slices.Index(n.Command, "-gen"); j >= 0 && j+1 < len(n.Command) {
			n.Command = slices.Clone(n.Command)
			n.Command[j+1] = strconv.Itoa(records)
			gen = true
		}
	}
	require.Equal(t, 2, replaced, "nodes with the placeholder image %s", embedImage)
	require.True(t, gen, "no node runs model -gen")
	return p.Spec
}

// containerStarted reports whether p's node container has started (its log
// can be read).
func containerStarted(p *corev1.Pod) bool {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == names.NodeContainer {
			return cs.State.Running != nil || cs.State.Terminated != nil
		}
	}
	return false
}

// measureEmbed runs the example once and returns what it measured. It
// follows the log of every replica pod from the moment its container has
// started, so that the model_calls lines of pods that are deleted are
// counted too, and deletes a random live replica every embedDeleteEvery
// unless d is embedQuiet (undisturbed).
func measureEmbed(t *testing.T, rng *rand.Rand, maxReplicas int, d disturbance, records int) embedResult {
	res := embedResult{maxReplicas: maxReplicas, disturb: d, records: records}
	ns := newNamespace(t)
	spec := embedSpec(t, maxReplicas, records)
	began := time.Now()
	run := startRun(t, ns, "embed", spec, "", nil)

	logs := map[string]func() string{}
	followedAt := map[string]time.Time{}
	follow := func(pods []corev1.Pod) {
		for i := range pods {
			p := &pods[i]
			if _, ok := logs[p.Name]; !ok && containerStarted(p) {
				logs[p.Name] = followLog(t, p)
				followedAt[p.Name] = time.Now()
			}
		}
	}
	nextDelete := began.Add(embedDeleteEvery)
	deadline := began.Add(embedRunDeadline)
	var r *v1.Run
	var lastReplicas int32
	var trajectory []string // status.nodes[embed].replicas at each change
	for {
		r = getRun(t, run)
		if n := nodeOf(r, embedNode); n != nil && n.Replicas != nil {
			if *n.Replicas > res.peak {
				res.peak, res.peakAfter = *n.Replicas, time.Since(began)
			}
			if *n.Replicas != lastReplicas {
				lastReplicas = *n.Replicas
				trajectory = append(trajectory, fmt.Sprintf("%d@%.0fs", lastReplicas, time.Since(began).Seconds()))
			}
		}
		if terminal(r) {
			res.wall = time.Since(began)
			break
		}
		pods := replicaPods(t, run, embedNode)
		follow(pods)
		if d != embedQuiet && !time.Now().Before(nextDelete) {
			nextDelete = nextDelete.Add(embedDeleteEvery)
			var live []corev1.Pod
			for _, p := range pods {
				if at, ok := followedAt[p.Name]; ok && podLive(&p) && time.Since(at) >= embedFollowSettle {
					live = append(live, p)
				}
			}
			if len(live) == 0 {
				t.Logf("at %v: no live replica to delete", time.Since(began).Round(time.Second))
			} else {
				victim := live[rng.IntN(len(live))]
				deletePod(t, ns, victim.Name, d == embedForced)
				res.deletions++
				t.Logf("at %v: deleted %s (force %v) of %d live", time.Since(began).Round(time.Second), victim.Name, d == embedForced, len(live))
			}
		}
		if time.Now().After(deadline) {
			res.reason = fmt.Sprintf("cancelled after %v; %s", embedRunDeadline, summary(r))
			t.Logf("run not finished: %s", res.reason)
			cancel(t, run)
			r = waitFinished(t, run, 5*time.Minute)
			break
		}
		time.Sleep(pollEvery)
	}
	// The operator keeps finished pods until the run is deleted: read the
	// logs of any pod not followed yet.
	follow(replicaPods(t, run, embedNode))
	res.pods = len(logs)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, l := range logs {
		wg.Go(func() {
			n := countModelCalls(l())
			mu.Lock()
			res.calls += n
			mu.Unlock()
		})
	}
	wg.Wait()
	t.Logf("run %v: phase %s after %v; peak replicas %d after %v; %d deletions; %d model calls in the logs of %d replica pods",
		run.Name, r.Status.Phase, res.wall.Round(time.Millisecond), res.peak, res.peakAfter.Round(time.Second),
		res.deletions, res.calls, res.pods)
	t.Logf("replicas wanted over time: %s", strings.Join(trajectory, " "))
	if res.reason != "" {
		return res
	}
	if r.Status.Phase != v1.RunSucceeded {
		res.reason = "run " + string(r.Status.Phase) + ": " + r.Status.Message
		t.Errorf("run %s/%s: %s", ns, run.Name, summary(r))
		return res
	}
	requireEmbedOutput(t, run, records)
	res.finished = true
	if res.calls < records {
		t.Logf("fewer model calls counted (%d) than records (%d): lines of force-deleted pods were lost", res.calls, records)
	}
	return res
}

// requireEmbedOutput: the sink received one vector of embedDim numbers for
// every id from 0 to records-1, each exactly once and in order.
func requireEmbedOutput(t *testing.T, run *v1.Run, records int) {
	t.Helper()
	b := streamBytes(t, run, embedSink, out)
	lines := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	require.Len(t, lines, records, "records in the sink's stream")
	for i, l := range lines {
		var rec struct {
			ID     *int      `json:"id"`
			Vector []float32 `json:"vector"`
		}
		require.NoError(t, json.Unmarshal([]byte(l), &rec), "line %d", i)
		require.NotNil(t, rec.ID, "line %d has no id", i)
		require.Equal(t, i, *rec.ID, "line %d: ids out of order or repeated", i)
		require.Len(t, rec.Vector, embedDim, "line %d", i)
	}
}

// countModelCalls counts the lines of log that begin with modelCallLine.
func countModelCalls(log string) int {
	n := 0
	for line := range strings.Lines(log) {
		if strings.HasPrefix(line, modelCallLine) {
			n++
		}
	}
	return n
}
