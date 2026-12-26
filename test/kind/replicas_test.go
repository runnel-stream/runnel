//go:build kind

package kind

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/harness"
)

// Coordinator replicas come and go under running pipelines: scaling and a
// rolling restart. Every run succeeds with the streams of an undisturbed
// run and no node restarted; shims found the new owner of their run by a
// REDIRECT.

const (
	// replicaSeed is the gen seed of the replica tests' pipelines.
	replicaSeed = 31
	// replicaRunTime is how long their gen writes: long enough for every
	// change of the coordinator to land while the runs go on.
	replicaRunTime = 60 * time.Second
	// scaleStep is the time between the scaling steps.
	scaleStep = 10 * time.Second
	// redirectLine is what a shim logs on its stderr when it follows a
	// REDIRECT.
	redirectLine = "following REDIRECT"
)

var replicaNodes = []string{"gen", "tr", "cat"}

func replicaSpec(size int64) v1.PipelineSpec {
	return replaySpecOver(size, replicaSeed, replicaRunTime)
}

// undisturbed caches the streams of an undisturbed run of replicaSpec, by
// size: both replica tests compare with it.
var undisturbed struct {
	sync.Mutex
	digests map[int64]map[string]harness.Digest
}

// undisturbedDigests runs replicaSpec undisturbed once per size, in a
// namespace of t, and returns its streams' digests by node.
func undisturbedDigests(t *testing.T, size int64) map[string]harness.Digest {
	t.Helper()
	undisturbed.Lock()
	defer undisturbed.Unlock()
	if d, ok := undisturbed.digests[size]; ok {
		return d
	}
	ns := newNamespace(t)
	ref := startRun(t, ns, "undisturbed", replicaSpec(size), "", nil)
	prog := watchProgress([]*v1.Run{ref})
	r := waitFinished(t, ref, waitTimeout(size)+replicaRunTime)
	requirePhase(t, v1.RunSucceeded, r)
	prog.stop()
	g := prog.longestGaps([]time.Time{r.CreationTimestamp.Time})[0]
	t.Logf("undisturbed run: longest gap in a node's progress in status %v (%s)", g.d.Round(100*time.Millisecond), g.what)
	d := map[string]harness.Digest{}
	for _, n := range replicaNodes {
		d[n] = streamDigest(t, ref, n, out)
	}
	require.Equal(t, uint64(size), d["gen"].Len)
	if undisturbed.digests == nil {
		undisturbed.digests = map[int64]map[string]harness.Digest{}
	}
	undisturbed.digests[size] = d
	return d
}

// startReplicaRuns starts n runs of replicaSpec, alternating between the
// namespaces, and waits until every node of every run runs and has
// released bytes in status: its shim has had a session, so its start-up
// redirects, if any, are behind it.
func startReplicaRuns(t *testing.T, size int64, n int, namespaces ...string) []*v1.Run {
	t.Helper()
	var runs []*v1.Run
	for i := range n {
		runs = append(runs, startRun(t, namespaces[i%len(namespaces)], "replicas-"+strconv.Itoa(i), replicaSpec(size), "", nil))
	}
	for _, run := range runs {
		waitRun(t, run, 2*time.Minute, "every node to run and release bytes", func(r *v1.Run) bool {
			for _, n := range replicaNodes {
				if livePod(t, r, n) == nil || released(r, n) == 0 {
					return false
				}
			}
			return true
		})
	}
	return runs
}

// requireRunning fails the test if a run has finished: the change of the
// coordinator that follows would not land under it.
func requireRunning(t *testing.T, runs []*v1.Run, size int64) {
	t.Helper()
	for _, run := range runs {
		if r := getRun(t, run); terminal(r) {
			t.Fatalf("run %s/%s finished before the coordinator changed; raise %s (now %d): %s",
				run.Namespace, run.Name, envKindBytes, size, summary(r))
		}
	}
}

// requireUndisturbed waits for every run to finish and checks it: it
// succeeded, every node at attempt 1, every stream equal to the undisturbed
// run's. It then counts the sessions that followed a REDIRECT, from the
// node pods' logs (kept with their finished pods until the run is
// deleted): all of them, and those logged at or after since, the start of
// the disturbance. At least one must fall in that window: a redirect at
// start-up, when a shim's first dial lands on a replica that does not own
// its run, proves no hand-over. The log timestamps are the kubelet's and
// since is this machine's; on kind both are the same machine's clock to
// within milliseconds.
func requireUndisturbed(t *testing.T, runs []*v1.Run, size int64, want map[string]harness.Digest, since time.Time) (total, windowed int) {
	t.Helper()
	for _, run := range runs {
		r := waitFinished(t, run, waitTimeout(size)+replicaRunTime)
		requirePhase(t, v1.RunSucceeded, r)
		require.Equal(t, map[string]int{"gen": 1, "tr": 1, "cat": 1}, attemptsOf(r, replicaNodes),
			"run %s/%s: attempts", run.Namespace, run.Name)
	}
	for _, run := range runs {
		for _, n := range replicaNodes {
			require.Equal(t, want[n], streamDigest(t, run, n, out), "run %s/%s: %s's stream", run.Namespace, run.Name, n)
		}
	}
	for _, run := range runs {
		for _, p := range runPods(t, run) {
			for _, l := range podLog(t, p.Namespace, p.Name) {
				if !strings.Contains(l.text, redirectLine) {
					continue
				}
				total++
				in := !l.at.Before(since)
				if in {
					windowed++
				}
				t.Logf("%s/%s: %s %s (in the window: %v)", p.Namespace, p.Name, l.at.Format("15:04:05.000"), l.text, in)
			}
		}
	}
	t.Logf("%d sessions followed a REDIRECT, %d of them from %s on", total, windowed, since.Format("15:04:05.000"))
	require.Positive(t, windowed, "no node pod logged %q after the coordinator began to change at %s (%d before)",
		redirectLine, since.Format("15:04:05.000"), total)
	return total, windowed
}

// logLine is one line of a pod's log with the kubelet's timestamp.
type logLine struct {
	at   time.Time
	text string
}

// podLog reads every container's log of pod ns/name with timestamps.
func podLog(t *testing.T, ns, name string) []logLine {
	t.Helper()
	logs, err := cluster.kubectlOutput("-n", ns, "logs", name, "--all-containers", "--timestamps")
	require.NoError(t, err, "logs of %s/%s: %s", ns, name, logs)
	var lines []logLine
	for _, l := range strings.Split(logs, "\n") {
		if l == "" {
			continue // an empty log, or the end of the last line
		}
		ts, text, ok := strings.Cut(l, " ")
		at, err := time.Parse(time.RFC3339Nano, ts)
		require.True(t, ok && err == nil, "log line of %s/%s without a timestamp: %q", ns, name, l)
		lines = append(lines, logLine{at: at, text: text})
	}
	return lines
}

// scaleCoordinator sets the coordinator Deployment's replicas.
func scaleCoordinator(t *testing.T, replicas int) {
	t.Helper()
	args := []string{"-n", names.SystemNamespace, "scale", "deployment/" + coordinatorApp, "--replicas", strconv.Itoa(replicas)}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
}

// waitCoordinatorRollout waits until the coordinator Deployment has rolled
// out, all its replicas ready.
func waitCoordinatorRollout(t *testing.T) {
	t.Helper()
	args := []string{"-n", names.SystemNamespace, "rollout", "status", "deployment/" + coordinatorApp, "--timeout", "5m"}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
	waitSystemPod(t, coordinatorApp, "", 5*time.Minute)
}

// TestCoordinatorScaling: four paced runs in two namespaces while the
// coordinator Deployment is scaled 2 → 3, 10 s later → 1, 10 s later → 2.
func TestCoordinatorScaling(t *testing.T) {
	size := sizeFromEnv(t)
	want := undisturbedDigests(t, size)
	t.Cleanup(func() {
		// A failed test may leave another count: later tests find two
		// ready replicas again. t's context has ended here: kubectl only.
		if t.Failed() {
			scaleCoordinator(t, 2)
			args := []string{"-n", names.SystemNamespace, "rollout", "status", "deployment/" + coordinatorApp, "--timeout", "5m"}
			out, err := cluster.kubectlOutput(args...)
			require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
		}
	})

	runs := startReplicaRuns(t, size, 4, newNamespace(t), newNamespace(t))
	prog := watchProgress(runs)
	var steps []time.Time
	for i, replicas := range []int{3, 1, 2} {
		if i > 0 {
			time.Sleep(scaleStep)
		}
		requireRunning(t, runs, size)
		steps = append(steps, time.Now())
		scaleCoordinator(t, replicas)
		t.Logf("scaled the coordinator to %d at %s", replicas, steps[i].Format("15:04:05.000"))
	}
	waitCoordinatorRollout(t)
	total, windowed := requireUndisturbed(t, runs, size, want, steps[0])
	prog.stop()
	gaps := prog.longestGaps(steps)
	for i, g := range gaps {
		t.Logf("step %d (to %d replicas): longest gap in a node's progress in status %v (%s)",
			i+1, []int{3, 1, 2}[i], g.d.Round(100*time.Millisecond), g.what)
	}
	longest := gaps[0]
	for _, g := range gaps {
		if g.d > longest.d {
			longest = g
		}
	}
	logAround(t, runs, longest)
	t.Logf("redirected sessions: %d, %d of them after the first step", total, windowed)
}

// logAround logs the lines the pods of g's node logged during the gap and
// a few seconds around it, for the measurements.
func logAround(t *testing.T, runs []*v1.Run, g gap) {
	t.Helper()
	if g.key == "" {
		return
	}
	parts := strings.Split(g.key, "/")
	for _, run := range runs {
		if run.Namespace != parts[0] || run.Name != parts[1] {
			continue
		}
		for _, p := range nodePods(t, run, parts[2]) {
			for _, l := range podLog(t, p.Namespace, p.Name) {
				if !l.at.Before(g.from.Add(-3*time.Second)) && !l.at.After(g.to.Add(3*time.Second)) {
					t.Logf("around the gap: %s %s %s", p.Name, l.at.Format("15:04:05.000"), l.text)
				}
			}
		}
	}
}

// TestCoordinatorRollout: a rolling restart of the coordinator during two
// paced runs.
func TestCoordinatorRollout(t *testing.T) {
	size := sizeFromEnv(t)
	want := undisturbedDigests(t, size)
	runs := startReplicaRuns(t, size, 2, newNamespace(t))
	requireRunning(t, runs, size)
	began := time.Now()
	args := []string{"-n", names.SystemNamespace, "rollout", "restart", "deployment/" + coordinatorApp}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
	waitCoordinatorRollout(t)
	t.Logf("rollout took %v", time.Since(began).Round(100*time.Millisecond))
	requireUndisturbed(t, runs, size, want, began)
}

// progressWatch samples the released bytes of every node of some runs, as
// their status shows them, every pollEvery.
type progressWatch struct {
	runs   []*v1.Run
	cancel context.CancelFunc
	done   chan struct{}

	mu sync.Mutex
	// changes are the times a node's released bytes changed, by
	// "ns/run/node", until its port was sealed.
	changes map[string][]time.Time
	// ended is when the node's port was first seen sealed.
	ended map[string]time.Time
}

func watchProgress(runs []*v1.Run) *progressWatch {
	ctx, cancel := context.WithCancel(context.Background())
	w := &progressWatch{runs: runs, cancel: cancel, done: make(chan struct{}),
		changes: map[string][]time.Time{}, ended: map[string]time.Time{}}
	last := map[string]int64{}
	go func() {
		defer close(w.done)
		for ctx.Err() == nil {
			for _, run := range runs {
				var r v1.Run
				if err := cluster.c.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Name}, &r); err != nil {
					continue
				}
				now := time.Now()
				w.mu.Lock()
				for _, n := range replicaNodes {
					key := run.Namespace + "/" + run.Name + "/" + n
					if _, ok := w.ended[key]; ok {
						continue
					}
					p := portOf(&r, n, out)
					if p == nil {
						continue
					}
					if b, seen := last[key]; !seen || p.Bytes != b {
						last[key] = p.Bytes
						w.changes[key] = append(w.changes[key], now)
					}
					if p.Sealed {
						w.ended[key] = now
					}
				}
				w.mu.Unlock()
			}
			select {
			case <-ctx.Done():
			case <-time.After(pollEvery):
			}
		}
	}()
	return w
}

func (w *progressWatch) stop() {
	w.cancel()
	<-w.done
}

type gap struct {
	d        time.Duration
	what     string
	key      string // ns/run/node
	from, to time.Time
}

// longestGaps is, for each step, the longest time a node's released bytes
// did not change in status, among the gaps that contain the step or begin
// between it and the next step (the last: until the node's port sealed).
func (w *progressWatch) longestGaps(steps []time.Time) []gap {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]gap, len(steps))
	keys := make([]string, 0, len(w.changes))
	for k := range w.changes {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		ch := w.changes[k]
		for j := 0; j+1 < len(ch); j++ {
			from, to := ch[j], ch[j+1]
			for i, s := range steps {
				next := time.Time{}
				if i+1 < len(steps) {
					next = steps[i+1]
				}
				contains := !from.After(s) && to.After(s)
				begins := !from.Before(s) && (next.IsZero() || from.Before(next))
				if (contains || begins) && to.Sub(from) > out[i].d {
					out[i] = gap{d: to.Sub(from), what: fmt.Sprintf("%s from %s", k, from.Format("15:04:05.0")), key: k, from: from, to: to}
				}
			}
		}
	}
	return out
}
