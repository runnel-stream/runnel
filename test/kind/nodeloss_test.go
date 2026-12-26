//go:build kind

package kind

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/test/harness"
)

// Node loss (design Part B, section 11): a run's pods are placed on the
// worker node (onSpot), and the worker is lost under them, in the two
// abrupt ways a cloud takes a node (lossDeleted, lossUnreachable) and in a
// blip (lossBlip). A lost pod is an uncounted restart: the run must end as
// an undisturbed run does, with no restart counted, no item attempt and no
// batch charged. Helpers are in nodeloss.go.
//
// Every test and subtest calls newNamespace before requireWorker, so that
// the worker is restored before the namespace is deleted (see
// requireWorker).

// envKindNodeLoss gates the node-loss tests, as envKindSoak gates the
// soak: they take about 130 min in all and kill the worker node, so a plain
// `go test -tags kind ./test/kind/` under a shorter timeout must not start
// them (a timeout skips every cleanup and leaves the worker stopped).
var envKindNodeLoss = names.EnvPrefix + "KIND_NODELOSS" // 1 runs the node-loss tests

// requireNodeLoss skips t unless $RUNNEL_KIND_NODELOSS=1 (make
// test-kind-nodes sets it).
func requireNodeLoss(t *testing.T) {
	t.Helper()
	if os.Getenv(envKindNodeLoss) != "1" {
		t.Skipf("the node-loss tests run only with %s=1 (make test-kind-nodes)", envKindNodeLoss)
	}
}

const (
	// lossGenTime is how long gen takes to write its bytes in a disturbed
	// run. Every mode starts gen again from zero after a loss, so it must
	// cover only what follows a restore: restoreWorker's wait for the
	// worker's network pods (up to networkWait, 2 min, while the
	// replacements may already run), then seeing every node live and the
	// progress stream past its length at the loss (seconds). 2 min would
	// let gen finish within networkWait; 3 min keeps a minute's margin.
	lossGenTime = 3 * time.Minute
	// lossRepeats is how often TestNodeLossRecovery loses the worker under
	// one run.
	lossRepeats = 2
	// lossReplaceWait bounds waiting for the replacement pods of a lost
	// worker: for an unreachable Node, about 50 s until Kubernetes marks it
	// so, the 5 s toleration, the pods' grace period and the operator's
	// 30 s rule for a pod stuck terminating come before the operator
	// replaces a pod.
	lossReplaceWait = 8 * time.Minute
	// lossLiveWait bounds waiting for every node to run a live pod on the
	// worker (and for the progress stream to grow): at the start, and after
	// a restore, when the replacement pods start.
	lossLiveWait = 5 * time.Minute
	// lossLeaseWait is added to a parallel run's wait after a loss: a
	// replica replaced into another slot may wait for the dead session's
	// lease to lapse (the coordinator notices a dead peer after up to about
	// 2.5 min, plus the overlay's 10 s grace).
	lossLeaseWait = 5 * time.Minute
	// lossReplicas is the parallel node's maxReplicas.
	lossReplicas = 3
)

// The queue of TestNodeLossQueue.
const (
	lossItems         = 16
	lossItemSeconds   = 60
	lossMaxConcurrent = 4
	// lossItemMargin is the most a Run's pod may have run when the worker
	// is lost, so that none ends between the check and the kill (an item
	// sleeps lossItemSeconds).
	lossItemMargin = 40 * time.Second
	lossQueueWait  = 20 * time.Minute
)

var lossKinds = []lossKind{lossDeleted, lossUnreachable}

// lossSpec is spec with every node placed on the worker.
func lossSpec(spec v1.PipelineSpec) v1.PipelineSpec {
	nodes := make([]v1.Node, len(spec.Nodes))
	for i, n := range spec.Nodes {
		nodes[i] = onSpot(n)
	}
	spec.Nodes = nodes
	return spec
}

// lossProgress is the node whose stored stream must grow before each loss
// of a chaos case's run: the last node, whose growth shows the whole chain
// working; for atomic, gen itself, since an atomic node releases nothing
// downstream before it finished (its own stream is stored as it writes).
func lossProgress(cc chaosCase) string {
	if cc.name == "atomic" {
		return "gen"
	}
	return cc.nodes[len(cc.nodes)-1]
}

// lossGrowth is how much the progress stream must grow before a loss.
func lossGrowth(size int64) uint64 { return uint64(max(1, min(1<<20, size/16))) }

// chaosCaseNamed is the chaos case called name.
func chaosCaseNamed(t *testing.T, name string) chaosCase {
	t.Helper()
	i := slices.IndexFunc(chaosCases, func(cc chaosCase) bool { return cc.name == name })
	require.GreaterOrEqual(t, i, 0, "no chaos case %q", name)
	return chaosCases[i]
}

// lossReference runs cc's pipeline undisturbed in ns, off the worker, with
// gen unpaced, and returns every node's stream digest. gen's bytes depend
// on its size and seed only, not on its rate (test/progs/gen), so they
// equal those of the disturbed run's paced gen.
func lossReference(t *testing.T, ns string, cc chaosCase, size int64) map[string]harness.Digest {
	t.Helper()
	ref := startRun(t, ns, "undisturbed", cc.specOver(size, 0), "", nil)
	r := waitFinished(t, ref, waitTimeout(size))
	requirePhase(t, v1.RunSucceeded, r)
	want := map[string]harness.Digest{}
	for _, n := range cc.nodes {
		want[n] = streamDigest(t, ref, n, out)
		require.NotZero(t, want[n].Len, "undisturbed %s's stream is empty", n)
	}
	require.Equal(t, uint64(size), want["gen"].Len)
	return want
}

// liveOnWorker is, for r as its status shows it, the live pod of every node
// of nodes when each runs one of an attempt above after[node], with the
// attempts; otherwise why not. A live pod off the worker fails the test:
// onSpot did not place it.
func liveOnWorker(t *testing.T, r *v1.Run, nodes []string, after map[string]int) ([]corev1.Pod, map[string]int, string) {
	t.Helper()
	var pods []corev1.Pod
	attempts := map[string]int{}
	for _, n := range nodes {
		p := livePod(t, r, n)
		if p == nil {
			return nil, nil, n + " has no live pod"
		}
		if a := podAttempt(p); a <= after[n] {
			return nil, nil, fmt.Sprintf("%s runs attempt %d, not yet one above %d", n, a, after[n])
		}
		if p.Spec.NodeName != WorkerNode {
			t.Fatalf("pod %s of node %s runs on %q, not on the worker %s", p.Name, n, p.Spec.NodeName, WorkerNode)
		}
		pods = append(pods, *p)
		attempts[n] = podAttempt(p)
	}
	return pods, attempts, ""
}

// waitLossPoint waits until every node of nodes runs a live pod on the
// worker of an attempt above after[node] and, when progress is set, node
// progress's stored stream is at least grow bytes past from. It returns
// the live pods and their attempts by node. The run ending first fails the
// test: a loss must land while the run's pods run.
func waitLossPoint(t *testing.T, run *v1.Run, nodes []string, after map[string]int, progress string, from, grow uint64, timeout time.Duration) ([]corev1.Pod, map[string]int) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		r := getRun(t, run)
		if terminal(r) {
			t.Fatalf("run %s/%s ended before the worker was lost; %s", run.Namespace, run.Name, summary(r))
		}
		pods, attempts, why := liveOnWorker(t, r, nodes, after)
		if why == "" && progress != "" {
			if n := streamLen(t, run, progress, out); n < from+grow {
				why = fmt.Sprintf("%s's stream holds %d bytes, waiting for %d", progress, n, from+grow)
			}
		}
		if why == "" {
			return pods, attempts
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s/%s: not ready for a loss after %v: %s; %s", run.Namespace, run.Name, timeout, why, summary(r))
		}
		time.Sleep(pollEvery)
	}
}

// TestNodeLossRecovery: each recovery mode's pipeline (chaosCases) runs on
// the worker, gen writing over lossGenTime, with maxRestarts 0, and loses
// the worker twice, each time while every node runs a live pod there and
// after the progress stream grew since the last loss; each loss is waited
// out until every node has a replacement pod, then the worker is restored.
// The run succeeds with no restart counted, every node at attempt 3 or
// more, and every stream sealed and equal by length and SHA-256 to an
// undisturbed run's. Subtests <mode>/<kind>; one undisturbed run per mode.
func TestNodeLossRecovery(t *testing.T) {
	requireNodeLoss(t)
	size := sizeFromEnv(t)
	grow := lossGrowth(size)
	for _, cc := range chaosCases {
		t.Run(cc.name, func(t *testing.T) {
			// requireWorker before the reference run, so that a cluster
			// without the worker fails at once.
			refNS := newNamespace(t)
			requireWorker(t)
			want := lossReference(t, refNS, cc, size)
			progress := lossProgress(cc)
			for _, kind := range lossKinds {
				t.Run(string(kind), func(t *testing.T) {
					ns := newNamespace(t)
					requireWorker(t)
					began := time.Now()
					run := startRun(t, ns, "lost", lossSpec(cc.specOver(size, lossGenTime)), "", restarts(0))
					restoreBeforeDump(t)
					after := map[string]int{}
					var from uint64
					for i := 1; i <= lossRepeats; i++ {
						live, attempts := waitLossPoint(t, run, cc.nodes, after, progress, from, grow, lossLiveWait)
						killed := loseWorker(t, kind, live)
						t.Logf("loss %d: attempts at the kill %v", i, attempts)
						replaced := waitReplaced(t, run, attempts, lossReplaceWait)
						recordLoss(t, kind, "replaced", replaced.Sub(killed))
						// Every pod of the run is lost or Pending: nothing
						// writes, so this is the length at the loss.
						from = streamLen(t, run, progress, out)
						restoreWorker(t)
						waitLossPoint(t, run, cc.nodes, attempts, "", 0, 0, lossLiveWait)
						after = attempts
					}
					r := waitFinished(t, run, lossGenTime+waitTimeout(size))
					requirePhase(t, v1.RunSucceeded, r)
					t.Logf("run with %d losses: %v; attempts %v", lossRepeats, time.Since(began).Round(time.Second), attemptsOf(r, cc.nodes))
					requireUncounted(t, r)
					for _, n := range cc.nodes {
						require.GreaterOrEqual(t, attempt(r, n), 1+lossRepeats, "%s's attempt", n)
						require.Equal(t, want[n], streamDigest(t, run, n, out), "%s's stream after the losses", n)
						require.True(t, sealed(t, run, n, out), "%s's stream sealed", n)
					}
				})
			}
		})
	}
}

// lossParSpec is the pipeline of TestParallelChaos (gen → slow tr as a
// parallel node → cat, gen writing over chaosPace) with lossReplicas
// replicas and no batchTimeout, every node on the worker.
func lossParSpec(size int64) v1.PipelineSpec {
	p := &v1.Parallel{MaxReplicas: lossReplicas, BatchBytes: qty("256Ki"), ScaleAtBacklog: qty("256Ki")}
	return lossSpec(parChain(size, chaosPace, parNode(p, chaosStep...)))
}

// busySlots counts the pods of live whose slot r's status shows at that
// pod's attempt and holding a batch at the coordinator's last reading.
func busySlots(r *v1.Run, live []corev1.Pod) int {
	n := nodeOf(r, parID)
	if n == nil {
		return 0
	}
	busy := 0
	for _, p := range live {
		for _, s := range n.Slots {
			if int(s.Slot) == podSlot(&p) && int(s.Attempt) == podAttempt(&p) && s.Busy {
				busy++
			}
		}
	}
	return busy
}

// waitParLossPoint waits until gen and cat run live pods on the worker,
// par has committed a batch, runs as many live replica pods on the worker
// as it wants, at least two of them shown holding a batch, with a backlog
// of a batch per live replica (backlogCovers), so that the batches are
// still held at the kill that follows. It returns every live pod, gen's
// and cat's attempts, and the live replicas' attempts by slot.
func waitParLossPoint(t *testing.T, run *v1.Run, timeout time.Duration) ([]corev1.Pod, map[string]int, map[int]int) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		r := getRun(t, run)
		if terminal(r) {
			t.Fatalf("run %s/%s ended before the worker was lost; %s", run.Namespace, run.Name, summary(r))
		}
		pods, attempts, why := liveOnWorker(t, r, []string{"gen", "cat"}, nil)
		var reps []corev1.Pod
		if why == "" {
			reps = liveReplicas(t, run)
			for _, p := range reps {
				if p.Spec.NodeName != WorkerNode {
					t.Fatalf("replica pod %s runs on %q, not on the worker %s", p.Name, p.Spec.NodeName, WorkerNode)
				}
			}
			n := nodeOf(r, parID)
			switch {
			case n == nil || n.Batches == nil || n.Batches.Committed == 0:
				why = "par has committed no batch"
			case n.Replicas == nil || len(reps) != int(*n.Replicas) || len(reps) < 2:
				want := "unset"
				if n.Replicas != nil {
					want = fmt.Sprint(*n.Replicas)
				}
				why = fmt.Sprintf("par runs %d live replica pods, wants %s (at least 2)", len(reps), want)
			case busySlots(r, reps) < 2:
				why = fmt.Sprintf("%d of par's %d live replicas shown holding a batch", busySlots(r, reps), len(reps))
			case !backlogCovers(r, reps):
				why = "par's backlog is under a batch per live replica"
			}
		}
		if why == "" {
			t.Logf("loss point: par wants %d replicas, %d shown holding a batch; batches %+v", len(reps), busySlots(r, reps), *nodeOf(r, parID).Batches)
			return append(pods, reps...), attempts, slotAttempts(reps)
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s/%s: not ready for a loss after %v: %s; %s", run.Namespace, run.Name, timeout, why, summary(r))
		}
		time.Sleep(pollEvery)
	}
}

// requireParLossOutput checks a parallel run after a loss: no restart
// counted, by node or by slot; par's and cat's streams are want and
// sealed; no batch has a failure record, and none failed.
func requireParLossOutput(t *testing.T, run, r *v1.Run, want harness.Digest) {
	t.Helper()
	requireUncounted(t, r)
	requireSlotsUncounted(t, r, parID)
	requireParOutput(t, run, want)
	st := batchState(t, run, parID)
	require.Empty(t, st.Failures, "failure records of par's batches")
	require.Empty(t, st.FailedExecs, "executions of par with a failure record")
	require.Nil(t, nodeOf(r, parID).FailedBatch, "par's failed batch")
	t.Logf("%d batches, slots %+v", len(st.Cuts), nodeOf(r, parID).Slots)
}

// TestNodeLossParallel: gen → par (a parallel node of lossReplicas
// replicas) → cat, all on the worker, loses the worker once while at least
// two replicas hold a batch. Every lost pod is replaced (gen, cat, each
// replica's slot), the worker is restored, and the run succeeds with no
// restart counted, par's output equal to the run without parallel's, and
// no batch charged a failure.
func TestNodeLossParallel(t *testing.T) {
	requireNodeLoss(t)
	size := wholeLines(sizeFromEnv(t))
	for _, kind := range lossKinds {
		t.Run(string(kind), func(t *testing.T) {
			ns := newNamespace(t)
			requireWorker(t)
			// After requireWorker, so that a cluster without the worker
			// fails at once. The reference's own namespace (first call
			// only; cached after) goes before the worker is restored: its
			// pods ran off the worker and have finished.
			want := parReference(t, size)
			began := time.Now()
			run := startRun(t, ns, "lost", lossParSpec(size), "", nil)
			restoreBeforeDump(t)
			live, attempts, slots := waitParLossPoint(t, run, lossLiveWait)
			// Known flake: "not live (deleting true)" here means a replica
			// was scaled down or ended between the check and the kill;
			// check the ScaledDown events and backlogBytes first.
			killed := loseWorker(t, kind, live)
			t.Logf("attempts at the kill %v, replica slots %v", attempts, slots)
			waitReplaced(t, run, attempts, lossReplaceWait)
			replaced := waitSlotsReplaced(t, run, parID, slots, lossReplaceWait)
			recordLoss(t, kind, "replicas-replaced", replaced.Sub(killed))
			restoreWorker(t)
			r := waitFinished(t, run, waitTimeout(size)+chaosPace+lossLeaseWait)
			requirePhase(t, v1.RunSucceeded, r)
			t.Logf("parallel run with a loss: %v; attempts %v", time.Since(began).Round(time.Second), attemptsOf(r, []string{"gen", "cat"}))
			requireParLossOutput(t, run, r, want)
			for n, a := range attempts {
				require.Greater(t, attempt(r, n), a, "%s's attempt", n)
			}
		})
	}
}

// nodeStartedAt is when p's node container started running, zero while it
// does not run.
func nodeStartedAt(p *corev1.Pod) time.Time {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == names.NodeContainer && cs.State.Running != nil {
			return cs.State.Running.StartedAt.Time
		}
	}
	return time.Time{}
}

// TestNodeLossQueue: a queue of the stand-in pipeline on the worker, with
// maxConcurrent 4, maxAttempts 1 and maxRestarts 0, drains 16 items of
// 60 s; the worker is lost while 4 Runs run their pods there. Each of those
// Runs gets a replacement pod, the worker is restored, and every item ends
// done with exactly one Run, which succeeded with no restart counted: with
// maxAttempts 1, a charged attempt would have failed the item. Never more
// than 4 Runs held a slot at once, and Stats and Queue.status agree.
func TestNodeLossQueue(t *testing.T) {
	requireNodeLoss(t)
	for _, kind := range lossKinds {
		t.Run(string(kind), func(t *testing.T) {
			ns := newNamespace(t)
			requireWorker(t)
			p := itemPipeline()
			p.Nodes[0] = onSpot(p.Nodes[0])
			createPipeline(t, ns, "item", p)
			spec := queueSpec("item", lossMaxConcurrent)
			spec.MaxAttempts = i32(1)
			spec.MaxRestarts = i32(0)
			// Every Run is kept to the end, for its status.
			spec.KeepRuns = dur(queueKeepRunsLong)
			q := createQueue(t, ns, "lost", spec)
			restoreBeforeDump(t)
			bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
			qc := newQueueConn(t, q, pusherAccount)
			w := watchQueue(t, q)

			items := make([]queue.PushItem, lossItems)
			for i := range items {
				items[i] = queue.PushItem{Key: fmt.Sprintf("nodeloss-%02d", i), Params: itemParams("sleep", lossItemSeconds)}
			}
			began := time.Now()
			for i, res := range qc.push(t, items) {
				require.Equal(t, "created", res.Result, items[i].Key)
			}

			// lossMaxConcurrent Runs in progress, each with a live pod on
			// the worker that started at most lossItemMargin ago.
			var lost []v1.Run
			var live []corev1.Pod
			var before []map[string]int
			deadline := time.Now().Add(lossItems / lossMaxConcurrent * lossItemSeconds * time.Second)
			for {
				lost, live, before = nil, nil, nil
				why := ""
				for _, r := range runsOfQueue(t, q) {
					if terminal(&r) || r.DeletionTimestamp != nil {
						continue
					}
					p := livePod(t, &r, itemNode)
					if p == nil {
						why = "run " + r.Name + " has no live pod"
						break
					}
					if p.Spec.NodeName != WorkerNode {
						t.Fatalf("pod %s runs on %q, not on the worker %s", p.Name, p.Spec.NodeName, WorkerNode)
					}
					// Known flake: compares the kubelet's clock with this one; if
					// every poll says "more than 40s ago", check clock skew first.
					if at := nodeStartedAt(p); at.IsZero() || time.Since(at) > lossItemMargin {
						why = fmt.Sprintf("pod %s started at %v, more than %v ago", p.Name, at, lossItemMargin)
						break
					}
					lost = append(lost, r)
					live = append(live, *p)
					before = append(before, map[string]int{itemNode: podAttempt(p)})
				}
				if why == "" && len(lost) != lossMaxConcurrent {
					why = fmt.Sprintf("%d Runs in progress with a live pod", len(lost))
				}
				if why == "" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("queue %s/%s: never %d Runs in progress with fresh live pods on the worker: %s", ns, q.Name, lossMaxConcurrent, why)
				}
				time.Sleep(pollEvery)
			}
			killed := loseWorker(t, kind, live)
			var replaced time.Time
			for i := range lost {
				if at := waitReplaced(t, &lost[i], before[i], lossReplaceWait); at.After(replaced) {
					replaced = at
				}
			}
			recordLoss(t, kind, "queue-runs-replaced", replaced.Sub(killed))
			restoreWorker(t)

			final := qc.waitFinal(t, lossItems, lossQueueWait)
			t.Logf("%d items final after %v", len(final), time.Since(began).Round(time.Second))
			for id, it := range final {
				require.Equal(t, queue.StateDone, it.State, "item %s (key %s): %s", id, it.Key, it.Message)
				require.Equal(t, 1, it.Attempt, "item %s (key %s): attempts", id, it.Key)
				require.Equal(t, 1, it.Try, "item %s (key %s): tries", id, it.Key)
			}
			time.Sleep(settleWatch)
			snap := w.snapshot()
			logWatch(t, snap)
			requireWatched(t, snap)
			// Only the Runs are bounded: the pods of a lost Run (Running on
			// the dead Node, or Terminating) and its Pending replacement
			// are seen together, so requireSlots' pod bounds do not hold.
			require.LessOrEqual(t, snap.maxActive, lossMaxConcurrent, "Runs holding a slot at once (polled every 500 ms)")
			byItem := snap.byItem()
			require.Len(t, byItem, lossItems, "items with Runs")
			for id, runs := range byItem {
				var lines []string
				for _, r := range runs {
					lines = append(lines, runLine(&r))
				}
				require.Len(t, runs, 1, "Runs of item %s:\n%s", id, strings.Join(lines, "\n"))
				require.Equal(t, v1.RunSucceeded, runs[0].Status.Phase, lines[0])
			}
			runs := runsOfQueue(t, q)
			require.Len(t, runs, lossItems, "Runs of the queue")
			for i := range runs {
				requirePhase(t, v1.RunSucceeded, &runs[i])
				requireUncounted(t, &runs[i])
			}
			for i := range lost {
				r := getRun(t, &lost[i])
				require.Greater(t, attempt(r, itemNode), before[i][itemNode], "run %s: %s's attempt", r.Name, itemNode)
			}
			waitCounts(t, qc, q, queue.Stats{Done: lossItems})
		})
	}
}

// logPodStatuses logs, for every pod of run, its phase, reason and
// conditions and each container's state (exit code and reason of a
// terminated one): what the kubelet reported. Usable at cleanup.
func logPodStatuses(t *testing.T, run *v1.Run) {
	t.Helper()
	lctx, cancel := context.WithTimeout(context.Background(), apiWait)
	defer cancel()
	var pods corev1.PodList
	if err := cluster.c.List(lctx, &pods, client.InNamespace(run.Namespace), client.MatchingLabels{names.LabelRunUID: string(run.UID)}); err != nil {
		t.Logf("pod statuses of run %s/%s: listing the pods: %v", run.Namespace, run.Name, err)
		return
	}
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	var b strings.Builder
	for _, p := range pods.Items {
		fmt.Fprintf(&b, "pod %s (node %s, on %q, podIP %q, hostIP %q): phase %s reason %q message %q deleting %v\n",
			p.Name, p.Labels[names.LabelNode], p.Spec.NodeName, p.Status.PodIP, p.Status.HostIP, p.Status.Phase, p.Status.Reason, p.Status.Message, p.DeletionTimestamp != nil)
		for _, c := range p.Status.Conditions {
			fmt.Fprintf(&b, "  condition %s=%s reason %q message %q at %s\n", c.Type, c.Status, c.Reason, c.Message, c.LastTransitionTime.UTC().Format(time.RFC3339))
		}
		for _, cs := range append(slices.Clone(p.Status.InitContainerStatuses), p.Status.ContainerStatuses...) {
			switch s := cs.State; {
			case s.Terminated != nil:
				fmt.Fprintf(&b, "  container %s: terminated exitCode %d reason %q signal %d message %q\n",
					cs.Name, s.Terminated.ExitCode, s.Terminated.Reason, s.Terminated.Signal, s.Terminated.Message)
			case s.Running != nil:
				fmt.Fprintf(&b, "  container %s: running since %s\n", cs.Name, s.Running.StartedAt.UTC().Format(time.RFC3339))
			case s.Waiting != nil:
				fmt.Fprintf(&b, "  container %s: waiting reason %q message %q\n", cs.Name, s.Waiting.Reason, s.Waiting.Message)
			default:
				fmt.Fprintf(&b, "  container %s: no state\n", cs.Name)
			}
			if l := cs.LastTerminationState.Terminated; l != nil {
				fmt.Fprintf(&b, "  container %s: last terminated exitCode %d reason %q\n", cs.Name, l.ExitCode, l.Reason)
			}
		}
	}
	t.Logf("pod statuses of run %s/%s (%d pods):\n%s", run.Namespace, run.Name, len(pods.Items), b.String())
}

// restoreBeforeDump registers restoreWorker as a cleanup; call it right
// after startRun or createQueue. Cleanups run last-in first-out, so on a
// failure with the worker dead it is back before their dump runs (whose
// kubectl logs then reach the restored kubelet, which still holds the
// killed containers' logs) and before createQueue's cleanup waits for the
// queue's pods, which cannot end on a dead node. On success it returns at
// once. requireWorker's own restore stays, for failures before this point.
func restoreBeforeDump(t *testing.T) {
	t.Cleanup(func() { restoreWorker(t) })
}

// nodeWatch polls the worker's Node every second, from its start until
// stop, and keeps each change of its Ready condition and of its
// unreachable and not-ready taints, with the time since the start.
type nodeWatch struct {
	cancel  context.CancelFunc
	done    chan struct{}
	once    sync.Once
	changes []string
}

func watchWorkerNode() *nodeWatch {
	wctx, cancel := context.WithCancel(context.Background())
	w := &nodeWatch{cancel: cancel, done: make(chan struct{})}
	began := time.Now()
	go func() {
		defer close(w.done)
		last := ""
		for {
			cur := nodeReadyState(wctx)
			if cur != last && wctx.Err() == nil {
				w.changes = append(w.changes, fmt.Sprintf("+%v %s", time.Since(began).Round(100*time.Millisecond), cur))
				last = cur
			}
			select {
			case <-wctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
	return w
}

// nodeReadyState is the worker Node's Ready condition and its unreachable
// and not-ready taints, in one line.
func nodeReadyState(c context.Context) string {
	gctx, cancel := context.WithTimeout(c, 5*time.Second)
	defer cancel()
	var n corev1.Node
	if err := cluster.c.Get(gctx, types.NamespacedName{Name: WorkerNode}, &n); err != nil {
		if apierrors.IsNotFound(err) {
			return "no Node object"
		}
		return "unreadable: " + err.Error()
	}
	ready := "Ready=absent"
	for _, cd := range n.Status.Conditions {
		if cd.Type == corev1.NodeReady {
			ready = fmt.Sprintf("Ready=%s (%s)", cd.Status, cd.Reason)
		}
	}
	var taints []string
	for _, tt := range n.Spec.Taints {
		if tt.Key == corev1.TaintNodeUnreachable || tt.Key == corev1.TaintNodeNotReady {
			taints = append(taints, tt.Key+":"+string(tt.Effect))
		}
	}
	return fmt.Sprintf("%s taints %v", ready, taints)
}

// stopAndLog ends the watch and logs the changes it saw, once.
func (w *nodeWatch) stopAndLog(t *testing.T) {
	w.once.Do(func() {
		w.cancel()
		<-w.done
		t.Logf("NODELOSS-INFO worker Node during the blip (from the kill):\n  %s", strings.Join(w.changes, "\n  "))
	})
}

// blipReport is what TestNodeBlip logs at its end, pass or fail: the Node's
// changes seen during the blip, every pod's status as the kubelet reported
// it, and every node's and slot's restart state with its attempt at the
// blip and now, which tells which path the operator took.
type blipReport struct {
	run   *v1.Run
	nodes map[string]int // attempts at the blip, by node
	slots map[int]int    // par's replica attempts at the blip, by slot
	watch *nodeWatch
}

// reportBlipAtEnd registers the blip report as a cleanup and returns it,
// for the test to fill in; call it after startRun.
func reportBlipAtEnd(t *testing.T, run *v1.Run) *blipReport {
	rep := &blipReport{run: run}
	t.Cleanup(func() {
		if rep.watch != nil {
			rep.watch.stopAndLog(t)
		}
		logPodStatuses(t, run)
		rep.logRestarts(t)
	})
	return rep
}

// logRestarts logs, for every node and slot of the run as it is now, the
// attempt at the blip and now, whether it was replaced, consecutiveFailures
// (consecutiveEndings for a slot) and the last failure.
func (rep *blipReport) logRestarts(t *testing.T) {
	gctx, cancel := context.WithTimeout(context.Background(), apiWait)
	defer cancel()
	var r v1.Run
	if err := cluster.c.Get(gctx, types.NamespacedName{Namespace: rep.run.Namespace, Name: rep.run.Name}, &r); err != nil {
		t.Logf("blip report: reading run %s/%s: %v", rep.run.Namespace, rep.run.Name, err)
		return
	}
	failure := func(f *v1.NodeFailure) string {
		if f == nil {
			return "none"
		}
		return fmt.Sprintf("attempt %d reason %q exitCode %d counted %v message %q", f.Attempt, f.Reason, f.ExitCode, f.Counted, f.Message)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "run phase %q message %q\n", r.Status.Phase, r.Status.Message)
	for _, n := range r.Status.Nodes {
		if n.Replicas != nil || len(n.Slots) > 0 { // a parallel node
			fmt.Fprintf(&b, "node %s (parallel): consecutiveFailures %d, lastFailure %s\n", n.ID, n.ConsecutiveFailures, failure(n.LastFailure))
			for _, s := range n.Slots {
				was, ok := rep.slots[int(s.Slot)]
				fmt.Fprintf(&b, "  slot %d: attempt at the blip %s, now %d, replaced %v; consecutiveEndings %d, lastFailure %s\n",
					s.Slot, atBlip(was, ok), s.Attempt, ok && int(s.Attempt) > was, s.ConsecutiveEndings, failure(s.LastFailure))
			}
			continue
		}
		was, ok := rep.nodes[n.ID]
		fmt.Fprintf(&b, "node %s: attempt at the blip %s, now %d, replaced %v; consecutiveFailures %d, uncountedStreak %d, lastFailure %s\n",
			n.ID, atBlip(was, ok), n.Attempt, ok && int(n.Attempt) > was, n.ConsecutiveFailures, n.UncountedStreak, failure(n.LastFailure))
	}
	t.Logf("NODELOSS-INFO restarts of run %s/%s after the blip:\n%s", r.Namespace, r.Name, b.String())
}

func atBlip(a int, ok bool) string {
	if !ok {
		return "unknown"
	}
	return fmt.Sprint(a)
}

// TestNodeBlip: the worker is killed and started again after blipPause,
// before Kubernetes notices, under the replay pipeline of
// TestNodeLossRecovery (maxRestarts 0) and under the parallel pipeline of
// TestNodeLossParallel. The pods may or may not be replaced; the run must
// succeed with no restart counted and the undisturbed output, and for the
// parallel node with no batch charged. At the end, pass or fail, the test
// logs the Node's Ready changes during the blip, what the kubelet reported
// for every pod, and how each node and slot ended (blipReport): one pass
// may have taken the eviction path by chance, so read which path it was.
//
// Cleanup order (last-in first-out): restoreBeforeDump, registered last,
// brings the worker back first, so that the report shows the restored
// kubelet's view of the killed pods; then the report; then startRun's
// dump and deletion.
func TestNodeBlip(t *testing.T) {
	requireNodeLoss(t)
	t.Run("replay", func(t *testing.T) {
		size := sizeFromEnv(t)
		cc := chaosCaseNamed(t, "replay")
		ns := newNamespace(t)
		requireWorker(t)
		want := lossReference(t, ns, cc, size)
		began := time.Now()
		run := startRun(t, ns, "blip", lossSpec(cc.specOver(size, lossGenTime)), "", restarts(0))
		rep := reportBlipAtEnd(t, run)
		restoreBeforeDump(t)
		live, attempts := waitLossPoint(t, run, cc.nodes, nil, lossProgress(cc), 0, lossGrowth(size), lossLiveWait)
		rep.nodes = attempts
		rep.watch = watchWorkerNode()
		loseWorker(t, lossBlip, live)
		t.Logf("attempts at the blip %v", attempts)
		restoreWorker(t)
		rep.watch.stopAndLog(t)
		r := waitFinished(t, run, lossGenTime+waitTimeout(size))
		requirePhase(t, v1.RunSucceeded, r)
		t.Logf("run with a blip: %v; attempts %v", time.Since(began).Round(time.Second), attemptsOf(r, cc.nodes))
		requireUncounted(t, r)
		for _, n := range cc.nodes {
			require.Equal(t, want[n], streamDigest(t, run, n, out), "%s's stream after the blip", n)
			require.True(t, sealed(t, run, n, out), "%s's stream sealed", n)
		}
	})
	t.Run("parallel", func(t *testing.T) {
		size := wholeLines(sizeFromEnv(t))
		ns := newNamespace(t)
		requireWorker(t)
		want := parReference(t, size) // as in TestNodeLossParallel
		began := time.Now()
		run := startRun(t, ns, "blip", lossParSpec(size), "", nil)
		rep := reportBlipAtEnd(t, run)
		restoreBeforeDump(t)
		live, attempts, slots := waitParLossPoint(t, run, lossLiveWait)
		rep.nodes, rep.slots = attempts, slots
		rep.watch = watchWorkerNode()
		// Known flake: "not live (deleting true)" here means a replica was
		// scaled down or ended between the check and the kill; check the
		// ScaledDown events and backlogBytes first.
		loseWorker(t, lossBlip, live)
		t.Logf("attempts at the blip %v, replica slots %v", attempts, slots)
		restoreWorker(t)
		rep.watch.stopAndLog(t)
		r := waitFinished(t, run, waitTimeout(size)+chaosPace+lossLeaseWait)
		requirePhase(t, v1.RunSucceeded, r)
		t.Logf("parallel run with a blip: %v; attempts %v", time.Since(began).Round(time.Second), attemptsOf(r, []string{"gen", "cat"}))
		requireParLossOutput(t, run, r, want)
	})
}
