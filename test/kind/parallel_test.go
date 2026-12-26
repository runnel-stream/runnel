//go:build kind

package kind

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/test/harness"
)

// Parallel nodes on the cluster: the middle node of gen → par → cat runs as
// replica pods that lease batches of its input from the coordinator. The
// operator scales them on backlog, charges their failures to batches and
// stops them gracefully. Each test reads what it asserts from the Run's
// status, the pods, and the object store.

const (
	// parLine is the length of gen's lines (the records), LF included.
	parLine = 100
	parSeed = 61
	parID   = "par"
	// parPace is how long gen takes to write the large input of
	// TestParallelOnCluster; chaosPace that of TestParallelChaos, long
	// enough for two coordinator kills, each waited out, and the replica
	// kills.
	parPace   = 30 * time.Second
	chaosPace = 120 * time.Second
	// parRestarts is the maxRestarts of the runs whose batches fail.
	parRestarts = 2
)

var trUpper = []string{"tr", "a-z", "A-Z"}

// wholeLines rounds n down to whole lines of gen.
func wholeLines(n int64) int64 { return n / parLine * parLine }

// parGen is gen writing size bytes of lines of parLine from parSeed, evenly
// over pace (as fast as it can when pace is 0).
func parGen(size int64, pace time.Duration) v1.Node {
	cmd := []string{"gen", "-bytes", strconv.FormatInt(size, 10), "-seed", strconv.Itoa(parSeed), "-line", strconv.Itoa(parLine)}
	if pace > 0 {
		cmd = append(cmd, "-rate", strconv.FormatInt(max(1, int64(float64(size)/pace.Seconds())), 10))
	}
	return source("gen", testprogs, v1.RecoveryReplay, cmd...)
}

// parNode is the parallel node par running command with p.
func parNode(p *v1.Parallel, command ...string) v1.Node {
	return v1.Node{ID: parID, Image: testprogs, Command: command, Parallel: p, Input: &v1.PortSpec{}, Outputs: outputPort}
}

// parChain is gen → middle → cat.
func parChain(size int64, pace time.Duration, middle v1.Node) v1.PipelineSpec {
	return chain(nil, parGen(size, pace), middle, sink("cat", testprogs, v1.RecoveryReplay, "cat"))
}

func qty(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

// digestOf is the Digest of b.
func digestOf(b []byte) harness.Digest {
	return harness.Digest{Len: uint64(len(b)), SHA256: sha256.Sum256(b)}
}

// parReferences caches, by size, the digest of par's stream in a run of
// gen → tr → cat without parallel: TestParallelOnCluster and
// TestParallelChaos compare with it.
var parReferences struct {
	sync.Mutex
	digests map[int64]harness.Digest
}

// parReference runs gen → tr → cat without parallel once per size, in a
// namespace of t, checks it against the pipe computed here, and returns
// tr's stream's digest.
func parReference(t *testing.T, size int64) harness.Digest {
	t.Helper()
	parReferences.Lock()
	defer parReferences.Unlock()
	if d, ok := parReferences.digests[size]; ok {
		return d
	}
	ns := newNamespace(t)
	began := time.Now()
	ref := startRun(t, ns, "reference", parChain(size, 0, sink(parID, testprogs, v1.RecoveryReplay, trUpper...)), "", nil)
	r := waitFinished(t, ref, waitTimeout(size))
	requirePhase(t, v1.RunSucceeded, r)
	t.Logf("run without parallel: %v", time.Since(began).Round(time.Millisecond))
	d := streamDigest(t, ref, parID, out)
	require.Equal(t, d, streamDigest(t, ref, "cat", out), "cat's stream in the run without parallel")
	require.Equal(t, digestOf(bytes.ToUpper(GenLines(size, parSeed, parLine))), d, "the run without parallel differs from the pipe")
	if parReferences.digests == nil {
		parReferences.digests = map[int64]harness.Digest{}
	}
	parReferences.digests[size] = d
	return d
}

// requireParOutput: par's and cat's streams of run are want, and sealed.
func requireParOutput(t *testing.T, run *v1.Run, want harness.Digest) {
	t.Helper()
	require.Equal(t, want, parallelDigest(t, run, parID, out), "par's stream")
	require.Equal(t, want, streamDigest(t, run, "cat", out), "cat's stream")
	require.True(t, sealed(t, run, parID, out), "par's stream sealed")
	require.True(t, sealed(t, run, "cat", out), "cat's stream sealed")
}

// podWatch lists the replica pods of one node of a run every 250 ms, from
// its own goroutine, and keeps every pod it saw and the most that ran at
// once. A pod that lived between two looks is missed; stop adds the pods
// listed at the end, but the operator prunes the finished replica pods of a
// node that is done, so a pod that ended before the last look may be gone
// (test/kind/accounting_test.go's recordPods, a watch, keeps every pod).
// It stops at t's cleanup if stop was not called.
type podWatch struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	seen    map[string]corev1.Pod // newest state seen, by name
	maxLive int
}

func watchReplicaPods(t *testing.T, run *v1.Run, node string) *podWatch {
	ctx, cancel := context.WithCancel(context.Background())
	w := &podWatch{cancel: cancel, done: make(chan struct{}), seen: map[string]corev1.Pod{}}
	// Stopped on every path, also when the test fails before stop.
	t.Cleanup(func() {
		cancel()
		<-w.done
	})
	go func() {
		defer close(w.done)
		for ctx.Err() == nil {
			var pods corev1.PodList
			err := cluster.c.List(ctx, &pods, client.InNamespace(run.Namespace),
				client.MatchingLabels{names.LabelRunUID: string(run.UID), names.LabelNode: node})
			if err == nil {
				w.mu.Lock()
				live := 0
				for _, p := range pods.Items {
					if podSlot(&p) < 0 {
						continue
					}
					w.seen[p.Name] = p
					if podLive(&p) {
						live++
					}
				}
				w.maxLive = max(w.maxLive, live)
				w.mu.Unlock()
			}
			select {
			case <-ctx.Done():
			case <-time.After(250 * time.Millisecond):
			}
		}
	}()
	return w
}

// stop ends the watch and returns the pods seen, with t's final list of the
// node's replica pods added, and the most that ran at once.
func (w *podWatch) stop(t *testing.T, run *v1.Run, node string) (map[string]corev1.Pod, int) {
	t.Helper()
	w.cancel()
	<-w.done
	for _, p := range replicaPods(t, run, node) {
		w.seen[p.Name] = p
	}
	return w.seen, w.maxLive
}

// requireReplicaNames: every pod in pods is named
// <run>-<uid8>-<node>-r<slot>-<attempt>, its slot and attempt labels say
// the same, and the slot is below maxReplicas.
func requireReplicaNames(t *testing.T, run *v1.Run, node string, maxReplicas int, pods map[string]corev1.Pod) {
	t.Helper()
	require.NotEmpty(t, pods, "no replica pod of %s", node)
	uid8 := strings.ReplaceAll(string(run.UID), "-", "")[:8]
	re := regexp.MustCompile("^" + regexp.QuoteMeta(run.Name+"-"+uid8+"-"+node) + `-r(\d+)-(\d+)$`)
	for name, p := range pods {
		m := re.FindStringSubmatch(name)
		require.NotNil(t, m, "replica pod %s is not named %s", name, re)
		require.Equal(t, m[1], p.Labels[names.LabelReplica], "%s: slot label", name)
		require.Equal(t, m[2], p.Labels[names.LabelAttempt], "%s: attempt label", name)
		require.Less(t, podSlot(&p), maxReplicas, name)
	}
}

func sortedNames(pods map[string]corev1.Pod) []string {
	out := make([]string, 0, len(pods))
	for n := range pods {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// onClusterStep is tr a-z A-Z after a second's start per batch.
var onClusterStep = []string{"sh", "-c", "sleep 1 && exec tr a-z A-Z"}

// TestParallelOnCluster (done criterion 1): gen → tr → cat, with tr as a
// parallel node of up to four replicas fed 64 MiB over 30 s, produces
// exactly the output of the same pipeline without parallel, with at least
// two replica pods running at once; the replica pods are named
// <run>-<uid8>-par-r<slot>-<attempt>. Each 1 MiB batch's tr starts after
// a second (onClusterStep), so one replica processes about 1 MiB/s, less
// than gen's 2.1 MiB/s, and four more: the node must scale. (Plain tr
// keeps up on one replica, and whether a second one starts is then left
// to chance.)
func TestParallelOnCluster(t *testing.T) {
	size := wholeLines(sizeFromEnv(t))
	want := parReference(t, size)
	ns := newNamespace(t)
	p := &v1.Parallel{MaxReplicas: 4, BatchBytes: qty("1Mi"), ScaleAtBacklog: qty("1Mi")}
	began := time.Now()
	run := startRun(t, ns, "parallel", parChain(size, parPace, parNode(p, onClusterStep...)), "", nil)
	w := watchReplicaPods(t, run, parID)
	r := waitFinished(t, run, waitTimeout(size))
	pods, maxLive := w.stop(t, run, parID)
	requirePhase(t, v1.RunSucceeded, r)
	t.Logf("parallel run: %v; replica pods %v, at most %d running at once", time.Since(began).Round(time.Millisecond), sortedNames(pods), maxLive)

	requireParOutput(t, run, want)
	require.GreaterOrEqual(t, maxLive, 2, "replica pods running at once")
	requireReplicaNames(t, run, parID, 4, pods)
	st := batchState(t, run, parID)
	require.GreaterOrEqual(t, len(st.Cuts), int(size/(1<<20)), "batches")
	for _, c := range st.Cuts {
		require.True(t, st.Committed[c.Start], "batch %v is not committed", c)
	}
	t.Logf("%d batches, all committed", len(st.Cuts))
	for _, n := range []string{"gen", "cat"} {
		require.Equal(t, 1, attempt(r, n), "%s's attempt", n)
	}
}

// Scaling. A worker spends scaleRecord per record, so that one replica
// processes about 12 KB/s while gen writes 100 KB/s for 75 s: the backlog
// passes 3 × scaleAtBacklog while gen still writes, and four replicas
// drain it after gen ended. The last scaleAtBacklog of backlog takes four
// replicas over 20 s, more than the 10 s scale-down delay of the kind
// overlay plus a progress interval, so that the node is back at one
// replica before it is done. Batches are small (scaleBatch, about 5 s of
// work each): the backlog counts running batches whole, so with large
// batches it would fall in steps of a batch and could skip from two
// replicas' worth to nothing.
const (
	scaleRecord = 8 * time.Millisecond
	scaleSize   = 7_500_000
	scalePace   = 75 * time.Second
	scaleAt     = "1Mi"
	scaleBatch  = "64Ki"
	scaleMax    = 4
	// smallSize is the input of the second, small pipeline: far below the
	// default scaleAtBacklog of 16 × 1 MiB.
	smallSize = 200_000
)

// TestParallelScalesUpAndDown (done criterion 4): a slow worker node's
// desired replicas reach maxReplicas while gen writes, at least that many
// replica pods run at once, and the desired count returns to 1 after gen
// ended and before par (and so the run) finished; the output is right. Meanwhile a
// second run with a small input and the default parallel block never has a
// second replica pod.
func TestParallelScalesUpAndDown(t *testing.T) {
	ns := newNamespace(t)
	p := &v1.Parallel{MaxReplicas: scaleMax, BatchBytes: qty(scaleBatch), ScaleAtBacklog: qty(scaleAt), Process: v1.ProcessWorker}
	run := startRun(t, ns, "scale", parChain(scaleSize, scalePace,
		parNode(p, "worker", "-calls", "/tmp/calls", "-per-record", scaleRecord.String())), "", nil)
	small := startRun(t, ns, "small", parChain(smallSize, 0, parNode(&v1.Parallel{MaxReplicas: scaleMax}, trUpper...)), "", nil)
	bigPods, smallPods := watchReplicaPods(t, run, parID), watchReplicaPods(t, small, parID)

	began := time.Now()
	var (
		reachedMax, backToOne time.Duration // since began; 0 not yet
		genEnded              time.Duration
		smallMaxReplicas      int32
		lastReplicas          int32
		r, rs                 *v1.Run
	)
	deadline := began.Add(10 * time.Minute)
	for {
		r, rs = getRun(t, run), getRun(t, small)
		now := time.Since(began)
		if n := nodeOf(rs, parID); n != nil && n.Replicas != nil {
			smallMaxReplicas = max(smallMaxReplicas, *n.Replicas)
		}
		if g := nodeOf(r, "gen"); genEnded == 0 && g != nil && g.Phase == v1.NodeSucceeded {
			genEnded = now
			t.Logf("%v: gen ended", now.Round(100*time.Millisecond))
		}
		if n := nodeOf(r, parID); n != nil && n.Replicas != nil && !terminal(r) {
			rep := *n.Replicas
			if rep != lastReplicas {
				var backlog int64
				if n.BacklogBytes != nil {
					backlog = *n.BacklogBytes
				}
				t.Logf("%v: par wants %d replicas (backlog %d bytes, %d live replica pods)", now.Round(100*time.Millisecond), rep, backlog,
					len(slices.DeleteFunc(replicaPods(t, run, parID), func(p corev1.Pod) bool { return !podLive(&p) })))
				lastReplicas = rep
			}
			if rep == scaleMax && genEnded == 0 && reachedMax == 0 {
				reachedMax = now
			}
			if rep == 1 && reachedMax != 0 && genEnded != 0 && n.Phase != v1.NodeSucceeded && backToOne == 0 {
				backToOne = now
			}
		}
		if terminal(r) && terminal(rs) {
			break
		}
		require.True(t, time.Now().Before(deadline), "runs not finished after 10 minutes: %s; %s", summary(r), summary(rs))
		time.Sleep(pollEvery)
	}
	finished := time.Since(began)
	bigSeen, bigMaxLive := bigPods.stop(t, run, parID)
	smallSeen, _ := smallPods.stop(t, small, parID)
	requirePhase(t, v1.RunSucceeded, r)
	requirePhase(t, v1.RunSucceeded, rs)
	t.Logf("scale run: %v; reached %d replicas at %v, gen ended at %v, back to 1 at %v; at most %d replica pods ran at once; pods %v",
		finished.Round(100*time.Millisecond), scaleMax, reachedMax.Round(100*time.Millisecond), genEnded.Round(100*time.Millisecond),
		backToOne.Round(100*time.Millisecond), bigMaxLive, sortedNames(bigSeen))

	require.NotZero(t, reachedMax, "par's desired replicas did not reach %d while gen wrote", scaleMax)
	require.GreaterOrEqual(t, bigMaxLive, scaleMax, "replica pods running at once")
	require.NotZero(t, backToOne, "par's desired replicas did not return to 1 after gen ended and before the run finished")
	requireReplicaNames(t, run, parID, scaleMax, bigSeen)
	gen := streamBytes(t, run, "gen", out)
	require.Equal(t, GenLines(scaleSize, parSeed, parLine), gen, "gen's stream")
	requireParOutput(t, run, digestOf(bytes.ToUpper(gen)))

	// The small run: one replica pod from start to end, never more wanted.
	t.Logf("small run: replica pods %v, at most %d replicas wanted", sortedNames(smallSeen), smallMaxReplicas)
	require.Len(t, smallSeen, 1, "replica pods of the small run: %v", sortedNames(smallSeen))
	for _, p := range smallSeen {
		require.Equal(t, 0, podSlot(&p), p.Name)
		require.Equal(t, 1, podAttempt(&p), p.Name)
	}
	require.Equal(t, int32(1), smallMaxReplicas, "the small run's desired replicas")
	require.Empty(t, scaledEvents(t, small), "the small run was scaled")
	requireParOutput(t, small, digestOf(bytes.ToUpper(GenLines(smallSize, parSeed, parLine))))
}

// scaledEvents are the Scaled events of run.
func scaledEvents(t *testing.T, run *v1.Run) []string {
	t.Helper()
	var evs corev1.EventList
	require.NoError(t, cluster.c.List(ctx(t), &evs, client.InNamespace(run.Namespace)))
	var out []string
	for _, e := range evs.Items {
		if e.InvolvedObject.UID == run.UID && e.Reason == "Scaled" {
			out = append(out, e.Message)
		}
	}
	return out
}

// Chaos.

const (
	chaosReplicaKills     = 6
	chaosCoordinatorKills = 2
	// chaosWindow is where the kills land, from par's first commit: the
	// coordinator kills in its first 60 %, so that both are done, each
	// waited out, while gen still writes.
	chaosWindow = 80 * time.Second
	// chaosBusyWait bounds how long a replica kill waits for the status to
	// show every live replica busy: long enough for the killed slot's
	// replacement to start and a progress reading (every 5 s) after it.
	chaosBusyWait = 15 * time.Second
	// chaosKillGap is the least time between two replica kills: a kill's
	// replacement starts before the next, and kills due together are not
	// fired at once.
	chaosKillGap = 3 * time.Second
	// chaosBatchBytes is the chaos run's batchBytes (and scaleAtBacklog).
	chaosBatchBytes = 256 << 10
)

// chaosStep is tr with a 2 s start per batch: four replicas then process
// at most about 0.5 MiB/s of 256 KiB batches while gen writes about
// 0.53 MiB/s, so a backlog builds and every replica holds a batch nearly
// all the time. Its output is tr's, so the reference run stays plain tr.
var chaosStep = []string{"sh", "-c", "sleep 2 && exec tr a-z A-Z"}

// parCoordinatorQuiet is how long after a new coordinator is ready the
// slots' attempts are compared again: past the overlay's 10 s
// --batch-lease-grace and a progress interval, so that a replica that
// could not claim its held batch and ended when the grace lapsed shows.
const parCoordinatorQuiet = 16 * time.Second

// TestParallelChaos (done criterion 2): while gen writes 64 MiB over 120 s
// into a slow tr (chaosStep) as a parallel node of four replicas, replica
// pods are killed at random, and a coordinator pod twice
// (--grace-period=0 --force). At least half of the replica kills hit a
// replica while the status showed every live replica holding a batch, and
// each coordinator kill falls while batches run. The output is exactly the
// run without parallel's, and no replica pod's attempt rose across a
// coordinator kill except where the operator deleted it as surplus.
func TestParallelChaos(t *testing.T) {
	size := wholeLines(sizeFromEnv(t))
	want := parReference(t, size)
	ns := newNamespace(t)
	rng := chaosRNG(t)
	p := &v1.Parallel{MaxReplicas: 4, BatchBytes: qty("256Ki"), ScaleAtBacklog: qty("256Ki")}
	began := time.Now()
	run := startRun(t, ns, "chaos", parChain(size, chaosPace, parNode(p, chaosStep...)), "", nil)
	waitRun(t, run, 2*time.Minute, "par to commit a batch", func(r *v1.Run) bool {
		n := nodeOf(r, parID)
		return n != nil && n.Batches != nil && n.Batches.Committed > 0
	})

	type kill struct {
		at          time.Duration
		coordinator bool
	}
	var plan []kill
	for range chaosReplicaKills {
		plan = append(plan, kill{at: time.Duration(rng.Int64N(int64(chaosWindow)))})
	}
	for range chaosCoordinatorKills {
		plan = append(plan, kill{at: time.Duration(rng.Int64N(int64(chaosWindow * 6 / 10))), coordinator: true})
	}
	slices.SortFunc(plan, func(a, b kill) int { return int(a.at - b.at) })
	start := time.Now()
	kills := &parKills{}
	var replicaKills, busyKills, coordinatorKills, checkedCoordinatorKills int
	var lastReplicaKill time.Time
	for _, k := range plan {
		time.Sleep(time.Until(start.Add(k.at)))
		if !k.coordinator {
			// Kills due while a coordinator kill was waited out are spread
			// out rather than fired together.
			time.Sleep(time.Until(lastReplicaKill.Add(chaosKillGap)))
		}
		if terminal(getRun(t, run)) {
			break
		}
		if k.coordinator {
			if killCoordinatorUnderReplicas(t, run, kills) {
				checkedCoordinatorKills++
			}
			coordinatorKills++
			t.Logf("chaos: killed a coordinator pod at %v", time.Since(start).Round(time.Millisecond))
			continue
		}
		name, busy, ok := killReplica(t, run, rng, kills)
		if !ok {
			break
		}
		replicaKills++
		lastReplicaKill = time.Now()
		if busy {
			busyKills++
		}
		t.Logf("chaos: killed %s (every live replica holding a batch: %v) at %v", name, busy, time.Since(start).Round(time.Millisecond))
	}
	r := waitFinished(t, run, waitTimeout(size)+chaosPace)
	requirePhase(t, v1.RunSucceeded, r)
	t.Logf("chaos run: %v; %d replica kills (%d while every live replica held a batch), %d coordinator kills (%d with the slots checked)",
		time.Since(began).Round(time.Millisecond), replicaKills, busyKills, coordinatorKills, checkedCoordinatorKills)

	requireParOutput(t, run, want)
	require.GreaterOrEqual(t, 2*busyKills, replicaKills, "too few replica kills hit a busy replica")
	require.Equal(t, chaosCoordinatorKills, coordinatorKills, "coordinator kills: the run finished first")
	require.Equal(t, chaosCoordinatorKills, checkedCoordinatorKills, "coordinator kills whose slots were checked")
	require.Equal(t, chaosReplicaKills, replicaKills, "replica kills: the run finished first")
	restarted := false
	for _, s := range nodeOf(r, parID).Slots {
		restarted = restarted || s.Attempt > 1
	}
	require.True(t, restarted, "no slot was restarted: %+v", nodeOf(r, parID).Slots)
	for _, n := range []string{"gen", "cat"} {
		require.Equal(t, 1, attempt(r, n), "%s's attempt", n)
	}
}

// liveReplicas are the live replica pods of par in run.
func liveReplicas(t *testing.T, run *v1.Run) []corev1.Pod {
	t.Helper()
	return slices.DeleteFunc(replicaPods(t, run, parID), func(p corev1.Pod) bool { return !podLive(&p) })
}

// allBusy reports whether r's status shows a running batch for every one of
// live replica pods: then any of them is busy, if no lease in the count
// belongs to a session that ended (see parKills for when one may).
func allBusy(r *v1.Run, live int) bool {
	n := nodeOf(r, parID)
	return n != nil && n.Batches != nil && live > 0 && n.Batches.Running >= int64(live)
}

// parKills are the instants of TestParallelChaos's kills.
type parKills struct{ at []time.Time }

func (k *parKills) add() { k.at = append(k.at, time.Now()) }

// helloSlack is how long after a replica pod's container started its shim
// has surely said HELLO.
const helloSlack = 2 * time.Second

// heldRunning is the running batches of a progress reading that counts
// only leases of live replicas, with the reading's time; false when r's
// reading may still count others. The coordinator's count holds every
// lease, also a killed replica's, until the next attempt of its slot says
// HELLO (or the lease grace ends). So the reading must be newer than the
// last kill, every slot par wants must run a live pod again, and each of
// those pods' containers must have started helloSlack before the reading.
// A replica holds at most one lease: a count at least the live replicas
// then means each holds a batch.
func (k *parKills) heldRunning(t *testing.T, run, r *v1.Run, live []corev1.Pod) (int64, time.Time, bool) {
	t.Helper()
	n := nodeOf(r, parID)
	if n == nil || n.Batches == nil || n.Replicas == nil || r.Status.ProgressTime == nil || len(live) != int(*n.Replicas) {
		return 0, time.Time{}, false
	}
	pt := r.Status.ProgressTime.Time
	if len(k.at) > 0 && !pt.After(k.at[len(k.at)-1]) {
		return 0, pt, false
	}
	for _, p := range live {
		started := time.Time{}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name == names.NodeContainer && cs.State.Running != nil {
				started = cs.State.Running.StartedAt.Time
			}
		}
		if started.IsZero() || !pt.After(started.Add(helloSlack)) {
			return 0, pt, false
		}
	}
	return n.Batches.Running, pt, true
}

// killReplica force-deletes a live replica pod of par, chosen at random
// once a reading that counts only live replicas' leases (heldRunning)
// shows each holding a batch with a backlog of a batch per live replica
// (backlogCovers), or after chaosBusyWait among the live ones. It
// returns the pod's name and whether every replica was shown busy; false
// when the run finished first.
func killReplica(t *testing.T, run *v1.Run, rng *rand.Rand, kills *parKills) (string, bool, bool) {
	t.Helper()
	look := time.Now().Add(chaosBusyWait)
	for {
		r := getRun(t, run)
		if terminal(r) {
			return "", false, false
		}
		live := liveReplicas(t, run)
		held, _, read := kills.heldRunning(t, run, r, live)
		busy := read && len(live) > 0 && held >= int64(len(live)) && backlogCovers(r, live)
		if len(live) > 0 && (busy || time.Now().After(look)) {
			p := live[rng.IntN(len(live))]
			deletePod(t, run.Namespace, p.Name, true)
			kills.add()
			return p.Name, busy, true
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// backlogCovers reports whether r's reading shows a backlog of at least a
// batch per live replica: a replica that commits after the reading then
// takes another batch at once, and the operator wants every live replica
// (no surplus pod drains), so "every live replica holds a batch" at the
// reading still holds at the kill that follows it.
func backlogCovers(r *v1.Run, live []corev1.Pod) bool {
	n := nodeOf(r, parID)
	return n != nil && n.BacklogBytes != nil && *n.BacklogBytes >= int64(len(live))*chaosBatchBytes
}

// slotAttempts is the newest attempt of each slot among pods.
func slotAttempts(pods []corev1.Pod) map[int]int {
	m := map[int]int{}
	for _, p := range pods {
		if s := podSlot(&p); s >= 0 {
			m[s] = max(m[s], podAttempt(&p))
		}
	}
	return m
}

// settledReplicas waits until par of run runs as many live replica pods as
// it wants, each its slot's newest attempt in status, no slot is in
// backoff, and a progress reading that counts only live replicas' leases
// shows batches running (heldRunning above 0) with a backlog of a batch per
// live replica (backlogCovers); it returns the live pods'
// attempts by slot.
func settledReplicas(t *testing.T, run *v1.Run, kills *parKills) (map[int]int, bool) {
	t.Helper()
	deadline := time.Now().Add(settleTimeout)
	for {
		r := getRun(t, run)
		if terminal(r) {
			return nil, false
		}
		live := liveReplicas(t, run)
		n := nodeOf(r, parID)
		ok := n != nil && n.Replicas != nil && len(live) == int(*n.Replicas)
		if ok {
			for _, p := range live {
				s := podSlot(&p)
				ok = ok && s < len(n.Slots) && int(n.Slots[s].Attempt) == podAttempt(&p)
			}
			for _, s := range n.Slots {
				ok = ok && s.Phase != v1.NodeBackoff
			}
		}
		if ok {
			if held, pt, read := kills.heldRunning(t, run, r, live); read && held > 0 && backlogCovers(r, live) {
				t.Logf("chaos: settled; the reading of %s shows %d batches held by %d live replicas",
					pt.Format("15:04:05"), held, len(live))
				return slotAttempts(live), true
			}
		}
		if time.Now().After(deadline) {
			return nil, false
		}
		time.Sleep(pollEvery)
	}
}

// killCoordinatorUnderReplicas force-deletes a ready coordinator pod and
// waits for its replacement. When par's replicas were settled before, with
// batches held by live replicas, no slot's attempt may have risen
// parCoordinatorQuiet after the new coordinator is ready: a coordinator's
// death restarts no replica. A slot whose pod the
// operator deleted as surplus meanwhile is let off. It reports whether the
// slots were checked.
func killCoordinatorUnderReplicas(t *testing.T, run *v1.Run, kills *parKills) bool {
	t.Helper()
	before, settled := settledReplicas(t, run, kills)
	if !settled {
		t.Logf("chaos: par's replicas did not settle with batches held within %v; this coordinator kill does not check the slots", settleTimeout)
	}
	pod := systemPod(t, coordinatorApp)
	require.NotNil(t, pod, "no ready coordinator pod")
	killed := time.Now()
	deletePod(t, names.SystemNamespace, pod.Name, true)
	kills.add()
	waitSystemPod(t, coordinatorApp, pod.UID, 5*time.Minute)
	t.Logf("chaos: coordinator %s replaced after %v", pod.Name, time.Since(killed).Round(time.Millisecond))
	time.Sleep(parCoordinatorQuiet)
	if !settled {
		return false
	}
	after := slotAttempts(replicaPods(t, run, parID))
	r := getRun(t, run)
	surplus := scaledDownPods(t, run)
	for slot, a := range before {
		now := max(after[slot], int(nodeOf(r, parID).Slots[slot].Attempt))
		if now == a {
			continue
		}
		name := fmt.Sprintf("-%s-r%d-%d", parID, slot, a)
		if slices.ContainsFunc(surplus, func(p string) bool { return strings.HasSuffix(p, name) }) {
			t.Logf("chaos: slot %d went from attempt %d to %d after the operator deleted its pod as surplus", slot, a, now)
			continue
		}
		t.Fatalf("slot %d of par went from attempt %d to %d across a coordinator kill (before %v, after %v)", slot, a, now, before, after)
	}
	t.Logf("chaos: replica attempts by slot unchanged across the coordinator kill: %v", before)
	return true
}

// scaledDownPods are the pods named by the ScaledDown events of run.
func scaledDownPods(t *testing.T, run *v1.Run) []string {
	t.Helper()
	var evs corev1.EventList
	require.NoError(t, cluster.c.List(ctx(t), &evs, client.InNamespace(run.Namespace)))
	var out []string
	for _, e := range evs.Items {
		if e.InvolvedObject.UID != run.UID || e.Reason != "ScaledDown" {
			continue
		}
		if f := strings.Fields(e.Message); len(f) > 2 && f[0] == "deleting" && f[1] == "pod" {
			out = append(out, f[2])
		}
	}
	return out
}

// Failing batches.

// batchFailedMessage matches the message a run fails with when a batch of
// par failed too often, capturing the input offset, the failures and the
// last error.
var batchFailedMessage = regexp.MustCompile(`^node par: the batch at input offset (\d+) failed (\d+) times: (.*)$`)

// poisonSize is the input of the poison runs; poisonAt is where the
// poisonous line is looked for: in batch 24 of 32 (256Ki batches).
//
// par starts with one replica and scales to four only at the operator's
// first progress reading after the backlog grows (every 5 s), and the new
// pods then take 8 to 11 s to start on the kind node. Replica 0 alone
// takes about 1.3 s a batch, so it reaches batch 12 before the others
// commit anything: with the line there (3 MiB, until 2026-12-11) replica
// 0 met it alone in every run, and the exit case, whose failures take
// only the 1 s start each, once failed it three times before any later
// batch was committed. Batch 24 is about 31 s of work for replica 0
// alone, well past the time the others take to join.
const (
	poisonSize = (8 << 20) / parLine * parLine
	poisonAt   = 6<<20 + 1000
)

// TestParallelPoisonOnCluster (done criterion 5): a step that misbehaves on
// one record (exits 1, hangs past batchTimeout, or grows past a 32Mi
// memory limit) fails the run after exactly maxRestarts + 1 failures of
// that batch (the coordinator stops leasing it at that count), with the
// message naming the batch's input offset, while other batches were
// committed.
func TestParallelPoisonOnCluster(t *testing.T) {
	in := GenLines(poisonSize, parSeed, parLine)
	lineOff := uint64(poisonAt + (parLine-poisonAt%parLine)%parLine)
	line := string(in[lineOff : lineOff+parLine-1])
	for _, tc := range []struct {
		name string
		flag string
		set  func(*v1.Node)
	}{
		{name: "exit"},
		{name: "hang", flag: "-hang", set: func(n *v1.Node) {
			n.Parallel.BatchTimeout = &metav1.Duration{Duration: 5 * time.Second}
		}},
		{name: "grow", flag: "-grow", set: func(n *v1.Node) {
			mem := corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("32Mi")}
			n.Resources = corev1.ResourceRequirements{Requests: mem, Limits: mem}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Every batch's process takes a second to start, like a model
			// loading, so that the poisoned batch fails no faster than the
			// other replicas commit the batches after it.
			cmd := []string{"sh", "-c", `sleep 1 && exec poison "$@"`, "sh", "-line", line}
			if tc.flag != "" {
				cmd = append(cmd, tc.flag)
			}
			node := parNode(&v1.Parallel{MaxReplicas: 4, BatchBytes: qty("256Ki"), ScaleAtBacklog: qty("256Ki")}, cmd...)
			if tc.set != nil {
				tc.set(&node)
			}
			ns := newNamespace(t)
			began := time.Now()
			run := startRun(t, ns, "poison", chain(nil, parGen(poisonSize, 0), node), "", restarts(parRestarts))
			r := waitFinished(t, run, 5*time.Minute)
			requirePhase(t, v1.RunFailed, r)
			t.Logf("run failed after %v: %s", time.Since(began).Round(time.Millisecond), r.Status.Message)
			n := nodeOf(r, parID)
			require.NotNil(t, n)
			for _, s := range n.Slots {
				if f := s.LastFailure; f != nil {
					t.Logf("slot %d attempt %d: last failure attempt %d exit %d reason %q counted %v: %s",
						s.Slot, s.Attempt, f.Attempt, f.ExitCode, f.Reason, f.Counted, f.Message)
				} else {
					t.Logf("slot %d attempt %d: no failure", s.Slot, s.Attempt)
				}
			}
			msg := requirePoisoned(t, run, r, lineOff)
			switch tc.name {
			case "exit":
				require.Contains(t, msg, "poison: "+line, "the last error quotes the step's stderr")
			case "grow":
				t.Logf("grow: the last error of the batch is %q", msg)
			}
			waitNoPodRunning(t, run, 2*time.Minute)
		})
	}
}

// requirePoisoned checks a run r that failed on the batch holding the line
// at lineOff: its message names that batch's input offset and exactly
// parRestarts + 1 failures, the node's failedBatch says the same, the
// store holds exactly that many failure records of it, the batch was not
// committed, others after it were, and the status shows committed batches.
// It returns the last error.
func requirePoisoned(t *testing.T, run, r *v1.Run, lineOff uint64) string {
	t.Helper()
	m := batchFailedMessage.FindStringSubmatch(r.Status.Message)
	require.NotNil(t, m, "run message %q", r.Status.Message)
	start, _ := strconv.ParseUint(m[1], 10, 64)
	failures, _ := strconv.Atoi(m[2])
	require.Equal(t, parRestarts+1, failures, "failures when the run failed")
	n := nodeOf(r, parID)
	require.Equal(t, v1.NodeFailed, n.Phase)
	require.NotNil(t, n.FailedBatch)
	require.Equal(t, int64(start), n.FailedBatch.InputOffset)
	require.Equal(t, int32(failures), n.FailedBatch.Failures)
	require.Equal(t, m[3], n.FailedBatch.Message)
	require.NotNil(t, n.Batches, "status shows no batch counts")
	require.Positive(t, n.Batches.Committed, "status shows no committed batch")

	st := batchState(t, run, parID)
	i := slices.IndexFunc(st.Cuts, func(b batch.Range) bool { return b.Start <= lineOff && lineOff < b.End })
	require.GreaterOrEqual(t, i, 0, "no cut holds the poisonous line")
	require.Equal(t, st.Cuts[i].Start, start, "the failure names the batch holding the poisonous line, %v", st.Cuts[i])
	require.False(t, st.Committed[start], "the poisoned batch was committed")
	require.Len(t, st.Failures[start], failures, "failure records of the poisoned batch")
	later := 0
	for s := range st.Committed {
		if s > start {
			later++
		}
	}
	t.Logf("poisoned batch %v: %d failure records %v; %d batches committed, %d of them after it; status: %d committed",
		st.Cuts[i], len(st.Failures[start]), st.Failures[start], len(st.Committed), later, n.Batches.Committed)
	require.Positive(t, later, "no batch after the poisoned one was committed")
	return m[3]
}

// The shim's own account of a drain (internal/shim/batch.go): on SIGTERM
// with a batch in hand it logs that it lets the batch finish, naming the
// batch's execution number, and it exits saying the batch ended first. A
// reworded message fails the test rather than passing it.
var (
	drainLetting = regexp.MustCompile(`runnel-shim: SIGTERM: letting batch (\d+) finish for at most `)
	drainEnded   = regexp.MustCompile(`runnel-shim: stopped by SIGTERM; its batch ended first; .*no batch abandoned`)
)

// drainRecord is the worker's time per record in TestParallelDrain: a
// 64 KiB batch (655 records) then takes about 6.5 s, so a replica is
// inside a batch nearly all the time while input waits.
const drainRecord = 10 * time.Millisecond

// TestParallelDrain (done criterion 6): a replica of a worker node with
// drainSeconds 60 is deleted without force while the status shows every
// replica busy. Its shim logs that it lets its batch (execution N) finish
// and that the batch ended first; the commit marker of execution N of its
// slot and attempt appears only after the delete, its committed batches
// grew, and it has no failure record. Its container exits 91 (or 0) well
// within the grace period, every record is in the output exactly once, and
// the run finishes.
func TestParallelDrain(t *testing.T) {
	const size = (1 << 20) / parLine * parLine
	drain := int32(60)
	p := &v1.Parallel{MaxReplicas: 2, BatchBytes: qty("64Ki"), ScaleAtBacklog: qty("64Ki"),
		Process: v1.ProcessWorker, DrainSeconds: &drain}
	ns := newNamespace(t)
	run := startRun(t, ns, "drain", parChain(size, 0,
		parNode(p, "worker", "-calls", "/tmp/calls", "-per-record", drainRecord.String())), "", nil)
	var victim corev1.Pod
	waitRun(t, run, 3*time.Minute, "two busy replicas after a commit", func(r *v1.Run) bool {
		n := nodeOf(r, parID)
		live := liveReplicas(t, run)
		if n == nil || n.Batches == nil || n.Batches.Committed == 0 || len(live) < 2 || !allBusy(r, len(live)) {
			return false
		}
		victim = live[rand.IntN(len(live))]
		return true
	})
	require.NotNil(t, victim.Spec.TerminationGracePeriodSeconds)
	require.Equal(t, int64(drain)+names.DrainMarginSeconds, *victim.Spec.TerminationGracePeriodSeconds, "the replica's grace period")
	slot, att := podSlot(&victim), podAttempt(&victim)

	logs := followPodLog(t, &victim)
	// The finalizer keeps the pod, and so its log, after its container has
	// ended: the shim's last line, which the assertions below need, is
	// read from a pod that still exists.
	holdPod(t, &victim)
	wctx, cancelWatch := context.WithTimeout(ctx(t), 2*time.Minute)
	defer cancelWatch()
	wt, err := cluster.c.Watch(wctx, &corev1.PodList{}, client.InNamespace(ns), client.MatchingFields{"metadata.name": victim.Name})
	require.NoError(t, err)
	defer wt.Stop()
	before := commitsOf(t, run, slot, att)
	deleted := time.Now()
	deletePod(t, ns, victim.Name, false)
	var last *corev1.Pod
	for ended := false; !ended; {
		select {
		case ev, ok := <-wt.ResultChan():
			require.True(t, ok, "the watch of %s ended before its container ended", victim.Name)
			if p, isPod := ev.Object.(*corev1.Pod); isPod {
				last = p
				ended = terminatedNode(p)
			}
			require.NotEqual(t, watch.Deleted, ev.Type, "pod %s deleted despite its finalizer", victim.Name)
		case <-wctx.Done():
			t.Fatalf("the container of pod %s did not end within 2 minutes", victim.Name)
		}
	}
	took := time.Since(deleted)
	logRead := logs()
	shimLog := logRead.text
	t.Logf("the drained replica's log: %v", logRead)
	if os.Getenv(envLogNoFollow) == "1" {
		require.True(t, logRead.finalRead, "the final read of %s's log failed: %v", victim.Name, logRead.finalErr)
	}
	releasePod(t, &victim)
	for gone := false; !gone; {
		select {
		case ev, ok := <-wt.ResultChan():
			require.True(t, ok, "the watch of %s ended before the pod was deleted", victim.Name)
			gone = ev.Type == watch.Deleted
		case <-wctx.Done():
			t.Fatalf("pod %s not deleted within 2 minutes after its finalizer was removed", victim.Name)
		}
	}
	t.Logf("deleted busy replica %s: its container ended %v after the delete; the end of its log:\n%s", victim.Name, took.Round(time.Millisecond), tail(shimLog, 5))
	require.Less(t, took, time.Duration(drain)*time.Second, "the deletion of a draining replica")
	code, found := exitCode(last, names.NodeContainer)
	require.True(t, found, "no terminated state of %s's container in its last status: %+v", victim.Name, last.Status.ContainerStatuses)
	t.Logf("the drained replica's container exited %d", code)
	require.Contains(t, []int32{91, 0}, code, "exit code of the drained replica")
	m := drainLetting.FindStringSubmatch(shimLog)
	require.NotNil(t, m, "the drained replica did not log that it lets its batch finish: it held none at SIGTERM")
	held, _ := strconv.ParseUint(m[1], 10, 64)
	require.Regexp(t, drainEnded, shimLog, "the drained replica did not log that its batch ended first")
	require.NotContains(t, shimLog, "abandoned;", "the drained replica abandoned a batch")

	after := commitsOf(t, run, slot, att)
	t.Logf("the drained replica (slot %d attempt %d) held execution %d at SIGTERM; its commit markers: %d before the delete %v, %d after %v",
		slot, att, held, len(before), mapKeysU(before), len(after), mapKeysU(after))
	require.False(t, before[held], "execution %d was committed before the delete", held)
	require.True(t, after[held], "execution %d, the batch held at SIGTERM, has no commit marker of the drained replica", held)
	require.Greater(t, len(after), len(before), "the drained replica's commit markers")

	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	in := GenLines(size, parSeed, parLine)
	require.Equal(t, digestOf(in), streamDigest(t, run, "gen", out), "gen's stream")
	got := parallelBytes(t, run, parID, out)
	requireSameBytes(t, bytes.ToUpper(in), got, "par's stream")
	require.Equal(t, int64(size/parLine), int64(bytes.Count(got, []byte("\n"))), "records in par's stream")
	require.Equal(t, digestOf(got), streamDigest(t, run, "cat", out), "cat's stream")

	// No batch has a failure record of the drained replica, and every cut
	// is committed.
	st := batchState(t, run, parID)
	for start, execs := range st.Failures {
		for _, e := range execs {
			require.False(t, e.Slot == slot && e.Attempt == att, "batch %d has a failure record of the drained replica", start)
		}
	}
	for _, c := range st.Cuts {
		require.True(t, st.Committed[c.Start], "batch %v is not committed", c)
	}
}

// commitsOf is the set of execution numbers of slot and attempt that won a
// commit marker of par's batches, as the store holds them now.
func commitsOf(t *testing.T, run *v1.Run, slot, attempt int) map[uint64]bool {
	t.Helper()
	var won map[uint64]bool
	withStore(t, func(s *objstore.S3) error {
		won = map[uint64]bool{}
		ctx := context.Background()
		st, err := batch.Load(ctx, s, batchKey(run, parID))
		if err != nil {
			return err
		}
		for _, c := range st.Cuts {
			if !st.Committed[c.Start] {
				continue
			}
			w, err := batch.LoadCommit(ctx, s, batchKey(run, parID), c.Start)
			if err != nil {
				return err
			}
			if w != nil && w.Execution.Slot == slot && w.Execution.Attempt == attempt {
				won[w.Execution.Seq] = true
			}
		}
		return nil
	})
	return won
}

func mapKeysU(m map[uint64]bool) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// testFinalizer is the finalizer holdPod puts on a pod.
var testFinalizer = names.APIGroup + "/kind-test-log"

// holdPod puts testFinalizer on pod, so that once deleted it stays (with
// its log) until releasePod. Cleanup releases it on every path, retrying
// for up to releaseFor: a pod left with the finalizer would block its
// namespace's deletion.
func holdPod(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	t.Cleanup(func() {
		deadline := time.Now().Add(releaseFor)
		for {
			err := release(context.Background(), pod)
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("removing finalizer %s from pod %s/%s: %v", testFinalizer, pod.Namespace, pod.Name, err)
				return
			}
			time.Sleep(time.Second)
		}
	})
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var p corev1.Pod
		if err := cluster.c.Get(ctx(t), client.ObjectKeyFromObject(pod), &p); err != nil {
			return err
		}
		if slices.Contains(p.Finalizers, testFinalizer) {
			return nil
		}
		orig := p.DeepCopy()
		p.Finalizers = append(p.Finalizers, testFinalizer)
		return cluster.c.Patch(ctx(t), &p, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
	}), "adding finalizer %s to pod %s", testFinalizer, pod.Name)
}

// releaseFor bounds how long holdPod's cleanup keeps trying to remove the
// finalizer.
const releaseFor = time.Minute

// releasePod removes testFinalizer from pod; a pod already gone is fine.
func releasePod(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	require.NoError(t, release(ctx(t), pod), "removing finalizer %s from pod %s", testFinalizer, pod.Name)
}

// release removes testFinalizer from pod, re-reading and patching again on a
// conflict (the kubelet writes the pod's status meanwhile).
func release(c context.Context, pod *corev1.Pod) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var p corev1.Pod
		if err := cluster.c.Get(c, client.ObjectKeyFromObject(pod), &p); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if !slices.Contains(p.Finalizers, testFinalizer) {
			return nil
		}
		orig := p.DeepCopy()
		p.Finalizers = slices.DeleteFunc(p.Finalizers, func(f string) bool { return f == testFinalizer })
		err := cluster.c.Patch(c, &p, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	})
}

// envLogNoFollow, set to 1, makes followLog skip `kubectl logs -f` and rely
// on its plain reads alone: a switch to prove that path on a node whose
// inotify instances last.
var envLogNoFollow = names.EnvPrefix + "KIND_LOG_NO_FOLLOW"

// followLog follows pod's node container's log from now on; the returned
// function waits until the log ends (the container exited, or the pod is
// gone) and returns it. It reads the log two ways at once and returns the
// longer: `kubectl logs -f`, and plain `kubectl logs` repeated every
// logPollEvery until the container has terminated or the pod is gone. The
// kubelet needs an inotify instance to follow a log, and on a node short of
// them (the kind node shares its limit with every container of the VM)
// `-f` ends at once with "failed to create fsnotify watcher"; a plain read
// needs none. The plain reads get the log's last lines only from a pod that
// still exists when its container has ended: a test that deletes the pod
// and needs those lines holds it with holdPod.
func followLog(t *testing.T, pod *corev1.Pod) func() string {
	t.Helper()
	get := followPodLog(t, pod)
	return func() string { return get().text }
}

// followedLog is a log read by followPodLog and where it came from.
type followedLog struct {
	text string
	// source is where text came from: "follow" (kubectl logs -f), "final
	// read" (the plain read after the container ended) or "poll" (an
	// earlier plain read).
	source string
	// finalRead: the plain read after the container ended succeeded;
	// finalErr is why it did not (the pod was gone, or the read failed).
	finalRead bool
	finalErr  error
}

func (l followedLog) String() string {
	return fmt.Sprintf("%d bytes from the %s; final read ok %v (error %v)", len(l.text), l.source, l.finalRead, l.finalErr)
}

// followPodLog is followLog with the account of where the log came from.
func followPodLog(t *testing.T, pod *corev1.Pod) func() followedLog {
	t.Helper()
	var buf bytes.Buffer
	done := make(chan struct{})
	cmd := cluster.kubectl("-n", pod.Namespace, "logs", "-f", pod.Name, "-c", names.NodeContainer)
	if os.Getenv(envLogNoFollow) == "1" {
		cmd = nil
		close(done)
	} else {
		stdout, err := cmd.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, cmd.Start())
		go func() {
			defer close(done)
			sc := bufio.NewScanner(stdout)
			sc.Buffer(make([]byte, 64<<10), 1<<20)
			for sc.Scan() {
				buf.WriteString(sc.Text())
				buf.WriteByte('\n')
			}
			_ = cmd.Wait()
		}()
	}
	kill := func() {
		if cmd != nil {
			_ = cmd.Process.Kill()
		}
	}

	read := func() (string, error) {
		c := cluster.kubectl("-n", pod.Namespace, "logs", pod.Name, "-c", names.NodeContainer)
		var stderr strings.Builder
		c.Stderr = &stderr
		out, err := c.Output()
		if err != nil {
			return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
		}
		return string(out), nil
	}
	pctx, stopPoll := context.WithCancel(context.Background())
	var polled followedLog // owned by the poller until pollDone is closed
	polled.finalErr = errors.New("the container was not seen ending")
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		for {
			if out, err := read(); err == nil && len(out) >= len(polled.text) {
				polled.text, polled.source = out, "poll"
			}
			var p corev1.Pod
			gerr := cluster.c.Get(pctx, client.ObjectKeyFromObject(pod), &p)
			switch {
			case pctx.Err() != nil:
				return
			case apierrors.IsNotFound(gerr):
				polled.finalErr = errors.New("the pod was gone before its container was seen ending")
				return
			case gerr == nil && terminatedNode(&p):
				// The last read, after the container's end: from a pod held
				// by holdPod it has the log's last lines.
				out, err := read()
				polled.finalRead, polled.finalErr = err == nil, err
				if err == nil && len(out) >= len(polled.text) {
					polled.text, polled.source = out, "final read"
				}
				return
			}
			select {
			case <-pctx.Done():
				return
			case <-time.After(logPollEvery):
			}
		}
	}()
	t.Cleanup(func() {
		kill()
		<-done
		stopPoll()
		<-pollDone
	})
	return func() followedLog {
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			kill()
			<-done
		}
		select {
		case <-pollDone:
		case <-time.After(30 * time.Second):
			stopPoll()
			<-pollDone
		}
		out := polled
		if buf.Len() > len(out.text) {
			out.text, out.source = buf.String(), "follow"
		}
		return out
	}
}

// logPollEvery is how often followLog reads a log without following it.
const logPollEvery = 300 * time.Millisecond

// terminatedNode reports whether p's node container has terminated.
func terminatedNode(p *corev1.Pod) bool {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == names.NodeContainer {
			return cs.State.Terminated != nil
		}
	}
	return false
}

// tail is the last n lines of s.
func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}

// exitCode is the exit code of container in pod's last status.
func exitCode(pod *corev1.Pod, container string) (int32, bool) {
	if pod == nil {
		return 0, false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == container && cs.State.Terminated != nil {
			return cs.State.Terminated.ExitCode, true
		}
	}
	return 0, false
}

// isolationSize and isolationPace keep the runs of TestParallelIsolation in
// progress while it probes.
const (
	isolationSize = (2 << 20) / parLine * parLine
	isolationPace = 60 * time.Second
)

// TestParallelIsolation (done criterion 9): a pod in namespace A with the
// labels and the owner of a replica of B's run, built as TestIsolation
// builds its forged pod, is refused (error auth) and nothing of B's run
// is read or written through it; a twin of one of A's own replicas whose
// slot label is 99, beyond the node's maxReplicas, is refused too, while
// the same twin with slot 1 is admitted. Both runs finish undisturbed, and
// the operator never ran a pod for slot 1 or 99.
func TestParallelIsolation(t *testing.T) {
	a, b := newNamespace(t), newNamespace(t)
	p := &v1.Parallel{MaxReplicas: 2, BatchBytes: qty("64Ki"), ScaleAtBacklog: qty("16Mi")}
	spec := func() v1.PipelineSpec { return parChain(isolationSize, isolationPace, parNode(p, trUpper...)) }
	runA, runB := startRun(t, a, "iso-a", spec(), "", nil), startRun(t, b, "iso-b", spec(), "", nil)
	replicaOf := func(run *v1.Run) corev1.Pod {
		var pod corev1.Pod
		waitRun(t, run, 2*time.Minute, "a live replica after a commit", func(r *v1.Run) bool {
			n := nodeOf(r, parID)
			live := liveReplicas(t, run)
			if n == nil || n.Batches == nil || n.Batches.Committed == 0 || len(live) == 0 {
				return false
			}
			pod = live[0]
			return true
		})
		return pod
	}
	replicaA, replicaB := replicaOf(runA), replicaOf(runB)
	keysOf := func() []string {
		var keys []string
		withStore(t, func(s *objstore.S3) error {
			keys = keys[:0]
			for _, ns := range []string{a, b} {
				objs, err := s.List(context.Background(), objectPrefix(ns))
				if err != nil {
					return err
				}
				for _, o := range objs {
					keys = append(keys, o.Key)
				}
			}
			return nil
		})
		return keys
	}

	t.Run("forged replica of another namespace", func(t *testing.T) {
		require.False(t, terminal(getRun(t, runB)), "B's run finished before the forgery; raise isolationPace")
		before := keysOf()
		// Created plain and forged once it runs, as in TestIsolation.
		forged := toolPod(t, a, "forged", true)
		orig := forged.DeepCopy()
		forged.Labels = map[string]string{
			names.LabelRun:     runB.Name,
			names.LabelRunUID:  string(runB.UID),
			names.LabelNode:    parID,
			names.LabelAttempt: replicaB.Labels[names.LabelAttempt],
			names.LabelReplica: replicaB.Labels[names.LabelReplica],
		}
		forged.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: v1.GroupVersion.String(), Kind: "Run", Name: runB.Name, UID: runB.UID, Controller: ptr(true),
		}}
		require.NoError(t, cluster.c.Patch(ctx(t), forged, client.MergeFrom(orig)))
		got := probeFrom(t, forged, true)
		require.Equal(t, "error auth", got[len(got)-1], "answers %q", got)
		requireCoordinatorLogged(t, fmt.Sprintf("refused a HELLO: %q",
			fmt.Sprintf("kube: pod %s/%s: controlled by run %s, which does not exist in its namespace", a, forged.Name, runB.Name)))

		time.Sleep(2 * time.Second)
		for _, k := range keysOf() {
			if slices.Contains(before, k) {
				continue
			}
			require.True(t, strings.HasPrefix(k, objectPrefix(a, string(runA.UID))) || strings.HasPrefix(k, objectPrefix(b, string(runB.UID))),
				"object %s appeared during the forgery", k)
		}
		requireNoKeys(t, objectPrefix(a, string(runB.UID)))
	})

	t.Run("slot beyond maxReplicas", func(t *testing.T) {
		require.False(t, terminal(getRun(t, runA)), "A's run finished before the twins; raise isolationPace")
		// twin is a pod of A labelled and owned as A's replica, but with slot
		// label slot and attempt 1.
		twin := func(name, slot string) *corev1.Pod {
			pod := toolPod(t, a, name, true)
			orig := pod.DeepCopy()
			pod.Labels = map[string]string{}
			for _, l := range []string{names.LabelRun, names.LabelRunUID, names.LabelNode} {
				pod.Labels[l] = replicaA.Labels[l]
			}
			pod.Labels[names.LabelAttempt] = "1"
			pod.Labels[names.LabelReplica] = slot
			pod.OwnerReferences = []metav1.OwnerReference{{
				APIVersion: v1.GroupVersion.String(), Kind: "Run", Name: runA.Name, UID: runA.UID, Controller: ptr(true),
			}}
			require.NoError(t, cluster.c.Patch(ctx(t), pod, client.MergeFrom(orig)))
			return pod
		}
		got := probeFrom(t, twin("twin-99", "99"), true)
		require.Equal(t, "error auth", got[len(got)-1], "slot 99: answers %q", got)
		// The same pod with slot 1, within maxReplicas (a slot the node never
		// runs: its scaleAtBacklog is far above its input), is admitted.
		got = probeFrom(t, twin("twin-1", "1"), true)
		require.Equal(t, "ack", got[len(got)-1], "slot 1: answers %q", got)
	})

	want := digestOf(bytes.ToUpper(GenLines(isolationSize, parSeed, parLine)))
	for _, run := range []*v1.Run{runA, runB} {
		r := waitFinished(t, run, 5*time.Minute)
		requirePhase(t, v1.RunSucceeded, r)
		requireParOutput(t, run, want)
		for _, n := range []string{"gen", "cat"} {
			require.Equal(t, 1, attempt(r, n), "%s/%s %s's attempt", run.Namespace, run.Name, n)
		}
		for _, pod := range replicaPods(t, run, parID) {
			require.Equal(t, 0, podSlot(&pod), "replica pod %s", pod.Name)
		}
	}
}

// TestParallelReadAPI (done criterion 9): the read API serves a parallel
// node's output stream, equal to what the sink received and to the pipe.
func TestParallelReadAPI(t *testing.T) {
	const size = (4 << 20) / parLine * parLine
	ns := newNamespace(t)
	p := &v1.Parallel{MaxReplicas: 4, BatchBytes: qty("64Ki"), ScaleAtBacklog: qty("256Ki")}
	run := startRun(t, ns, "readapi", parChain(size, 10*time.Second, parNode(p, trUpper...)), "", nil)
	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)

	streamReader(t, ns, "reader", true)
	token := tokenFor(t, ns, "reader", names.TokenAudience)
	api := newReadAPI(t)
	status, got := api.readStream(t, token, ns, run.Name, parID, out)
	require.Equal(t, http.StatusOK, status, "reading par's stream: %.200s", got)
	requireSameBytes(t, streamBytes(t, run, "cat", out), got, "par's stream through the read API against cat's stream")
	requireSameBytes(t, bytes.ToUpper(GenLines(size, parSeed, parLine)), got, "par's stream through the read API")
	requireSameBytes(t, parallelBytes(t, run, parID, out), got, "par's stream through the read API against the store")

	status, streams := api.listStreams(t, token, ns, run.Name)
	require.Equal(t, http.StatusOK, status)
	i := slices.IndexFunc(streams, func(s apiStream) bool { return s.Node == parID && s.Port == out })
	require.GreaterOrEqual(t, i, 0, "par's stream is not listed: %+v", streams)
	t.Logf("par's stream as listed: %+v", streams[i])
	require.True(t, streams[i].Sealed, "par's stream is not sealed: %+v", streams[i])
	require.Equal(t, uint64(size), streams[i].Length)
	require.Equal(t, uint64(size), streams[i].Released)
}
