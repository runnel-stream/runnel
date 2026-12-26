//go:build kind

package kind

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
)

// Exact failure accounting of parallel nodes and the shim's handling of
// processes, on the cluster: a batch fails exactly maxRestarts + 1 times,
// a worker that never gets ready fails the node and no batch, a replica
// killed for its memory is charged through the operator's report, output
// left open fails the batch, killed process groups leave no zombie, and a
// stopped replica never ends in SIGKILL.

// exactSize is the input of the exact-count runs; exactAt is where their
// poisonous line is looked for.
const (
	exactSize = (1 << 20) / parLine * parLine
	exactAt   = 300_000
	// exactRuns is how many poisoned runs TestPoisonExactOnCluster runs
	// in sequence.
	exactRuns = 10
)

// poisonLineAt is the line of gen's input of size bytes that starts at or
// after at, without its LF, and its offset.
func poisonLineAt(size int64, at uint64) (string, uint64) {
	in := GenLines(size, parSeed, parLine)
	off := at + (parLine-at%parLine)%parLine
	return string(in[off : off+parLine-1]), off
}

// failureRecords is the failure records of the batch holding offset off of
// par's input in run: the batch's start and the records, each read back.
func failureRecords(t *testing.T, run *v1.Run, off uint64) (uint64, []*batch.Failure) {
	t.Helper()
	st := batchState(t, run, parID)
	i := slices.IndexFunc(st.Cuts, func(b batch.Range) bool { return b.Start <= off && off < b.End })
	require.GreaterOrEqual(t, i, 0, "no cut holds offset %d", off)
	start := st.Cuts[i].Start
	var recs []*batch.Failure
	withStore(t, func(s *objstore.S3) error {
		recs = recs[:0]
		for _, e := range st.Failures[start] {
			f, err := batch.LoadFailure(context.Background(), s, batchKey(run, parID), start, e)
			if err != nil {
				return err
			}
			recs = append(recs, f)
		}
		return nil
	})
	return start, recs
}

// requireFailedExactly checks run r, failed on the batch holding offset off:
// its message names that batch and exactly want failures, and the store
// holds exactly want failure records of it. It returns the records.
func requireFailedExactly(t *testing.T, run, r *v1.Run, off uint64, want int) []*batch.Failure {
	t.Helper()
	requirePhase(t, v1.RunFailed, r)
	m := batchFailedMessage.FindStringSubmatch(r.Status.Message)
	require.NotNil(t, m, "run message %q", r.Status.Message)
	start, recs := failureRecords(t, run, off)
	require.Equal(t, strconv.FormatUint(start, 10), m[1], "the failed batch")
	require.Equal(t, strconv.Itoa(want), m[2], "failures in the run's message %q", r.Status.Message)
	for _, f := range recs {
		t.Logf("failure record of batch %d: slot %d attempt %d seq %d exit %d pod %v: %s",
			start, f.Execution.Slot, f.Execution.Attempt, f.Execution.Seq, f.ExitCode, f.Pod, f.Message)
	}
	require.Len(t, recs, want, "failure records of batch %d", start)
	return recs
}

// TestPoisonExactOnCluster (done criterion 9, first half): a batch that
// always fails, with 4 replicas and maxRestarts 2, fails the run after
// exactly 3 failures, and the store holds exactly 3 failure records of it,
// in 10 runs out of 10.
func TestPoisonExactOnCluster(t *testing.T) {
	line, off := poisonLineAt(exactSize, exactAt)
	ns := newNamespace(t)
	p := &v1.Parallel{MaxReplicas: 4, BatchBytes: qty("64Ki"), ScaleAtBacklog: qty("64Ki")}
	for i := range exactRuns {
		began := time.Now()
		run := startRun(t, ns, fmt.Sprintf("exact-%d", i), chain(nil, parGen(exactSize, 0), parNode(p, "poison", "-line", line)), "", restarts(parRestarts))
		r := waitFinished(t, run, 5*time.Minute)
		t.Logf("run %d failed after %v: %s", i, time.Since(began).Round(time.Millisecond), r.Status.Message)
		requireFailedExactly(t, run, r, off, parRestarts+1)
		waitNoPodRunning(t, run, 2*time.Minute)
		deleteRun(t, run)
	}
}

// nodeGaveUp matches the message of a parallel node whose own failures
// (not a batch's) reached maxRestarts + 1 (internal/operator/replicas.go).
var nodeGaveUp = regexp.MustCompile(`^gave up after (\d+) failures in a row without progress; last: slot \d+ attempt \d+: `)

// TestWorkerNeverReadyOnCluster (done criterion 9, second half): a worker
// node declaring announcesReady whose workers exit before they are ready,
// with 4 replicas and maxRestarts 2, fails the run through the node's
// counter: its replicas exit 93, the node gives up after 3 failures with
// the node's message, the operator counts restarts with reason start, and
// no batch has a failure record.
func TestWorkerNeverReadyOnCluster(t *testing.T) {
	sc := newScraper(t)
	ns := newNamespace(t)
	p := &v1.Parallel{MaxReplicas: 4, BatchBytes: qty("64Ki"), ScaleAtBacklog: qty("64Ki"), Process: v1.ProcessWorker, AnnouncesReady: ptr(true)}
	run := startRun(t, ns, "never-ready", chain(nil, parGen(exactSize, 0),
		parNode(p, "worker", "-calls", "/tmp/calls", "-load", "200ms", "-fail-before-ready", "3")), "", restarts(parRestarts))
	rec := recordPods(t, run)
	r := waitFinished(t, run, 5*time.Minute)
	waitNoPodRunning(t, run, 2*time.Minute)
	pods, deleted := rec.stopReplicas(parID)
	requirePhase(t, v1.RunFailed, r)
	n := nodeOf(r, parID)
	t.Logf("run failed: %s; node: %s", r.Status.Message, n.Message)
	require.Equal(t, v1.NodeFailed, n.Phase)
	m := nodeGaveUp.FindStringSubmatch(n.Message)
	require.NotNil(t, m, "node message %q", n.Message)
	require.Equal(t, strconv.Itoa(parRestarts+1), m[1], "failures in the node's message")
	require.Contains(t, r.Status.Message, n.Message, "the run's message names the node's")
	require.Nil(t, n.FailedBatch, "a batch was charged")

	// Every replica that ended exited 93, except that one the operator was
	// already deleting (when the node gave up) before it ended may have
	// ended with the stop code, 91.
	ended := 0
	for _, name := range slices.Sorted(maps.Keys(pods)) {
		p := pods[name]
		code, found := exitCode(p, names.NodeContainer)
		if !found {
			continue
		}
		t.Logf("%s exited %d (deleted %v, deletion timestamp %v, grace %v s)", name, code, deleted[name], p.DeletionTimestamp, ptrValue(p.DeletionGracePeriodSeconds))
		if code == 91 && DeletedBeforeEnd(p, names.NodeContainer) {
			continue
		}
		require.Equal(t, int32(93), code, "%s: a worker that failed before it was ready", name)
		ended++
	}
	require.GreaterOrEqual(t, ended, parRestarts+1, "replicas that exited 93")

	st := batchState(t, run, parID)
	require.Empty(t, st.Failures, "failure records")
	require.Empty(t, st.Committed, "committed batches")

	op := sc.operator(t)
	start := labels(names.MetricLabelNamespace, ns, "node", parID, "counted", "true", "reason", "start")
	t.Logf("restarts: %v", op.Find(promNodeRestarts, labels(names.MetricLabelNamespace, ns)))
	require.GreaterOrEqual(t, op.Sum(promNodeRestarts, start), float64(parRestarts), "restarts counted for a failed start")
}

// TestReplicaOOMOnCluster (design section 8, "Proven on a cluster"): the
// only replica of poison -grow with a 64 Mi memory limit and maxRestarts 1
// is killed for its memory on the poisoned batch: the container is gone with
// its shim, so the charge arrives through the operator's report of the
// pod's death. The run fails naming the batch after exactly 2 failures, and
// both failure records are the report's.
func TestReplicaOOMOnCluster(t *testing.T) {
	sc := newScraper(t)
	line, off := poisonLineAt(exactSize, exactAt)
	ns := newNamespace(t)
	node := parNode(&v1.Parallel{MaxReplicas: 1, BatchBytes: qty("64Ki"), ScaleAtBacklog: qty("1Mi")}, "poison", "-line", line, "-grow")
	mem := corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")}
	node.Resources = corev1.ResourceRequirements{Requests: mem, Limits: mem}
	run := startRun(t, ns, "oom", chain(nil, parGen(exactSize, 0), node), "", restarts(1))
	rec := recordPods(t, run)
	r := waitFinished(t, run, 5*time.Minute)
	waitNoPodRunning(t, run, 2*time.Minute)
	pods, _ := rec.stopReplicas(parID)
	t.Logf("run failed: %s", r.Status.Message)
	recs := requireFailedExactly(t, run, r, off, 2)
	for _, f := range recs {
		require.True(t, f.Pod, "a failure record not written for the operator's report: %+v", f)
		require.Equal(t, 137, f.ExitCode, "a failure record not of the killed container: %+v", f)
	}
	// Each replica's container was killed by SIGKILL (137). The runtime
	// does not always report OOMKilled for a container killed as a whole
	// group at its memory limit: it sometimes says Error, and the
	// operator's reason is then exit, not oom. Either is accepted; the
	// reasons seen are logged.
	killed, oom := 0, 0
	for _, name := range slices.Sorted(maps.Keys(pods)) {
		for _, cs := range pods[name].Status.ContainerStatuses {
			if cs.Name == names.NodeContainer && cs.State.Terminated != nil {
				t.Logf("%s: exit %d reason %q", name, cs.State.Terminated.ExitCode, cs.State.Terminated.Reason)
				if cs.State.Terminated.ExitCode == 137 {
					killed++
				}
				if cs.State.Terminated.Reason == "OOMKilled" {
					oom++
				}
			}
		}
	}
	t.Logf("%d of the replica pods were reported OOMKilled", oom)
	require.GreaterOrEqual(t, killed, 2, "replica pods killed by SIGKILL")
	op := sc.operator(t)
	t.Logf("restarts: %v", op.Find(promNodeRestarts, labels(names.MetricLabelNamespace, ns)))
	charged := labels(names.MetricLabelNamespace, ns, "node", parID, "counted", "false")
	require.GreaterOrEqual(t, op.Sum(promNodeRestarts, with(charged, "reason", "oom"))+op.Sum(promNodeRestarts, with(charged, "reason", "exit")),
		float64(1), "restarts charged to the batch")
}

// leftOpenWithin is how soon after its container was seen running a
// replica fails a batch whose program left its output open: the shim's
// start, its 5 s pipe grace and the failure record's write.
const leftOpenWithin = 10 * time.Second

// TestOutputLeftOpenOnCluster (done criterion 10): a parallel node whose
// program reads its batch and exits 0 leaving a child that holds its stdout
// and stderr fails its batch, within 10 s of the replica's start, with a
// message saying it left its output open; with maxRestarts 0 that fails the
// run. The time is measured by this process's clock, from when the
// replica's container is first seen running to when the batch's failure
// record is first seen in the store, both polled: neither the node's clock
// nor the pod's log (which a finished replica may no longer have, and which
// the kind node cannot always follow) is needed. (The replica then waits
// for a batch the coordinator no longer leases until the operator stops
// it, so its container's end is not the failure's time.)
func TestOutputLeftOpenOnCluster(t *testing.T) {
	ns := newNamespace(t)
	const size = 100 * parLine
	p := &v1.Parallel{MaxReplicas: 1, BatchBytes: qty("1Mi")}
	run := startRun(t, ns, "left-open", chain(nil, parGen(size, 0),
		parNode(p, "sh", "-c", "cat >/dev/null; exec orphan -hold 1h")), "", restarts(0))
	rec := recordPods(t, run)
	var replica corev1.Pod
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if live := liveReplicas(t, run); len(live) > 0 && containerRunning(&live[0]) {
			replica = live[0]
			break
		}
		require.True(t, time.Now().Before(deadline), "par's replica does not run after 2 minutes")
		time.Sleep(100 * time.Millisecond)
	}
	seen := time.Now()
	var failed time.Time
	for failed.IsZero() {
		if st := batchState(t, run, parID); len(st.Failures[0]) > 0 {
			failed = time.Now()
			break
		}
		require.Less(t, time.Since(seen), time.Minute, "no failure record of the batch a minute after %s ran", replica.Name)
		time.Sleep(250 * time.Millisecond)
	}
	t.Logf("%s: seen running, its batch's failure record seen %v later", replica.Name, failed.Sub(seen).Round(time.Millisecond))
	require.Less(t, failed.Sub(seen), leftOpenWithin, "%s's batch failed too late", replica.Name)

	r := waitFinished(t, run, 3*time.Minute)
	waitNoPodRunning(t, run, 2*time.Minute)
	pods, _ := rec.stopReplicas(parID)
	t.Logf("run failed: %s", r.Status.Message)
	requireFailedExactly(t, run, r, 0, 1)
	require.Contains(t, r.Status.Message, "left its output open")
	require.Equal(t, []string{replica.Name}, slices.Sorted(maps.Keys(pods)), "replica pods")
}

// containerRunning reports whether p's node container runs.
func containerRunning(p *corev1.Pod) bool {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == names.NodeContainer {
			return cs.State.Running != nil
		}
	}
	return false
}

// zombieBatches is how many batches the replica of TestNoZombiesOnCluster
// commits before its processes are looked at.
const zombieBatches = 50

// TestNoZombiesOnCluster (ruling P16; done criterion 10, "a killed
// program's children are gone"): the only replica of a batch-mode node
// whose program leaves a sleeping child behind in every batch (orphan, its
// output sent elsewhere) commits 50 batches in one pod. Each batch's end
// kills the program's process group, which kills the child; the child,
// reparented to the shim (PID 1 of the container), is reaped. The pod then
// has no zombie and no more than two orphans' children, though a look
// during the batches sees one (each batch takes a second, so a look finds
// the current batch's child).
func TestNoZombiesOnCluster(t *testing.T) {
	ns := newNamespace(t)
	const size = 4000 * parLine
	p := &v1.Parallel{MaxReplicas: 1, BatchBytes: qty("4Ki"), ScaleAtBacklog: qty("1Mi")}
	run := startRun(t, ns, "zombies", chain(nil, parGen(size, 60*time.Second),
		parNode(p, "sh", "-c", "orphan -hold 1h >/dev/null 2>&1; sleep 1; exec cat"),
		sink("cat", testprogs, v1.RecoveryReplay, "cat")), "", nil)
	rec := recordPods(t, run)
	var pod corev1.Pod
	r := waitRun(t, run, 4*time.Minute, fmt.Sprintf("%d committed batches", zombieBatches), func(r *v1.Run) bool {
		n := nodeOf(r, parID)
		live := liveReplicas(t, run)
		if n == nil || n.Batches == nil || n.Batches.Committed < zombieBatches || len(live) != 1 {
			return false
		}
		pod = live[0]
		return true
	})
	require.False(t, terminal(r), "the run ended before its processes were looked at")
	require.Equal(t, 1, podAttempt(&pod), "the replica was replaced")
	t.Logf("%s: %d batches committed", pod.Name, nodeOf(r, parID).Batches.Committed)

	// A zombie of a group killed at a batch's end lives until the shim's
	// next reaping tick: one seen in two looks two seconds apart is not
	// being reaped.
	var looks []map[int]proc
	sawOrphan := false
	for i := 0; i < 10 && (i < 3 || !sawOrphan); i++ {
		if i > 0 {
			time.Sleep(time.Second)
		}
		ps := processes(t, &pod)
		looks = append(looks, ps)
		orphans := 0
		for _, p := range ps {
			if p.comm == "orphan" && p.state != "Z" {
				orphans++
			}
		}
		t.Logf("look %d at %s: %d orphans' children; %v", i, pod.Name, orphans, ps)
		require.LessOrEqual(t, orphans, 2, "orphans' children alive after %d batches: killed groups' children outlive them", zombieBatches)
		sawOrphan = sawOrphan || orphans > 0
	}
	for i := 2; i < len(looks); i++ {
		for pid, p := range looks[i] {
			if p.state == "Z" && looks[i-2][pid].state == "Z" {
				t.Errorf("process %d (%s) is a zombie in two looks 2 s apart", pid, p.comm)
			}
		}
	}
	require.True(t, sawOrphan, "no look saw an orphan's child: the program left none, and the test proves nothing")

	r = waitFinished(t, run, 4*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	in := GenLines(size, parSeed, parLine)
	requireSameBytes(t, in, streamBytes(t, run, "cat", out), "cat's stream")
	// Finished replica pods of a done node are pruned: the watch kept them.
	pods, _ := rec.stopReplicas(parID)
	require.Len(t, pods, 1, "replica pods: %v", slices.Sorted(maps.Keys(pods)))
}

// proc is a process as /proc/<pid>/stat shows it.
type proc struct{ comm, state string }

// processes lists the processes of pod's first container, read from
// /proc/<pid>/stat with the shell of the test programs' image.
func processes(t *testing.T, pod *corev1.Pod) map[int]proc {
	t.Helper()
	text := execIn(t, pod, `for f in /proc/[0-9]*/stat; do cat "$f" 2>/dev/null; echo; done; true`)
	out := map[int]proc{}
	for _, line := range strings.Split(text, "\n") {
		// pid (comm) state ...; comm may hold spaces and parentheses.
		open, closing := strings.IndexByte(line, '('), strings.LastIndexByte(line, ')')
		if open <= 0 || closing < open {
			continue
		}
		pid, err := strconv.Atoi(strings.TrimSpace(line[:open]))
		rest := strings.Fields(line[closing+1:])
		if err != nil || len(rest) == 0 {
			continue
		}
		out[pid] = proc{comm: line[open+1 : closing], state: rest[0]}
	}
	require.NotEmpty(t, out, "no process listed in %s: %q", pod.Name, text)
	return out
}

// Stopping replicas.

const (
	// stopRounds deletions of every live replica, stopEvery apart: twice
	// a minute for three minutes.
	stopRounds = 6
	stopEvery  = 30 * time.Second
	// stopDrain is the node's drainSeconds: far below a batch's time
	// (stopRecord × 655 records of a 64 KiB batch, about 13 s), so that
	// a stopped replica gives its batch back.
	stopDrain  = 3
	stopRecord = 20 * time.Millisecond
	// lapseWait is how long after the last deleted replica ended the
	// lapsed leases are read: a lease that its replica neither committed
	// nor gave back would lapse at the overlay's batch lease grace (10 s)
	// after the session ended, and is counted by then, give or take one
	// --batch-refresh (15 s).
	lapseWait = 10*time.Second + 15*time.Second
)

// podRecorder keeps the newest state of every pod of a run, from a watch of
// the run's pods: a deleted pod's last state is the one its deletion event
// carries. It stops at t's cleanup if stop was not called.
type podRecorder struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	last    map[string]*corev1.Pod
	deleted map[string]bool
	// started is when this process first saw each pod's node container
	// started (running, or already ended), by its own clock: a replacement
	// is timed against the test's deletion without comparing clocks.
	started map[string]time.Time
}

func recordPods(t *testing.T, run *v1.Run) *podRecorder {
	t.Helper()
	wctx, cancel := context.WithCancel(context.Background())
	rec := &podRecorder{cancel: cancel, done: make(chan struct{}), last: map[string]*corev1.Pod{}, deleted: map[string]bool{},
		started: map[string]time.Time{}}
	t.Cleanup(func() {
		cancel()
		<-rec.done
	})
	go func() {
		defer close(rec.done)
		for wctx.Err() == nil {
			wt, err := cluster.c.Watch(wctx, &corev1.PodList{}, client.InNamespace(run.Namespace),
				client.MatchingLabels{names.LabelRunUID: string(run.UID)})
			if err != nil {
				time.Sleep(time.Second)
				continue
			}
			for ev := range wt.ResultChan() {
				p, ok := ev.Object.(*corev1.Pod)
				if !ok {
					continue
				}
				rec.mu.Lock()
				rec.last[p.Name] = p
				if _, seen := rec.started[p.Name]; !seen && nodeStarted(p) {
					rec.started[p.Name] = time.Now()
				}
				if ev.Type == watch.Deleted {
					rec.deleted[p.Name] = true
				}
				rec.mu.Unlock()
			}
			wt.Stop()
		}
	}()
	return rec
}

// ended reports whether the recorder has seen the node container of every
// pod in podNames end; when podNames is nil, of every pod it has seen whose
// node container started (one deleted before it started never ends).
func (rec *podRecorder) ended(podNames []string) bool {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if podNames == nil {
		for n, p := range rec.last {
			if nodeStarted(p) {
				podNames = append(podNames, n)
			}
		}
	}
	for _, n := range podNames {
		p := rec.last[n]
		if p == nil || !terminatedNode(p) {
			return false
		}
	}
	return true
}

// nodeStarted reports whether p's node container has run or runs.
func nodeStarted(p *corev1.Pod) bool {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == names.NodeContainer {
			return cs.State.Running != nil || cs.State.Terminated != nil
		}
	}
	return false
}

// stopReplicas is stop for the replica pods of node only.
func (rec *podRecorder) stopReplicas(node string) (map[string]*corev1.Pod, map[string]bool) {
	all, deleted := rec.stop()
	out := map[string]*corev1.Pod{}
	for name, p := range all {
		if p.Labels[names.LabelNode] == node && podSlot(p) >= 0 {
			out[name] = p
		}
	}
	return out, deleted
}

// stop ends the watch and returns the newest state of every pod seen, and
// which of them were deleted.
func (rec *podRecorder) stop() (map[string]*corev1.Pod, map[string]bool) {
	rec.cancel()
	<-rec.done
	return rec.last, rec.deleted
}

// startedAt is, after stop, when the recorder first saw each pod's node
// container started, by this process's clock.
func (rec *podRecorder) startedAt() map[string]time.Time {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return maps.Clone(rec.started)
}

// TestStopNeverSIGKILL (done criterion 10): every live replica of a busy
// worker node with drainSeconds 3 is deleted (gracefully) twice a minute
// for three minutes, and then the run is cancelled. No replica's container
// ends by SIGKILL (exit code 137, or a signal 9), the coordinators' count of
// batches given back grew, and their count of leases lapsed did not.
func TestStopNeverSIGKILL(t *testing.T) {
	sc := newScraper(t)
	ns := newNamespace(t)
	const size = (4 << 20) / parLine * parLine
	drain := int32(stopDrain)
	p := &v1.Parallel{MaxReplicas: 4, BatchBytes: qty("64Ki"), ScaleAtBacklog: qty("64Ki"), Process: v1.ProcessWorker, DrainSeconds: &drain}
	run := startRun(t, ns, "stop", chain(nil, parGen(size, 0),
		parNode(p, "worker", "-calls", "/tmp/calls", "-per-record", stopRecord.String())), "", nil)
	rec := recordPods(t, run)
	waitRun(t, run, 3*time.Minute, "four busy replicas", func(r *v1.Run) bool {
		live := liveReplicas(t, run)
		return len(live) == 4 && allBusy(r, len(live))
	})
	node := labels(names.MetricLabelNamespace, ns, "node", parID)
	before := sc.coordinator(t)
	givenBack0, lapsed0 := before.Sum(promBatchesGivenBack, node), before.Sum(promLeasesLapsed, node)
	t.Logf("before: given back %v, lapsed %v", givenBack0, lapsed0)

	start := time.Now()
	deletedPods := 0
	var lastVictims []string
	for round := range stopRounds {
		time.Sleep(time.Until(start.Add(time.Duration(round) * stopEvery)))
		r := getRun(t, run)
		require.False(t, terminal(r), "the run ended in round %d: %s", round, summary(r))
		live := liveReplicas(t, run)
		var victims []string
		for _, p := range live {
			deletePod(t, ns, p.Name, false)
			victims = append(victims, p.Name)
		}
		deletedPods += len(victims)
		lastVictims = victims
		busy := int64(0)
		if n := nodeOf(r, parID); n != nil && n.Batches != nil {
			busy = n.Batches.Running
		}
		t.Logf("round %d at %v: deleted %v (status: %d batches running)", round, time.Since(start).Round(time.Second), victims, busy)
	}
	waitFor(t, time.Duration(stopDrain+names.DrainMarginSeconds)*time.Second+time.Minute,
		"every deleted replica to end", func() bool { return rec.ended(lastVictims) })
	time.Sleep(lapseWait)
	require.False(t, terminal(getRun(t, run)), "the run ended before the metrics were read")
	after := sc.coordinator(t)
	givenBack, lapsed := after.Sum(promBatchesGivenBack, node), after.Sum(promLeasesLapsed, node)
	t.Logf("after %d deletions: given back %v, lapsed %v; failures %v", deletedPods, givenBack, lapsed, after.Sum(promBatchFailures, node))

	cancel(t, run)
	waitFinished(t, run, 3*time.Minute)
	waitNoPodRunning(t, run, 2*time.Minute)
	waitFor(t, time.Minute, "the end of every replica pod to be recorded", func() bool { return rec.ended(nil) })
	pods, deleted := rec.stop()

	ended, killed := 0, []string{}
	var report bytes.Buffer
	for _, name := range slices.Sorted(maps.Keys(pods)) {
		p := pods[name]
		if podSlot(p) < 0 {
			continue
		}
		var ts *corev1.ContainerStateTerminated
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name == names.NodeContainer {
				ts = cs.State.Terminated
			}
		}
		if ts == nil {
			require.False(t, deleted[name], "replica pod %s was deleted without a final state of its container", name)
			continue
		}
		ended++
		fmt.Fprintf(&report, "\n  %s: exit %d signal %d reason %q deleted %v", name, ts.ExitCode, ts.Signal, ts.Reason, deleted[name])
		if ts.ExitCode == 137 || ts.Signal == 9 {
			killed = append(killed, name)
		}
	}
	t.Logf("replica pods that ended (%d):%s", ended, report.String())
	require.GreaterOrEqual(t, ended, deletedPods, "replica pods seen ending")
	require.Empty(t, killed, "replica pods killed by SIGKILL")
	require.Greater(t, givenBack, givenBack0, "batches given back")
	require.Equal(t, lapsed0, lapsed, "leases lapsed")
}

// ptrValue is *p, or the zero value when p is nil.
func ptrValue[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}
