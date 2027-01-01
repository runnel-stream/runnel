//go:build kind

package kind

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/progs/soak"
)

// Retention, cleanup of dead epochs and old checkpoints, on the cluster.
// The overlay gives the coordinators a fast sweep every 5 s, a slow one
// every 20 s, a due time 30 s after an adoption, cleanup and trimming
// every 5 s and a 10 s trim settle period (overlay/kustomization.yaml).

const (
	// retentionSweep, retentionAdopt and retentionDefault are the
	// overlay's --retention-sweep, --retention-adopt and
	// --retention-default; trimInterval and trimSettle its --trim-interval
	// and --trim-settle.
	retentionSweep   = 5 * time.Second
	retentionAdopt   = 20 * time.Second
	retentionDefault = 30 * time.Second
	trimInterval     = 5 * time.Second
	trimSettle       = 10 * time.Second
	// absentGap is the product's least time between the two fast passes
	// that must both find a due run's Run absent (coord.minAbsentGap: the
	// sweep interval, at least a minute).
	absentGap = time.Minute
	// idleEvict is the overlay's --idle-evict; idleSweep the coordinator's
	// idle check interval for it (a tenth of it, at least a second).
	idleEvict = 90 * time.Second
	idleSweep = idleEvict / 10
	// operatorBackoffMax is the overlay's --backoff-max of the operator.
	operatorBackoffMax = 2 * time.Second
	// finalReadBound is the operator's own (internal/operator): how long
	// after a run's end its release waits for a last reading of its
	// progress while no coordinator answers.
	finalReadBound = 30 * time.Second
)

// withRetention is spec with retention afterEnd and trimConsumed.
func withRetention(spec v1.PipelineSpec, afterEnd time.Duration, trim bool) v1.PipelineSpec {
	spec.Retention = &v1.Retention{AfterEnd: &metav1.Duration{Duration: afterEnd}, TrimConsumed: trim}
	return spec
}

// endedKeys lists the ended objects of run uid in ns.
func endedKeys(t *testing.T, ns string, uid string) []string {
	t.Helper()
	var keys []string
	withStore(t, func(s *objstore.S3) error {
		keys = keys[:0]
		objs, err := s.List(context.Background(), coord.EndedPrefix(keyPrefix, ns))
		if err != nil {
			return err
		}
		for _, o := range objs {
			if kns, _, kuid, ok := coord.ParseEndedKey(keyPrefix, o.Key); ok && kns == ns && kuid == uid {
				keys = append(keys, o.Key)
			}
		}
		return nil
	})
	return keys
}

// runObjects is the number of objects under run's prefix.
func runObjects(t *testing.T, run *v1.Run) int {
	t.Helper()
	_, n := storedBytes(t, objectPrefix(run.Namespace, string(run.UID)))
	return n
}

// waitRunGone waits until run's prefix holds no object and no ended object
// names it, and returns how long that took.
func waitRunGone(t *testing.T, run *v1.Run, timeout time.Duration) time.Duration {
	t.Helper()
	began := time.Now()
	waitFor(t, timeout, fmt.Sprintf("the objects of run %s/%s to be deleted", run.Namespace, run.Name), func() bool {
		return runObjects(t, run) == 0 && len(endedKeys(t, run.Namespace, string(run.UID))) == 0
	})
	return time.Since(began)
}

// coordinatorLogs is every line the coordinator pods (ready or not) logged
// in the last since.
func coordinatorLogs(t *testing.T, since time.Duration) []string {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(names.SystemNamespace),
		client.MatchingLabels{appLabel: coordinatorApp}))
	var lines []string
	for _, p := range pods.Items {
		out, err := cluster.kubectlOutput("-n", names.SystemNamespace, "logs", p.Name, "--since", since.String())
		if err != nil {
			continue // a pod starting or gone
		}
		for _, l := range strings.Split(out, "\n") {
			if l != "" {
				lines = append(lines, p.Name+": "+l)
			}
		}
	}
	return lines
}

// waitCoordinatorLog waits until a coordinator pod has logged a line
// holding every one of want, and returns it.
func waitCoordinatorLog(t *testing.T, timeout time.Duration, want ...string) string {
	t.Helper()
	var found string
	waitFor(t, timeout, fmt.Sprintf("a coordinator to log %q", want), func() bool {
		for _, l := range coordinatorLogs(t, 15*time.Minute) {
			ok := true
			for _, w := range want {
				ok = ok && strings.Contains(l, w)
			}
			if ok {
				found = l
				return true
			}
		}
		return false
	})
	t.Logf("logged: %s", found)
	return found
}

// coordapiPath is the operator API's route of one run (coordapi.runPath,
// which is not exported).
func coordapiPath(ns, uid string) string {
	return "/v1/namespaces/" + ns + "/runs/" + uid
}

// forgeRelease sends the coordinator that owns run a release whose body
// claims phase Succeeded and a due time of now, with the operator's
// credentials (a token of its service account for the coordinator's
// audience), as the operator would for an ended run. Each coordinator pod
// is tried in turn through a port-forward to its API port; one that does
// not own the run answers 307. It returns the owner's pod name.
func forgeRelease(t *testing.T, run *v1.Run) string {
	t.Helper()
	token := tokenFor(t, names.SystemNamespace, names.OperatorName, names.TokenAudience)
	now := time.Now().UTC()
	body, err := json.Marshal(&coord.Ended{Run: run.Name, Phase: names.PhaseSucceeded, EndedAt: now, DeleteAfter: now, Explicit: true})
	require.NoError(t, err)
	pods := readySystemPods(t, coordinatorApp)
	for i := range pods {
		api := newReadAPIFor(t, &pods[i])
		status, h, out := api.send(t, http.MethodDelete, token, coordapiPath(run.Namespace, string(run.UID)), body)
		t.Logf("forged release of %s/%s at %s: %d %s %q", run.Namespace, run.Name, pods[i].Name, status, h.Get("Location"), out)
		if status == http.StatusTemporaryRedirect {
			continue
		}
		require.Equal(t, http.StatusNoContent, status, "forged release: %s", out)
		return pods[i].Name
	}
	t.Fatalf("no coordinator pod accepted the release of %s/%s", run.Namespace, run.Name)
	return ""
}

// runOwner asks each ready coordinator pod's API for run (GET of the
// operator's route, with the operator's credentials): the owner answers 200
// when it holds the run in memory and 404 when it does not; the others 307.
// It returns the owner's pod name ("" when no pod claimed it, which a
// membership change in between can cause) and whether it holds the run.
func runOwner(t *testing.T, run *v1.Run) (owner string, held bool) {
	t.Helper()
	token := tokenFor(t, names.SystemNamespace, names.OperatorName, names.TokenAudience)
	pods := readySystemPods(t, coordinatorApp)
	for i := range pods {
		api, stop := openReadAPI(t, &pods[i])
		status, _, _ := api.send(t, http.MethodGet, token, coordapiPath(run.Namespace, string(run.UID)), nil)
		stop()
		switch status {
		case http.StatusOK:
			return pods[i].Name, true
		case http.StatusNotFound:
			return pods[i].Name, false
		}
	}
	return "", false
}

// logPod is the pod name a line of coordinatorLogs starts with.
func logPod(line string) string {
	pod, _, _ := strings.Cut(line, ": ")
	return pod
}

// coordinatorLogLine is the first line of the coordinators' logs of the
// last since that holds want, "" when none does.
func coordinatorLogLine(t *testing.T, since time.Duration, want string) string {
	t.Helper()
	for _, l := range coordinatorLogs(t, since) {
		if strings.Contains(l, want) {
			return l
		}
	}
	return ""
}

// endedRunPod creates a pod in run's namespace that carries the identity
// of node's attempt of run (its labels and a controller reference to the
// Run), with a token of audience runnel-coordinator and the CA bundle, as
// that node's pod had. It is labelled once it runs, as TestIsolation's
// forged pod is (the operator would not start it otherwise).
func endedRunPod(t *testing.T, run *v1.Run, node string, attempt int) *corev1.Pod {
	t.Helper()
	pod := toolPod(t, run.Namespace, "ended-"+node, true)
	orig := pod.DeepCopy()
	pod.Labels = map[string]string{
		names.LabelRun:     run.Name,
		names.LabelRunUID:  string(run.UID),
		names.LabelNode:    node,
		names.LabelAttempt: strconv.Itoa(attempt),
	}
	pod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: v1.GroupVersion.String(), Kind: "Run", Name: run.Name, UID: run.UID, Controller: ptr(true),
	}}
	require.NoError(t, cluster.c.Patch(ctx(t), pod, client.MergeFrom(orig)))
	return pod
}

// lastStatusWrite is when r's status was last written, by the API server's
// clock (its managed fields; second resolution): the operator's release is
// recorded by a status write, so it was decided no later than this.
func lastStatusWrite(t *testing.T, r *v1.Run) time.Time {
	t.Helper()
	var last time.Time
	for _, f := range r.ManagedFields {
		if f.Subresource == "status" && f.Time != nil && f.Time.After(last) {
			last = f.Time.Time
		}
	}
	require.False(t, last.IsZero(), "run %s/%s has no status write in its managed fields", r.Namespace, r.Name)
	return last
}

// requireDueAfterRelease requires r's status.retention.deleteAfter to follow
// ruling P27 for afterEnd: at or after completionTime + afterEnd, and no
// later than the operator's first release (at the latest the last status
// write) + afterEnd, plus the second the operator rounds up to. Every time
// compared is the cluster's (the operator's and the API server's clocks).
func requireDueAfterRelease(t *testing.T, r *v1.Run, afterEnd time.Duration) {
	t.Helper()
	require.NotNil(t, r.Status.CompletionTime)
	require.NotNil(t, r.Status.Retention)
	require.NotNil(t, r.Status.Retention.DeleteAfter)
	da, done := r.Status.Retention.DeleteAfter.Time, r.Status.CompletionTime.Time
	written := lastStatusWrite(t, r)
	require.False(t, da.Before(done.Add(afterEnd)), "deleteAfter %v before completion %v + afterEnd %v", da, done, afterEnd)
	require.False(t, da.After(written.Add(afterEnd+time.Second)), "deleteAfter %v after the release (status written %v) + afterEnd %v", da, written, afterEnd)
}

// requireReleased waits until the operator has released r and recorded
// its due time, and returns the run.
func requireReleased(t *testing.T, run *v1.Run, timeout time.Duration) *v1.Run {
	t.Helper()
	return waitRun(t, run, timeout, "the release and status.retention.deleteAfter", func(r *v1.Run) bool {
		return r.Status.CoordinatorReleased && r.Status.Retention != nil && r.Status.Retention.DeleteAfter != nil
	})
}

// TestRetentionOnCluster (design done criterion 4).
//
//   - A finished run with afterEnd 0 has no object left after a sweep, its
//     status.retention.deleteAfter is the time of its first release (ruling
//     P27: between its completion and the release's status write), and the read API
//     answers 404 for it. A pod with the identity of one of its nodes that
//     says HELLO afterwards is refused (ERROR{auth}) and writes nothing.
//   - A release forged for a Running run (with the operator's credentials)
//     deletes nothing: the sweep refuses it, logs and counts the refusal,
//     and the run completes with its output intact.
//   - A Run deleted while it ran, with the coordinators up ("deleted,
//     coordinators up"): its data is still there right after, and the slow
//     sweep files it as kept (no Run: its data stays with its run
//     history), and nothing deletes it. Which replica files it depends on
//     the membership: the namespace's sweeper (hash of the namespace) may
//     be the replica that holds the run (hash of the run), which files it
//     only once the run has been evicted as idle (--idle-evict, 90 s in the
//     overlay; the sweeps of a process skip a run it holds), or the other
//     replica, which files it while the holder still has it in memory (the
//     memory check is per process). The subtest records which branch
//     happened.
//   - A Run deleted while it ran and a finished run whose release never
//     reached a coordinator, with the operator and the coordinators down
//     across the end ("unreported"): once the coordinators are back the
//     slow sweep files the finished run, whose spec sets afterEnd 0, for
//     deletion and the fast one deletes it; the deleted run (its history
//     finalizer dropped by the test, as no operator runs) is filed as kept.
//     The operator repeats a failed release until it succeeds, so a run is
//     left unreported only while the operator is away too: the operator is
//     scaled to 0 while the run ends, the coordinator too, the operator
//     comes back alone to store the terminal phase (its release fails) and
//     goes again, and only then does the coordinator come back.
func TestRetentionOnCluster(t *testing.T) {
	sc := newScraper(t)
	ns := newNamespace(t)
	streamReader(t, ns, "reader", true)
	token := tokenFor(t, ns, "reader", names.TokenAudience)

	// "deleted, coordinators up" begins here and is checked after the two
	// subtests below, which run meanwhile; "unreported" scales the
	// coordinators to 0, so it comes last.
	up := startRun(t, ns, "deleted-up", tickCat(5000, 50*time.Millisecond), "", nil)
	waitLivePod(t, up, "cat", 1, 2*time.Minute)
	requireProgress(t, up)
	holder, held := runOwner(t, up)
	require.True(t, held, "no coordinator holds run %s (owner %q)", up.Name, holder)
	deleteRun(t, up)
	waitFor(t, 2*time.Minute, "the deleted Run and its pods to go", func() bool {
		var r v1.Run
		err := cluster.c.Get(ctx(t), client.ObjectKeyFromObject(up), &r)
		return apierrors.IsNotFound(err) && len(runPods(t, up)) == 0
	})
	upGone := time.Now()
	upObjects := runObjects(t, up)
	require.NotZero(t, upObjects, "the deleted run's data is gone at once")
	t.Logf("deleted run %s while running; held by %s; its pods gone; %d objects left", up.Name, holder, upObjects)

	t.Run("finished", func(t *testing.T) {
		run := startRun(t, ns, "finished", withRetention(seqTrCat(20000), 0, false), "", nil)
		r := waitFinished(t, run, 5*time.Minute)
		requirePhase(t, v1.RunSucceeded, r)
		r = requireReleased(t, run, 2*time.Minute)
		// Due afterEnd (0) after the operator's first release (ruling P27),
		// which follows the completion by the operator's own latency.
		requireDueAfterRelease(t, r, 0)
		// One fast pass after the ended object is written, one more for a
		// pass that listed just before it, and one for the deletions.
		took := waitRunGone(t, run, 3*retentionSweep)
		t.Logf("objects deleted %v after the release was recorded", took.Round(time.Second))
		waitCoordinatorLog(t, 30*time.Second, "retention: deleted the objects of run "+ns+"/"+string(run.UID))

		status, body := readStreamAPI(t, token, ns, run.Name, "cat", pipeline.DefaultPort)
		require.Equal(t, http.StatusNotFound, status, "read API after the deletion: %.200q", body)
		status, _ = newReadAPI(t).listStreams(t, token, ns, run.Name)
		require.Equal(t, http.StatusNotFound, status, "read API /streams after the deletion")

		// A pod of the ended run says HELLO: refused by any replica at
		// authentication (the Run's terminal phase), nothing written.
		pod := endedRunPod(t, run, "cat", attempt(r, "cat"))
		got := probeFrom(t, pod, true)
		require.Equal(t, "error auth", got[len(got)-1], "answers %q", got)
		time.Sleep(2 * retentionSweep)
		require.Zero(t, runObjects(t, run), "objects under the ended run's prefix after its pod's HELLO")
		require.Empty(t, endedKeys(t, ns, string(run.UID)))
		// Not refused for its identity: the authenticator logs every
		// refusal of an identity, and the ended run's is not one.
		for _, l := range coordinatorLogs(t, time.Minute) {
			require.NotContains(t, l, "pod "+ns+"/"+pod.Name, "the pod's identity was refused")
		}
	})

	t.Run("forged release", func(t *testing.T) {
		const n = 600
		run := startRun(t, ns, "forged", withRetention(tickCat(n, 100*time.Millisecond), time.Hour, false), "", restarts(10))
		waitLivePod(t, run, "cat", 1, 2*time.Minute)
		requireProgress(t, run)
		refusedBefore := sc.coordinator(t).Sum("runnel_coordinator_retention_runs_total", labels("result", "refused"))
		owner := forgeRelease(t, run)
		t.Logf("owner %s", owner)
		require.NotEmpty(t, endedKeys(t, ns, string(run.UID)), "the forged release wrote no ended object")
		waitCoordinatorLog(t, 30*time.Second,
			"retention: not deleting run "+ns+"/"+string(run.UID)+": its Run is not in a terminal phase")
		waitFor(t, 30*time.Second, "the refusal to be counted", func() bool {
			return sc.coordinator(t).Sum("runnel_coordinator_retention_runs_total", labels("result", "refused")) > refusedBefore
		})
		// Dropped from memory and loaded again: its pods reconnect.
		requireProgress(t, run)
		require.NotZero(t, runObjects(t, run))

		r := waitFinished(t, run, 5*time.Minute)
		requirePhase(t, v1.RunSucceeded, r)
		r = requireReleased(t, run, 2*time.Minute)
		// The Run's record wins over the forged ended object's earlier
		// time: nothing is deleted before it.
		require.Greater(t, time.Until(r.Status.Retention.DeleteAfter.Time), 50*time.Minute)
		time.Sleep(3 * retentionSweep)
		want := lines(n)
		for _, node := range []string{"tick", "cat"} {
			requireSameBytes(t, want, streamBytes(t, run, node, pipeline.DefaultPort), node+"'s stream after the forged release")
		}
	})

	t.Run("deleted, coordinators up", func(t *testing.T) {
		// A Run deleted while it ran is released without an ended object,
		// and its data is kept with its run history (coord.sweepAdopt: no
		// Run, kept). The slower branch: the holder sweeps the namespace,
		// so nothing happens until the run is evicted as idle (idleEvict
		// after its last session, checked every idleSweep), then two slow
		// passes retentionAdopt apart file it as kept, plus one sweep
		// period of allowance for each sweep.
		within := idleEvict + idleSweep + 2*retentionAdopt + 3*retentionSweep
		waitFor(t, max(time.Until(upGone.Add(within)), 0)+pollEvery, "the deleted run to be filed as kept", func() bool {
			return keptRun(t, ns, string(up.UID))
		})
		took := time.Since(upGone)
		uid := string(up.UID)
		filed := coordinatorLogLine(t, 15*time.Minute, "retention: run "+ns+"/"+uid+" had no ended object; kept")
		require.NotEmpty(t, filed, "no coordinator logged keeping the deleted run")
		// Kept: a fast pass and a slow one later, its data is all there.
		time.Sleep(retentionAdopt + retentionSweep)
		require.Equal(t, upObjects, runObjects(t, up), "the deleted run's objects")
		require.Empty(t, coordinatorLogLine(t, 15*time.Minute, "retention: deleted the objects of run "+ns+"/"+uid),
			"a coordinator deleted the kept run")
		branch := "the holder sweeps the namespace: filed after its idle eviction"
		if logPod(filed) != holder {
			branch = "another replica sweeps the namespace: filed while the holder held the run"
		}
		t.Logf("deleted, coordinators up: filed as kept %v after its pods (bound %v); held by %s, filed by %s: %s",
			took.Round(time.Second), within, holder, logPod(filed), branch)
	})

	t.Run("unreported", func(t *testing.T) {
		restoreSystemScale(t)
		deleted := startRun(t, ns, "deleted", tickCat(5000, 50*time.Millisecond), "", nil)
		unrep := startRun(t, ns, "unreported", withRetention(tickCat(160, 250*time.Millisecond), 0, false), "", nil)
		waitLivePod(t, unrep, "tick", 1, 2*time.Minute)
		waitLivePod(t, unrep, "cat", 1, 2*time.Minute)
		waitLivePod(t, deleted, "cat", 1, 2*time.Minute)
		requireProgress(t, deleted)

		// The operator goes; the unreported run's pods go on and end.
		scaleSystem(t, operatorApp, 0)
		waitSystemGone(t, operatorApp, 2*time.Minute)
		deleteRun(t, deleted)
		// With the operator gone nobody writes the Run's final record and
		// drops its history finalizer: done here, as a person would.
		dropHistoryFinalizer(t, deleted)
		waitFor(t, 2*time.Minute, "the deleted run's Run and pods to go", func() bool {
			var r v1.Run
			err := cluster.c.Get(ctx(t), client.ObjectKeyFromObject(deleted), &r)
			return apierrors.IsNotFound(err) && len(runPods(t, deleted)) == 0
		})
		waitFor(t, 2*time.Minute, "the unreported run's pods to end", func() bool {
			pods := runPods(t, unrep)
			for i := range pods {
				if !podFinished(&pods[i]) {
					return false
				}
			}
			return len(pods) == 2
		})
		require.False(t, terminal(getRun(t, unrep)), "terminal without an operator")

		// The coordinator goes; the operator comes back alone, stores the
		// terminal phase, cannot release the run, and goes again.
		scaleSystem(t, coordinatorApp, 0)
		waitSystemGone(t, coordinatorApp, 2*time.Minute)
		scaleSystem(t, operatorApp, 1)
		waitSystemRollout(t, operatorApp)
		r := waitFinished(t, unrep, 2*time.Minute)
		requirePhase(t, v1.RunSucceeded, r)
		// With no coordinator to read the last progress from, the operator
		// holds the release for finalReadBound after the run's end; then it
		// records the due time and tries the release.
		waitRun(t, unrep, finalReadBound+30*time.Second, "status.retention.deleteAfter", func(r *v1.Run) bool {
			return r.Status.Retention != nil && r.Status.Retention.DeleteAfter != nil
		})
		// Long enough for that release, which follows at once, to fail.
		time.Sleep(2*operatorBackoffMax + time.Second)
		scaleSystem(t, operatorApp, 0)
		waitSystemGone(t, operatorApp, 2*time.Minute)
		r = getRun(t, unrep)
		require.False(t, r.Status.CoordinatorReleased, "released with no coordinator: %s", summary(r))
		// The due time is recorded before the first release call (ruling
		// P27), and kept by every later try.
		requireDueAfterRelease(t, r, 0)
		recorded := r.Status.Retention.DeleteAfter.Time
		require.NotZero(t, runObjects(t, unrep), "the unreported run left no objects")
		require.NotZero(t, runObjects(t, deleted), "the deleted run left no objects")
		require.Empty(t, endedKeys(t, ns, string(unrep.UID)))
		// The deleted run may be filed already: the replica that sweeps the
		// namespace need not be the one that held the run, and it adopts a
		// run whose Run is absent on two slow passes 20 s apart.
		deletedFiled := len(endedKeys(t, ns, string(deleted.UID))) > 0
		t.Logf("the deleted run filed before the coordinator went: %v", deletedFiled)

		// The coordinator comes back; the slow sweep files both runs: the
		// terminal Run whose spec sets afterEnd for deletion, which the fast
		// sweep does at its first due pass (adopted at the first slow pass,
		// due at its recorded deleteAfter, already past; retentionDefault
		// later for a Run without one); the absent one as kept, after two
		// slow passes retentionAdopt apart (its data stays with its run
		// history).
		scaleSystem(t, coordinatorApp, 2)
		waitSystemRollout(t, coordinatorApp)
		back := time.Now()
		unrepWithin := 2*retentionAdopt + retentionDefault + 3*retentionSweep
		deletedWithin := 3*retentionAdopt + 3*retentionSweep
		unrepGone, deletedKept := time.Duration(0), time.Duration(0)
		waitFor(t, max(unrepWithin, deletedWithin)+time.Minute, "the unreported run deleted and the deleted one kept", func() bool {
			if unrepGone == 0 && runObjects(t, unrep) == 0 && len(endedKeys(t, ns, string(unrep.UID))) == 0 {
				unrepGone = time.Since(back)
			}
			if deletedKept == 0 && keptRun(t, ns, string(deleted.UID)) {
				deletedKept = time.Since(back)
			}
			return unrepGone > 0 && deletedKept > 0
		})
		t.Logf("after the coordinator came back: the unreported run deleted after %v (bound %v), the deleted run kept after %v (bound %v)",
			unrepGone.Round(time.Second), unrepWithin, deletedKept.Round(time.Second), deletedWithin)
		require.LessOrEqual(t, unrepGone, unrepWithin+retentionSweep, "the unreported run")
		waitCoordinatorLog(t, 30*time.Second, "retention: run "+ns+"/"+string(unrep.UID)+" had no ended object; due")
		waitCoordinatorLog(t, 30*time.Second, "retention: deleted the objects of run "+ns+"/"+string(unrep.UID))
		if !deletedFiled {
			waitCoordinatorLog(t, 30*time.Second, "retention: run "+ns+"/"+string(deleted.UID)+" had no ended object; kept")
		}
		require.NotZero(t, runObjects(t, deleted), "the deleted run's objects are kept")
		// Still unreported: the slow sweep did it.
		require.False(t, getRun(t, unrep).Status.CoordinatorReleased)

		// The operator comes back and releases the run at last: its ended
		// object is written again and deleted at the next due pass.
		scaleSystem(t, operatorApp, 1)
		waitSystemRollout(t, operatorApp)
		r = requireReleased(t, unrep, 2*time.Minute)
		t.Logf("released at last; deleteAfter %v", r.Status.Retention.DeleteAfter)
		require.True(t, recorded.Equal(r.Status.Retention.DeleteAfter.Time), "the release names the deleteAfter recorded before its first try")
		// Due already: one fast pass after the ended object is written,
		// one more for a pass that listed just before it, and one for the
		// deletion, as for the finished run.
		waitRunGone(t, unrep, 3*retentionSweep)
	})
}

// keptRun reports whether run uid of ns is filed as kept: its ended object
// under coord.KeptHour, which no sweep deletes.
func keptRun(t *testing.T, ns, uid string) bool {
	t.Helper()
	return slices.Contains(endedKeys(t, ns, uid), coord.KeptKey(keyPrefix, ns, uid))
}

// dropHistoryFinalizer removes the operator's history finalizer from
// run, deleted while no operator runs to write its final record.
func dropHistoryFinalizer(t *testing.T, run *v1.Run) {
	t.Helper()
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var r v1.Run
		if err := cluster.c.Get(ctx(t), client.ObjectKeyFromObject(run), &r); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !slices.Contains(r.Finalizers, names.HistoryFinalizer) {
			return nil
		}
		r.Finalizers = slices.DeleteFunc(r.Finalizers, func(f string) bool { return f == names.HistoryFinalizer })
		return cluster.c.Update(ctx(t), &r)
	}))
}

// Cleanup of dead epochs and old checkpoints (design done criterion 5).

const (
	cleanupBytes = 320 << 20
	cleanupRate  = 4 << 20
	// cleanupCkpt is what soaksrc writes between two checkpoints: 2 s at
	// cleanupRate, longer than the coordinator's segment age (1 s), so that
	// output past a checkpoint is in whole segments when a pod is killed.
	cleanupCkpt  = 8 << 20
	cleanupKills = 10
	cleanupSeed  = 7
	cleanupKeep  = 3 * time.Minute
	// cleanupRunFor is how long each killed attempt runs at least before
	// its kill; a random part of one checkpoint interval (cleanupCkpt at
	// cleanupRate, 2 s) is added, so that the kills fall at every phase of
	// the checkpoint interval and some leave whole segments of output past
	// the last checkpoint (a fixed delay kills at the same phase every
	// time: in a first run each kill came 0.5 s after a checkpoint, before
	// the next segment was cut, and left no dead segment).
	cleanupRunFor = 5 * time.Second
)

// cleanupView is one look at the killed node's store: its stream's
// segments that are not in the stream's valid view, its checkpoints, and
// those below the one recovery would choose.
type cleanupView struct {
	outside     []string
	checkpoints int
	choice      uint64 // the chosen checkpoint's sequence number
	below       int
}

func lookCleanup(t *testing.T, run *v1.Run, node string) cleanupView {
	t.Helper()
	var v cleanupView
	withStore(t, func(s *objstore.S3) error {
		v = cleanupView{}
		bg := context.Background()
		objs, err := s.List(bg, stream.PortPrefix(keyPrefix, streamKey(run, node, pipeline.DefaultPort)))
		if err != nil {
			return err
		}
		ix, err := stream.BuildIndex(objs)
		if err != nil {
			return err
		}
		inView := map[string]bool{}
		for _, seg := range ix.Segments {
			inView[seg.Key] = true
		}
		for _, o := range objs {
			if _, _, ok := stream.ParseSegmentKey(o.Key); ok && !inView[o.Key] {
				v.outside = append(v.outside, o.Key)
			}
		}
		seqs, err := stream.ListCheckpoints(bg, s, keyPrefix, run.Namespace, string(run.UID), node)
		if err != nil {
			return err
		}
		startsAbove := func(_ string, epoch int) []uint64 {
			var out []uint64
			for e, at := range ix.EpochStart {
				if e > epoch {
					out = append(out, at)
				}
			}
			return out
		}
		ck, _, err := stream.LatestValidCheckpoint(bg, s, keyPrefix, run.Namespace, string(run.UID), node, 0, startsAbove)
		if err != nil {
			return err
		}
		v.checkpoints = len(seqs)
		if ck != nil {
			v.choice = ck.Seq
			for _, seq := range seqs {
				if seq < ck.Seq {
					v.below++
				}
			}
		}
		return nil
	})
	return v
}

// TestCleanupOnCluster (design done criterion 5): soaksrc, a checkpoint
// node with an output, writing to digest, is killed ten times, each time
// with output past its last checkpoint. While its last attempt runs, the
// store holds no segment of its stream outside the stream's valid view and
// at most stream.CheckpointsKept checkpoints below the one recovery would
// choose; the output is correct, and the coordinators counted deletions of
// both kinds.
func TestCleanupOnCluster(t *testing.T) {
	sc := newScraper(t)
	ns := newNamespace(t)
	deletedOf := func(reason string) float64 {
		return sc.coordinator(t).Sum("runnel_coordinator_deleted_objects_total", labels("reason", reason))
	}
	epochBefore, ckptBefore := deletedOf("epoch"), deletedOf("checkpoint")
	src := source("src", testprogs, v1.RecoveryCheckpoint, "soaksrc",
		"-bytes="+strconv.Itoa(cleanupBytes), "-seed="+strconv.Itoa(cleanupSeed),
		"-rate="+strconv.Itoa(cleanupRate), "-ckpt-bytes="+strconv.Itoa(cleanupCkpt))
	dst := sink("digest", testprogs, v1.RecoveryCheckpoint, "digest", "-ckpt-bytes="+strconv.Itoa(cleanupCkpt))
	// Kept for cleanupKeep after the end, long enough for the checks below,
	// then deleted: the runs of this test would otherwise fill the bucket.
	run := startRun(t, ns, "cleanup", withRetention(chain(nil, src, dst), cleanupKeep, false), "", restarts(30))
	rng := chaosRNG(t)
	phase := time.Duration(float64(cleanupCkpt) / float64(cleanupRate) * float64(time.Second))
	want := soak.Result(soak.Digest(cleanupSeed, cleanupBytes), cleanupBytes)

	for a := 1; a <= cleanupKills; a++ {
		pod := waitLivePod(t, run, "src", a, 2*time.Minute)
		time.Sleep(cleanupRunFor + time.Duration(rng.Int64N(int64(phase))))
		r := getRun(t, run)
		require.False(t, terminal(r), "the run ended before kill %d; raise cleanupBytes: %s", a, summary(r))
		deletePod(t, ns, pod.Name, true)
		t.Logf("kill %d: %s; released %d", a, pod.Name, released(r, "src"))
	}
	waitLivePod(t, run, "src", cleanupKills+1, 2*time.Minute)
	var v cleanupView
	// Between two cleanup passes (trimInterval) the node stores up to
	// perPass checkpoints more, so no look may see more than
	// CheckpointsKept + perPass below the choice; right after a pass at
	// most CheckpointsKept. The wait covers the settle period, two passes
	// and the first checkpoint of the attempt.
	ckptEvery := time.Duration(float64(cleanupCkpt) / float64(cleanupRate) * float64(time.Second))
	perPass := int((trimInterval + ckptEvery - 1) / ckptEvery)
	maxBelow := 0
	waitFor(t, trimSettle+2*trimInterval+ckptEvery, "no segment outside the view and at most 16 checkpoints below the choice", func() bool {
		require.False(t, terminal(getRun(t, run)), "the run ended before the check; raise cleanupBytes")
		v = lookCleanup(t, run, "src")
		maxBelow = max(maxBelow, v.below)
		t.Logf("src: %d segments outside the view, %d checkpoints, choice %d, %d below it", len(v.outside), v.checkpoints, v.choice, v.below)
		require.LessOrEqual(t, v.below, stream.CheckpointsKept+perPass, "checkpoints below the choice")
		return len(v.outside) == 0 && v.choice > 0 && v.below <= stream.CheckpointsKept
	})

	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	require.Equal(t, cleanupKills+1, attempt(r, "src"))
	v = lookCleanup(t, run, "src")
	t.Logf("at the end: %d segments outside the view, %d checkpoints, choice %d, %d below it", len(v.outside), v.checkpoints, v.choice, v.below)
	require.Empty(t, v.outside, "segments outside the valid view at the end")
	require.LessOrEqual(t, v.below, stream.CheckpointsKept+perPass, "checkpoints below the choice at the end (at most %d more than kept between passes)", perPass)
	require.Equal(t, want, string(streamBytes(t, run, "digest", pipeline.DefaultPort)), "digest's output")
	ixLen := streamLen(t, run, "src", pipeline.DefaultPort)
	require.Equal(t, uint64(cleanupBytes), ixLen)

	epochs, ckpts := deletedOf("epoch")-epochBefore, deletedOf("checkpoint")-ckptBefore
	t.Logf("deleted by the coordinators meanwhile: %v dead segments (epoch), %v checkpoints", epochs, ckpts)
	require.Positive(t, epochs, "no dead segment was deleted after %d kills", cleanupKills)
	require.Positive(t, ckpts, "no checkpoint was deleted")
}
