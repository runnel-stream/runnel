//go:build kind

package kind

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// Queues on the cluster (design section 15, done-criteria 1 to 9; the
// helpers are in queue.go). Sizes fit a shared 7 GB VM: one-node pipelines
// of the stand-in test/progs/item with small requests, and item counts
// from the environment with small defaults, smaller with -short.

// Environment overrides of the queue tests' sizes.
var (
	envQueueItems      = names.EnvPrefix + "KIND_QUEUE_ITEMS"       // TestQueueDrains
	envQueueChaosItems = names.EnvPrefix + "KIND_QUEUE_CHAOS_ITEMS" // TestQueueChaosOnCluster
	envQueuePushLines  = names.EnvPrefix + "KIND_QUEUE_PUSH_LINES"  // TestQueuePushNode
)

const (
	// drainBatch is the items of one push request of TestQueueDrains, so
	// that pushes per second is measured over several requests.
	drainBatch = 100
	// drainQuiet is how long the second push of TestQueueDrains is watched
	// for a Run it must not start.
	drainQuiet = 30 * time.Second
	// settleWatch is how long a test waits after the items it waited for
	// are final, so that the watch has polled the Runs' final views.
	settleWatch = 2 * time.Second
)

// drainTimeout bounds draining n stand-in items that exit at once.
func drainTimeout(n int) time.Duration { return 10*time.Minute + time.Duration(n)*2*time.Second }

// TestQueueDrains (done-criteria 1 and 2): n items pushed through the API
// by a service account bound to runnel-queue-pusher each start one Run, never
// more than maxConcurrent Runs at once without a final phase, and all end
// done; Stats, Queue.status and the Runs counted agree; the same list pushed
// again answers exists for every item and starts nothing. It logs the
// measurements docs/measurements quotes. The subtest "example" applies
// examples/queue as it is written.
func TestQueueDrains(t *testing.T) {
	t.Run("example", testQueueExample)

	n := countFromEnv(t, envQueueItems, 300, 60)
	maxConcurrent := int32(10)
	if n >= 1000 {
		maxConcurrent = 20
	}
	ns := newNamespace(t)
	createPipeline(t, ns, "item", itemPipeline())
	q := createQueue(t, ns, "drain", queueSpec("item", maxConcurrent))
	bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
	qc := newQueueConn(t, q, pusherAccount)
	w := watchQueue(t, q)

	items := make([]queue.PushItem, n)
	for i := range items {
		items[i] = queue.PushItem{Key: fmt.Sprintf("drain-%05d", i), Params: itemParams("ok", 0)}
	}
	began := time.Now()
	var firstAnswer time.Time
	var pushing time.Duration
	for start := 0; start < n; start += drainBatch {
		batch := items[start:min(start+drainBatch, n)]
		t0 := time.Now()
		res := qc.push(t, batch)
		pushing += time.Since(t0)
		if firstAnswer.IsZero() {
			firstAnswer = time.Now()
		}
		for i, r := range res {
			require.Equal(t, "created", r.Result, "first push of %s", batch[i].Key)
			require.Equal(t, queue.ItemID(batch[i].Key), r.ID, "id of %s", batch[i].Key)
		}
	}
	t.Logf("pushed %d items in %v of requests (%.0f items/s)", n, pushing.Round(time.Millisecond), float64(n)/pushing.Seconds())

	final := qc.waitFinal(t, n, drainTimeout(n))
	wall := time.Since(began)
	for id, it := range final {
		require.Equal(t, queue.StateDone, it.State, "item %s (key %s): %s", id, it.Key, it.Message)
	}
	time.Sleep(settleWatch)
	snap := w.snapshot()
	logWatch(t, snap)
	requireWatched(t, snap)
	requireSlots(t, snap, int(maxConcurrent))

	// Every item one Run UID, which succeeded: the Runs counted.
	succeeded := 0
	for id, runs := range snap.byItem() {
		var lines []string
		for _, r := range runs {
			lines = append(lines, runLine(&r))
		}
		require.Len(t, runs, 1, "Runs of item %s:\n%s", id, strings.Join(lines, "\n"))
		require.Equal(t, v1.RunSucceeded, runs[0].Status.Phase, lines[0])
		require.Equal(t, 1, runAttempt(&runs[0]), lines[0])
		succeeded++
	}
	require.Equal(t, n, succeeded, "items with a succeeded Run")
	waitCounts(t, qc, q, queue.Stats{Done: int64(n)})

	// The second push of the same list.
	seen := snap.runs // by UID
	res := qc.push(t, items)
	for i, r := range res {
		require.Equal(t, "exists", r.Result, "second push of %s", items[i].Key)
		require.Equal(t, queue.StateDone, r.State, "second push of %s", items[i].Key)
	}
	time.Sleep(drainQuiet)
	after := w.snapshot()
	requireWatched(t, after)
	for uid, r := range after.runs {
		_, old := seen[uid]
		require.True(t, old, "a Run UID appeared after the second push: %s", runLine(&r))
	}

	// Measurements.
	first := snap.firstCreated()
	t.Logf("measured: %d items, maxConcurrent %d, %v from the first push to all done, %.1f items/s drained, %.0f pushes/s, "+
		"%v from the first push answer to the first Run's creation (timestamps of 1 s)",
		n, maxConcurrent, wall.Round(time.Second), float64(n)/wall.Seconds(), float64(n)/pushing.Seconds(),
		first.Sub(firstAnswer.Truncate(time.Second)))
	if n <= 1000 {
		var sum time.Duration
		counted := 0
		for id := range final {
			v := qc.get(t, id)
			for _, e := range v.History {
				if e.Kind == queue.EventStarted && e.Attempt == 1 {
					sum += e.At.Sub(v.PushedAt)
					counted++
					break
				}
			}
		}
		if counted > 0 {
			t.Logf("measured: average delay from push to the first attempt's start (item history) %v over %d items",
				(sum / time.Duration(counted)).Round(time.Millisecond), counted)
		}
	}
	t.Logf("proved (Runs and pods polled every 500 ms, never blind for %v or more): %d items each had exactly one Run UID, which succeeded, and ended done; "+
		"never more than %d Runs holding a slot at once, nor more pods Pending or Running; Stats, Queue.status and the Runs agree; "+
		"a second push answered exists for all and no new Run UID appeared in %v", maxWatchGap, n, maxConcurrent, drainQuiet)
}

// testQueueExample applies examples/queue as written (the pipeline, the
// Queue and the items, keyed by their url as --key-field url does): each
// item runs once, at most two at a time, its params reach the Run, every
// item ends done, and the file pushed again answers exists for every item.
func testQueueExample(t *testing.T) {
	ns := newNamespace(t)
	dir := filepath.Join(cluster.root, "examples", "queue")
	var p v1.Pipeline
	readYAML(t, filepath.Join(dir, "pipeline.yaml"), &p)
	var eq v1.Queue
	readYAML(t, filepath.Join(dir, "queue.yaml"), &eq)
	createPipeline(t, ns, p.Name, p.Spec)
	q := createQueue(t, ns, eq.Name, eq.Spec)
	bindQueueRole(t, ns, adminAccount, names.QueueAdminRole)
	qc := newQueueConn(t, q, adminAccount)
	w := watchQueue(t, q)

	data, err := os.ReadFile(filepath.Join(dir, "items.jsonl"))
	require.NoError(t, err)
	var items []queue.PushItem
	for _, l := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		var v struct {
			URL string `json:"url"`
		}
		require.NoError(t, json.Unmarshal(l, &v), "line %q", l)
		require.NotEmpty(t, v.URL, "line %q", l)
		items = append(items, queue.PushItem{Key: v.URL, Params: json.RawMessage(bytes.Clone(l))})
	}
	for i, r := range qc.push(t, items) {
		require.Equal(t, "created", r.Result, items[i].Key)
	}
	final := qc.waitFinal(t, len(items), 6*time.Minute)
	for _, it := range final {
		require.Equal(t, queue.StateDone, it.State, "item %s: %s", it.Key, it.Message)
	}
	time.Sleep(settleWatch)
	snap := w.snapshot()
	require.NotNil(t, eq.Spec.MaxConcurrent)
	logWatch(t, snap)
	requireWatched(t, snap)
	requireSlots(t, snap, int(*eq.Spec.MaxConcurrent))
	byItem := snap.byItem()
	require.Len(t, byItem, len(items))
	for _, it := range items {
		runs := byItem[queue.ItemID(it.Key)]
		require.Len(t, runs, 1, it.Key)
		require.Equal(t, v1.RunSucceeded, runs[0].Status.Phase, runLine(&runs[0]))
		require.NotNil(t, runs[0].Spec.Params, runLine(&runs[0]))
		require.JSONEq(t, string(it.Params), string(runs[0].Spec.Params.Raw), runs[0].Name)
	}
	for i, r := range qc.push(t, items) {
		require.Equal(t, "exists", r.Result, items[i].Key)
	}
	t.Logf("proved: examples/queue runs as written: %d items, one Run UID each with the item as params, at most %d holding a slot at once (polled every 500 ms), all done, pushed again: all exist",
		len(items), *eq.Spec.MaxConcurrent)
}

// readYAML decodes the YAML file path into v.
func readYAML(t *testing.T, path string, v any) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, yaml.UnmarshalStrict(data, v), path)
}

// TestQueueFailures (done-criterion 3, as far as a cluster can show it; a
// run that fails once and then succeeds is proven below kind): items that
// always fail get exactly maxAttempts Runs, each created no sooner than
// the backoff after the previous one ended, and are set aside with the
// run's message; an item whose params break the pipeline's schema gets one
// Run that failed at its start and is set aside at once; requeue (admin)
// starts it again with try 1; the good items end done with one Run each.
func TestQueueFailures(t *testing.T) {
	const (
		maxAttempts = 3
		backoffMin  = 5 * time.Second
		backoffMax  = 20 * time.Second
	)
	ns := newNamespace(t)
	createPipeline(t, ns, "item", itemPipeline())
	spec := queueSpec("item", 4)
	spec.MaxAttempts = i32(maxAttempts)
	spec.RetryBackoff = backoff(backoffMin, backoffMax)
	spec.MaxRestarts = i32(0) // a failing node fails its Run at once
	spec.KeepRuns = dur(queueKeepRunsLong)
	q := createQueue(t, ns, "failures", spec)
	bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
	bindQueueRole(t, ns, adminAccount, names.QueueAdminRole)
	qc := newQueueConn(t, q, pusherAccount)
	admin := newQueueConnTo(t, ns, q.Name, adminAccount)
	w := watchQueue(t, q)

	var failing, good []string
	var items []queue.PushItem
	for i := range 3 {
		k := fmt.Sprintf("fail-%d", i)
		failing = append(failing, k)
		items = append(items, queue.PushItem{Key: k, Params: itemParams("fail", 0)})
	}
	for i := range 5 {
		k := fmt.Sprintf("ok-%d", i)
		good = append(good, k)
		items = append(items, queue.PushItem{Key: k, Params: itemParams("ok", 0)})
	}
	const bad = "bad-params"
	items = append(items, queue.PushItem{Key: bad, Params: json.RawMessage(`{"mode":"explode","seconds":0}`)})
	for i, r := range qc.push(t, items) {
		require.Equal(t, "created", r.Result, items[i].Key)
	}

	final := qc.waitFinal(t, len(items), 10*time.Minute)
	time.Sleep(settleWatch)
	snapF := w.snapshot()
	requireWatched(t, snapF)
	byItem := snapF.byItem()
	describe := func(runs []v1.Run) string {
		var b strings.Builder
		for _, r := range runs {
			b.WriteString(runLine(&r) + "\n")
		}
		return b.String()
	}

	for _, k := range failing {
		id := queue.ItemID(k)
		it := final[id]
		runs := byItem[id]
		require.Equal(t, queue.StateFailed, it.State, "item %s", k)
		require.Equal(t, maxAttempts, it.Attempt, "item %s", k)
		require.Equal(t, maxAttempts, it.Try, "item %s", k)
		require.Len(t, runs, maxAttempts, "Runs of %s:\n%s", k, describe(runs))
		for i := range runs {
			r := &runs[i]
			require.Equal(t, i+1, runAttempt(r), runLine(r))
			require.Equal(t, i+1, runTry(r), runLine(r))
			require.Equal(t, v1.RunFailed, r.Status.Phase, runLine(r))
			require.False(t, r.Status.FailedAtStart, runLine(r))
			require.NotNil(t, r.Status.CompletionTime, runLine(r))
			if i == 0 {
				continue
			}
			prev := &runs[i-1]
			wait := queue.Backoff(backoffMin, backoffMax, runTry(prev))
			// Both timestamps are truncated to the second.
			earliest := prev.Status.CompletionTime.Add(wait - time.Second)
			require.False(t, r.CreationTimestamp.Time.Before(earliest),
				"attempt %d of %s was created %v after attempt %d ended, before its backoff %v:\n%s",
				i+1, k, r.CreationTimestamp.Sub(prev.Status.CompletionTime.Time), i, wait, describe(runs))
		}
		last := &runs[len(runs)-1]
		requireRunMessage(t, it.Message, last, "item "+k)
	}

	badID := queue.ItemID(bad)
	it := final[badID]
	require.Equal(t, queue.StateFailed, it.State, "item %s", bad)
	require.Equal(t, 1, it.Attempt, "item %s", bad)
	runs := byItem[badID]
	require.Len(t, runs, 1, "Runs of %s:\n%s", bad, describe(runs))
	require.Equal(t, v1.RunFailed, runs[0].Status.Phase, runLine(&runs[0]))
	require.True(t, runs[0].Status.FailedAtStart, runLine(&runs[0]))
	v := qc.get(t, badID)
	require.NotEmpty(t, v.History)
	lastEvent := v.History[len(v.History)-1]
	require.Equal(t, queue.EventEnded, lastEvent.Kind, "%+v", lastEvent)
	require.Equal(t, queue.OutcomeStartFailed, lastEvent.Outcome, "%+v", lastEvent)

	for _, k := range good {
		id := queue.ItemID(k)
		require.Equal(t, queue.StateDone, final[id].State, "item %s: %s", k, final[id].Message)
		require.Len(t, byItem[id], 1, "Runs of %s:\n%s", k, describe(byItem[id]))
		require.Equal(t, v1.RunSucceeded, byItem[id][0].Status.Phase, runLine(&byItem[id][0]))
	}

	// Requeue: the item starts again with a fresh allowance, and fails at
	// its start again.
	admin.requeue(t, badID)
	v = qc.waitItem(t, badID, 3*time.Minute, "the requeued item's second attempt to end", func(v queueapi.ItemView) bool {
		return v.Attempt == 2 && v.State == queue.StateFailed
	})
	require.Equal(t, 1, v.Try, "the requeued item's try")
	time.Sleep(settleWatch)
	byItem = w.snapshot().byItem()
	runs = byItem[badID]
	require.Len(t, runs, 2, "Runs of %s after the requeue:\n%s", bad, describe(runs))
	require.Equal(t, 2, runAttempt(&runs[1]), runLine(&runs[1]))
	require.Equal(t, 1, runTry(&runs[1]), runLine(&runs[1]))
	require.True(t, runs[1].Status.FailedAtStart, runLine(&runs[1]))
	// Nothing else was affected.
	for _, k := range failing {
		require.Len(t, byItem[queue.ItemID(k)], maxAttempts, k)
	}
	for _, k := range good {
		require.Len(t, byItem[queue.ItemID(k)], 1, k)
	}
	t.Logf("proved: always-failing items had exactly %d Runs each, backoff respected, set aside with their last run's message %q; "+
		"bad params: one Run failed at start, set aside, not retried; requeue ran it again with try 1; good items done once",
		maxAttempts, final[queue.ItemID(failing[0])].Message)
}

// TestQueueItemTimeout (done-criterion 4): with itemTimeout 20 s and
// maxAttempts 2, an item that sleeps 10 minutes has each Run cancelled by
// the dispatcher (the timeout annotation set), is retried once, then set
// aside; the second Run is created only after the first one's pods are no
// longer alive.
func TestQueueItemTimeout(t *testing.T) {
	const itemTimeout = 20 * time.Second
	ns := newNamespace(t)
	createPipeline(t, ns, "item", itemPipeline())
	spec := queueSpec("item", 1)
	spec.MaxAttempts = i32(2)
	spec.ItemTimeout = dur(itemTimeout)
	spec.RetryBackoff = backoff(2*time.Second, 2*time.Second)
	spec.KeepRuns = dur(queueKeepRunsLong)
	q := createQueue(t, ns, "timeout", spec)
	bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
	qc := newQueueConn(t, q, pusherAccount)
	w := watchQueue(t, q)

	const key = "sleeper"
	id := queue.ItemID(key)
	qc.push(t, []queue.PushItem{{Key: key, Params: itemParams("sleep", 600)}})
	v := qc.waitItem(t, id, 8*time.Minute, "the item to be set aside", func(v queueapi.ItemView) bool { return v.State == queue.StateFailed })
	require.Equal(t, 2, v.Attempt)
	require.Equal(t, 2, v.Try)
	v = qc.get(t, id)
	timeouts := 0
	for _, e := range v.History {
		if e.Kind == queue.EventEnded {
			require.Equal(t, queue.OutcomeTimeout, e.Outcome, "%+v", e)
			timeouts++
		}
	}
	require.Equal(t, 2, timeouts, "ended events: %+v", v.History)

	time.Sleep(settleWatch)
	snap := w.snapshot()
	requireWatched(t, snap)
	runs := snap.byItem()[id]
	require.Len(t, runs, 2)
	for i := range runs {
		r := &runs[i]
		require.Equal(t, i+1, runAttempt(r), runLine(r))
		require.Equal(t, v1.RunCancelled, r.Status.Phase, runLine(r))
		require.Contains(t, r.Annotations, names.AnnotationQueueTimeout, runLine(r))
		require.NotNil(t, r.Status.CompletionTime, runLine(r))
		require.GreaterOrEqual(t, r.Status.CompletionTime.Sub(r.CreationTimestamp.Time), itemTimeout-time.Second, runLine(r))
	}
	lastAlive := snap.lastAlive[string(runs[0].UID)]
	require.False(t, lastAlive.IsZero(), "no pod of the first Run was ever seen alive")
	// The creation timestamp is truncated to the second.
	require.False(t, runs[1].CreationTimestamp.Add(time.Second).Before(lastAlive),
		"the second Run was created at %s, while a pod of the first was seen alive at %s",
		runs[1].CreationTimestamp.UTC().Format(time.RFC3339), lastAlive.UTC().Format(time.RFC3339Nano))
	t.Logf("proved: each of the 2 Runs was cancelled for itemTimeout (annotation set) after >= %v; the item was retried once, then set aside (%q); "+
		"no pod of the first Run was seen alive at or after the second Run's creation second (500 ms poll, 1 s timestamps; last seen alive %s, second created %s)",
		itemTimeout, v.Message, lastAlive.UTC().Format(time.RFC3339Nano), runs[1].CreationTimestamp.UTC().Format(time.RFC3339))
}

// TestQueueChaosOnCluster (done-criterion 5, without the injected store
// failures, which test/queue covers): while a queue drains, the operator
// pod and one coordinator pod at a time are deleted at random, with pauses
// that let the system recover; items are pushed before and during it,
// repeated on errors. Afterwards every item is done with exactly one
// succeeded Run, no item ever had alive pods of two Runs at once, no Run
// holds the dispatcher's finalizer, and Stats counts nothing running.
func TestQueueChaosOnCluster(t *testing.T) {
	n := countFromEnv(t, envQueueChaosItems, 120, 40)
	window := 2 * time.Minute
	if testing.Short() {
		window = 45 * time.Second
	}
	const (
		maxConcurrent = 8
		itemSeconds   = 5
		duringBatches = 6
	)
	t.Cleanup(func() {
		for _, app := range systemApps {
			if out, err := cluster.rollout(app); err != nil {
				t.Errorf("rollout of %s: %v: %s", app, err, out)
			}
		}
	})
	ns := newNamespace(t)
	createPipeline(t, ns, "item", itemPipeline())
	q := createQueue(t, ns, "chaos", queueSpec("item", maxConcurrent))
	bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
	qc := newQueueConn(t, q, pusherAccount)
	w := watchQueue(t, q)
	rng := chaosRNG(t)

	items := make([]queue.PushItem, n)
	for i := range items {
		items[i] = queue.PushItem{Key: fmt.Sprintf("chaos-%04d", i), Params: itemParams("sleep", itemSeconds)}
	}
	before := n / 2
	qc.push(t, items[:before])
	rest := items[before:]
	per := max(1, (len(rest)+duringBatches-1)/duringBatches)

	// inFlight counts the queue's Runs without a final phase now.
	inFlight := func() int {
		n := 0
		for _, r := range runsOfQueue(t, q) {
			if !terminal(&r) && r.DeletionTimestamp == nil {
				n++
			}
		}
		return n
	}
	start := time.Now()
	var kills []string
	landed := map[string]int{} // kills with work in flight, by target
	total, hits := 0, 0
	// After the window, kills go on (up to a second window) only while a
	// target has not yet been hit with work in flight.
	for time.Since(start) < window || (time.Since(start) < 2*window && (landed["operator"] == 0 || landed["coordinator"] == 0)) {
		if len(rest) > 0 {
			b := rest[:min(per, len(rest))]
			_, err := qc.pushErr(b)
			require.NoError(t, err, "pushing during the chaos")
			rest = rest[len(b):]
		}
		pause := time.Duration(5+rng.IntN(8)) * time.Second
		if time.Since(start)+pause >= window && landed["operator"] > 0 && landed["coordinator"] > 0 {
			break
		}
		time.Sleep(pause)
		target := "operator"
		switch {
		case landed["operator"] > 0 && landed["coordinator"] == 0:
			target = "coordinator"
		case landed["coordinator"] > 0 && landed["operator"] == 0:
		case rng.IntN(2) == 1:
			target = "coordinator"
		}
		k, flying := chaosKillSystem(t, rng, target, inFlight)
		if k == "" {
			continue
		}
		total++
		if flying > 0 {
			hits++
			landed[target]++
		}
		kills = append(kills, fmt.Sprintf("%v %s (%d Runs in flight)", time.Since(start).Round(time.Second), k, flying))
		t.Logf("chaos: %s", kills[len(kills)-1])
	}
	if len(rest) > 0 {
		qc.push(t, rest)
	}
	t.Logf("chaos over after %v: %d kills, %d with Runs in flight (operator %d, coordinator %d)",
		time.Since(start).Round(time.Second), total, hits, landed["operator"], landed["coordinator"])
	require.NotEmpty(t, kills, "the chaos window killed nothing")
	require.GreaterOrEqual(t, 2*hits, total, "only %d of %d kills landed with a Run in flight, fewer than half: raise %s", hits, total, envQueueChaosItems)
	require.Positive(t, landed["operator"], "no operator kill landed with a Run in flight: raise %s", envQueueChaosItems)
	require.Positive(t, landed["coordinator"], "no coordinator kill landed with a Run in flight: raise %s", envQueueChaosItems)

	final := qc.waitFinal(t, n, 25*time.Minute)
	for id, it := range final {
		require.Equal(t, queue.StateDone, it.State, "item %s (key %s): %s", id, it.Key, it.Message)
	}
	waitQueueIdle(t, q, time.Minute)
	time.Sleep(settleWatch)
	snap := w.snapshot()
	logWatch(t, snap)
	t.Logf("maxConcurrent %d; not asserted here: a crash may exceed it briefly (docs/guide/queues.md, Known limits)", maxConcurrent)
	requireWatched(t, snap)
	require.Empty(t, snap.overlaps, "items with alive pods of two Runs at once")
	byItem := snap.byItem()
	require.Len(t, byItem, n, "items with Runs")
	extra := 0
	for id, runs := range byItem {
		ok := 0
		var lines []string
		for _, r := range runs {
			lines = append(lines, runLine(&r))
			if r.Status.Phase == v1.RunSucceeded {
				ok++
			}
		}
		require.Equal(t, 1, ok, "succeeded Run UIDs of item %s:\n%s", id, strings.Join(lines, "\n"))
		if len(runs) > 1 {
			extra++
			t.Logf("item %s had %d Runs:\n%s", id, len(runs), strings.Join(lines, "\n"))
		}
	}
	waitFor(t, 3*time.Minute, "no Run of the queue to hold the dispatcher's finalizer", func() bool {
		for _, r := range runsOfQueue(t, q) {
			if slices.Contains(r.Finalizers, names.QueueFinalizer) {
				return false
			}
		}
		return true
	})
	waitFor(t, 2*time.Minute, "Stats to count nothing waiting, retrying or running", func() bool {
		s := qc.stats(t)
		return s.Running == 0 && s.Waiting == 0 && s.Retrying == 0
	})
	for _, app := range systemApps {
		waitSystemRollout(t, app)
	}
	t.Logf("proved (Runs and pods polled every 500 ms, never blind for %v or more): through %d kills, %d with Runs in flight (%s), all %d items done, "+
		"each with exactly one Run UID that succeeded (%d with more Runs), no two Run UIDs for one item, life and attempt, "+
		"no item seen with alive pods of two Runs, no finalizer left, nothing running",
		maxWatchGap, total, hits, strings.Join(kills, "; "), n, extra)
}

// chaosKillSystem force-deletes target, the operator pod or one ready
// coordinator pod (only while all coordinators are ready, so never all at
// once), waits until the Deployment is whole again, and returns what it
// killed ("" when it killed nothing) and inFlight() read just before the
// kill.
func chaosKillSystem(t *testing.T, rng *rand.Rand, target string, inFlight func() int) (string, int) {
	t.Helper()
	if target == "operator" {
		op := systemPod(t, operatorApp)
		if op == nil {
			waitSystemPod(t, operatorApp, "", 5*time.Minute)
			return "", 0
		}
		n := inFlight()
		deletePod(t, op.Namespace, op.Name, true)
		waitSystemPod(t, operatorApp, op.UID, 5*time.Minute)
		return "operator " + op.Name, n
	}
	ready := readySystemPods(t, coordinatorApp)
	if len(ready) < int(cluster.manifestReplicas[coordinatorApp]) || len(ready) < 2 {
		waitSystemPod(t, coordinatorApp, "", 5*time.Minute)
		return "", 0
	}
	p := ready[rng.IntN(len(ready))]
	n := inFlight()
	deletePod(t, p.Namespace, p.Name, true)
	waitSystemPod(t, coordinatorApp, p.UID, 5*time.Minute)
	return "coordinator " + p.Name, n
}
