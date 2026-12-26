//go:build kind

package kind

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/progs/soak"
)

// The soak (design done criterion 11): soaksrc, a seeded checkpointing
// source paced at a rate, → par, `cat` as a parallel node of up to 4
// replicas → digest, a checkpointing sink writing the SHA-256 of what it
// read; retention.trimConsumed, afterEnd 0 and recordBytes 0; the
// deploy's two coordinator replicas; a node pod or a coordinator replica
// deleted at a fixed period. TestSoakSmall (2 GiB) is part of `make test-kind`;
// TestSoak (32 GiB by default) runs only under `make soak-kind`.

const (
	// soakCkpt is what soaksrc writes and digest reads between two
	// checkpoints.
	soakCkpt = 16 << 20
	// soakSegment is the coordinator's segment size (stream's default; the
	// deploy sets none): a trim point rounds down by up to one.
	soakSegment = 8 << 20
	// soakBatch is par's batch size and scale step.
	soakBatch = "1Mi"
	// soakMargin is what a trimmed stream (or par's records) may hold
	// beyond its lag limit and what flows in the trim window: the producer
	// window granted before the lag limit holds a producer back, the
	// segments a trim point rounds down by and the one partly written, the
	// batches the replicas hold and their losers' parts (Task 11).
	soakMargin = 32 << 20
	// soakSample is how often the store and the coordinators are sampled.
	soakSample = 10 * time.Second
)

var (
	envKindSoak  = names.EnvPrefix + "KIND_SOAK"  // 1 runs TestSoak
	envSoakBytes = names.EnvPrefix + "SOAK_BYTES" // TestSoak's size, a quantity
	envSoakRate  = names.EnvPrefix + "SOAK_RATE"  // TestSoak's source rate, a quantity per second
)

// S3 list prices used for the cost estimate: S3 Standard, us-east-1, as
// published on aws.amazon.com/s3/pricing (unchanged from 2018 through
// 2025, the last time this was checked): PUT, COPY, POST and LIST $0.005
// per 1,000 requests; GET, HEAD and other requests $0.0004 per 1,000;
// DELETE free (a multi-object delete is counted as free too).
const (
	pricesDate    = "2025 (aws.amazon.com/s3/pricing, S3 Standard, us-east-1)"
	pricePerKPut  = 0.005
	pricePerKGet  = 0.0004
	pricePerKFree = 0.0
)

type soakConfig struct {
	bytes, rate, lag, limit int64
	killEvery               time.Duration
	seed                    uint64
}

// streamBound is what one trimmed stream (soaksrc's, or par's records) may
// hold when no trim is held up by a hand-over (ruling P19): the lag limit,
// what flows in a settle period, two trim intervals and one checkpoint
// interval, and the margin.
func (c soakConfig) streamBound() int64 {
	return c.lag + int64(float64(c.rate)*c.window().Seconds()) + soakMargin
}

// window is the trim window without the sample period: settle + 2 × trim
// interval + one checkpoint interval at the rate.
func (c soakConfig) window() time.Duration {
	return trimSettle + 2*trimInterval + time.Duration(float64(soakCkpt)/float64(c.rate)*float64(time.Second))
}

// progressWindow is how long a trim point may stay put while the source
// produces: the trim window plus the sample period.
func (c soakConfig) progressWindow() time.Duration { return c.window() + soakSample }

func soakSpec(c soakConfig) v1.PipelineSpec {
	src := source("soaksrc", testprogs, v1.RecoveryCheckpoint, "soaksrc",
		"-bytes="+strconv.FormatInt(c.bytes, 10), "-seed="+strconv.FormatUint(c.seed, 10),
		"-rate="+strconv.FormatInt(c.rate, 10), "-ckpt-bytes="+strconv.Itoa(soakCkpt))
	par := v1.Node{ID: "par", Image: testprogs, Command: []string{"cat"}, Input: &v1.PortSpec{}, Outputs: outputPort,
		Parallel: &v1.Parallel{MaxReplicas: 4, BatchBytes: qty(soakBatch), ScaleAtBacklog: qty(soakBatch), Process: v1.ProcessBatch}}
	dst := sink("digest", testprogs, v1.RecoveryCheckpoint, "sh", "-c",
		fmt.Sprintf("digest -ckpt-bytes=%d && exec sleep %d", soakCkpt, int(c.linger().Seconds())))
	lag := strconv.FormatInt(c.lag, 10)
	spec := withRetention(chain(map[string]string{"soaksrc": lag, "par": lag}, src, par, dst), 0, true)
	// recordBytes 0: trimming keeps no head, so what a stream holds is
	// what trimming has yet to delete, the quantity the bound (P19)
	// measures. The default would keep the first 256 MiB of each port for
	// the whole run, a constant the bound does not hold (it broke the
	// bound by up to 55 MiB, and two such heads plus two bounds exceed
	// TestSoakSmall's 1 GiB bucket limit).
	spec.Retention.RecordBytes = qty("0")
	return spec
}

// soakSample is one look at the store, the run and the coordinators.
type soakLook struct {
	at                time.Time
	bucket, run       int64
	srcEnd, srcStored uint64
	srcTrim, parTrim  uint64
	parStored         uint64 // par's whole node prefix: records, parts, cuts, markers
	digestSeq         uint64
	readyCoordinators int
}

// metricKey names a counter series of one coordinator pod.
type metricKey struct{ pod, name, label string }

// counters keeps, per coordinator pod, the newest value of the counters
// the report sums, and each pod's value when the soak began.
type counters struct {
	first, last map[metricKey]float64
	peakRSS     map[string]float64
}

// reported are the counter families of the report, with the label each is
// summed by.
var reported = []struct{ name, label string }{
	{"runnel_store_request_duration_seconds_count", "op"},
	{"runnel_coordinator_deleted_objects_total", "reason"},
	{"runnel_coordinator_deleted_bytes_total", "reason"},
	{"runnel_coordinator_deletions_dropped_total", "reason"},
	{"runnel_coordinator_retention_runs_total", "result"},
}

func (c *counters) take(byPod map[string]Scrape, initial bool) {
	for pod, sc := range byPod {
		if v, ok := sc.Max("process_resident_memory_bytes", nil); ok && v > c.peakRSS[pod] {
			c.peakRSS[pod] = v
		}
		for _, f := range reported {
			sums := map[string]float64{}
			for _, s := range sc.Find(f.name, nil) {
				sums[s.Labels[f.label]] += s.Value
			}
			for l, v := range sums {
				k := metricKey{pod, f.name, l}
				if initial {
					c.first[k] = v
				}
				c.last[k] = v
			}
		}
	}
}

// totals sums, by label, what each pod counted since the soak began (a
// pod that existed then counts from its value then; a counter lost with a
// killed pod since its last sample is missing: the totals are lower
// bounds).
func (c *counters) totals(name string) map[string]float64 {
	out := map[string]float64{}
	for k, v := range c.last {
		if k.name == name {
			out[k.label] += v - c.first[k]
		}
	}
	return out
}

func sortedTotals(m map[string]float64) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, " %s=%.0f", k, m[k])
	}
	return b.String()
}

// soakKill is one deletion of the chaos.
type soakKill struct {
	at               time.Time
	kind, pod        string
	srcTrim, parTrim uint64
}

// pending is a deletion after which the trim-progress check waits for an
// observed event: the consumers' first checkpoint at the new owner,
// observed as digest storing a checkpoint above digestSeq once the
// coordinators (and digest) run again.
type pending struct {
	at        time.Time
	what      string
	digestSeq uint64
}

// holdAfter is the hold after a deletion at at: the check waits for a
// checkpoint of digest above seq, its highest when the deletion was made
// (a hold already pending is extended to the newer deletion).
func holdAfter(h *pending, at time.Time, what string, seq uint64) *pending {
	if h == nil {
		return &pending{at: at, what: what, digestSeq: seq}
	}
	h.what += ", then " + what
	h.digestSeq = max(h.digestSeq, seq)
	return h
}

// lookSoak samples the store and the coordinator pods.
func lookSoak(t *testing.T, run *v1.Run) soakLook {
	t.Helper()
	l := soakLook{at: time.Now()}
	l.bucket, _ = storedBytes(t, keyPrefix+"/")
	l.run, _ = storedBytes(t, objectPrefix(run.Namespace, string(run.UID)))
	parPrefix := stream.NodePrefix(keyPrefix, run.Namespace, string(run.UID), "par")
	parTrim := parPrefix + "batches/trim/"
	withStore(t, func(s *objstore.S3) error {
		bg := context.Background()
		l.srcEnd, l.srcStored, l.srcTrim, l.parTrim, l.parStored, l.digestSeq = 0, 0, 0, 0, 0, 0
		objs, err := s.List(bg, stream.PortPrefix(keyPrefix, streamKey(run, "soaksrc", pipeline.DefaultPort)))
		if err != nil {
			return err
		}
		for _, o := range objs {
			l.srcStored += uint64(o.Size)
			if at, ok := stream.ParseTrimKey(o.Key); ok {
				l.srcTrim = max(l.srcTrim, at)
			}
			if _, at, ok := stream.ParseSegmentKey(o.Key); ok {
				l.srcEnd = max(l.srcEnd, at+uint64(o.Size))
			}
		}
		err = s.ListPages(bg, parPrefix, "", func(page []objstore.ObjectInfo) error {
			for _, o := range page {
				l.parStored += uint64(o.Size)
				if rel, ok := strings.CutPrefix(o.Key, parTrim); ok {
					if in, err := strconv.ParseUint(rel, 10, 64); err == nil {
						l.parTrim = max(l.parTrim, in)
					}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		seqs, err := stream.ListCheckpoints(bg, s, keyPrefix, run.Namespace, string(run.UID), "digest")
		if err != nil {
			return err
		}
		if len(seqs) > 0 {
			l.digestSeq = seqs[len(seqs)-1]
		}
		return nil
	})
	l.readyCoordinators = len(readySystemPods(t, coordinatorApp))
	return l
}

// digestSeqNow is digest's highest stored checkpoint.
func digestSeqNow(t *testing.T, run *v1.Run) uint64 {
	t.Helper()
	var seq uint64
	withStore(t, func(s *objstore.S3) error {
		seqs, err := stream.ListCheckpoints(context.Background(), s, keyPrefix, run.Namespace, string(run.UID), "digest")
		if len(seqs) > 0 {
			seq = seqs[len(seqs)-1]
		}
		return err
	})
	return seq
}

// requireNoCoordinatorOOM fails if a coordinator container was killed for
// memory.
func requireNoCoordinatorOOM(t *testing.T) {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(names.SystemNamespace),
		client.MatchingLabels{appLabel: coordinatorApp}))
	for _, p := range pods.Items {
		for _, cs := range p.Status.ContainerStatuses {
			for _, st := range []corev1.ContainerState{cs.State, cs.LastTerminationState} {
				if st.Terminated != nil {
					require.NotEqual(t, "OOMKilled", st.Terminated.Reason, "coordinator %s was killed for memory", p.Name)
				}
			}
			if cs.RestartCount > 0 {
				t.Logf("coordinator %s: container restarted %d times (last %+v)", p.Name, cs.RestartCount, cs.LastTerminationState.Terminated)
			}
		}
	}
}

// lostIn is a message of r's status that reports a final error of kind
// lost, "" when there is none.
func lostIn(r *v1.Run) string {
	msgs := []string{r.Status.Message}
	for _, n := range r.Status.Nodes {
		msgs = append(msgs, n.Message)
	}
	for _, m := range msgs {
		if strings.Contains(strings.ToLower(m), "lost") {
			return m
		}
	}
	return ""
}

// deleteRunData deletes run, waits for its pods to go and deletes its
// objects: a soak that stops early leaves nothing on the shared disk.
func deleteRunData(t *testing.T, run *v1.Run) {
	t.Helper()
	if err := deleteRunErr(run); err != nil {
		t.Errorf("%v", err)
	}
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		var pods corev1.PodList
		err := cluster.c.List(context.Background(), &pods, client.InNamespace(run.Namespace),
			client.MatchingLabels{names.LabelRunUID: string(run.UID)})
		if err == nil && len(pods.Items) == 0 {
			break
		}
		time.Sleep(time.Second)
	}
	n, err := deletePrefix(objectPrefix(run.Namespace, string(run.UID)))
	if err != nil {
		t.Errorf("deleting the objects of run %s/%s: %v", run.Namespace, run.Name, err)
	}
	t.Logf("deleted run %s/%s and its %d objects", run.Namespace, run.Name, n)
}

func gib(n int64) string   { return fmt.Sprintf("%.2f GiB", float64(n)/(1<<30)) }
func mib(n float64) string { return fmt.Sprintf("%.1f MiB", n/(1<<20)) }

// shimReconnect is the shim's reconnect backoff at most (3.2 s): what a
// deletion costs beyond the pod's replacement, which is measured.
const shimReconnect = 3200 * time.Millisecond

// replayLoss is what one deletion costs the source's production beyond the
// replacement of a pod: the shim's reconnect backoff and the replay from
// the last checkpoint (ckpt/rate).
func (c soakConfig) replayLoss() time.Duration {
	return shimReconnect + time.Duration(float64(soakCkpt)/float64(c.rate)*float64(time.Second))
}

// measuredFloor is the least fraction of the pace the soak must deliver
// over the whole run, from what the run's events cost as observed: the
// nominal time over the nominal time plus what was lost. Each deletion of
// a node pod costs its replacement, from the deletion to the moment the
// pod watch first saw the replacement's node container started (the next
// pod of the same node and slot started after the deletion, timed by this
// process's clock), plus replayLoss; each deletion of the owner (no pod
// of the run is replaced) costs replayLoss; the run's start costs the time
// until soaksrc's first pod started; and one sample period, for when the
// line is read. A deletion whose replacement was never seen started (the
// run ended first) costs replayLoss only. The losses are summed even where
// they overlap, which only lowers the floor. It returns the floor, what
// was lost, and the replacement times measured.
func (c soakConfig) measuredFloor(began time.Time, kills []soakKill, pods map[string]*corev1.Pod, started map[string]time.Time) (float64, time.Duration, []time.Duration) {
	nominal := time.Duration(float64(c.bytes) / float64(c.rate) * float64(time.Second))
	// replacedAt is when the first pod of node (and slot, -1 for none)
	// seen started after at was seen started; zero when none was.
	replacedAt := func(node string, slot int, at time.Time) time.Time {
		var first time.Time
		for name, p := range pods {
			s, ok := started[name]
			if !ok || p.Labels[names.LabelNode] != node || podSlot(p) != slot || !s.After(at) {
				continue
			}
			if first.IsZero() || s.Before(first) {
				first = s
			}
		}
		return first
	}
	lost := soakSample
	if s := replacedAt("soaksrc", -1, began); !s.IsZero() {
		lost += s.Sub(began)
	}
	var replaced []time.Duration
	for _, k := range kills {
		lost += c.replayLoss()
		killed := pods[k.pod]
		if k.kind == "coordinator" || killed == nil {
			continue
		}
		if s := replacedAt(killed.Labels[names.LabelNode], podSlot(killed), k.at); !s.IsZero() {
			lost += s.Sub(k.at)
			replaced = append(replaced, s.Sub(k.at))
		}
	}
	return nominal.Seconds() / (nominal + lost).Seconds(), lost, replaced
}

// linger is how long digest stays alive after its line: long enough for the
// line to be read (one sample) and the final trim points to be waited for
// (the trim window and one more sample) before the run ends and afterEnd 0
// deletes its data.
func (c soakConfig) linger() time.Duration {
	return (c.window() + 3*soakSample).Round(time.Second)
}

// span is a stretch in which trimming may lag behind by what flowed since
// at: from the run's start or a deletion that moves the run or its
// consumer (a coordinator, digest) until both trim points have moved past
// their values at the end of the hold, the consumers' first checkpoint
// after it.
type span struct {
	at           time.Time
	holdEnded    bool
	srcAt, parAt uint64
	handovers    []int // indexes into the hand-over list
}

// handover is one deletion of the run's owner.
type handover struct {
	at               time.Time
	before, after    string // the owner's pod name before and after
	served           bool   // after: a ready coordinator other than the deleted one holds the run
	holdEnded        bool   // the consumers checkpointed after the deletion
	srcAt, parAt     uint64 // the trim points at the end of its hold
	trimsMoved       bool   // both trim points moved past the end of its hold
	trimsMovedAfter  time.Duration
	srcEndAtDeletion uint64
}

// sawTrims marks the hand-overs whose hold has ended and whose trim points
// both moved past their values at its end. Each hand-over is judged against
// its own hold: a later deletion that holds the span open again (a digest
// deleted right after the owner) does not take back that the new owner
// trimmed.
func sawTrims(handovers []handover, at time.Time, srcTrim, parTrim uint64) {
	for i := range handovers {
		h := &handovers[i]
		if h.holdEnded && !h.trimsMoved && srcTrim > h.srcAt && parTrim > h.parAt {
			h.trimsMoved, h.trimsMovedAfter = true, at.Sub(h.at)
		}
	}
}

// soakEvidence writes what a failed soak needs before its run's objects
// are deleted: the listing of the run's prefix (every trim, attempt,
// checkpoint, sealed and epoch-start key, and the first and last 50 other
// keys of each stream or batch directory), the Run, every pod's exit code
// seen by rec, and the coordinators' logs. With $RUNNEL_KIND_DUMP_DIR set,
// the whole listing and the whole logs are written there too.
func soakEvidence(t *testing.T, run *v1.Run, rec *podRecorder, deletedLogs map[string]string) {
	dir := os.Getenv(envDumpDir)
	if dir != "" {
		dir = filepath.Join(dir, fmt.Sprintf("%s-%s-%s", t.Name(), run.Name, time.Now().UTC().Format("20060102T150405")))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Logf("evidence: %v", err)
			dir = ""
		}
	}
	write := func(name, content string) {
		if dir == "" {
			return
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Logf("evidence: %v", err)
		}
	}
	var objs []objstore.ObjectInfo
	err := storeDo(func(s *objstore.S3) error {
		objs = objs[:0]
		return s.ListPages(context.Background(), objectPrefix(run.Namespace, string(run.UID)), "", func(page []objstore.ObjectInfo) error {
			objs = append(objs, page...)
			return nil
		})
	})
	if err != nil {
		t.Logf("evidence: listing the run's prefix: %v", err)
	}
	var full, short strings.Builder
	groups := map[string][]string{}
	var order []string
	for _, o := range objs {
		line := fmt.Sprintf("%12d %s\n", o.Size, o.Key)
		full.WriteString(line)
		k := o.Key
		special := strings.Contains(k, "/trim/") || strings.Contains(k, "/attempts/") || strings.Contains(k, "/checkpoints/") ||
			strings.HasSuffix(k, ".epoch") || strings.Contains(k, "sealed")
		if special {
			short.WriteString(line)
			continue
		}
		g := path.Dir(k)
		if _, ok := groups[g]; !ok {
			order = append(order, g)
		}
		groups[g] = append(groups[g], line)
	}
	for _, g := range order {
		lines := groups[g]
		if len(lines) <= 100 {
			short.WriteString(strings.Join(lines, ""))
			continue
		}
		short.WriteString(strings.Join(lines[:50], ""))
		fmt.Fprintf(&short, "             … %d more under %s …\n", len(lines)-100, g)
		short.WriteString(strings.Join(lines[len(lines)-50:], ""))
	}
	t.Logf("==== evidence: the store's listing of run %s/%s (%d objects) ====\n%s", run.Namespace, run.Name, len(objs), short.String())
	write("listing.txt", full.String())
	if out, err := cluster.kubectlOutput("-n", run.Namespace, "get", "runs."+names.APIGroup, run.Name, "-o", "yaml"); err == nil {
		t.Logf("==== evidence: run ====\n%s", out)
		write("run.yaml", out)
	} else {
		t.Logf("evidence: reading the Run: %v: %s", err, out)
	}
	if rec != nil {
		rec.mu.Lock()
		var codes []string
		for name, p := range rec.last {
			for _, cs := range p.Status.ContainerStatuses {
				if cs.Name == names.NodeContainer && cs.State.Terminated != nil {
					codes = append(codes, fmt.Sprintf("%s: exit %d (%s)", name, cs.State.Terminated.ExitCode, cs.State.Terminated.Reason))
				}
			}
		}
		rec.mu.Unlock()
		sort.Strings(codes)
		t.Logf("==== evidence: exit codes of the run's pods ====\n%s", strings.Join(codes, "\n"))
		write("exit-codes.txt", strings.Join(codes, "\n")+"\n")
	}
	for pod, out := range deletedLogs {
		t.Logf("==== evidence: log of the deleted coordinator %s, read before its deletion (last 300 lines) ====\n%s", pod, tail(out, 300))
		write("log-deleted-"+pod+".txt", out)
	}
	live, _ := liveCoordinatorLogs()
	for pod, out := range live {
		t.Logf("==== evidence: log of %s (last 300 lines) ====\n%s", pod, tail(out, 300))
		write("log-"+pod+".txt", out)
	}
	if dir != "" {
		t.Logf("evidence written to %s", dir)
	}
}

// liveCoordinatorLogs reads the logs of every coordinator pod there is now,
// by pod name (readCoordinatorLog). What could not be read (a pod's log, or
// the list of pods) is returned apart: the soak counts it as a failure,
// since a loss logged there would go unseen.
func liveCoordinatorLogs() (map[string]string, []string) {
	out := map[string]string{}
	var unread []string
	var pods corev1.PodList
	if err := cluster.c.List(context.Background(), &pods, client.InNamespace(names.SystemNamespace), client.MatchingLabels{appLabel: coordinatorApp}); err != nil {
		return out, []string{fmt.Sprintf("listing the coordinator pods: %v", err)}
	}
	for _, p := range pods.Items {
		log, err := readCoordinatorLog(p.Name)
		if err != nil {
			unread = append(unread, fmt.Sprintf("%s: %v", p.Name, err))
			continue
		}
		out[p.Name] = log
	}
	return out, unread
}

// Retries of a coordinator log's read: a busy control plane may fail one
// request, and an unread log fails the soak.
const (
	logReadTries = 3
	logReadPause = 2 * time.Second
)

// readCoordinatorLog reads the log of the coordinator pod pod, trying
// logReadTries times, logReadPause apart.
func readCoordinatorLog(pod string) (string, error) {
	var err error
	for i := range logReadTries {
		if i > 0 {
			time.Sleep(logReadPause)
		}
		var log string
		if log, err = cluster.kubectlOutput("-n", names.SystemNamespace, "logs", pod); err == nil {
			return log, nil
		}
	}
	return "", err
}

// lostLogPhrase is what a coordinator logs, once per session, when it
// answers a session with a final loss (internal/coord, lostLogPhrase).
const lostLogPhrase = "answered with a final loss"

// coordinatorLogKeep is how many of a deleted coordinator's last log lines
// the soak keeps.
const coordinatorLogKeep = 2000

// envSoakForceFail, set to 1, fails a soak on purpose once its first
// hand-over has been observed, so that the failure path and its evidence
// (with a deleted coordinator's log) can be seen whole.
var envSoakForceFail = names.EnvPrefix + "KIND_SOAK_FORCE_FAIL"

// envDumpDir names a directory where a failed soak writes its evidence.
var envDumpDir = names.EnvPrefix + "KIND_DUMP_DIR"

// restartOTLPSink restarts the tests' OTLP receiver, which keeps everything
// it receives in memory (up to its 512Mi limit): a long soak starts with it
// empty. Nothing of the soak reads it.
func restartOTLPSink(t *testing.T) {
	t.Helper()
	for _, args := range [][]string{
		{"-n", OTLPSinkNamespace, "rollout", "restart", "deployment/" + OTLPSinkName},
		{"-n", OTLPSinkNamespace, "rollout", "status", "deployment/" + OTLPSinkName, "--timeout", "5m"},
	} {
		out, err := cluster.kubectlOutput(args...)
		require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
	}
}

// runSoak runs the soak with c and checks it.
func runSoak(t *testing.T, c soakConfig) {
	restartOTLPSink(t)
	sc := newScraper(t)
	ns := newNamespace(t)
	rng := chaosRNG(t)

	bound := c.streamBound()
	t.Logf("soak: %s at %s/s, lag limit %s, bucket limit %s, a deletion every %v; bound per trimmed stream without a hand-over %s = lag %s + rate × (settle %v + 2 × trim interval %v + ckpt/rate %v) + margin %s (two streams %s); trim-progress window %v; throughput floor from the measured pod replacements plus %v per deletion; digest lingers %v",
		gib(c.bytes), mib(float64(c.rate)), mib(float64(c.lag)), gib(c.limit), c.killEvery, mib(float64(bound)), mib(float64(c.lag)),
		trimSettle, trimInterval, c.window()-trimSettle-2*trimInterval, mib(soakMargin), mib(float64(2*bound)), c.progressWindow(),
		c.replayLoss(), c.linger())
	require.Less(t, 2*bound, c.limit, "the configuration leaves no room under the bucket limit")
	t.Logf("time a hand-over may hold both streams' trimming before the bucket limit: %v",
		time.Duration(float64(c.limit-2*bound)/float64(2*c.rate)*float64(time.Second)).Round(time.Second))
	requireNoCoordinatorOOM(t)

	baseline, _ := storedBytes(t, keyPrefix+"/")
	cnt := &counters{first: map[metricKey]float64{}, last: map[metricKey]float64{}, peakRSS: map[string]float64{}}
	cnt.take(sc.coordinators(t), true)

	wantCh := make(chan string, 1)
	go func() { wantCh <- soak.Result(soak.Digest(c.seed, uint64(c.bytes)), uint64(c.bytes)) }()

	var (
		aborted     bool
		deletedLogs = map[string]string{} // the deleted coordinators' logs, read before each deletion
		unreadLogs  []string              // coordinator logs that could not be read: each fails the soak
	)
	run := startRun(t, ns, "soak", soakSpec(c), "", restarts(v1.MaxRestartsLimit))
	rec := recordPods(t, run)
	// Registered after startRun's and recordPods' cleanups, so it runs
	// before them: a failed soak writes its evidence, the Run included,
	// before anything deletes the Run, and then deletes its run's objects.
	t.Cleanup(func() {
		if t.Failed() && !aborted {
			soakEvidence(t, run, rec, deletedLogs)
			deleteRunData(t, run)
		}
	})
	began := time.Now()
	forceFail := os.Getenv(envSoakForceFail) == "1"

	var (
		looks       []soakLook
		kills       []soakKill
		handovers   []handover
		round       []string
		hold        = &pending{at: began, what: "the run's start"}
		sp          = &span{at: began}
		lastAdv     = map[string]time.Time{}
		refAll      time.Time
		violations  []string
		breaches    []string
		line        string
		lineAt      time.Time
		maxStatus   = map[string]int64{}
		maxGauge    float64
		peakRun     int64
		peakBucket  int64
		peakSrc     uint64
		peakPar     uint64
		peakSrcFree uint64 // outside spans
		peakParFree uint64
		producing   int
		checked     int // samples under the progress check
		bounded     int // samples under the bound without extra
		nextKill    = began.Add(c.killEvery)
		nextLook    = began
		deadline    = began.Add(time.Duration(float64(c.bytes)/float64(c.rate)*3*float64(time.Second)) + 10*time.Minute)
	)
	openSpan := func(at time.Time) {
		if sp == nil {
			sp = &span{at: at}
		} else {
			sp.holdEnded = false // the newer deletion's hold decides
		}
	}
	kinds := []string{"soaksrc", "par", "digest", "coordinator"}
	for line == "" {
		now := time.Now()
		require.False(t, now.After(deadline), "the soak has not ended by %v", deadline.Sub(began))
		if !now.Before(nextLook) {
			nextLook = now.Add(soakSample)
			l := lookSoak(t, run)
			r := getRun(t, run)
			byPod := sc.coordinators(t)
			cnt.take(byPod, false)
			requireNoCoordinatorOOM(t)
			require.Empty(t, lostIn(r), "a final error of kind lost: %s", summary(r))
			for _, m := range byPod {
				if v, ok := m.Max("runnel_stream_trimmed_bytes", labels(names.MetricLabelNamespace, ns)); ok {
					maxGauge = max(maxGauge, v)
				}
			}
			for _, node := range []string{"soaksrc", "par"} {
				if p := portOf(r, node, pipeline.DefaultPort); p != nil {
					maxStatus[node] = max(maxStatus[node], p.Trimmed)
				}
			}
			peakRun, peakBucket = max(peakRun, l.run), max(peakBucket, l.bucket)
			peakSrc, peakPar = max(peakSrc, l.srcStored), max(peakPar, l.parStored)
			t.Logf("+%v bucket %s (run %s) src end %s stored %s trim %s; par stored %s trim %s; digest ckpt %d coordinators %d",
				l.at.Sub(began).Round(time.Second), mib(float64(l.bucket)), mib(float64(l.run)), mib(float64(l.srcEnd)),
				mib(float64(l.srcStored)), mib(float64(l.srcTrim)), mib(float64(l.parStored)), mib(float64(l.parTrim)), l.digestSeq, l.readyCoordinators)
			if l.bucket-baseline > c.limit {
				aborted = true
				soakEvidence(t, run, rec, deletedLogs)
				deleteRunData(t, run)
				t.Fatalf("aborted: the bucket holds %s beyond the %s it held before the soak, more than the limit %s",
					gib(l.bucket-baseline), gib(baseline), gib(c.limit))
			}

			var prev *soakLook
			if len(looks) > 0 {
				prev = &looks[len(looks)-1]
			}
			for s, v := range map[string]uint64{"soaksrc": l.srcTrim, "par": l.parTrim} {
				var pv uint64
				if prev != nil {
					pv = map[string]uint64{"soaksrc": prev.srcTrim, "par": prev.parTrim}[s]
				}
				if v > pv {
					lastAdv[s] = l.at
				}
			}
			isProducing := prev != nil && l.srcEnd > prev.srcEnd && l.srcEnd < uint64(c.bytes)
			if isProducing {
				producing++
			}

			// Holds: the end of one is the consumers' first checkpoint after
			// the deletion; the owner after a hand-over is read then.
			if hold != nil && l.digestSeq > hold.digestSeq && l.readyCoordinators >= 2 && livePod(t, r, "digest") != nil {
				t.Logf("trim progress: after %s (%v ago) the consumers checkpointed at +%v", hold.what,
					l.at.Sub(hold.at).Round(time.Second), l.at.Sub(began).Round(time.Second))
				refAll, hold = l.at, nil
				if sp != nil && !sp.holdEnded {
					sp.holdEnded, sp.srcAt, sp.parAt = true, l.srcTrim, l.parTrim
					for _, i := range sp.handovers {
						if handovers[i].after == "" {
							h := &handovers[i]
							h.holdEnded, h.srcAt, h.parAt = true, l.srcTrim, l.parTrim
							var held bool
							h.after, held = runOwner(t, run)
							h.served = held && h.after != h.before && slices.ContainsFunc(readySystemPods(t, coordinatorApp),
								func(p corev1.Pod) bool { return p.Name == h.after })
							t.Logf("hand-over at +%v: owner %s deleted; the run is now held by %q (held %v, a ready replica other than the deleted one: %v)",
								h.at.Sub(began).Round(time.Second), h.before, h.after, held, h.served)
							if forceFail {
								t.Fatalf("forced failure after the first hand-over (%s=1), to see the evidence path", envSoakForceFail)
							}
						}
					}
				}
			}
			sawTrims(handovers, l.at, l.srcTrim, l.parTrim)
			if sp != nil && sp.holdEnded && l.srcTrim > sp.srcAt && l.parTrim > sp.parAt {
				t.Logf("trim span from +%v closed at +%v: both trim points moved past the hold's end", sp.at.Sub(began).Round(time.Second),
					l.at.Sub(began).Round(time.Second))
				sp = nil
			}

			// The bound (P19), per trimmed stream and for par's node prefix:
			// within a span it may also hold what flowed since the span began.
			var extra time.Duration
			if sp != nil {
				extra = l.at.Sub(sp.at)
			} else {
				bounded++
				peakSrcFree, peakParFree = max(peakSrcFree, l.srcStored), max(peakParFree, l.parStored)
			}
			limitNow := uint64(bound) + uint64(float64(c.rate)*extra.Seconds())
			for s, stored := range map[string]uint64{"soaksrc's stream": l.srcStored, "par's node prefix": l.parStored} {
				if stored > limitNow {
					breaches = append(breaches, fmt.Sprintf("+%v: %s holds %s, more than the bound %s (lag %s + rate × (window %v + span %v) + margin %s)",
						l.at.Sub(began).Round(time.Second), s, mib(float64(stored)), mib(float64(limitNow)), mib(float64(c.lag)),
						c.window(), extra.Round(time.Second), mib(soakMargin)))
				}
			}

			// Trim progress, outside holds, while the source produces.
			switch {
			case hold != nil:
			case !isProducing:
				refAll = l.at
			default:
				checked++
				for _, s := range []string{"soaksrc", "par"} {
					ref := refAll
					if lastAdv[s].After(ref) {
						ref = lastAdv[s]
					}
					if l.at.Sub(ref) > c.progressWindow() {
						violations = append(violations, fmt.Sprintf("+%v: %s's trim point has not moved for %v (window %v)",
							l.at.Sub(began).Round(time.Second), s, l.at.Sub(ref).Round(time.Second), c.progressWindow()))
					}
				}
			}
			looks = append(looks, l)

			if l.srcEnd >= uint64(c.bytes) {
				b := streamBytes(t, run, "digest", pipeline.DefaultPort)
				if len(b) > 0 && b[len(b)-1] == '\n' {
					line, lineAt = string(b), time.Now()
					break
				}
			}
		}

		if !now.Before(nextKill) {
			nextKill = now.Add(c.killEvery)
			if len(round) == 0 {
				round = slices.Clone(kinds)
				rng.Shuffle(len(round), func(i, j int) { round[i], round[j] = round[j], round[i] })
			}
			r := getRun(t, run)
			var last soakLook
			if len(looks) > 0 {
				last = looks[len(looks)-1]
			}
			for i, kind := range round {
				k := soakKill{at: time.Now(), kind: kind, srcTrim: last.srcTrim, parTrim: last.parTrim}
				switch kind {
				case "soaksrc", "digest":
					if p := livePod(t, r, kind); p != nil {
						k.pod = p.Name
						if kind == "digest" {
							hold = holdAfter(hold, k.at, "deleting "+p.Name, digestSeqNow(t, run))
							openSpan(k.at)
						}
						deletePod(t, ns, p.Name, true)
					}
				case "par":
					var live []corev1.Pod
					for _, p := range replicaPods(t, run, "par") {
						if podLive(&p) {
							live = append(live, p)
						}
					}
					if len(live) > 0 {
						k.pod = live[rng.IntN(len(live))].Name
						deletePod(t, ns, k.pod, true)
					}
				case "coordinator":
					if ready := readySystemPods(t, coordinatorApp); len(ready) >= 2 {
						// The run's owner, so that the run is handed over.
						owner, _ := runOwner(t, run)
						if owner == "" || !slices.ContainsFunc(ready, func(p corev1.Pod) bool { return p.Name == owner }) {
							t.Logf("chaos: no ready coordinator claims the run (owner %q); skipping this coordinator deletion", owner)
							break
						}
						k.pod = owner
						// Its log, read just before the deletion: a loss it
						// logged must not go with the pod.
						if log, err := readCoordinatorLog(owner); err == nil {
							deletedLogs[owner] = tail(log, coordinatorLogKeep)
						} else {
							unreadLogs = append(unreadLogs, fmt.Sprintf("%s, before its deletion: %v", owner, err))
							t.Logf("chaos: reading the log of %s before its deletion: %v", owner, err)
						}
						hold = holdAfter(hold, k.at, "deleting the owner "+owner, digestSeqNow(t, run))
						openSpan(k.at)
						handovers = append(handovers, handover{at: k.at, before: owner, srcEndAtDeletion: last.srcEnd})
						sp.handovers = append(sp.handovers, len(handovers)-1)
						deletePod(t, names.SystemNamespace, owner, true)
					}
				}
				if k.pod != "" {
					kills = append(kills, k)
					round = append(round[:i:i], round[i+1:]...)
					t.Logf("chaos +%v: deleted %s %s (trim points %s / %s)", k.at.Sub(began).Round(time.Second), kind, k.pod,
						mib(float64(k.srcTrim)), mib(float64(k.parTrim)))
					break
				}
			}
		}
		time.Sleep(time.Second)
	}
	flowed := lineAt.Sub(began)
	t.Logf("digest wrote its line after %v: %q", flowed.Round(time.Second), strings.TrimSpace(line))

	// The final trim points, against the product's rule: soaksrc's stream
	// is consumed to its end by par; par's records up to digest's last
	// checkpoint. Each within one checkpoint interval and one segment
	// (the trim point is at most the producer's own last checkpoint, and
	// rounds down to a segment start), waited for over the trim window.
	tol := uint64(soakCkpt + soakSegment)
	var final soakLook
	var parRule uint64
	waitFor(t, c.window()+soakSample, "the final trim points", func() bool {
		final = lookSoak(t, run)
		withStore(t, func(s *objstore.S3) error {
			ck, err := stream.LatestCheckpoint(context.Background(), s, keyPrefix, ns, string(run.UID), "digest")
			if ck != nil {
				parRule = ck.In
			}
			return err
		})
		return final.srcTrim+tol >= uint64(c.bytes) && final.parTrim+tol >= parRule
	})
	sawTrims(handovers, final.at, final.srcTrim, final.parTrim)
	t.Logf("final trim points: soaksrc %d of %d (rule %d), par %d (rule: digest's last checkpoint in %d)",
		final.srcTrim, final.srcEnd, c.bytes, final.parTrim, parRule)
	require.LessOrEqual(t, final.srcTrim, uint64(c.bytes))
	require.LessOrEqual(t, final.parTrim, parRule)

	want := <-wantCh
	require.Equal(t, want, line, "digest's line")

	r := waitFinished(t, run, c.linger()+5*time.Minute)
	// Running time, from the test's monotonic clock like every duration
	// here: Run.status.completionTime is the cluster's wall clock, which
	// also counts a suspension of the host.
	succeededAfter := time.Since(began)
	requirePhase(t, v1.RunSucceeded, r)
	require.Empty(t, lostIn(r))
	r = requireReleased(t, run, 2*time.Minute)
	gone := waitRunGone(t, run, 3*retentionSweep)
	t.Logf("retention: the run's prefix was empty %v after the release was recorded (%v after completion)",
		gone.Round(time.Second), time.Since(r.Status.CompletionTime.Time).Round(time.Second))
	cnt.take(sc.coordinators(t), false)
	scrapedAfter := time.Since(began) // the counters' last scrape, in running time
	requireNoCoordinatorOOM(t)

	// No attempt or replica ended with the shim's fatal exit; containers
	// the kernel killed for memory are counted apart from the deletions.
	pods, _ := rec.stop()
	floor, lost, replaced := c.measuredFloor(began, kills, pods, rec.startedAt())
	ours := map[string]bool{}
	for _, k := range kills {
		ours[k.pod] = true
	}
	replicaStarts, memKills, other137 := 0, 0, 0
	for name, p := range pods {
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != names.NodeContainer || cs.State.Terminated == nil {
				continue
			}
			tm := cs.State.Terminated
			require.NotEqual(t, int32(names.ExitFatal), tm.ExitCode, "pod %s ended with exit %d", name, names.ExitFatal)
			switch {
			case tm.Reason == "OOMKilled":
				memKills++
				t.Logf("memory kill: pod %s (exit %d)", name, tm.ExitCode)
			case tm.ExitCode == 137 && !ours[name]:
				other137++
				t.Logf("killed (137) without a deletion of the test: pod %s, reason %q", name, tm.Reason)
			}
		}
		if p.Labels[names.LabelNode] == "par" && podSlot(p) >= 0 && nodeStarted(p) {
			replicaStarts++
		}
	}

	// Trims happened, and restarts after trims; the hand-overs.
	afterTrims := map[string]int{}
	for _, k := range kills {
		if k.srcTrim > 0 && k.parTrim > 0 {
			afterTrims[k.kind]++
		}
	}
	// After each deletion of the owner, the run must be held by a ready
	// coordinator other than the deleted one, and both trim points must
	// move under it (unless the source ended within a trim window of the
	// deletion). (That the owner changed is true by construction: the old
	// one was deleted.)
	realHandovers := 0
	for _, h := range handovers {
		moved := "both trim points moved " + h.trimsMovedAfter.Round(time.Second).String() + " after"
		ended := h.srcEndAtDeletion+uint64(float64(c.rate)*c.window().Seconds()) >= uint64(c.bytes)
		if !h.trimsMoved {
			moved = "the trim points did not move past the hold's end before the source ended"
			require.True(t, ended, "after the hand-over at +%v the trim points never moved, and the source had not ended", h.at.Sub(began).Round(time.Second))
		}
		if h.after != "" || !ended {
			require.True(t, h.served, "after the deletion of the owner %s at +%v the run is held by %q, not by another ready coordinator",
				h.before, h.at.Sub(began).Round(time.Second), h.after)
		}
		if h.served {
			realHandovers++
		}
		t.Logf("hand-over at +%v: %s → %s; %s", h.at.Sub(began).Round(time.Second), h.before, h.after, moved)
	}
	// No coordinator answered a session with a final loss: the logs of
	// the deleted coordinators (read before each deletion) and of the
	// live ones.
	logs, unread := liveCoordinatorLogs()
	unreadLogs = append(unreadLogs, unread...)
	for pod, log := range deletedLogs {
		logs["deleted "+pod] = log
	}
	for pod, log := range logs {
		for _, l := range strings.Split(log, "\n") {
			require.NotContains(t, l, lostLogPhrase, "coordinator %s", pod)
		}
	}
	t.Logf("coordinator logs checked for %q: %d (%d of deleted coordinators); not readable: %d", lostLogPhrase, len(logs), len(deletedLogs), len(unreadLogs))
	// Every log is read, or the check above says nothing about it.
	require.Empty(t, unreadLogs, "coordinator logs that could not be read (a final loss logged there would go unseen)")
	t.Logf("deletions: %d (%v after trims); hand-overs %d (%d moved the run); memory kills %d, other exits 137 %d; attempts soaksrc %d digest %d; par replica pods started %d",
		len(kills), afterTrims, len(handovers), realHandovers, memKills, other137, attempt(r, "soaksrc"), attempt(r, "digest"), replicaStarts)
	t.Logf("trimmed in Run.status (max seen): soaksrc %d, par %d; runnel_stream_trimmed_bytes max %.0f", maxStatus["soaksrc"], maxStatus["par"], maxGauge)
	for _, kind := range kinds {
		require.Positive(t, afterTrims[kind], "no %s deletion after trims began", kind)
	}
	require.Positive(t, realHandovers, "no coordinator deletion handed the run over")
	require.GreaterOrEqual(t, attempt(r, "soaksrc"), 2)
	require.GreaterOrEqual(t, attempt(r, "digest"), 2)
	require.Greater(t, replicaStarts, 4)
	require.Positive(t, maxStatus["soaksrc"], "soaksrc's port never showed a trim point in Run.status")
	require.Positive(t, maxStatus["par"], "par's port never showed a trim point in Run.status")
	require.Positive(t, maxGauge, "runnel_stream_trimmed_bytes never moved")

	// The measurements.
	deleted := cnt.totals("runnel_coordinator_deleted_objects_total")
	requests := cnt.totals("runnel_store_request_duration_seconds_count")
	cost, total := 0.0, 0.0
	for op, n := range requests {
		total += n
		switch op {
		case "put", "list":
			cost += n / 1000 * pricePerKPut
		case "get", "head":
			cost += n / 1000 * pricePerKGet
		default:
			cost += n / 1000 * pricePerKFree
		}
	}
	var rss []string
	for pod, v := range cnt.peakRSS {
		rss = append(rss, fmt.Sprintf("%s %s", pod, mib(v)))
	}
	sort.Strings(rss)
	nominal := time.Duration(float64(c.bytes) / float64(c.rate) * float64(time.Second))
	delivered := float64(c.bytes) / flowed.Seconds()
	gibs := float64(c.bytes) / (1 << 30)
	minutes := scrapedAfter.Minutes()
	samples := len(looks)
	t.Logf("MEASURE time to the digest %v (nominal %v), to Succeeded %v; pace %s/s, delivered %s/s (%.0f %%; floor %.0f %%, from %v lost: pod replacements measured %v, plus %v per deletion); lost per deletion %v",
		flowed.Round(time.Second), nominal.Round(time.Second), succeededAfter.Round(time.Second),
		mib(float64(c.rate)), mib(delivered), 100*delivered/float64(c.rate), 100*floor, lost.Round(time.Second),
		roundAll(replaced), c.replayLoss(),
		((flowed - nominal) / time.Duration(max(len(kills), 1))).Round(100*time.Millisecond))
	t.Logf("MEASURE peak bucket %s (%s before the soak; peak beyond it %s); peak run prefix %s; samples %d",
		gib(peakBucket), gib(baseline), gib(peakBucket-baseline), gib(peakRun), samples)
	t.Logf("MEASURE peak stored against the bound %s: soaksrc's stream %s (outside spans %s), par's node prefix %s (outside spans %s)",
		mib(float64(bound)), mib(float64(peakSrc)), mib(float64(peakSrcFree)), mib(float64(peakPar)), mib(float64(peakParFree)))
	t.Logf("MEASURE coverage: of %d samples, %d with the source producing, %d under the trim-progress check (%.0f %%), %d under the bound without a span's extra (%.0f %%)",
		samples, producing, checked, 100*float64(checked)/float64(max(samples, 1)), bounded, 100*float64(bounded)/float64(max(samples, 1)))
	t.Logf("MEASURE peak coordinator resident memory (process_resident_memory_bytes of each pod's scrape, every %v): %s", soakSample, strings.Join(rss, ", "))
	t.Logf("MEASURE store requests by op (all coordinators, lower bounds; a listing counts once per page plus once):%s; total %.0f, %.0f per GiB, %.0f per minute",
		sortedTotals(requests), total, total/gibs, total/minutes)
	t.Logf("MEASURE running time: to the digest %v, to Succeeded %v, to the last scrape %v (the test's monotonic clock; a suspension of the host is not counted)",
		flowed.Round(time.Second), succeededAfter.Round(time.Second), scrapedAfter.Round(time.Second))
	t.Logf("MEASURE at S3 list prices of %s: $%.4f (PUT/LIST $%.4f per 1000, GET/HEAD $%.4f per 1000, DELETE free); $%.4f per GiB",
		pricesDate, cost, pricePerKPut, pricePerKGet, cost/gibs)
	t.Logf("MEASURE deleted objects by reason:%s (loser %.0f)", sortedTotals(deleted), deleted["loser"])
	t.Logf("MEASURE deleted bytes by reason:%s", sortedTotals(cnt.totals("runnel_coordinator_deleted_bytes_total")))
	t.Logf("MEASURE deletions dropped:%s", sortedTotals(cnt.totals("runnel_coordinator_deletions_dropped_total")))
	t.Logf("MEASURE retention runs:%s", sortedTotals(cnt.totals("runnel_coordinator_retention_runs_total")))
	t.Logf("MEASURE deletions by kind: %v; hand-overs %d; memory kills %d", kindCounts(kills), realHandovers, memKills)
	for _, reason := range []string{"checkpoint", "epoch", "trim", "retention"} {
		require.Positive(t, deleted[reason], "no deletion of reason %s was counted", reason)
	}
	require.Empty(t, breaches, "the bound (P19)")
	require.Empty(t, violations, "trim progress")
	require.GreaterOrEqual(t, delivered, floor*float64(c.rate), "delivered %s/s, below %.0f %% of the pace", mib(delivered), 100*floor)
	require.Positive(t, peakBucket)
}

// roundAll is ds rounded to 100 ms, for a log line.
func roundAll(ds []time.Duration) []time.Duration {
	out := make([]time.Duration, len(ds))
	for i, d := range ds {
		out[i] = d.Round(100 * time.Millisecond)
	}
	return out
}

// kindCounts counts the deletions by kind.
func kindCounts(kills []soakKill) map[string]int {
	out := map[string]int{}
	for _, k := range kills {
		out[k.kind]++
	}
	return out
}

// TestSoakSmall: the soak at 2 GiB, lag limit 64 MiB, bucket limit 1 GiB,
// a deletion every 20 s. Its rate, 8 MiB/s, keeps each trimmed stream's
// bound (soakConfig.streamBound) at 272 MiB, two streams' at 544 MiB,
// leaving 30 s of a hand-over before the limit.
func TestSoakSmall(t *testing.T) {
	runSoak(t, soakConfig{bytes: 2 << 30, rate: 8 << 20, lag: 64 << 20, limit: 1 << 30, killEvery: 20 * time.Second, seed: 11})
}

// TestSoak: the soak proper, $RUNNEL_SOAK_BYTES (default 32Gi) at
// $RUNNEL_SOAK_RATE (default 8Mi per second: the pace the small soak has
// proven on a kind node in a shared 8 GB VM; 32Mi needs memory to spare),
// the default lag limit (1 GiB: each trimmed stream's bound 1,232 MiB at
// 8 MiB/s, two streams' 2,464 MiB, leaving almost six minutes of a
// hand-over before the limit), bucket limit 8 GiB, a deletion every
// minute. Only with $RUNNEL_KIND_SOAK=1 (`make soak-kind`).
func TestSoak(t *testing.T) {
	if os.Getenv(envKindSoak) != "1" {
		t.Skipf("the soak runs only with %s=1 (make soak-kind)", envKindSoak)
	}
	quantity := func(env, def string) int64 {
		s := os.Getenv(env)
		if s == "" {
			s = def
		}
		q, err := resource.ParseQuantity(s)
		require.NoError(t, err, env)
		require.Positive(t, q.Value(), env)
		return q.Value()
	}
	runSoak(t, soakConfig{
		bytes: quantity(envSoakBytes, "32Gi"), rate: quantity(envSoakRate, "8Mi"),
		// The default lag limit (1 GiB) makes the enforced bound
		// (1,232 MiB per trimmed stream at 8 MiB/s) seven to eight times
		// the peaks the 32 GiB soak observed (157 and 184 MiB), so a
		// trimming lag of up to about 2.5 minutes that keeps moving would
		// pass it (ruling P26: kept, and described as such, rather than
		// rerun in a VM out of memory). The tighter nets are the local
		// chaos test and TestSoakSmall (bound 272 MiB at the same pace).
		// A rerun on a machine with memory to spare should derive the lag
		// limit from the pace as TestSoakSmall does.
		lag: 1 << 30, limit: 8 << 30, killEvery: time.Minute, seed: 12,
	})
}
