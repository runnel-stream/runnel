// Package trimchaos runs the soak pipeline locally, as OS processes against
// MinIO: soaksrc (checkpoint) → par (cat as a parallel node, 4 replicas,
// batch mode) → digest (checkpoint, one output), with trimConsumed, two
// coordinators and lag limits on both edges, while node processes, replicas
// and coordinators are killed. It is apart from test/e2e so that it has its
// own go test time budget. The tests skip unless RUNNEL_TEST_S3_ENDPOINT is
// set.
package trimchaos

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/harness"
	"runnel.stream/runnel/test/progs/soak"
)

func TestMain(m *testing.M) { harness.Main(m) }

const (
	soakSeed   = 97
	lagLimit   = 8 << 20
	segment    = 1 << 20
	batchBytes = 1 << 20
	replicas   = 4
	// ckptBytes is what soaksrc writes and digest reads between two
	// checkpoints.
	ckptBytes    = 4 << 20
	trimInterval = 200 * time.Millisecond
	trimSettle   = time.Second
	// batchLeaseGrace is how long a batch the old owner leased holds par's
	// in-order release back after a hand-over, when its replica does not
	// claim it again first.
	batchLeaseGrace = 2 * time.Second
	// margin is what a trimmed stream or par's records may hold beyond the
	// lag limit and what flows in the window (ruling P19): the producer
	// window granted before the lag limit holds a producer back (16 MiB),
	// the segments the trim point rounds down by and the one partly
	// written, the batches the replicas hold and their losers' parts.
	margin = 32 << 20
	// passAllowance is what a trim decision possible at some moment may
	// take beyond the two trim intervals before its marker shows in a
	// listing: one trim pass's own store requests (its listings, the
	// checkpoint and cut reads and the marker's PUT) on a loaded machine,
	// and the period of the test's poll that sees the marker. The second is
	// a stated allowance, about four times the worst pass measured on this
	// machine under load (253-275 ms at load averages 8-21, task 11's
	// re-review), not derived from a setting.
	passAllowance = time.Second + pollEvery
	// pollEvery is the period of the trim watcher and of the waits on the
	// coordinators' status.
	pollEvery = 50 * time.Millisecond
	// trimWithin is how long after the store shows the facts that allow a
	// trim (a consumer's checkpoint or released batch, the producer's
	// checkpoint) the trim point may take to reach what they allow.
	trimWithin = 2*trimInterval + passAllowance
)

var (
	envChaosSeed = names.EnvPrefix + "CHAOS_SEED" // pins the chaos RNG
	// envFull runs the long form of TestTrimUnderChaos: 4 GiB.
	envFull = names.EnvPrefix + "TRIMCHAOS_FULL"
)

// chaosRNG returns the chaos RNG, seeded from $RUNNEL_CHAOS_SEED or the
// clock; the seed is logged so that a failure can be reproduced.
func chaosRNG(t *testing.T) *rand.Rand {
	t.Helper()
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv(envChaosSeed); s != "" {
		var err error
		seed, err = strconv.ParseUint(s, 10, 64)
		require.NoError(t, err, envChaosSeed)
	}
	t.Logf("chaos seed %d (pin with %s=%d)", seed, envChaosSeed, seed)
	return rand.New(rand.NewPCG(seed, seed))
}

// startCluster starts two coordinators with a short trim interval and
// settle period and a fast retention sweep.
func startCluster(t *testing.T) *harness.Cluster {
	return harness.Start(t, harness.Options{
		Coordinators:    2,
		Segment:         stream.Options{SegmentBytes: segment, SegmentAge: 100 * time.Millisecond},
		TrimInterval:    trimInterval,
		TrimSettle:      trimSettle,
		BatchLeaseGrace: batchLeaseGrace,
		RetentionSweep:  200 * time.Millisecond,
		RetentionAdopt:  -1,
	})
}

// soakNodes is the soak pipeline for n bytes (0: endless) at rate bytes per
// second, with a lag limit of lagLimit on both edges.
func soakNodes(c *harness.Cluster, n, rate uint64) []harness.Node {
	lag := uint64(lagLimit)
	ckpt := "-ckpt-bytes=" + strconv.Itoa(ckptBytes)
	return []harness.Node{
		{ID: "soaksrc", Mode: stream.ModeCheckpoint, Cmd: []string{c.Prog("soaksrc"),
			"-bytes=" + strconv.FormatUint(n, 10), "-seed=" + strconv.Itoa(soakSeed), "-rate=" + strconv.FormatUint(rate, 10), ckpt}},
		{ID: "par", Cmd: []string{"cat"}, Replicas: replicas,
			Input:    &coord.EdgeRef{Node: "soaksrc", Port: "output", LagLimit: &lag},
			Parallel: &coord.ParallelSpec{MaxReplicas: replicas, BatchBytes: batchBytes, Process: names.ProcessBatch}},
		{ID: "digest", Mode: stream.ModeCheckpoint, Cmd: []string{c.Prog("digest"), ckpt},
			Input: &coord.EdgeRef{Node: "par", Port: "output", LagLimit: &lag}},
	}
}

// soakNodeIDs are the pipeline's nodes.
var soakNodeIDs = []string{"soaksrc", "par", "digest"}

// bound is what a trimmed stream (or par's records) may hold at a rate
// when no trim has been held up for a hand-over (ruling P19): the lag
// limit, what flows in a settle period, two trim intervals and one
// checkpoint interval, and the margin. During a hand-over that began extra
// ago it may hold what flowed meanwhile too.
func bound(rate uint64, extra time.Duration) int64 {
	window := trimSettle + 2*trimInterval + time.Duration(float64(ckptBytes)/float64(rate)*float64(time.Second)) + extra
	return int64(lagLimit) + int64(float64(rate)*window.Seconds()) + margin
}

// sample is one look at the store.
type sample struct {
	at                 time.Time
	srcStored, srcTrim uint64 // soaksrc's stream: bytes stored, trim point
	srcEnd             uint64 // the end of soaksrc's stream as stored
	parStored, parTrim uint64 // par's node prefix: bytes stored, records' trim start
	bucket             int64  // the whole bucket
}

// trimPoints lists only the trim markers of soaksrc's stream and of par's
// records: cheap enough to poll.
func trimPoints(c *harness.Cluster, r *harness.Run) (src, par uint64, err error) {
	ctx := context.Background()
	objs, err := c.Store().List(ctx, r.StreamPrefix("soaksrc", "output")+"trim/")
	if err != nil {
		return 0, 0, err
	}
	for _, o := range objs {
		if at, ok := stream.ParseTrimKey(o.Key); ok {
			src = max(src, at)
		}
	}
	prefix := parTrimPrefix(c, r)
	objs, err = c.Store().List(ctx, prefix)
	if err != nil {
		return 0, 0, err
	}
	for _, o := range objs {
		if in, err := strconv.ParseUint(strings.TrimPrefix(o.Key, prefix), 10, 64); err == nil {
			par = max(par, in)
		}
	}
	return src, par, nil
}

func parPrefix(c *harness.Cluster, r *harness.Run) string {
	return stream.NodePrefix(c.Prefix(), harness.Namespace, r.Topology().RunUID, "par")
}

func parTrimPrefix(c *harness.Cluster, r *harness.Run) string {
	return parPrefix(c, r) + "batches/trim/"
}

// takeSample lists soaksrc's stream and par's node prefix and sums the
// bucket.
func takeSample(c *harness.Cluster, r *harness.Run) (sample, error) {
	ctx := context.Background()
	s := sample{at: time.Now()}
	objs, err := c.Store().List(ctx, r.StreamPrefix("soaksrc", "output"))
	if err != nil {
		return s, err
	}
	for _, o := range objs {
		s.srcStored += uint64(o.Size)
		if at, ok := stream.ParseTrimKey(o.Key); ok {
			s.srcTrim = max(s.srcTrim, at)
		}
		if _, at, ok := stream.ParseSegmentKey(o.Key); ok {
			s.srcEnd = max(s.srcEnd, at+uint64(o.Size))
		}
	}
	prefix := parPrefix(c, r)
	objs, err = c.Store().List(ctx, prefix)
	if err != nil {
		return s, err
	}
	for _, o := range objs {
		s.parStored += uint64(o.Size)
		if rel, ok := strings.CutPrefix(o.Key, prefix+"batches/trim/"); ok {
			if in, err := strconv.ParseUint(rel, 10, 64); err == nil {
				s.parTrim = max(s.parTrim, in)
			}
		}
	}
	s.bucket, err = c.StoredBytes("")
	return s, err
}

// lostErrors returns, per node, a final error of kind lost the coordinators
// report for it (none: an empty map).
func lostErrors(r *harness.Run) map[string]string {
	out := map[string]string{}
	for _, n := range soakNodeIDs {
		st, found, err := r.Status(n)
		if err == nil && found && st.LastError != nil && st.LastError.Kind == wire.KindLost {
			out[n] = st.LastError.Message
		}
	}
	return out
}

// requireNoFatalExit fails if any attempt of any node (any replica) ended
// with the shim's fatal exit (89), the exit of a final error such as lost.
func requireNoFatalExit(t *testing.T, r *harness.Run) {
	t.Helper()
	for _, n := range soakNodeIDs {
		require.NotContains(t, r.ExitCodes(n), names.ExitFatal, "%s: an attempt ended with exit %d", n, names.ExitFatal)
	}
}

// requireCheckpointStates checks that every stored checkpoint of node has a
// state under stream.MaxStateBytes.
func requireCheckpointStates(t *testing.T, c *harness.Cluster, r *harness.Run, node string) {
	t.Helper()
	ctx := context.Background()
	uid := r.Topology().RunUID
	seqs, err := stream.ListCheckpoints(ctx, c.Store(), c.Prefix(), harness.Namespace, uid, node)
	require.NoError(t, err)
	require.NotEmpty(t, seqs, "%s checkpointed", node)
	for _, seq := range seqs {
		data, _, err := c.Store().Get(ctx, stream.CheckpointKey(c.Prefix(), harness.Namespace, uid, node, seq))
		if errors.Is(err, objstore.ErrNotFound) {
			continue // cleaned up since the listing
		}
		require.NoError(t, err)
		var ck stream.Checkpoint
		require.NoError(t, json.Unmarshal(data, &ck))
		require.NotEmpty(t, ck.State)
		require.Less(t, len(ck.State), stream.MaxStateBytes, "%s checkpoint %d", node, seq)
	}
}

// digestLine is what digest wrote: its output stream, never trimmed (no
// node reads it).
func digestLine(r *harness.Run) string { return string(r.Stream("digest", "output")) }

// wantLine is what digest must write for n bytes of soaksrc's stream.
func wantLine(n uint64) string { return soak.Result(soak.Digest(soakSeed, n), n) }

// freeSpace is the free space of the file system holding dir; ok is false
// when it cannot be read.
func freeSpace(dir string) (free uint64, ok bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, false
	}
	return uint64(st.Bavail) * uint64(st.Bsize), true
}

// trimObs is one look at the trim points and at what the product's rule
// lets them reach, from the store alone, as the janitor decides
// (internal/coord/trimpoint.go):
//
//   - soaksrc's stream (trimUpTo, then Log.Trim): the smaller of soaksrc's
//     bound (the out of the newest checkpoint stored by its newest recorded
//     attempt) and par's safe offset (its first unreleased input offset,
//     minus one: the byte delivered before a batch), rounded down to the
//     start of the segment holding it, so at least that minus one segment;
//   - par's records (parallelTrimPoints, parallelTrimStart): digest's safe
//     offset (the in of the newest checkpoint stored by its newest recorded
//     attempt) on par's output; the first batch kept is the one whose
//     output reaches past it, and cat's output offsets are its input
//     offsets, so the marker is at least that minus one batch (a batch is
//     cut at the line ending after batchBytes: plus one line).
type trimObs struct {
	at, done            time.Time // when the look began and ended
	srcTrim, parTrim    uint64
	srcTarget           uint64 // what soaksrc's stream may be trimmed to
	srcOK               bool   // srcTarget is known (both facts exist)
	parTarget           uint64 // what par's records may be trimmed to
	parOK               bool
	srcAttempt          int // soaksrc's and digest's newest recorded attempts
	digestAttempt       int
	spanSeq, spanSeqEnd int  // the watch's span counter at the look's start and end
	inSpan              bool // a span was open at the look's start
}

// srcSlack and parSlack are how far below its target a trim point may
// stay once the decision has been made (see trimObs).
const (
	srcSlack = segment
	parSlack = batchBytes + soak.DefaultLine
)

// newestOwnCheckpoint is the newest checkpoint stored by node's newest
// recorded attempt, from a listing of its checkpoints taken before the
// listing of its attempts (the janitor's order); ok is false while that
// attempt has stored none.
func newestOwnCheckpoint(c *harness.Cluster, r *harness.Run, node string) (ck stream.Checkpoint, attempt int, ok bool, err error) {
	ctx := context.Background()
	uid := r.Topology().RunUID
	seqs, err := stream.ListCheckpoints(ctx, c.Store(), c.Prefix(), harness.Namespace, uid, node)
	if err != nil {
		return ck, 0, false, err
	}
	attempts, err := stream.ListAttempts(ctx, c.Store(), c.Prefix(), harness.Namespace, uid, node)
	if err != nil || len(attempts) == 0 {
		return ck, 0, false, err
	}
	attempt = attempts[len(attempts)-1]
	for i := len(seqs) - 1; i >= 0; i-- {
		data, _, err := c.Store().Get(ctx, stream.CheckpointKey(c.Prefix(), harness.Namespace, uid, node, seqs[i]))
		if errors.Is(err, objstore.ErrNotFound) {
			continue // cleaned up since the listing: an older one
		}
		if err != nil {
			return ck, attempt, false, err
		}
		if err := json.Unmarshal(data, &ck); err != nil {
			return ck, attempt, false, err
		}
		if ck.Epoch == attempt {
			return ck, attempt, true, nil
		}
	}
	return ck, attempt, false, nil
}

// observe takes one trimObs: first the trim points, then the facts.
func observe(c *harness.Cluster, r *harness.Run) (trimObs, error) {
	o := trimObs{at: time.Now()}
	var err error
	if o.srcTrim, o.parTrim, err = trimPoints(c, r); err != nil {
		return o, err
	}
	src, srcAttempt, srcOK, err := newestOwnCheckpoint(c, r, "soaksrc")
	if err != nil {
		return o, err
	}
	ctx := context.Background()
	k := r.BatchKey("par")
	v, err := batch.ListReleased(ctx, c.Store(), k, []string{"output"})
	if err != nil {
		return o, err
	}
	first, err := v.FirstUnreleased(ctx, c.Store(), k)
	if err != nil {
		return o, err
	}
	dig, digestAttempt, digOK, err := newestOwnCheckpoint(c, r, "digest")
	if err != nil {
		return o, err
	}
	o.srcAttempt, o.digestAttempt = srcAttempt, digestAttempt
	if srcOK && first > 0 {
		o.srcTarget, o.srcOK = min(src.Out["output"], first-1), true
	}
	if digOK {
		o.parTarget, o.parOK = dig.In, true
	}
	o.done = time.Now()
	return o, nil
}
