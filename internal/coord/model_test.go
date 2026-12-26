package coord

// A model of trimming, checkpoint cleanup and recovery (final review, area
// B): checkpoint cleanup (stream.CheckpointsToDelete, a random part of its
// result deleted) and the trim bounds (newestOwnCheckpoint, as safeOffset
// and producerBound use it) interleaved over many steps, over the real
// store functions, with HELLOs split into record, choose and epoch start,
// several attempts in flight at once (two owners), and stale older
// attempts storing late checkpoints with higher sequence numbers.
// Invariant: recovery's choice never points below a trim bound decided
// before it: every epoch start (choice.Out) and every resume (choice.In)
// is at or above every trim bound decided earlier.
//
// The default size (modelSeeds seeds of modelSteps steps) runs in a few
// seconds; RUNNEL_MODEL_SEEDS=<n> runs n seeds (the reviewer ran 20000). A
// failure names its seed and step.
//
// To see it fail: bound the trim by the newest checkpoint by sequence
// alone, of any attempt, by making newestOwnCheckpoint (trimpoint.go)
// return stream.LatestCheckpoint(ctx, s, prefix, ns, run, node). The test
// then fails at seed 0, step 34: an attempt starts its epoch below a trim
// bound.

import (
	"context"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
)

// The default size of the model test; RUNNEL_MODEL_SEEDS overrides the
// seeds.
const (
	modelSeeds = 500
	modelSteps = 120
)

type mAttempt struct {
	num     int
	phase   int // 1 recorded, 2 chosen, 3 started, 4 superseded
	choice  *stream.Checkpoint
	in, out uint64
}

func TestModelTrimCleanupRecovery(t *testing.T) {
	seeds := int64(modelSeeds)
	if v := os.Getenv("RUNNEL_MODEL_SEEDS"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		require.NoError(t, err, "RUNNEL_MODEL_SEEDS")
		seeds = n
	}
	for seed := int64(0); seed < seeds; seed++ {
		modelRun(t, seed)
	}
}

// modelRun plays one seed of the model.
func modelRun(t *testing.T, seed int64) {
	const prefix = "p"
	ctx := context.Background()
	k := stream.Key{Namespace: testNS, RunUID: testRun, Node: "n", Port: "output"}
	step := 0
	defer func() {
		if t.Failed() {
			t.Logf("the model failed at seed %d, step %d", seed, step)
		}
	}()
	rng := rand.New(rand.NewSource(seed))
	mem := objstore.NewMem()
	keep := []int{0, 1, 16}[rng.Intn(3)]
	var atts []*mAttempt
	var nextSeq uint64 = 1
	var maxIn, maxOut uint64
	maxEpochInStore := func() int {
		objs, err := mem.List(ctx, stream.PortPrefix(prefix, k))
		require.NoError(t, err)
		m := 0
		for _, o := range objs {
			if e, _, ok := stream.ParseEpochKey(o.Key); ok && e > m {
				m = e
			}
		}
		return m
	}
	startsAbove := func(port string, epoch int) []uint64 {
		objs, err := mem.List(ctx, stream.PortPrefix(prefix, k))
		require.NoError(t, err)
		var out []uint64
		for _, o := range objs {
			if e, s, ok := stream.ParseEpochKey(o.Key); ok && e > epoch && strings.HasSuffix(o.Key, ".epoch") {
				out = append(out, s)
			}
		}
		return out
	}
	for ; step < modelSteps; step++ {
		switch r := rng.Intn(100); {
		case r < 12: // a new attempt records itself
			n := 1
			for _, a := range atts {
				n = max(n, a.num+1)
			}
			if maxEpochInStore() >= n {
				continue
			}
			require.NoError(t, stream.RecordAttempt(ctx, mem, prefix, testNS, testRun, "n", n))
			atts = append(atts, &mAttempt{num: n, phase: 1})
		case r < 22: // a recorded attempt chooses
			for _, a := range atts {
				if a.phase == 1 && rng.Intn(2) == 0 {
					if maxEpochInStore() > a.num {
						a.phase = 4
						break
					}
					ck, _, err := stream.LatestValidCheckpoint(ctx, mem, prefix, testNS, testRun, "n", a.num, startsAbove)
					require.NoError(t, err)
					a.choice, a.phase = ck, 2
					break
				}
			}
		case r < 32: // a chosen attempt starts its epoch
			for _, a := range atts {
				if a.phase == 2 && rng.Intn(2) == 0 {
					if maxEpochInStore() > a.num {
						a.phase = 4
						break
					}
					var in, out uint64
					if a.choice != nil {
						in, out = a.choice.In, a.choice.Out["output"]
					}
					require.GreaterOrEqual(t, out, maxOut, "seed %d step %d: attempt %d starts its epoch at %d below a trim bound %d (choice %+v)", seed, step, a.num, out, maxOut, a.choice)
					require.GreaterOrEqual(t, in, maxIn, "seed %d step %d: attempt %d resumes its input at %d below a trim bound %d (choice %+v)", seed, step, a.num, in, maxIn, a.choice)
					require.NoError(t, mem.PutIfAbsent(ctx, stream.EpochKey(prefix, k, a.num, out), nil, 0))
					a.in, a.out, a.phase = in, out, 3
					break
				}
			}
		case r < 70: // a started attempt (live or stale) stores a checkpoint
			var live []*mAttempt
			for _, a := range atts {
				if a.phase == 3 {
					live = append(live, a)
				}
			}
			if len(live) == 0 {
				continue
			}
			a := live[rng.Intn(len(live))]
			a.in += uint64(rng.Intn(50))
			a.out += uint64(rng.Intn(50))
			ck := stream.Checkpoint{Seq: nextSeq, Epoch: a.num, In: a.in, Out: map[string]uint64{"output": a.out}}
			nextSeq++
			require.NoError(t, stream.SaveCheckpoint(ctx, mem, prefix, testNS, testRun, "n", ck))
		case r < 85: // cleanup pass, a random subset of its result deleted
			objs, err := stream.CheckpointsToDelete(ctx, mem, prefix, testNS, testRun, "n", []string{"output"}, keep, nil)
			require.NoError(t, err)
			for _, o := range objs {
				if rng.Intn(4) != 0 {
					require.NoError(t, mem.Delete(ctx, o.Key))
				}
			}
		default: // a trim decision
			ck, err := newestOwnCheckpoint(ctx, mem, prefix, testNS, testRun, "n", nil)
			require.NoError(t, err)
			if ck != nil {
				maxIn, maxOut = max(maxIn, ck.In), max(maxOut, ck.Out["output"])
			}
		}
	}
}
