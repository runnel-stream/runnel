package stream

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
)

// choiceFixture writes checkpoints and attempt records of cpNode.
type choiceFixture struct {
	t *testing.T
	s *objstore.Mem
}

func newChoiceFixture(t *testing.T) *choiceFixture {
	return &choiceFixture{t: t, s: objstore.NewMem()}
}

func (f *choiceFixture) record(attempts ...int) {
	f.t.Helper()
	for _, a := range attempts {
		require.NoError(f.t, RecordAttempt(context.Background(), f.s, cpPrefix, cpNS, cpRun, cpNode, a))
	}
}

// save stores checkpoint seq of attempt with input offset in and output
// offset out on port "out" (no port when out is negative: a sink).
func (f *choiceFixture) save(seq uint64, attempt int, in uint64, out int64) {
	f.t.Helper()
	c := Checkpoint{Seq: seq, Epoch: attempt, In: in, Out: map[string]uint64{}}
	if out >= 0 {
		c.Out["out"] = uint64(out)
	}
	require.NoError(f.t, SaveCheckpoint(context.Background(), f.s, cpPrefix, cpNS, cpRun, cpNode, c))
}

func (f *choiceFixture) choose(attempt int, starts map[string]map[int]uint64) (*Checkpoint, uint64) {
	f.t.Helper()
	c, highest, err := LatestValidCheckpoint(context.Background(), f.s, cpPrefix, cpNS, cpRun, cpNode, attempt, startsAbove(starts))
	require.NoError(f.t, err)
	return c, highest
}

func TestAttemptRecords(t *testing.T) {
	ctx := context.Background()
	f := newChoiceFixture(t)
	require.Equal(t, "runnel/default/runs/run-1/nodes/agg/attempts/0000000007", AttemptKey(cpPrefix, cpNS, cpRun, cpNode, 7))

	got, err := ListAttempts(ctx, f.s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Empty(t, got, "a run of an older version has none")

	f.record(12, 3, 3, 1) // a reconnect finds its record: success
	got, err = ListAttempts(ctx, f.s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Equal(t, []int{1, 3, 12}, got)

	f.s.FailNext(objstore.OpPut, 1, errors.New("down"))
	require.Error(t, RecordAttempt(ctx, f.s, cpPrefix, cpNS, cpRun, cpNode, 13))

	// A folder placeholder or another stray key is skipped, not an error
	// that would make every HELLO of the node retryable for ever.
	putRaw(t, f.s, AttemptsPrefix(cpPrefix, cpNS, cpRun, cpNode), nil)
	putRaw(t, f.s, AttemptsPrefix(cpPrefix, cpNS, cpRun, cpNode)+"x", nil)
	got, err = ListAttempts(ctx, f.s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Equal(t, []int{1, 3, 12}, got)
}

// TestChoiceByAttempt: a late write of attempt 1 with a jumped sequence
// number and an older in is not chosen over attempt 2's checkpoints, and
// its sequence number is still the highest.
func TestChoiceByAttempt(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1, 2)
	f.save(5, 1, 100, -1)
	f.save(6, 2, 300, -1)
	f.save(7, 2, 400, -1)
	f.save(900, 1, 200, -1)

	c, highest := f.choose(3, nil)
	require.NotNil(t, c)
	require.Equal(t, uint64(7), c.Seq)
	require.Equal(t, uint64(900), highest, "the next sequence number must not be reused")

	c, _ = f.choose(0, nil) // what the next attempt would choose
	require.Equal(t, uint64(7), c.Seq)
}

// TestChoiceBeforeNewAttemptCheckpoints: attempt 2 has stored none when
// attempt 1's late write lands; attempt 3 resumes from it, the newest of
// what exists, which is safe because attempt 2 stored nothing.
func TestChoiceBeforeNewAttemptCheckpoints(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1, 2)
	f.save(1, 1, 100, -1)
	f.save(2, 1, 150, -1)
	f.save(900, 1, 200, -1)
	f.record(3)

	c, highest := f.choose(3, nil)
	require.Equal(t, uint64(900), c.Seq)
	require.Equal(t, uint64(900), highest)
}

// TestChoiceWithoutRecords: a run of an older version chooses as before,
// the valid checkpoint with the highest sequence number.
func TestChoiceWithoutRecords(t *testing.T) {
	f := newChoiceFixture(t)
	f.save(5, 1, 100, 500)
	f.save(6, 2, 300, 900)
	f.save(900, 1, 200, 1000) // attempt 1's late write, valid: at epoch 2's start
	starts := map[string]map[int]uint64{"out": {1: 0, 2: 1000}}

	c, highest := f.choose(3, starts)
	require.Equal(t, uint64(900), c.Seq)
	require.Equal(t, uint64(900), highest)

	starts["out"][2] = 999 // now invalid: the walk goes on down
	c, _ = f.choose(3, starts)
	require.Equal(t, uint64(6), c.Seq)
}

// TestChoiceStops: the walk ends at the first valid checkpoint of the
// attempt before the one saying HELLO.
func TestChoiceStops(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(6, 7)
	for seq := uint64(1); seq <= 301; seq++ {
		f.save(seq, 7, seq, int64(seq))
	}
	f.record(8)
	gets := f.s.Calls(objstore.OpGet)
	c, highest := f.choose(8, nil)
	require.Equal(t, uint64(301), c.Seq)
	require.Equal(t, uint64(301), highest)
	require.Equal(t, 1, f.s.Calls(objstore.OpGet)-gets, "one object read")
}

// TestChoiceInvalidTop: the newest checkpoint of the attempt before is
// invalid (its out lies above a newer epoch's start); the walk goes on down
// to the first valid one.
func TestChoiceInvalidTop(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1, 2, 3)
	f.save(1, 1, 10, 100)
	f.save(2, 2, 20, 500)
	f.save(3, 2, 30, 900)
	starts := map[string]map[int]uint64{"out": {1: 0, 2: 100, 3: 600}} // epoch 3 started at 600 (a retried first HELLO)
	gets := f.s.Calls(objstore.OpGet)
	c, _ := f.choose(3, starts)
	require.Equal(t, uint64(2), c.Seq)
	require.Equal(t, 2, f.s.Calls(objstore.OpGet)-gets, "stopped at the first valid one of attempt 2")
}

// TestChoiceToTheBottom: attempt 2 (the one before the HELLO's) stored
// nothing, so nothing stops the walk early: it reads to the bottom and
// returns attempt 1's newest valid checkpoint (nothing newer exists).
func TestChoiceToTheBottom(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1, 2)
	for seq := uint64(1); seq <= 400; seq++ {
		f.save(seq, 1, 10+seq, -1)
	}
	gets := f.s.Calls(objstore.OpGet)
	c, _ := f.choose(3, nil)
	require.Equal(t, uint64(400), c.Seq)
	require.Equal(t, 400, f.s.Calls(objstore.OpGet)-gets, "no count stops it")
}

// TestChoiceNotHiddenByStaleValid (the re-review's scenarios): a stale
// attempt 1, live at another coordinator, stores 300 checkpoints above
// attempt 2's that stay valid: a sink's always are; a node's whose outputs
// are idle at epoch 2's start are. Attempt 3 resumes from attempt 2's
// newest, and cleanup holds (attempt 3, newest recorded, stored none).
func TestChoiceNotHiddenByStaleValid(t *testing.T) {
	for _, tc := range []struct {
		name      string
		out, idle func(seq uint64) int64
		starts    map[string]map[int]uint64
	}{
		{"sink", func(uint64) int64 { return -1 }, func(uint64) int64 { return -1 }, nil},
		{"outputs idle", func(seq uint64) int64 { return int64(seq * 10) }, func(uint64) int64 { return 50 },
			map[string]map[int]uint64{"out": {1: 0, 2: 50}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newChoiceFixture(t)
			f.record(1)
			for seq := uint64(1); seq <= 5; seq++ {
				f.save(seq, 1, seq, tc.out(seq))
			}
			f.record(2)
			for seq := uint64(6); seq <= 10; seq++ {
				f.save(seq, 2, 100+seq, tc.out(seq))
			}
			for seq := uint64(11); seq <= 310; seq++ {
				f.save(seq, 1, seq, tc.idle(seq))
			}
			f.record(3)
			c, _ := f.choose(3, tc.starts)
			require.NotNil(t, c)
			require.Equal(t, uint64(10), c.Seq)
			require.Equal(t, 2, c.Epoch)
			require.Empty(t, f.toDelete(nil))
		})
	}
}

// budgetGets fails every Get beyond n until reset, as a HELLO's deadline
// cuts a walk short.
type budgetGets struct {
	*objstore.Mem
	mu   sync.Mutex
	left int
}

func (b *budgetGets) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	b.mu.Lock()
	if b.left == 0 {
		b.mu.Unlock()
		return nil, 0, context.DeadlineExceeded
	}
	b.left--
	b.mu.Unlock()
	return b.Mem.Get(ctx, key)
}

// TestChoiceProgressesOverDeadlines: a walk across 2 000 checkpoints on a
// store that allows 100 reads per HELLO finishes in 20 HELLOs with the
// memo, which keeps what each walk has crossed.
func TestChoiceProgressesOverDeadlines(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1, 2)
	f.save(1, 1, 1, 10)
	for seq := uint64(2); seq <= 2000; seq++ {
		f.save(seq, 1, seq, 1000) // past epoch 2's start: invalid
	}
	starts := startsAbove(map[string]map[int]uint64{"out": {1: 0, 2: 10}})
	b := &budgetGets{Mem: f.s}
	memo := NewCheckpointMemo(16384)
	var (
		c     *Checkpoint
		hello int
	)
	for hello = 1; hello <= 40; hello++ {
		b.mu.Lock()
		b.left = 100
		b.mu.Unlock()
		got, _, err := LatestValidCheckpointMemo(context.Background(), b, cpPrefix, cpNS, cpRun, cpNode, 3, starts, memo)
		if err == nil {
			c = got
			break
		}
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}
	require.NotNil(t, c)
	require.Equal(t, uint64(1), c.Seq)
	require.Equal(t, 20, hello)
}

// TestChoiceUncappedUntilValid: a stale older attempt (at a coordinator that
// has not noticed the newer epoch) stores 300 checkpoints past the newer
// epoch's start; attempt 2 stored none. The walk goes on below them to the
// valid one, as the old rule does, and cleanup holds (the newest recorded
// attempt has stored none).
func TestChoiceUncappedUntilValid(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1)
	for seq := uint64(1); seq <= 10; seq++ {
		f.save(seq, 1, seq, int64(seq*10))
	}
	f.record(2) // epoch 2 starts at 100 (seq 10's out)
	k := Key{cpNS, cpRun, cpNode, "out"}
	putRaw(t, f.s, EpochKey(cpPrefix, k, 1, 0), nil)
	putRaw(t, f.s, EpochKey(cpPrefix, k, 2, 100), nil)
	for seq := uint64(11); seq <= 310; seq++ {
		f.save(seq, 1, seq, int64(seq*10))
	}
	f.record(3)
	starts := map[string]map[int]uint64{"out": {1: 0, 2: 100}}
	c, highest := f.choose(3, starts)
	require.NotNil(t, c)
	require.Equal(t, uint64(10), c.Seq)
	require.Equal(t, uint64(310), highest)
	require.Empty(t, f.toDelete(nil))
}

// TestCleanupHoldsForNewestAttempt (the reviewer's two-coordinator
// scenario): coordinator B hosts attempt 1, live and checkpointing; A takes
// attempt 2's HELLO, which records itself, lists and chooses 10; B stores 20
// more checkpoints; B's cleanup runs; A writes epoch 2's marker at 10's out.
// Cleanup decides nothing while attempt 2 has stored no checkpoint, so
// attempt 3 still finds 10.
func TestCleanupHoldsForNewestAttempt(t *testing.T) {
	f := newChoiceFixture(t)
	k := Key{cpNS, cpRun, cpNode, "out"}
	putRaw(t, f.s, EpochKey(cpPrefix, k, 1, 0), nil)
	f.record(1)
	for seq := uint64(1); seq <= 10; seq++ {
		f.save(seq, 1, seq, int64(seq*10))
	}
	f.record(2)
	d, highest := f.choose(2, map[string]map[int]uint64{"out": {1: 0}})
	require.Equal(t, uint64(10), d.Seq)
	require.Equal(t, uint64(10), highest)
	for seq := uint64(11); seq <= 30; seq++ {
		f.save(seq, 1, seq, int64(seq*10))
	}
	require.Empty(t, f.toDelete(nil), "attempt 2 has stored no checkpoint")
	putRaw(t, f.s, EpochKey(cpPrefix, k, 2, d.Out["out"]), nil)
	f.record(3)
	c, _ := f.choose(3, map[string]map[int]uint64{"out": {1: 0, 2: 100}})
	require.NotNil(t, c)
	require.Equal(t, uint64(10), c.Seq)

	// Once attempt 2 (or a later one) has its own checkpoint, cleanup goes
	// on, keeping it and the 16 below it.
	putRaw(t, f.s, EpochKey(cpPrefix, k, 3, 100), nil)
	f.save(31, 3, 31, 100)
	require.Equal(t, seqRange(1, 14), f.toDelete(nil))
}

// cleanupFixture runs CheckpointsToDelete on a choiceFixture.
func (f *choiceFixture) toDelete(memo *CheckpointMemo) []uint64 {
	f.t.Helper()
	objs, err := CheckpointsToDelete(context.Background(), f.s, cpPrefix, cpNS, cpRun, cpNode, []string{"out"}, CheckpointsKept, memo)
	require.NoError(f.t, err)
	var seqs []uint64
	for _, o := range objs {
		seq, ok := parseCheckpointName(o.Key[len(CheckpointPrefix(cpPrefix, cpNS, cpRun, cpNode)):])
		require.True(f.t, ok, o.Key)
		seqs = append(seqs, seq)
	}
	return seqs
}

func seqRange(from, to uint64) []uint64 {
	var out []uint64
	for s := from; s <= to; s++ {
		out = append(out, s)
	}
	return out
}

// TestCheckpointsToDeleteKeepsHighest: the checkpoint with the highest
// sequence number is never deleted, also when it orders far below the
// choice by attempt (a reused sequence number would fence the run).
func TestCheckpointsToDeleteKeepsHighest(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1, 2)
	f.save(1, 1, 1, 0)
	for seq := uint64(2); seq <= 40; seq++ {
		f.save(seq, 2, seq, int64(seq))
	}
	f.save(900, 1, 1, 0) // attempt 1's late write
	require.Equal(t, append([]uint64{1}, seqRange(2, 23)...), f.toDelete(nil))
}

// TestCheckpointsToDeleteOrder: the choice, what orders above it and the
// CheckpointsKept below it are kept, by (attempt, sequence number).
func TestCheckpointsToDeleteOrder(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1, 2, 3)
	for seq := uint64(1); seq <= 30; seq++ {
		f.save(seq, 1, seq, int64(seq))
	}
	// Attempt 2 started at 30; attempt 1's late writes 31..34 above it are
	// invalid by epoch 2's marker and order below attempt 2's checkpoints.
	for seq := uint64(31); seq <= 34; seq++ {
		f.save(seq, 1, seq, int64(seq))
	}
	putRaw(t, f.s, EpochKey(cpPrefix, Key{cpNS, cpRun, cpNode, "out"}, 2, 30), nil)
	for seq := uint64(35); seq <= 44; seq++ {
		f.save(seq, 2, seq, int64(seq))
	}
	putRaw(t, f.s, EpochKey(cpPrefix, Key{cpNS, cpRun, cpNode, "out"}, 3, 44), nil)
	f.save(45, 2, 45, 46) // attempt 2's late write past epoch 3's start: invalid
	f.save(46, 3, 46, 44) // attempt 3's own first checkpoint: the choice
	// Kept below 46: 45..35 (11 of attempt 2, 45 invalid), then 34..30 of
	// attempt 1.
	require.Equal(t, seqRange(1, 29), f.toDelete(nil))
}

// TestCheckpointsToDeleteNothing: no attempt records (a run of an older
// version), no valid checkpoint, or nothing below the kept ones: nothing.
func TestCheckpointsToDeleteNothing(t *testing.T) {
	f := newChoiceFixture(t)
	for seq := uint64(1); seq <= 40; seq++ {
		f.save(seq, 1, seq, int64(seq))
	}
	require.Empty(t, f.toDelete(nil), "no attempt records")

	f.record(1, 2)
	putRaw(t, f.s, EpochKey(cpPrefix, Key{cpNS, cpRun, cpNode, "out"}, 2, 0), nil)
	require.Empty(t, f.toDelete(nil), "none valid")

	g := newChoiceFixture(t)
	g.record(1)
	for seq := uint64(1); seq <= 17; seq++ {
		g.save(seq, 1, seq, int64(seq))
	}
	require.Empty(t, g.toDelete(nil), "the choice and 16 below it")
}

// TestCheckpointsToDeleteMemo: the attempt of a checkpoint the memo knows
// is not read again; the set it decides from is listed.
func TestCheckpointsToDeleteMemo(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1)
	for seq := uint64(1); seq <= 100; seq++ {
		f.save(seq, 1, seq, int64(seq))
	}
	memo := NewCheckpointMemo(1024)
	gets := f.s.Calls(objstore.OpGet)
	require.Equal(t, seqRange(1, 83), f.toDelete(memo))
	first := f.s.Calls(objstore.OpGet) - gets

	gets = f.s.Calls(objstore.OpGet)
	require.Equal(t, seqRange(1, 83), f.toDelete(memo), "decided again from the listing")
	require.Equal(t, 1, f.s.Calls(objstore.OpGet)-gets, "only the choice is read again")
	require.Greater(t, first, 1)

	// The memo bounds itself.
	small := NewCheckpointMemo(4)
	for seq := uint64(1); seq <= 10; seq++ {
		small.Remember(CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, seq), &Checkpoint{Epoch: 1})
	}
	require.LessOrEqual(t, small.Len(), 4)
	_, ok := small.Attempt(CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 1))
	require.True(t, ok, "the lowest (deepest) are kept")
	_, ok = small.Attempt(CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 10))
	require.False(t, ok, "the highest are forgotten first")
	small.Forget(CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 1))
	_, ok = small.Attempt(CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 1))
	require.False(t, ok)

	// A walk forgets what its listing no longer holds.
	require.NoError(t, f.s.Delete(context.Background(), CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 99)))
	_, ok = memo.Attempt(CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 99))
	require.True(t, ok)
	f.choose(0, nil)
	f.toDelete(memo)
	_, ok = memo.Attempt(CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 99))
	require.False(t, ok, "deleted: forgotten")
}

// TestCheckpointsToDeleteBudget: a pass reads at most cleanupReads
// checkpoints to learn their attempts; what it decides from what it read is
// safe on its own, and the next pass goes on.
func TestCheckpointsToDeleteBudget(t *testing.T) {
	f := newChoiceFixture(t)
	f.record(1)
	n := uint64(cleanupReads + 100)
	for seq := uint64(1); seq <= n; seq++ {
		f.save(seq, 1, seq, int64(seq))
	}
	first := f.toDelete(nil)
	require.NotEmpty(t, first)
	require.Less(t, len(first), int(n)-17, "not all of it in one pass")
	keys := make([]string, len(first))
	for i, s := range first {
		require.Less(t, s, n-16, "the choice and the 16 below it are kept")
		keys[i] = CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, s)
	}
	require.NoError(t, f.s.DeleteMany(context.Background(), keys))
	second := f.toDelete(nil)
	require.Equal(t, int(n)-17, len(first)+len(second))
}
