package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

const (
	cpPrefix = "runnel"
	cpNS     = "default"
	cpRun    = "run-1"
	cpNode   = "agg"
)

func testCheckpoint(seq uint64) Checkpoint {
	return Checkpoint{
		Seq:   seq,
		Epoch: 2,
		In:    100 * seq,
		Out:   map[string]uint64{"out": 10 * seq, "err": seq},
		State: json.RawMessage(fmt.Sprintf(`{"count":%d}`, seq)),
		Time:  time.Date(2026, 11, 15, 12, 0, int(seq), 0, time.FixedZone("x", 3600)),
	}
}

func requireCheckpointEqual(t *testing.T, want Checkpoint, got *Checkpoint) {
	t.Helper()
	require.NotNil(t, got)
	require.Equal(t, want.Seq, got.Seq)
	require.Equal(t, want.Epoch, got.Epoch)
	require.Equal(t, want.In, got.In)
	require.Equal(t, want.Out, got.Out)
	require.JSONEq(t, string(want.State), string(got.State))
	require.True(t, want.Time.Equal(got.Time), "time %v != %v", want.Time, got.Time)
}

// jsonString returns a JSON string literal exactly n bytes long, quotes included.
func jsonString(n int) json.RawMessage {
	return json.RawMessage(`"` + strings.Repeat("a", n-2) + `"`)
}

func putRaw(t *testing.T, s objstore.Store, key string, data []byte) {
	t.Helper()
	require.NoError(t, s.PutIfAbsent(context.Background(), key, data, wire.CRC32C(data)))
}

func TestSaveAndLoadLatest(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	for seq := uint64(1); seq <= 3; seq++ {
		require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, testCheckpoint(seq)))
	}
	got, err := LatestCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	requireCheckpointEqual(t, testCheckpoint(3), got)
	require.Equal(t, time.UTC, got.Time.Location())
}

func TestNoCheckpoint(t *testing.T) {
	got, err := LatestCheckpoint(context.Background(), objstore.NewMem(), cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestSaveSameSeqTwice(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, testCheckpoint(1)))
	err := SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, testCheckpoint(1))
	require.ErrorIs(t, err, objstore.ErrExists)
}

func TestStateTooLarge(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	c := testCheckpoint(1)
	c.State = jsonString(MaxStateBytes + 1)
	require.Len(t, c.State, MaxStateBytes+1)
	err := SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, c)
	require.ErrorIs(t, err, ErrStateTooLarge)
	objs, err := s.List(ctx, cpPrefix)
	require.NoError(t, err)
	require.Empty(t, objs)

	// Exactly MaxStateBytes is accepted.
	c.State = jsonString(MaxStateBytes)
	require.Len(t, c.State, MaxStateBytes)
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, c))
}

func TestLatestSkipsNothingAndErrorsOnCorrupt(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, testCheckpoint(1)))
	putRaw(t, s, CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 2), []byte("{not json"))
	got, err := LatestCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.Error(t, err)
	require.Nil(t, got)
}

func TestSeqKeyMismatch(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	data, err := json.Marshal(testCheckpoint(5))
	require.NoError(t, err)
	putRaw(t, s, CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 6), data)
	got, err := LatestCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.ErrorContains(t, err, "seq")
	require.Nil(t, got)
}

func TestListCheckpointsOrdered(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	for _, seq := range []uint64{10, 1, 2} {
		require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, testCheckpoint(seq)))
	}
	seqs, err := ListCheckpoints(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 10}, seqs)

	got, err := LatestCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Equal(t, uint64(10), got.Seq)
}

func TestListCheckpointsRejectsMalformedKey(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, testCheckpoint(1)))
	putRaw(t, s, CheckpointPrefix(cpPrefix, cpNS, cpRun, cpNode)+"latest.json", []byte("{}"))
	_, err := ListCheckpoints(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.Error(t, err)
	_, err = LatestCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.Error(t, err)
}

func TestEmptyStateRoundTrips(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	c := testCheckpoint(1)
	c.State = nil
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, c))

	data, _, err := s.Get(ctx, CheckpointKey(cpPrefix, cpNS, cpRun, cpNode, 1))
	require.NoError(t, err)
	require.NotContains(t, string(data), `"state"`)

	got, err := LatestCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Empty(t, got.State)
	require.Equal(t, c.Out, got.Out)
}

func TestCheckpointsOfOtherNodesIgnored(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, testCheckpoint(1)))
	// "agg2" shares "agg" as a string prefix; it must not leak into "agg".
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode+"2", testCheckpoint(7)))
	require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, "run-2", cpNode, testCheckpoint(8)))

	seqs, err := ListCheckpoints(ctx, s, cpPrefix, cpNS, cpRun, cpNode)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, seqs)

	got, err := LatestCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, "other")
	require.NoError(t, err)
	require.Nil(t, got)
}

// startsAbove serves CheckpointValid from fixed epoch starts per port.
func startsAbove(starts map[string]map[int]uint64) func(port string, epoch int) []uint64 {
	return func(port string, epoch int) []uint64 {
		var out []uint64
		for e, at := range starts[port] {
			if e > epoch {
				out = append(out, at)
			}
		}
		return out
	}
}

func TestCheckpointValid(t *testing.T) {
	ck := &Checkpoint{Seq: 4, Epoch: 2, Out: map[string]uint64{"a": 1000, "b": 50}}
	cases := map[string]struct {
		starts map[string]map[int]uint64
		valid  bool
	}{
		"no newer epoch":             {map[string]map[int]uint64{"a": {1: 0, 2: 500}, "b": {2: 0}}, true},
		"newer epoch at out":         {map[string]map[int]uint64{"a": {2: 0, 3: 1000}, "b": {3: 50}}, true},
		"newer epoch above out":      {map[string]map[int]uint64{"a": {3: 1200, 5: 1500}, "b": {4: 60}}, true},
		"newer epoch below out":      {map[string]map[int]uint64{"a": {3: 999}, "b": {3: 50}}, false},
		"one of several below out":   {map[string]map[int]uint64{"a": {3: 1000, 4: 900}}, false},
		"other port below out":       {map[string]map[int]uint64{"a": {3: 1000}, "b": {3: 49}}, false},
		"older epoch below out only": {map[string]map[int]uint64{"a": {1: 0, 2: 10}}, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.valid, CheckpointValid(ck, startsAbove(tc.starts)))
		})
	}
}

func TestLatestValidCheckpointSkipsInvalid(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMem()
	save := func(seq uint64, epoch int, out uint64) {
		require.NoError(t, SaveCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, Checkpoint{Seq: seq, Epoch: epoch, Out: map[string]uint64{"out": out}}))
	}
	save(1, 1, 500)
	save(2, 1, 1000)
	save(3, 1, 3000) // landed after epoch 2 started at 1000
	starts := startsAbove(map[string]map[int]uint64{"out": {1: 0, 2: 1000}})

	got, highest, err := LatestValidCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, 0, starts)
	require.NoError(t, err)
	require.Equal(t, uint64(3), highest)
	require.NotNil(t, got)
	require.Equal(t, uint64(2), got.Seq)

	// Every stored checkpoint invalid: as if there were none.
	starts = startsAbove(map[string]map[int]uint64{"out": {2: 100}})
	got, highest, err = LatestValidCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, cpNode, 0, starts)
	require.NoError(t, err)
	require.Equal(t, uint64(3), highest)
	require.Nil(t, got)

	got, highest, err = LatestValidCheckpoint(ctx, s, cpPrefix, cpNS, cpRun, "other", 0, starts)
	require.NoError(t, err)
	require.Zero(t, highest)
	require.Nil(t, got)
}
