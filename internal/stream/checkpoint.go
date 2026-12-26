package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// MaxStateBytes caps the raw JSON size of a checkpoint's State.
const MaxStateBytes = 256 << 10

// ErrStateTooLarge is returned by SaveCheckpoint when State exceeds
// MaxStateBytes.
var ErrStateTooLarge = fmt.Errorf("stream: checkpoint state exceeds %d bytes", MaxStateBytes)

// Checkpoint declares that all input up to offset In is reflected in the
// node's output up to Out[port], together with the node's state at that point.
type Checkpoint struct {
	Seq   uint64            `json:"seq"`
	Epoch int               `json:"epoch"`
	In    uint64            `json:"in"`
	Out   map[string]uint64 `json:"out"` // port name → offset
	State json.RawMessage   `json:"state,omitempty"`
	Time  time.Time         `json:"time"`
}

// SaveCheckpoint stores c as an immutable object under its sequence number.
// It writes exactly once; an existing checkpoint with the same Seq yields an
// error wrapping objstore.ErrExists.
func SaveCheckpoint(ctx context.Context, s objstore.Store, prefix, ns, run, node string, c Checkpoint) error {
	if len(c.State) > MaxStateBytes {
		return fmt.Errorf("stream: checkpoint %d: %w", c.Seq, ErrStateTooLarge)
	}
	c.Time = c.Time.UTC()
	data, err := json.Marshal(c)
	if err != nil {
		return fmt.Errorf("stream: checkpoint %d: encode: %w", c.Seq, err)
	}
	key := CheckpointKey(prefix, ns, run, node, c.Seq)
	if err := s.PutIfAbsent(ctx, key, data, wire.CRC32C(data)); err != nil {
		return fmt.Errorf("stream: checkpoint %d: write %s: %w", c.Seq, key, err)
	}
	return nil
}

// ListCheckpoints returns the sequence numbers of a node's stored checkpoints
// in ascending order. Objects under the checkpoints prefix not ending in .json
// are ignored; a .json object whose name is not a sequence number is an error.
func ListCheckpoints(ctx context.Context, s objstore.Store, prefix, ns, run, node string) ([]uint64, error) {
	dir := CheckpointPrefix(prefix, ns, run, node)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("stream: list checkpoints %s: %w", dir, err)
	}
	var seqs []uint64
	for _, o := range objs {
		if !strings.HasSuffix(o.Key, checkpointExt) {
			continue
		}
		seq, ok := parseCheckpointName(strings.TrimPrefix(o.Key, dir))
		if !ok {
			return nil, fmt.Errorf("stream: malformed checkpoint key %s", o.Key)
		}
		seqs = append(seqs, seq)
	}
	// List is sorted by key and names are zero-padded, so seqs ascend.
	return seqs, nil
}

// LatestCheckpoint returns the node's checkpoint with the highest sequence
// number, or nil, nil when there is none. A latest checkpoint that cannot be
// read or parsed is an error; older checkpoints are never used instead.
func LatestCheckpoint(ctx context.Context, s objstore.Store, prefix, ns, run, node string) (*Checkpoint, error) {
	seqs, err := ListCheckpoints(ctx, s, prefix, ns, run, node)
	if err != nil {
		return nil, err
	}
	if len(seqs) == 0 {
		return nil, nil
	}
	return loadCheckpoint(ctx, s, prefix, ns, run, node, seqs[len(seqs)-1])
}

// CheckpointValid reports whether c may be used for recovery and release:
// for every output port, Out[port] lies at or below the start of every
// epoch of the port's stream newer than c.Epoch. A checkpoint of a dead
// attempt can be stored after a newer attempt started below its Out; the
// newer epoch's bytes above that start are not what c describes.
// startsAbove(port, epoch) returns the start offsets of port's epochs
// above epoch.
func CheckpointValid(c *Checkpoint, startsAbove func(port string, epoch int) []uint64) bool {
	for port, out := range c.Out {
		for _, at := range startsAbove(port, c.Epoch) {
			if out > at {
				return false
			}
		}
	}
	return true
}

// LatestValidCheckpoint returns the checkpoint recovery resumes the node
// from, or nil when none is valid (see CheckpointValid), together with the
// highest stored sequence number, valid or not (0 when none is stored).
//
// When the node has attempt records (RecordAttempt) the choice is the valid
// checkpoint that is greatest by attempt (its Epoch), then by sequence
// number; without any (a run started by an older version) it is the valid
// one with the highest sequence number, as before. attempt is the attempt
// saying HELLO, which recorded itself before calling this (0: none, for a
// reader that wants what the next attempt would choose); it only decides
// where the walk may stop (walkCheckpoints). A checkpoint that cannot be
// read or parsed is an error; the walk never skips one.
//
// A run with some attempts recorded and some not (a rollout: a coordinator
// of the previous version starts attempts without recording them) is under
// this rule from its first record on. The order uses the checkpoint's own
// Epoch, which every version writes, so a missing record does not corrupt
// it; a missing record only lets the walk stop early at a checkpoint of an
// older attempt when an unrecorded newer attempt's checkpoints lie below a
// late write of the older one by sequence number, which is the choice the
// previous version makes too. Cleanup does not run in that state: it waits
// until every coordinator announces this version (coord.Config.CanTrim).
func LatestValidCheckpoint(ctx context.Context, s objstore.Store, prefix, ns, run, node string, attempt int,
	startsAbove func(port string, epoch int) []uint64) (valid *Checkpoint, highest uint64, err error) {
	return LatestValidCheckpointMemo(ctx, s, prefix, ns, run, node, attempt, startsAbove, nil)
}

// LatestValidCheckpointMemo is LatestValidCheckpoint that takes the epoch
// and outs of checkpoints memo remembers (nil: none) instead of reading
// them, and remembers what it reads there: a walk cut short by its
// caller's deadline gets further the next time. The set of checkpoints and
// attempt records is listed every time.
func LatestValidCheckpointMemo(ctx context.Context, s objstore.Store, prefix, ns, run, node string, attempt int,
	startsAbove func(port string, epoch int) []uint64, memo *CheckpointMemo) (valid *Checkpoint, highest uint64, err error) {
	valid, highest, _, err = LatestValidCheckpointRecorded(ctx, s, prefix, ns, run, node, attempt, startsAbove, memo)
	return valid, highest, err
}

// LatestValidCheckpointRecorded is LatestValidCheckpointMemo that also
// returns the newest recorded attempt of the node (0: none recorded, or no
// checkpoint stored, when the records are not listed), from the listing of
// attempt records it takes after the listing of checkpoints.
func LatestValidCheckpointRecorded(ctx context.Context, s objstore.Store, prefix, ns, run, node string, attempt int,
	startsAbove func(port string, epoch int) []uint64, memo *CheckpointMemo) (valid *Checkpoint, highest uint64, newest int, err error) {
	seqs, err := ListCheckpoints(ctx, s, prefix, ns, run, node)
	if err != nil || len(seqs) == 0 {
		return nil, 0, 0, err
	}
	// Listed after the checkpoints: a record seen whose attempt's
	// checkpoints the listing above missed only makes the walk go deeper.
	attempts, err := ListAttempts(ctx, s, prefix, ns, run, node)
	if err != nil {
		return nil, 0, 0, err
	}
	w, err := walkCheckpoints(seqs, attempts, attempt, startsAbove, checkpointSource{
		load: func(seq uint64) (*Checkpoint, error) { return loadCheckpoint(ctx, s, prefix, ns, run, node, seq) },
		key:  func(seq uint64) string { return CheckpointKey(prefix, ns, run, node, seq) },
		memo: memo,
	})
	if err != nil {
		return nil, 0, 0, err
	}
	if len(attempts) > 0 {
		newest = attempts[len(attempts)-1]
	}
	return w.choice, seqs[len(seqs)-1], newest, nil
}

// checkpointSource reads a node's checkpoints for walkCheckpoints: load
// reads one whole, key names it, and memo (nil: none) holds the epoch and
// outs of some.
type checkpointSource struct {
	load func(seq uint64) (*Checkpoint, error)
	key  func(seq uint64) string
	memo *CheckpointMemo
}

// head returns the epoch and outs of checkpoint seq (a Checkpoint with only
// those set, from the memo) or the whole checkpoint (read, and remembered).
func (src checkpointSource) head(seq uint64) (c *Checkpoint, whole bool, err error) {
	if h, ok := src.memo.head(src.key(seq)); ok {
		return &Checkpoint{Seq: seq, Epoch: h.epoch, Out: h.out}, false, nil
	}
	c, err = src.load(seq)
	if err != nil {
		return nil, false, err
	}
	src.memo.Remember(src.key(seq), c)
	return c, true, nil
}

// walked is what walkCheckpoints found: the choice (nil: none valid) and
// the attempt of every checkpoint it looked at, by sequence number.
type walked struct {
	choice *Checkpoint
	read   map[uint64]int
}

// walkCheckpoints chooses among seqs, a node's stored checkpoints in
// ascending order, given attempts, its attempt records in ascending order,
// and attempt, the attempt saying HELLO (0: none).
//
// Without records it returns the first valid checkpoint looking downward
// from the highest sequence number (the rule of older versions).
//
// With records it looks downward from the highest sequence number and
// stops only at the first valid checkpoint whose attempt is at or above the
// stop attempt, or at the bottom; it returns the greatest valid one by
// (Epoch, Seq) among all it looked at. There is no count: any number of
// valid checkpoints of a stale older attempt (a sink's, or a node's whose
// outputs are idle) stored above a newer attempt's cannot hide it. A walk
// that does not finish within its caller's deadline fails (a HELLO is
// answered retryable), and the next one gets further through src.memo.
// Stated limit: on a pathological directory (thousands of checkpoints of a
// stale attempt above the choice while the stop attempt has stored none
// valid) a walk reads to the bottom; a HELLO makes progress across
// attempts only while the memo holds the listing, and a caller without a
// memo (the read API, StoredNode) reads to the bottom at every request.
// Cleanup shortens the directory once the newest attempt has checkpointed.
//
// The stop attempt is the newest recorded attempt below attempt (with
// attempt 0, the newest recorded one). Nothing below the first valid
// checkpoint of an attempt at or above it can outrank that one: every
// attempt above the stop attempt and below attempt is unrecorded (see
// LatestValidCheckpoint), attempt itself has stored nothing it could
// choose (a first HELLO; a reconnect asks as attempt+1, so that the stop
// attempt is its own), and of one attempt the first valid one read
// downward is its greatest.
func walkCheckpoints(seqs []uint64, attempts []int, attempt int, startsAbove func(port string, epoch int) []uint64,
	src checkpointSource) (walked, error) {
	w := walked{read: map[uint64]int{}}
	if src.memo != nil {
		listed := make(map[string]bool, len(seqs))
		for _, seq := range seqs {
			listed[src.key(seq)] = true
		}
		src.memo.keepListed(listed)
	}
	var (
		best      *Checkpoint // epoch and outs at least
		bestWhole bool
	)
	stop := stopAttempt(attempts, attempt)
	for i := len(seqs) - 1; i >= 0; i-- {
		c, whole, err := src.head(seqs[i])
		if err != nil {
			return walked{}, err
		}
		w.read[seqs[i]] = c.Epoch
		if !CheckpointValid(c, startsAbove) {
			continue
		}
		if best == nil || c.Epoch > best.Epoch {
			best, bestWhole = c, whole
		}
		if len(attempts) == 0 || c.Epoch >= stop {
			break
		}
	}
	if best != nil && !bestWhole {
		c, err := src.load(best.Seq)
		if err != nil {
			return walked{}, err
		}
		best = c
	}
	w.choice = best
	return w, nil
}

// stopAttempt is the newest of attempts (ascending) below attempt, or the
// newest of all when attempt is 0 or less; 0 when there is none.
func stopAttempt(attempts []int, attempt int) int {
	stop := 0
	for _, a := range attempts {
		if attempt <= 0 || a < attempt {
			stop = a
		}
	}
	return stop
}

// loadCheckpoint reads the node's checkpoint with sequence number seq.
func loadCheckpoint(ctx context.Context, s objstore.Store, prefix, ns, run, node string, seq uint64) (*Checkpoint, error) {
	key := CheckpointKey(prefix, ns, run, node, seq)
	data, _, err := s.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("stream: read checkpoint %s: %w", key, err)
	}
	var c Checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("stream: decode checkpoint %s: %w", key, err)
	}
	if c.Seq != seq {
		return nil, fmt.Errorf("stream: checkpoint %s: seq %d does not match key", key, c.Seq)
	}
	return &c, nil
}

// parseCheckpointName parses "<%020d>.json" into its sequence number.
func parseCheckpointName(name string) (uint64, bool) {
	digits, ok := strings.CutSuffix(name, checkpointExt)
	if !ok || !allDigits(digits, offsetDigits) {
		return 0, false
	}
	seq, err := strconv.ParseUint(digits, 10, 64)
	return seq, err == nil
}
