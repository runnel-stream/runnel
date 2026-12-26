package stream

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// RecordAttempt records that attempt of a checkpoint-mode node started, by
// conditional create of an empty object (AttemptKey). An existing record
// (a reconnect of the attempt, a retried HELLO) is success. The
// coordinator records an attempt at its HELLO before it lists the node's
// checkpoints to choose its resume point, which is what lets recovery
// order checkpoints by attempt (LatestValidCheckpoint).
func RecordAttempt(ctx context.Context, s objstore.Store, prefix, ns, run, node string, attempt int) error {
	key := AttemptKey(prefix, ns, run, node, attempt)
	err := s.PutIfAbsent(ctx, key, nil, wire.CRC32C(nil))
	if err != nil && !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("stream: record attempt %d: write %s: %w", attempt, key, err)
	}
	return nil
}

// ListAttempts returns the node's recorded attempts in ascending order;
// none for a run started by an older version, which records none. A key
// under the directory whose name is not an attempt number (a folder
// placeholder some S3 tools write) is skipped: a record missing from the
// list only makes the choice's walk go deeper (or fall back to the old
// rule) and holds cleanup back, never the reverse.
func ListAttempts(ctx context.Context, s objstore.Store, prefix, ns, run, node string) ([]int, error) {
	dir := AttemptsPrefix(prefix, ns, run, node)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("stream: list attempts %s: %w", dir, err)
	}
	attempts := make([]int, 0, len(objs))
	for _, o := range objs {
		name := strings.TrimPrefix(o.Key, dir)
		a, err := strconv.Atoi(name)
		if !allDigits(name, epochDigits) || err != nil {
			continue
		}
		attempts = append(attempts, a)
	}
	// List is sorted by key and names are zero-padded, so attempts ascend.
	return attempts, nil
}

// CheckpointsKept is how many checkpoints cleanup keeps directly below the
// one recovery would choose (CheckpointsToDelete).
const CheckpointsKept = 16

// cleanupReads is the most checkpoints one CheckpointsToDelete reads to
// learn their attempts, besides the walk of the choice.
const cleanupReads = 256

// CheckpointMemo remembers the attempt (Epoch) and outs of stored
// checkpoints by key: a checkpoint object is immutable, so they do not
// change while it exists. It only spares reads: the set of checkpoints and
// attempt records a choice or a deletion is decided from always comes from
// a listing. Each walk first forgets the keys its listing no longer holds
// (deleted checkpoints). Beyond its size it forgets the highest keys (the
// highest sequence numbers) first. While a node's listing fits the size,
// every walk cut short by its deadline leaves the next one less to read,
// so successive HELLOs finish; beyond it progress is not guaranteed
// (whichever keys are forgotten must be read again), and what shortens the
// directory is cleanup (CheckpointsToDelete). Safe for concurrent use; a
// nil memo remembers nothing.
type CheckpointMemo struct {
	mu  sync.Mutex
	max int
	m   map[string]checkpointHead
}

// checkpointHead is what a CheckpointMemo holds of one checkpoint.
type checkpointHead struct {
	epoch int
	out   map[string]uint64
}

// NewCheckpointMemo returns an empty memo of at most max keys.
func NewCheckpointMemo(max int) *CheckpointMemo {
	return &CheckpointMemo{max: max, m: map[string]checkpointHead{}}
}

// Remember notes the attempt and outs of c, the checkpoint stored under key.
func (m *CheckpointMemo) Remember(key string, c *Checkpoint) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.m[key] = checkpointHead{epoch: c.Epoch, out: maps.Clone(c.Out)}
	if len(m.m) <= m.max {
		return
	}
	// Forget the highest eighth at once, so that a full memo is not sorted
	// at every key.
	keys := make([]string, 0, len(m.m))
	for k := range m.m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys[m.max-m.max/8:] {
		delete(m.m, k)
	}
}

// keepListed forgets every key not in listed, the keys of a listing.
func (m *CheckpointMemo) keepListed(listed map[string]bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.m {
		if !listed[k] {
			delete(m.m, k)
		}
	}
}

// Attempt returns the remembered attempt of the checkpoint under key.
func (m *CheckpointMemo) Attempt(key string) (int, bool) {
	h, ok := m.head(key)
	return h.epoch, ok
}

// head returns what is remembered of the checkpoint under key.
func (m *CheckpointMemo) head(key string) (checkpointHead, bool) {
	if m == nil {
		return checkpointHead{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.m[key]
	return h, ok
}

// Forget drops key, whose object is being deleted: if the key is written
// again it is another object.
func (m *CheckpointMemo) Forget(key string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.m, key)
}

// Len is how many keys the memo holds.
func (m *CheckpointMemo) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.m)
}

// CheckpointsToDelete returns the node's checkpoints that cleanup may
// delete, decided from one fresh listing of the store, taken in this order:
// the node's checkpoints (Lc), then its attempt records (La), then, per
// output port of ports (every output port of the node), the port's
// directory for its epoch starts (Lp, BuildView). It computes the choice C
// recovery would make from those facts (walkCheckpoints, as for attempt 0:
// what the next attempt would choose) and decides only when C is a
// checkpoint of N, the newest attempt in La; otherwise (N has stored none
// yet, or no checkpoint is valid, or the node has no records: a run of an
// older version, still under the old rule) it returns nothing. It orders
// every listed checkpoint by (attempt, sequence number) and returns those
// that order below the keep checkpoints directly below C, never the one
// with the highest sequence number. A checkpoint's attempt is read from
// the store unless memo (nil: none) remembers it; what is read is
// remembered there. At most cleanupReads are read besides the walk: a
// checkpoint whose attempt is not known is kept, and the next call goes on
// where the deletions left the directory.
//
// The caller must run it only while every coordinator that may serve the
// run is of this version, and has been for a settle period (coord's
// trimGate, Config.CanTrim and TrimSettle): one of the previous
// version starts attempts without recording them.
//
// Why no live run can need what it returns (core section 8, "checkpoint";
// design B2). Recovery, in any process, chooses the greatest valid
// checkpoint by (attempt, sequence number) (LatestValidCheckpoint), and the
// released offset of every checkpoint-mode stream is derived from that
// same choice (RecoveredRelease, CheckpointRelease). Everything returned
// orders below keep others below C. So it is enough that C stays valid and
// present (or is outranked by a valid present one) for every walk over a
// later listing: such a walk reads downward by sequence number and reaches
// C, or stops above it at a checkpoint of an attempt at or above C's, which
// orders above C. (The walk of a stale attempt older than N, which no live
// attempt resumes from, may stop at an older attempt's checkpoint; it
// stops only at one that is present.)
//   - C stays valid. Valid means: C's out lies at or below the start of
//     every epoch above N on every port. Markers are never deleted; an epoch
//     above N in Lp was started by an attempt not in La (N is the newest
//     there), and so is every later one. Every attempt records itself
//     before it lists the checkpoints it chooses from (all coordinators are
//     of this version), so such an attempt e was recorded after La was
//     listed, hence listed its checkpoints after Lc: C, stored before Lc,
//     is in e's listing. By induction over these attempts in the order of
//     their markers, C is valid in e's view, so e's choice is C or orders
//     above it (its walk stops only at a checkpoint of an attempt at or
//     above N, read before any of N's below C), and e's epoch starts at that
//     choice's out, at or above C's out (outs grow along the order among
//     valid checkpoints: a newer attempt's outs start at its epoch's start).
//     An epoch of an attempt at or below N does not bear on C's validity.
//     This is why the records are listed after the checkpoints: an attempt
//     recorded between a records listing and a later checkpoint listing
//     could have chosen from a listing without C.
//   - Why C must be N's own. Were C of an older attempt while N has stored
//     nothing, N (live at another coordinator, its HELLO listed before C was
//     stored) may write its epoch marker at the out of an older choice
//     after this decision, which invalidates C and everything of older
//     attempts above that choice, and the choice falls to what was
//     deleted. N's first checkpoint is accepted only after its epoch starts
//     are durable, so once one exists N's start is in the store and N's
//     choice, whatever it was, no longer bears on validity.
//   - Present: another decision deletes only below its own choice, which
//     stays valid by the same argument and orders above all it deletes.
//     Checkpoints stored after Lc are not in it, so not returned; they only
//     raise the choice.
//   - The walk has no count (walkCheckpoints): it reaches C, or stops
//     above it at a valid checkpoint of an attempt at or above C's, which
//     orders above C.
//   - The highest sequence number in Lc is never returned: the next one a
//     shim is given is the highest stored plus one, and a reused number
//     meets an existing object, which fences the run.
//   - A write of an old attempt that lands again after its deletion (a
//     worker retrying a write that had succeeded) orders below again by the
//     same rule; deleting any subset of the result leaves the choice of the
//     rest unchanged, so a deletion cut short is finished by the next call.
//   - A checkpoint whose attempt is not known (cleanupReads) is kept;
//     what orders above C is never returned.
//   - Two coordinators that both believe they own the run decide from the
//     same store; neither uses what it holds in memory, except the attempt
//     and outs of an object by its key (immutable while it exists).
//
// The janitor also decides nothing for a node while one of its logs in
// this process has an epoch start pending (the HELLO's choice counts it,
// the store does not show it) or while a HELLO of the node runs in this
// process: both are covered by the rule above (such an attempt is recorded
// and has stored nothing), and cost nothing to check.
func CheckpointsToDelete(ctx context.Context, s objstore.Store, prefix, ns, run, node string, ports []string, keep int,
	memo *CheckpointMemo) ([]objstore.ObjectInfo, error) {
	dir := CheckpointPrefix(prefix, ns, run, node)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("stream: list checkpoints %s: %w", dir, err)
	}
	var (
		seqs  []uint64
		infos = map[uint64]objstore.ObjectInfo{}
	)
	for _, o := range objs {
		if !strings.HasSuffix(o.Key, checkpointExt) {
			continue
		}
		seq, ok := parseCheckpointName(strings.TrimPrefix(o.Key, dir))
		if !ok {
			return nil, fmt.Errorf("stream: malformed checkpoint key %s", o.Key)
		}
		seqs = append(seqs, seq)
		infos[seq] = o
	}
	if len(seqs) <= keep+1 {
		return nil, nil
	}
	attempts, err := ListAttempts(ctx, s, prefix, ns, run, node)
	if err != nil || len(attempts) == 0 {
		return nil, err
	}
	starts := make(map[string]map[int]uint64, len(ports))
	for _, port := range ports {
		k := Key{Namespace: ns, RunUID: run, Node: node, Port: port}
		pobjs, err := s.List(ctx, PortPrefix(prefix, k))
		if err != nil {
			return nil, fmt.Errorf("stream: list %s: %w", PortPrefix(prefix, k), err)
		}
		// The same checked view Open builds (the trim marker read, a
		// contradicted marker refused): a deletion is never decided from a
		// view the rest of the system refuses. Any port that does not
		// build, or whose marker cannot be read, decides nothing.
		ix, _, err := readView(ctx, s, prefix, k, pobjs, nil)
		if err != nil {
			return nil, err
		}
		starts[port] = ix.EpochStart
	}
	startsAbove := func(port string, epoch int) []uint64 { return epochStartsAbove(starts[port], epoch) }
	load := func(seq uint64) (*Checkpoint, error) { return loadCheckpoint(ctx, s, prefix, ns, run, node, seq) }
	w, err := walkCheckpoints(seqs, attempts, 0, startsAbove, checkpointSource{
		load: load,
		key:  func(seq uint64) string { return infos[seq].Key },
		memo: memo,
	})
	if err != nil || w.choice == nil || w.choice.Epoch != attempts[len(attempts)-1] {
		return nil, err
	}

	c := w.choice
	type ranked struct {
		seq     uint64
		attempt int
	}
	var below []ranked // known to order below c
	reads := 0
	for i := len(seqs) - 1; i >= 0; i-- {
		seq := seqs[i]
		a, ok := w.read[seq]
		if !ok {
			a, ok = memo.Attempt(infos[seq].Key)
		}
		if !ok {
			// Below c by sequence number (the walk read everything above
			// it). Unknown beyond the budget: kept.
			if reads >= cleanupReads {
				continue
			}
			reads++
			ck, err := load(seq)
			switch {
			case errors.Is(err, objstore.ErrNotFound):
				continue // deleted since the listing
			case err != nil:
				return nil, err
			}
			a = ck.Epoch
			memo.Remember(infos[seq].Key, ck)
		}
		if a < c.Epoch || (a == c.Epoch && seq < c.Seq) {
			below = append(below, ranked{seq, a})
		}
	}
	if len(below) <= keep {
		return nil, nil
	}
	slices.SortFunc(below, func(x, y ranked) int {
		if d := cmp.Compare(y.attempt, x.attempt); d != 0 {
			return d
		}
		return cmp.Compare(y.seq, x.seq)
	})
	highest := seqs[len(seqs)-1]
	var out []objstore.ObjectInfo
	for _, r := range below[keep:] {
		if r.seq != highest {
			out = append(out, infos[r.seq])
		}
	}
	slices.SortFunc(out, func(x, y objstore.ObjectInfo) int { return cmp.Compare(x.Key, y.Key) })
	return out, nil
}
