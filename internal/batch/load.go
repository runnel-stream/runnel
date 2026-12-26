package batch

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
)

// maxLoserLookups caps the commit markers one Load reads to find losers, so
// that leftovers of a crash that stopped cleanup cannot make it grow.
const maxLoserLookups = 64

// portsDir is the directory of a node's ports, below its node prefix.
const portsDir = "ports/"

// State is a node's batches as found in the store.
type State struct {
	// TrimStart is the in-start of the first batch kept, named by the
	// node's highest trim marker; 0 when the node is not trimmed. Nothing
	// of a batch before it counts, present in the store or not.
	TrimStart uint64
	Cuts      []Range                // the chain, in order, without gaps, from TrimStart (from the first batch kept, after Retain)
	Committed map[uint64]bool        // by batch start
	Failures  map[uint64][]Execution // by batch start: executions with a failure record
	Started   map[uint64][]Execution // uncommitted batches that have parts: the executions that wrote them
	Losers    map[uint64][]Execution // committed batches that still have parts of other executions
	// FailedExecs are every execution with a failure record, by the start
	// of its batch; nil when there is none. Load finds them all, also those
	// of released batches; Refresh adds those it lists; Retain forgets those
	// of batches before its first, as it does Failures.
	FailedExecs map[Execution]uint64

	// released is the key of the newest release record of each port that
	// has one; nil when none has. Refresh lists a port's records after it.
	released map[string]string
	// base is where the chain begins: Cuts[0].Start, or, with no cuts, the
	// offset the next cut starts at.
	base uint64
}

// chainEnd is where the next cut of st's chain starts.
func (st *State) chainEnd() uint64 {
	if n := len(st.Cuts); n > 0 {
		return st.Cuts[n-1].End
	}
	return st.base
}

// Load rebuilds a node's batches from one paged LIST of the node's prefix
// (its batches and its ports' release records), one LIST of its trim
// markers, taken after it, and one GET, for the end of the last cut; the
// end of every other cut is the start of the next. The chain begins at the
// highest trim marker's in-start (TrimStart; 0 untrimmed): every object of
// a batch before it is passed over, present or not, also one written there
// after the trim (a stale owner's), so every state of a deletion of the
// trimmed batches loads alike. The markers are listed last: every cut at or
// above the highest marker that listing shows that existed when the cuts
// were listed was never deleted (a trim deletes only below its marker,
// after writing it, and the highest marker is never deleted), so the
// earlier listing holds it; a cut created after that listing is not in it,
// and the chain is shorter than the store's (Refresh finds the rest). The
// chain of cuts listed is therefore a prefix, from the marker, of the
// store's. It returns an error when the chain does
// not start at TrimStart, when the last cut
// ends at or before its start, when an object under the batches prefix is
// malformed, when a commit belongs to a batch that is not in the chain, or
// when a part or failure does and lies within the chain. A part or failure
// beyond the chain's end is passed over: its batch was cut after the
// listing passed the cuts (another owner at work), and Refresh finds it.
//
// It holds no slice of the listed keys: each page is taken in as it comes.
// Commit markers sort before parts, so the parts of a batch, which are
// listed together, are reduced as soon as the next batch's begin: for a
// committed batch with parts of one execution (every released batch once
// cleanup has run) nothing is kept.
//
// Losers are found by reading the commit marker of each committed batch that
// has parts of two or more executions, lowest start first, at most
// maxLoserLookups per call; batches beyond that are left out of Losers until
// a later Load, after cleanup has caught up. A committed batch with parts of
// a single execution is taken to hold only the winner's; a loser left behind
// by a winner that wrote no output at all is therefore not reported. Such
// parts are never read and cost storage only.
func Load(ctx context.Context, s objstore.Store, k Key) (*State, error) {
	return loadState(ctx, s, k, &scan{})
}

// loadState is Load, collecting into sc (which tests inspect).
func loadState(ctx context.Context, s objstore.Store, k Key, sc *scan) (*State, error) {
	sc.init(k, 0, nil, maxLoserLookups)
	dir := nodeDir(k)
	if err := sc.list(ctx, s, dir, ""); err != nil {
		return nil, err
	}
	trimStart, err := TrimStart(ctx, s, k)
	if err != nil {
		return nil, err
	}
	sc.passOver(trimStart)
	cuts, err := extendChain(ctx, s, k, nil, trimStart, sc.starts)
	if err != nil {
		return nil, err
	}
	if err := lastCutHolds(ctx, s, k, cuts); err != nil {
		return nil, err
	}
	if err := sc.inChain(cuts); err != nil {
		return nil, err
	}
	losers, err := sc.losers(ctx, s, k)
	if err != nil {
		return nil, err
	}
	st := &State{
		TrimStart: trimStart,
		base:      trimStart,
		Cuts:      cuts,
		Committed: sc.committed,
		Failures:  map[uint64][]Execution{},
		Started:   sc.started,
		Losers:    losers,
	}
	for start, execs := range sc.failed {
		st.Failures[start] = sorted(execs)
	}
	if len(sc.failedExecs) > 0 {
		st.FailedExecs = sc.failedExecs
	}
	if len(sc.released) > 0 {
		st.released = sc.released
	}
	return st, nil
}

// scan takes in a node's keys in key order, from one listing of the node's
// prefix (Load) or from listings of one kind of record each, in the order
// cut, commit, fail, out, ports (Refresh).
type scan struct {
	nodeDir, dir string          // the node's prefix and its batches prefix
	from         uint64          // commit, failure and part records of batches below from are passed over
	known        map[uint64]bool // committed batches known before the scan; nil: none
	maxMixed     int             // mixed batches to collect at most
	err          error           // a malformed key
	starts       []uint64        // cut starts, in order
	committed    map[uint64]bool // commit markers seen
	failed       map[uint64]map[Execution]bool
	failedExecs  map[Execution]uint64   // every failure record listed, kept by inChain
	started      map[uint64][]Execution // uncommitted batches with parts
	mixed        []uint64               // committed batches with parts of two or more executions, lowest first
	mixedExecs   map[uint64]map[Execution]bool
	released     map[string]string // port → its newest release record seen
	group        map[Execution]bool
	groupStart   uint64
	peak         int    // the most executions held at once in a group
	last         string // the key taken in last
}

func (sc *scan) init(k Key, from uint64, known map[uint64]bool, maxMixed int) {
	*sc = scan{
		nodeDir: nodeDir(k), dir: batchesPrefix(k), from: from, known: known, maxMixed: maxMixed,
		committed: map[uint64]bool{}, failed: map[uint64]map[Execution]bool{}, failedExecs: map[Execution]uint64{},
		started:    map[uint64][]Execution{},
		mixedExecs: map[uint64]map[Execution]bool{}, released: map[string]string{},
	}
}

// list takes in the keys under prefix after after, page by page.
func (sc *scan) list(ctx context.Context, s objstore.Store, prefix, after string) error {
	err := s.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		for _, o := range page {
			sc.add(o.Key)
			if sc.err != nil {
				return sc.err
			}
		}
		return nil
	})
	sc.endGroup()
	if err != nil && err == sc.err {
		return err
	}
	if err != nil {
		return fmt.Errorf("batch: list %s: %w", prefix, err)
	}
	return nil
}

func (sc *scan) add(key string) {
	if key == sc.last {
		// The same key again: a listing taken while keys are created and
		// deleted may show one twice (MinIO does).
		return
	}
	sc.last = key
	rel, ok := strings.CutPrefix(key, sc.nodeDir)
	if !ok {
		return
	}
	if rel, ok := strings.CutPrefix(rel, portsDir); ok {
		if port, ok := parseReleasedRel(rel); ok {
			// The newest is the record of the latest batch: keys come in
			// output order, which a record left below a trim marker by a
			// stale owner need not keep.
			_, in, _ := ParseReleaseKey(key)
			if cur, seen := sc.released[port]; !seen || in > releasedIn(cur) {
				sc.released[port] = key
			}
		}
		return
	}
	rel, ok = strings.CutPrefix(rel, batchesDir)
	if !ok {
		return
	}
	kind, start, e, ok := parseBatchKey(rel)
	if !ok {
		sc.err = fmt.Errorf("batch: malformed key %s", key)
		return
	}
	switch kind {
	case trimDir:
		return // markers are listed on their own (TrimStart), after the rest
	case cutDir:
		sc.starts = append(sc.starts, start) // listed in order: offsets are fixed-width
		return
	}
	if start < sc.from {
		return
	}
	switch kind {
	case commitDir:
		sc.committed[start] = true
	case failDir:
		addExecution(sc.failed, start, e)
		sc.failedExecs[e] = start
	case outDir:
		if sc.group != nil && start != sc.groupStart {
			sc.endGroup()
		}
		if sc.group == nil {
			sc.group, sc.groupStart = map[Execution]bool{}, start
		}
		sc.group[e] = true
		sc.peak = max(sc.peak, len(sc.group))
	}
}

// endGroup reduces the parts of the batch being listed to what is kept of
// them: the executions of an uncommitted batch, or of a committed one with
// parts of two or more (a loser to find), up to maxMixed of those.
func (sc *scan) endGroup() {
	if sc.group == nil {
		return
	}
	start, execs := sc.groupStart, sc.group
	sc.group = nil
	switch {
	case !sc.isCommitted(start):
		sc.started[start] = sorted(execs)
	case len(execs) >= 2 && len(sc.mixed) < sc.maxMixed:
		sc.mixed = append(sc.mixed, start)
		sc.mixedExecs[start] = execs
	}
}

func (sc *scan) isCommitted(start uint64) bool { return sc.known[start] || sc.committed[start] }

// passOver drops what sc collected of batches before trimStart, the first
// batch kept: their objects count for nothing, whether the trim's
// deletions have reached them or not and whoever wrote them. A port whose
// newest release record listed is of such a batch has none kept.
func (sc *scan) passOver(trimStart uint64) {
	if trimStart == 0 {
		return
	}
	i := 0
	for i < len(sc.starts) && sc.starts[i] < trimStart {
		i++
	}
	sc.starts = sc.starts[i:]
	for start := range sc.committed {
		if start < trimStart {
			delete(sc.committed, start)
		}
	}
	for start := range sc.failed {
		if start < trimStart {
			delete(sc.failed, start)
		}
	}
	for e, start := range sc.failedExecs {
		if start < trimStart {
			delete(sc.failedExecs, e)
		}
	}
	for start := range sc.started {
		if start < trimStart {
			delete(sc.started, start)
		}
	}
	sc.mixed = slices.DeleteFunc(sc.mixed, func(start uint64) bool {
		if start < trimStart {
			delete(sc.mixedExecs, start)
			return true
		}
		return false
	})
	for port, key := range sc.released {
		if _, in, ok := ParseReleaseKey(key); ok && in < trimStart {
			delete(sc.released, port)
		}
	}
}

// inChain checks that every batch a commit, failure or kept part names is
// in the chain of cuts. A failure or a part of a batch at or beyond the end
// of the chain is passed over instead: Load lists fail/ and out/ after cut/,
// so it is taken for a batch another owner cut after the cuts were listed,
// which the next Refresh finds. A commit is listed before the cuts (in Load
// and Refresh alike), so one outside the chain is corruption.
func (sc *scan) inChain(cuts []Range) error {
	var end uint64
	if n := len(cuts); n > 0 {
		end = cuts[n-1].End
	}
	for start := range sc.failed {
		if start >= end {
			delete(sc.failed, start)
		}
	}
	for start := range sc.started {
		if start >= end {
			delete(sc.started, start)
		}
	}
	check := func(start uint64) error {
		if _, ok := slices.BinarySearchFunc(cuts, start, func(r Range, s uint64) int { return cmp.Compare(r.Start, s) }); !ok {
			return fmt.Errorf("batch: %s: objects of batch %d, which is not in the chain of cuts", sc.dir, start)
		}
		return nil
	}
	for start := range sc.committed {
		if err := check(start); err != nil {
			return err
		}
	}
	for start := range sc.failed {
		if err := check(start); err != nil {
			return err
		}
	}
	for start := range sc.started {
		if err := check(start); err != nil {
			return err
		}
	}
	for _, start := range sc.mixed {
		if err := check(start); err != nil {
			return err
		}
	}
	return nil
}

// losers reads the commit marker of each mixed batch and returns the
// executions other than the winner's.
//
// No listing of the trim markers follows these reads ("markers last" is
// not needed here). A commit marker read here that is not the store's
// original (a stale owner's commit, created after a trim deleted the true
// one) can stand at its key only after a durable trim marker above its
// batch; every part of such a batch is then garbage by the trim's own
// argument (the batch is released, and its output lies below every
// consumer's safe offset), so deleting the parts the read names as losers
// deletes nothing a live run needs. A commit marker gone since the listing
// is such a trim meanwhile when a marker now lies above its batch
// (ErrTrimmedMeanwhile: loading again finds the newer view).
func (sc *scan) losers(ctx context.Context, s objstore.Store, k Key) (map[uint64][]Execution, error) {
	out := map[uint64][]Execution{}
	for _, start := range sc.mixed {
		c, err := LoadCommit(ctx, s, k, start)
		if err != nil {
			return nil, err
		}
		if c == nil {
			if ts, terr := TrimStart(ctx, s, k); terr == nil && ts > start {
				return nil, fmt.Errorf("batch: commit marker of batch %d: the node was trimmed to %d after its commits were listed: %w", start, ts, ErrTrimmedMeanwhile)
			}
			return nil, fmt.Errorf("batch: commit marker of batch %d vanished", start)
		}
		execs := sc.mixedExecs[start]
		delete(execs, c.Execution)
		out[start] = sorted(execs)
	}
	return out, nil
}

// extendChain returns the cuts at starts, which continue chain: the first
// starts where chain ends (at base, the node's trim start or 0, for an
// empty chain), each ends where the next starts and the last ends where its
// cut record says (one GET).
func extendChain(ctx context.Context, s objstore.Store, k Key, chain []Range, base uint64, starts []uint64) ([]Range, error) {
	if len(starts) == 0 {
		return nil, nil
	}
	want := base
	if n := len(chain); n > 0 {
		want = chain[n-1].End
	}
	if starts[0] != want {
		if len(chain) == 0 {
			return nil, fmt.Errorf("batch: %s: the chain of cuts starts at %d, not %d", batchesPrefix(k), starts[0], want)
		}
		return nil, fmt.Errorf("batch: %s: the chain of cuts ends at %d, the next cut starts at %d", batchesPrefix(k), want, starts[0])
	}
	cuts := make([]Range, 0, len(starts))
	for i, start := range starts {
		if i+1 < len(starts) {
			cuts = append(cuts, Range{Start: start, End: starts[i+1]})
			continue
		}
		key := cutKey(k, start)
		data, _, err := s.Get(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("batch: read %s: %w", key, err)
		}
		end, err := decodeCut(key, start, data)
		if err != nil {
			return nil, err
		}
		cuts = append(cuts, Range{Start: start, End: end})
	}
	return cuts, nil
}

// lastCutHolds lists the trim markers once more after extendChain read the
// end of the last cut of cuts (nothing when cuts is empty). The cut read may
// not be the true one: had a trim past it been decided after the earlier
// marker listing, and a stale owner cut that batch again with another end
// (its create winning because the true cut was deleted), the chain held
// would end elsewhere than the store's, and the next cut would be made at
// the wrong offset. A trim deletes a cut only after its marker, above the
// cut, is durable, and the highest marker is never deleted; so a listing
// taken after the read that shows no marker above the cut's start proves
// the cut read the true one. Otherwise ErrTrimmedMeanwhile: reading again
// finds the newer view.
func lastCutHolds(ctx context.Context, s objstore.Store, k Key, cuts []Range) error {
	n := len(cuts)
	if n == 0 {
		return nil
	}
	trimStart, err := TrimStart(ctx, s, k)
	if err != nil {
		return err
	}
	if last := cuts[n-1]; trimStart > last.Start {
		return fmt.Errorf("batch: %s: the node was trimmed to %d after its cuts were listed: %w", cutKey(k, last.Start), trimStart, ErrTrimmedMeanwhile)
	}
	return nil
}

// nodeDir is the prefix of every object of a node.
func nodeDir(k Key) string { return stream.NodePrefix(k.Prefix, k.Namespace, k.RunUID, k.Node) }

// releasedIn is the input start of the release record at key.
func releasedIn(key string) uint64 {
	_, in, _ := ParseReleaseKey(key)
	return in
}

// parseReleasedRel parses a key relative to the node's ports directory as
// a release record, <port>/released/<out>.<in>, and returns its port.
func parseReleasedRel(rel string) (port string, ok bool) {
	f := strings.Split(rel, "/")
	if len(f) != 3 || f[1]+"/" != releasedDir || checkPort(f[0]) != nil {
		return "", false
	}
	out, in, ok := ParseReleaseKey(f[2])
	if !ok || f[2] != offset(out)+"."+offset(in) {
		return "", false
	}
	return f[0], true
}

// parseBatchKey parses a key relative to the batches prefix: cut/<start>,
// commit/<start>, trim/<start>, fail/<start>/<execution> or
// out/<start>/<execution>/<port>/<seq>.part.
func parseBatchKey(rel string) (kind string, start uint64, e Execution, ok bool) {
	f := strings.Split(rel, "/")
	if len(f) < 2 {
		return "", 0, Execution{}, false
	}
	kind = f[0] + "/"
	start, ok = parseOffset(f[1])
	if !ok {
		return "", 0, Execution{}, false
	}
	switch {
	case (kind == cutDir || kind == commitDir || kind == trimDir) && len(f) == 2:
		return kind, start, Execution{}, true
	case kind == failDir && len(f) == 3:
		e, ok = ParseExecution(f[2])
		return kind, start, e, ok
	case kind == outDir && len(f) == 5:
		e, ok = ParseExecution(f[2])
		seq, isPart := strings.CutSuffix(f[4], partExt)
		_, seqOK := parseOffset(seq)
		return kind, start, e, ok && checkPort(f[3]) == nil && isPart && seqOK
	}
	return "", 0, Execution{}, false
}

func addExecution(m map[uint64]map[Execution]bool, start uint64, e Execution) {
	if m[start] == nil {
		m[start] = map[Execution]bool{}
	}
	m[start][e] = true
}

// sorted returns the executions of set ordered by slot, attempt, seq.
func sorted(set map[Execution]bool) []Execution {
	out := make([]Execution, 0, len(set))
	for e := range set {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b Execution) int {
		return cmp.Or(cmp.Compare(a.Slot, b.Slot), cmp.Compare(a.Attempt, b.Attempt), cmp.Compare(a.Seq, b.Seq))
	})
	return out
}
