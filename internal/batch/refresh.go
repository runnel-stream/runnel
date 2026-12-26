package batch

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"runnel.stream/runnel/internal/objstore"
)

// Refresh reads what the store gained since st was loaded or last
// refreshed, and brings st up to it: cuts after the last known cut; commit,
// failure and part records from the first batch st does not know as
// committed; release records after the last known one per port (all of the
// node's ports' records while st knows none); and, last, the node's trim
// markers. It returns whether anything changed. Its cost does not grow with
// the batches already released: every listing starts after what st holds.
//
// A trim marker above st's TrimStart (another owner trimmed, or this one
// while st was not looking) is adopted: TrimStart moves to it, and the
// cuts, commits, failures, parts and losers of batches before it are
// dropped from st, never taken for corruption because their objects are
// gone. The chain must hold the marker's in-start as a cut boundary, or
// begin after it (a state retained from the newest released batch on), or
// end before it, to continue at it. Objects of batches before TrimStart that
// the listings show (left by a trim's deletion, or written by a stale owner
// after it) are passed over. The markers are listed after everything else,
// so every cut at or above the highest marker that existed when the cuts
// were listed is in the cut listing (see Load).
//
// Records of batches below that first open batch that appeared since (a
// failure recorded for a committed batch, a loser's parts) are not seen; a
// Load sees them. FailedExecs gains the failure records listed. On an error st is left as it was.
func Refresh(ctx context.Context, s objstore.Store, k Key, st *State) (changed bool, err error) {
	dir := batchesPrefix(k)
	var sc scan

	// Commits, failures and parts from the first batch not known as
	// committed (the end of the chain when every batch is), then the cuts
	// after the last one known. In that order, every record listed belongs
	// to a batch whose cut, written before it, is in the cut listing: a
	// record another owner writes meanwhile is either listed with its cut
	// or left to the next Refresh, never taken for corruption.
	from := st.chainEnd()
	for _, c := range st.Cuts {
		if !st.Committed[c.Start] {
			from = c.Start
			break
		}
	}
	keptLosers := map[uint64][]Execution{}
	for start, execs := range st.Losers {
		if start < from {
			keptLosers[start] = execs
		}
	}
	sc.init(k, from, st.Committed, max(maxLoserLookups-len(keptLosers), 0))
	commitAfter := ""
	if from > 0 {
		commitAfter = dir + commitDir + offset(from-1)
	}
	if err := sc.list(ctx, s, dir+commitDir, commitAfter); err != nil {
		return false, err
	}
	if err := sc.list(ctx, s, dir+failDir, dir+failDir+offset(from)); err != nil {
		return false, err
	}
	if err := sc.list(ctx, s, dir+outDir, dir+outDir+offset(from)); err != nil {
		return false, err
	}
	var after string
	switch n := len(st.Cuts); {
	case n > 0:
		after = cutKey(k, st.Cuts[n-1].Start)
	case st.base > 0:
		after = cutKey(k, st.base-1)
	}
	if err := sc.list(ctx, s, dir+cutDir, after); err != nil {
		return false, err
	}

	// Release records after the newest known per port.
	if len(st.released) == 0 {
		if err := sc.list(ctx, s, nodeDir(k)+portsDir, ""); err != nil {
			return false, err
		}
	} else {
		for _, port := range slices.Sorted(maps.Keys(st.released)) {
			if err := sc.list(ctx, s, ReleasedPrefix(k, port), st.released[port]); err != nil {
				return false, err
			}
		}
	}

	// The trim markers, last.
	trimStart, err := TrimStart(ctx, s, k)
	if err != nil {
		return false, err
	}
	trimStart = max(trimStart, st.TrimStart)
	sc.passOver(trimStart)
	chain, base := st.Cuts, st.base
	if trimStart > st.TrimStart {
		i := 0
		for i < len(chain) && chain[i].End <= trimStart {
			i++
		}
		if i < len(chain) && chain[i].Start < trimStart {
			return false, fmt.Errorf("batch: %s: the trim marker at %d falls inside batch [%d, %d): %w",
				dir, trimStart, chain[i].Start, chain[i].End, ErrCorrupt)
		}
		chain = chain[i:]
		base = max(base, trimStart)
		if len(chain) > 0 {
			base = chain[0].Start
		}
	}
	added, err := extendChain(ctx, s, k, chain, base, sc.starts)
	if err != nil {
		return false, err
	}
	if err := lastCutHolds(ctx, s, k, added); err != nil {
		return false, err
	}
	cuts := chain
	if len(added) > 0 {
		cuts = append(slices.Clip(chain), added...)
	}

	if err := sc.inChain(cuts); err != nil {
		return false, err
	}
	newLosers, err := sc.losers(ctx, s, k)
	if err != nil {
		return false, err
	}
	maps.Copy(newLosers, keptLosers)

	// Apply.
	changed = len(added) > 0
	if trimStart > st.TrimStart {
		changed = true
		st.TrimStart = trimStart
		st.dropBefore(trimStart)
		for start := range newLosers {
			if start < trimStart {
				delete(newLosers, start)
			}
		}
	}
	st.Cuts, st.base = cuts, base
	for start := range sc.committed {
		if !st.Committed[start] {
			st.Committed[start] = true
			changed = true
		}
	}
	for start, execs := range sc.failed {
		old := st.Failures[start]
		for _, e := range old {
			execs[e] = true
		}
		if len(execs) != len(old) {
			st.Failures[start] = sorted(execs)
			changed = true
		}
	}
	for e, start := range sc.failedExecs {
		if _, ok := st.FailedExecs[e]; !ok {
			if st.FailedExecs == nil {
				st.FailedExecs = map[Execution]uint64{}
			}
			st.FailedExecs[e] = start
			changed = true
		}
	}
	if !reflect.DeepEqual(sc.started, st.Started) {
		st.Started = sc.started
		changed = true
	}
	if !reflect.DeepEqual(newLosers, st.Losers) {
		st.Losers = newLosers
		changed = true
	}
	for port, key := range sc.released {
		if st.released[port] != key {
			if st.released == nil {
				st.released = map[string]string{}
			}
			st.released[port] = key
			changed = true
		}
	}
	return changed, nil
}

// dropBefore forgets the commits, failures (FailedExecs too), parts and
// losers st knows of batches before first.
func (st *State) dropBefore(first uint64) {
	for start := range st.Committed {
		if start < first {
			delete(st.Committed, start)
		}
	}
	for _, m := range []map[uint64][]Execution{st.Failures, st.Started, st.Losers} {
		for start := range m {
			if start < first {
				delete(m, start)
			}
		}
	}
	for e, start := range st.FailedExecs {
		if start < first {
			delete(st.FailedExecs, e)
		}
	}
}

// Retain reduces st to what its holder knows, so that its size and the
// cost of the next Refresh follow the batches not yet released, not the
// run's length. cuts are the batches the holder knows, a chain in order
// beginning at base: the newest one it released, if any (base is then its
// start), then those it has not released; base is where the next cut
// starts when cuts is empty. committed holds the starts of those it knows
// committed. What st knew to be committed among cuts stays committed;
// failures (FailedExecs too), parts and losers of batches before base are
// forgotten. A Refresh then lists only after cuts (from base without
// them), and, for the ports of outs, after the newest release record each
// holds (from the first, for one that holds none). Nothing is read from the
// store. TrimStart is kept.
func (st *State) Retain(base uint64, cuts []Range, committed map[uint64]bool, outs ...*Output) {
	for _, o := range outs {
		if st.released == nil {
			st.released = map[string]string{}
		}
		st.released[o.port] = o.newestKey()
	}
	keep := make(map[uint64]bool, len(committed))
	for _, c := range cuts {
		if committed[c.Start] || st.Committed[c.Start] {
			keep[c.Start] = true
		}
	}
	first := base
	if len(cuts) > 0 {
		first = cuts[0].Start
	}
	for _, m := range []map[uint64][]Execution{st.Failures, st.Started, st.Losers} {
		for start := range m {
			if start < first {
				delete(m, start)
			}
		}
	}
	for e, start := range st.FailedExecs {
		if start < first {
			delete(st.FailedExecs, e)
		}
	}
	st.Cuts, st.Committed, st.base = slices.Clone(cuts), keep, first
}
