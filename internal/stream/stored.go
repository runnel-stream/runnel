package stream

import (
	"context"
	"fmt"
	"slices"

	"runnel.stream/runnel/internal/objstore"
)

// StoredPort is what the store alone shows of one port's stream.
type StoredPort struct {
	// Index is the view of the listing; it begins at Index.Start, the trim
	// point (read through the trim marker, so a stream with an epoch below
	// it is refused).
	Index    Index
	Released uint64 // what a consumer may read, by the store alone
	Sealed   bool
}

// StoredNode reads the streams of a node's ports from the store and applies
// the release rule the coordinator applies when an attempt of the node
// starts (see RecoveredRelease), with the node's latest valid checkpoint
// in checkpoint mode. ports must be every output port of the node: the
// validity of a checkpoint depends on all of them. It keeps no state and
// uses no Log. A parallel node has no mode and no segments: its ports are
// read with batch.OpenOutput, which meets Source as a Log does (package
// batch builds on this one, so the caller dispatches). Sealed of a port
// depends only on that port's own listing, neither on the other ports
// given nor on mode, so a caller that asks only whether a port is sealed
// may pass that one port (test/harness and test/kind rely on it).
func StoredNode(ctx context.Context, s objstore.Store, prefix, ns, run, node string, ports []string, mode Mode) (map[string]StoredPort, error) {
	if !validMode(mode) {
		return nil, fmt.Errorf("stream: unknown mode %q", mode)
	}
	out := make(map[string]StoredPort, len(ports))
	allSealed := true
	for _, port := range ports {
		k := Key{Namespace: ns, RunUID: run, Node: node, Port: port}
		objs, err := s.List(ctx, PortPrefix(prefix, k))
		if err != nil {
			return nil, fmt.Errorf("stream: list %s: %w", PortPrefix(prefix, k), err)
		}
		ix, _, err := readView(ctx, s, prefix, k, objs, nil)
		if err != nil {
			return nil, err
		}
		sealed, err := readSealed(ctx, s, prefix, k, objs, ix)
		if err != nil {
			return nil, err
		}
		allSealed = allSealed && sealed
		out[port] = StoredPort{Index: ix, Sealed: sealed}
	}
	var ck *Checkpoint
	if mode == ModeCheckpoint && !allSealed {
		startsAbove := func(port string, epoch int) []uint64 {
			if p, ok := out[port]; ok {
				return epochStartsAbove(p.Index.EpochStart, epoch)
			}
			return nil
		}
		var err error
		if ck, _, err = LatestValidCheckpoint(ctx, s, prefix, ns, run, node, 0, startsAbove); err != nil {
			return nil, err
		}
	}
	for port, p := range out {
		p.Released = RecoveredRelease(mode, p.Sealed, p.Index.End, ck, port)
		out[port] = p
	}
	return out, nil
}

// RecoveredRelease is what a stream is released to when an attempt of its
// node starts, before it writes anything: a sealed stream to its length
// end; otherwise, by mode, replay to the end of its valid view,
// checkpoint to CheckpointRelease of ck, the node's latest valid
// checkpoint (nil: none), and atomic to 0. It never exceeds end.
func RecoveredRelease(mode Mode, sealed bool, end uint64, ck *Checkpoint, port string) uint64 {
	switch {
	case sealed || mode == ModeReplay:
		return end
	case mode == ModeCheckpoint:
		return min(CheckpointRelease(ck, port), end)
	}
	return 0
}

// CheckpointRelease is the offset a checkpoint-mode port is released to
// on recovery: its offset in ck, the node's latest valid checkpoint (see
// CheckpointValid), or 0 when there is none.
func CheckpointRelease(ck *Checkpoint, port string) uint64 {
	if ck == nil {
		return 0
	}
	return ck.Out[port]
}

// epochStartsAbove returns the starts in starts (epoch → offset) of the
// epochs above epoch, in no particular order.
func epochStartsAbove(starts map[int]uint64, epoch int) []uint64 {
	var out []uint64
	for e, at := range starts {
		if e > epoch {
			out = append(out, at)
		}
	}
	return out
}

// readSealed reports whether the stream whose listing is objs and whose
// view is ix is sealed. When objs holds the successor key of the view's
// newest epoch (ix.MaxEpoch) and it says "sealed", the stream is sealed
// at the key's length, which must equal ix.End, and sealed.json is not
// read. Otherwise (the key is not listed, or it announces a start)
// sealed.json decides: the stream is sealed when objs holds it, after
// checking that it records ix.End. A listed key or marker that cannot be
// read or parsed is an error, never "not sealed". It never writes.
func readSealed(ctx context.Context, s objstore.Store, prefix string, k Key, objs []objstore.ObjectInfo, ix Index) (bool, error) {
	next, found, err := readSuccessor(ctx, s, prefix, k, objs, ix.MaxEpoch)
	if err != nil {
		return false, err
	}
	if found && next.Sealed {
		if next.Length != ix.End {
			return false, fmt.Errorf("stream: %s records %d bytes, segments hold %d", SuccessorKey(prefix, k, ix.MaxEpoch), next.Length, ix.End)
		}
		return true, nil
	}
	key := SealedKey(prefix, k)
	if !slices.ContainsFunc(objs, func(o objstore.ObjectInfo) bool { return o.Key == key }) {
		return false, nil
	}
	data, _, err := s.Get(ctx, key)
	if err != nil {
		return false, fmt.Errorf("stream: read %s: %w", key, err)
	}
	length, _, err := ParseSealedMarker(data)
	if err != nil {
		return false, fmt.Errorf("stream: %s: %w", key, err)
	}
	if length != ix.End {
		return false, fmt.Errorf("stream: %s records %d bytes, segments hold %d", key, length, ix.End)
	}
	return true, nil
}

func validMode(m Mode) bool {
	switch m {
	case ModeReplay, ModeCheckpoint, ModeAtomic:
		return true
	}
	return false
}
