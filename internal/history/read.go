package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"

	"github.com/klauspost/compress/zstd"

	"runnel.stream/runnel/internal/objstore"
)

// PlainSlot is the slot folder of the logs and samples of a node that is
// not parallel; a parallel node's replica slot n is the folder "n"
// (strconv.Itoa), so slot "0" of a plain node and slot 0 of a parallel
// node are both "0" (a node is one or the other).
const PlainSlot = "0"

// Limits of one read: limit <= 0 reads DefaultReadLimit items; more than
// MaxReadLimit reads MaxReadLimit.
const (
	DefaultReadLimit = 1000
	MaxReadLimit     = 10000
)

// readRetries is how many times a read lists an attempt folder again when
// an object it listed is gone before it is read (a merge deleted a chunk
// after writing the merged object, which the earlier listing missed).
const readRetries = 3

// ReadLogs returns the log lines of one node attempt and slot whose Seq is
// greater than afterSeq, in order of Seq, at most limit of them (see
// DefaultReadLimit and MaxReadLimit), and nextSeq, the afterSeq of the
// next page: the Seq of the last line returned, or afterSeq when none is.
// Seq numbers start at 1, so afterSeq 0 reads from the first line. slot is
// PlainSlot for a node that is not parallel.
//
// The folder may hold chunks, merged objects, or both (a merge that wrote
// its merged object and did not delete its chunks, a chunk sent again
// after a merge): each line is returned once, by its Seq.
func ReadLogs(ctx context.Context, s objstore.Store, prefix, ns, uid, node string, attempt int32, slot string,
	afterSeq int64, limit int) ([]LogLine, int64, error) {
	if err := attemptPath(ns, uid, node, attempt, slot); err != nil {
		return nil, afterSeq, err
	}
	return readSeq(ctx, s, LogAttemptDir(prefix, ns, uid, node, attempt, slot), afterSeq, limit,
		func(l LogLine) int64 { return l.Seq })
}

// ReadSamples is ReadLogs for the resource samples of one node attempt and
// slot (which are never merged).
func ReadSamples(ctx context.Context, s objstore.Store, prefix, ns, uid, node string, attempt int32, slot string,
	afterSeq int64, limit int) ([]Sample, int64, error) {
	if err := attemptPath(ns, uid, node, attempt, slot); err != nil {
		return nil, afterSeq, err
	}
	return readSeq(ctx, s, SampleAttemptDir(prefix, ns, uid, node, attempt, slot), afterSeq, limit,
		func(x Sample) int64 { return x.Seq })
}

// errGone is readPage's answer when a listed object is gone.
var errGone = errors.New("history: a listed object is gone")

func readSeq[T any](ctx context.Context, s objstore.Store, dir string, afterSeq int64, limit int,
	seq func(T) int64) ([]T, int64, error) {
	switch {
	case limit <= 0:
		limit = DefaultReadLimit
	case limit > MaxReadLimit:
		limit = MaxReadLimit
	}
	for i := 0; ; i++ {
		items, err := readPage(ctx, s, dir, afterSeq, limit, seq)
		if errors.Is(err, errGone) && i < readRetries {
			continue
		}
		if err != nil {
			return nil, afterSeq, err
		}
		next := afterSeq
		if len(items) > 0 {
			next = seq(items[len(items)-1])
		}
		return items, next, nil
	}
}

// readPage reads one listing of dir, holding at most limit items: the
// smallest Seqs above afterSeq seen so far (lowest). Every object holds
// its items in increasing Seq, and is decoded as a stream, so an object
// is read only until its Seq passes the limit-th held. The chunks of an
// attempt hold consecutive lines and never overlap (the shim numbers them
// as it takes them), so a chunk ends before the next chunk's first line:
// a chunk followed by one that starts at or before afterSeq+1 holds
// nothing wanted, and is not read; nor is a merged object that ends at or
// before afterSeq. Objects are read in order of their first line until
// limit items are held and the next object starts after the last of them.
func readPage[T any](ctx context.Context, s objstore.Store, dir string, afterSeq int64, limit int,
	seq func(T) int64) ([]T, error) {
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	cs := chunkObjects(dir, objs)
	nextFirst := make([]int64, len(cs)) // first line of the next chunk (not merged)
	after := int64(math.MaxInt64)
	for i := len(cs) - 1; i >= 0; i-- {
		nextFirst[i] = after
		if !cs[i].merged {
			after = cs[i].first
		}
	}
	low := newLowest(limit, seq)
	for i, c := range cs {
		if (c.merged && c.last <= afterSeq) || (!c.merged && nextFirst[i] <= afterSeq+1) {
			continue
		}
		if low.full() && c.first > low.max() {
			break
		}
		err := streamObject(ctx, s, c, func(it T) bool {
			q := seq(it)
			if q <= afterSeq {
				return true
			}
			if low.full() && q >= low.max() {
				return false // the rest of the object is beyond what is held
			}
			low.add(it)
			return true
		})
		if err != nil {
			return nil, err
		}
	}
	return low.sorted(), nil
}

// lowest holds the n items of smallest Seq added, each Seq once: a max-heap
// by Seq, so the largest held is dropped when a smaller one comes.
type lowest[T any] struct {
	n     int
	seq   func(T) int64
	items []T
	held  map[int64]bool
}

func newLowest[T any](n int, seq func(T) int64) *lowest[T] {
	return &lowest[T]{n: n, seq: seq, held: make(map[int64]bool, n)}
}

func (l *lowest[T]) full() bool { return len(l.items) >= l.n }

// max is the largest Seq held; l is not empty.
func (l *lowest[T]) max() int64 { return l.seq(l.items[0]) }

func (l *lowest[T]) add(it T) {
	q := l.seq(it)
	if l.held[q] {
		return
	}
	if l.full() {
		if q >= l.max() {
			return
		}
		delete(l.held, l.max())
		l.items[0] = it
		l.down(0)
	} else {
		l.items = append(l.items, it)
		l.up(len(l.items) - 1)
	}
	l.held[q] = true
}

func (l *lowest[T]) up(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if l.seq(l.items[p]) >= l.seq(l.items[i]) {
			return
		}
		l.items[p], l.items[i] = l.items[i], l.items[p]
		i = p
	}
}

func (l *lowest[T]) down(i int) {
	for {
		big, a, b := i, 2*i+1, 2*i+2
		if a < len(l.items) && l.seq(l.items[a]) > l.seq(l.items[big]) {
			big = a
		}
		if b < len(l.items) && l.seq(l.items[b]) > l.seq(l.items[big]) {
			big = b
		}
		if big == i {
			return
		}
		l.items[i], l.items[big] = l.items[big], l.items[i]
		i = big
	}
}

// sorted returns the items held in increasing Seq.
func (l *lowest[T]) sorted() []T {
	out := slices.Clone(l.items)
	sort.Slice(out, func(i, j int) bool { return l.seq(out[i]) < l.seq(out[j]) })
	return out
}

// streamObject decodes the items of a chunk or merged object one by one,
// a merged object decompressed as a stream, calling fn with each until fn
// returns false; errGone when it is gone.
func streamObject[T any](ctx context.Context, s objstore.Store, c chunkObject, fn func(T) bool) error {
	data, _, err := s.Get(ctx, c.Key)
	if errors.Is(err, objstore.ErrNotFound) {
		return errGone
	}
	if err != nil {
		return fmt.Errorf("history: reading %s: %w", c.Key, err)
	}
	var r io.Reader = bytes.NewReader(data)
	if c.merged {
		zr, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(zstdMaxMemory))
		if err != nil {
			return fmt.Errorf("history: decompressing %s: %w", c.Key, err)
		}
		defer zr.Close()
		r = zr
	}
	dec := json.NewDecoder(r)
	for dec.More() {
		var it T
		if err := dec.Decode(&it); err != nil {
			return fmt.Errorf("history: decoding %s: %w", c.Key, err)
		}
		if !fn(it) {
			return nil
		}
	}
	return nil
}

// readObject reads every item of a chunk or merged object; errGone when
// it is gone.
func readObject[T any](ctx context.Context, s objstore.Store, c chunkObject) ([]T, error) {
	var out []T
	err := streamObject(ctx, s, c, func(it T) bool {
		out = append(out, it)
		return true
	})
	return out, err
}
