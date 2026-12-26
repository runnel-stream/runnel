package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// MergeMaxBytes bounds the lines one merged object is made of, three
// ways: their size as encoded in the object (NDJSON, before compression),
// what they take in memory (lineCost), and the stored size of the chunks
// they come from. The chunks are read one at a time, and a merged object
// is written once one of the three reaches MergeMaxBytes, so it holds at
// most MergeMaxBytes plus one chunk: an attempt whose lines are more gets
// several merged objects.
const MergeMaxBytes = 64 << 20

// MergeMaxChunk is the largest chunk a merge reads; a larger one (none
// the coordinator writes: a LOG is at most 1 MiB) is left as it is, and
// readers read it as a chunk. A merged object therefore decompresses to
// at most MergeMaxBytes + MergeMaxChunk (72 MiB) of NDJSON, well below
// zstdMaxMemory (256 MiB), the most a reader decompresses.
const MergeMaxChunk = 8 << 20

// mergeMaxBytes and mergeMaxChunk are MergeMaxBytes and MergeMaxChunk,
// lowered by tests.
var (
	mergeMaxBytes int64 = MergeMaxBytes
	mergeMaxChunk int64 = MergeMaxChunk
)

// lineOverhead is what lineCost adds to a line's strings: the LogLine
// struct, its time and the slice slot holding it.
const lineOverhead = 128

// lineCost is about what line l takes in memory.
func lineCost(l LogLine) int64 {
	return lineOverhead + int64(len(l.Msg)+len(l.Level)+len(l.Node)+len(l.Slot))
}

// zstdMaxMemory bounds what decompressing one merged object may take: a
// reader refuses an object that decompresses to more. It is above the
// largest a merge writes (MergeMaxBytes + MergeMaxChunk).
const zstdMaxMemory = 4 * MergeMaxBytes

var (
	zstdOnce sync.Once
	zstdEnc  *zstd.Encoder
	zstdErr  error
)

// zstdEncoder returns the process's encoder, whose EncodeAll may be called
// concurrently.
func zstdEncoder() (*zstd.Encoder, error) {
	zstdOnce.Do(func() {
		zstdEnc, zstdErr = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	})
	return zstdEnc, zstdErr
}

// MergeLogs merges the log chunks of one node attempt and slot into
// merged objects, merged-<first>-<last>.ndjson.zst (the lines as NDJSON,
// zstd-compressed, each line once by Seq), and returns the chunks whose
// every line a merged object now holds: the caller deletes them. The
// chunks are read one at a time, in order of their first line, into one
// merged object until MergeMaxBytes is reached (see there), then into the
// next; a chunk over MergeMaxChunk is left as it is. Merged objects already there are left as they are (an
// hourly merge of a long attempt adds one each time). A merged key
// already taken (a merge that wrote it and did not delete its chunks,
// another coordinator merging too) is success for the chunks whose lines
// it holds; the others are kept. Chunks gone meanwhile are skipped.
//
// Merging runs while chunks may still be written (hourly merges of a live
// attempt): a chunk that the listing missed is left for the next merge,
// and readers accept chunks beside merged objects.
func MergeLogs(ctx context.Context, s objstore.Store, prefix, ns, uid, node string, attempt int32, slot string) ([]objstore.ObjectInfo, error) {
	if err := attemptPath(ns, uid, node, attempt, slot); err != nil {
		return nil, err
	}
	dir := LogAttemptDir(prefix, ns, uid, node, attempt, slot)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	put := func(lines []LogLine) error {
		return putMerged(ctx, s, LogMergedKey(prefix, ns, uid, node, attempt, slot, lines[0].Seq, lines[len(lines)-1].Seq), lines)
	}
	var (
		lines               []LogLine
		cost, size, encoded int64                 // lineCost, stored chunk size, NDJSON size of lines
		read                []objstore.ObjectInfo // chunks whose lines are in lines
		done                []objstore.ObjectInfo
		errs                []error
		buf                 bytes.Buffer
	)
	enc := json.NewEncoder(&buf) // as ndjson encodes
	enc.SetEscapeHTML(false)
	flush := func() {
		if len(lines) > 0 {
			if err := put(dedupBySeq(lines)); err != nil {
				errs = append(errs, err)
			} else {
				done = append(done, read...)
			}
		}
		lines, cost, size, encoded, read = nil, 0, 0, 0, nil
	}
	for _, c := range chunkObjects(dir, objs) {
		if c.merged || c.Size > mergeMaxChunk {
			continue
		}
		items, err := readObject[LogLine](ctx, s, c)
		if errors.Is(err, errGone) {
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, l := range items {
			buf.Reset()
			if err := enc.Encode(l); err != nil {
				return done, fmt.Errorf("history: encoding a line of %s: %w", c.Key, err)
			}
			lines, cost, encoded = append(lines, l), cost+lineCost(l), encoded+int64(buf.Len())
		}
		size += c.Size
		read = append(read, c.ObjectInfo)
		if cost >= mergeMaxBytes || encoded >= mergeMaxBytes || size >= mergeMaxBytes {
			flush()
		}
	}
	flush()
	return done, errors.Join(errs...)
}

// dedupBySeq sorts lines by Seq and keeps the first line of each Seq.
func dedupBySeq(lines []LogLine) []LogLine {
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Seq < lines[j].Seq })
	out := lines[:0]
	for i, l := range lines {
		if i == 0 || l.Seq != lines[i-1].Seq {
			out = append(out, l)
		}
	}
	return out
}

// putMerged writes lines, ordered by Seq without repeats, as the merged
// object key. A key already taken is success when it holds every Seq of
// lines.
func putMerged(ctx context.Context, s objstore.Store, key string, lines []LogLine) error {
	raw, err := ndjson(lines)
	if err != nil {
		return err
	}
	enc, err := zstdEncoder()
	if err != nil {
		return err
	}
	data := enc.EncodeAll(raw, nil)
	raw = nil
	err = s.PutIfAbsent(ctx, key, data, wire.CRC32C(data))
	if err == nil {
		return nil
	}
	if !errors.Is(err, objstore.ErrExists) {
		return fmt.Errorf("history: writing %s: %w", key, err)
	}
	// Taken: success if it holds every line.
	missing := make(map[int64]bool, len(lines))
	for _, l := range lines {
		missing[l.Seq] = true
	}
	err = streamObject(ctx, s, chunkObject{ObjectInfo: objstore.ObjectInfo{Key: key}, merged: true}, func(l LogLine) bool {
		delete(missing, l.Seq)
		return len(missing) > 0
	})
	if err != nil {
		return fmt.Errorf("history: reading %s after it was taken: %w", key, err)
	}
	if len(missing) > 0 {
		return fmt.Errorf("history: %s is taken by other lines (%d lines missing): chunks kept", key, len(missing))
	}
	return nil
}

// Attempt names the logs of one node attempt and slot.
type Attempt struct {
	Node    string
	Attempt int32
	Slot    string
}

// LogAttempts lists the node attempts and slots that have logs of run uid
// of namespace ns, in key order.
func LogAttempts(ctx context.Context, s objstore.Store, prefix, ns, uid string) ([]Attempt, error) {
	for _, e := range [][2]string{{"namespace", ns}, {"uid", uid}} {
		if err := pathElement(e[0], e[1]); err != nil {
			return nil, err
		}
	}
	dir := LogRunDir(prefix, ns, uid)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	seen := map[Attempt]bool{}
	var out []Attempt
	for _, o := range objs {
		parts := strings.Split(strings.TrimPrefix(o.Key, dir), "/")
		if len(parts) != 4 {
			continue
		}
		n, err := strconv.ParseInt(parts[1], 10, 32)
		if err != nil || len(parts[1]) < attemptDigits {
			continue
		}
		a := Attempt{Node: parts[0], Attempt: int32(n), Slot: parts[2]}
		if !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	return out, nil
}
