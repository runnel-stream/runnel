package history

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

func lines(from, to int64) []LogLine {
	var out []LogLine
	for q := from; q <= to; q++ {
		out = append(out, LogLine{Seq: q, TS: time.Unix(q, 0).UTC(), Node: "n", Attempt: 1, Slot: PlainSlot, Msg: fmt.Sprintf("l%d", q)})
	}
	return out
}

func seqsOf(ls []LogLine) []int64 {
	var out []int64
	for _, l := range ls {
		out = append(out, l.Seq)
	}
	return out
}

// TestReadLogsPages: chunks, a merged object overlapping some of them and
// a chunk the merge did not see are read in pages, each line once.
func TestReadLogsPages(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	w := NewWriter(m, "p", "c")
	for _, r := range [][2]int64{{1, 3}, {4, 6}} {
		require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(r[0], r[1])))
	}
	merged, err := MergeLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot)
	require.NoError(t, err)
	require.Len(t, merged, 2)
	require.NoError(t, m.DeleteMany(ctx, []string{merged[0].Key, merged[1].Key}))
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(4, 6))) // sent again after the merge
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(7, 9)))
	require.NoError(t, m.PutIfAbsent(ctx, LogAttemptDir("p", "ns", "u", "n", 1, PlainSlot)+"other.txt", []byte("x"), wire.CRC32C([]byte("x"))))

	read := func(after int64, limit int) ([]int64, int64) {
		got, next, err := ReadLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot, after, limit)
		require.NoError(t, err)
		return seqsOf(got), next
	}
	got, next := read(0, 4)
	require.Equal(t, []int64{1, 2, 3, 4}, got)
	require.Equal(t, int64(4), next)
	got, next = read(next, 4)
	require.Equal(t, []int64{5, 6, 7, 8}, got)
	got, next = read(next, 4)
	require.Equal(t, []int64{9}, got)
	got, next = read(next, 4)
	require.Empty(t, got)
	require.Equal(t, int64(9), next)
	got, _ = read(0, 0)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}, got)

	all, _, err := ReadLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot, 0, 0)
	require.NoError(t, err)
	require.Equal(t, lines(1, 9), all)

	// A second merge takes the two chunks left into another object.
	merged, err = MergeLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot)
	require.NoError(t, err)
	require.Len(t, merged, 2)
	require.True(t, exists(t, m, LogMergedKey("p", "ns", "u", "n", 1, PlainSlot, 4, 9)))

	_, _, err = ReadLogs(ctx, m, "p", "ns", "u", "../x", 1, PlainSlot, 0, 0)
	require.ErrorIs(t, err, ErrInvalid)
}

// TestMergeTakenByOtherLines: a merged key taken by an object without
// every line of the chunks keeps the chunks.
func TestMergeTakenByOtherLines(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	w := NewWriter(m, "p", "c")
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(1, 2)))
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(5, 6)))
	enc, err := zstdEncoder()
	require.NoError(t, err)
	raw, err := ndjson(lines(1, 1))
	require.NoError(t, err)
	data := enc.EncodeAll(raw, nil)
	require.NoError(t, m.PutIfAbsent(ctx, LogMergedKey("p", "ns", "u", "n", 1, PlainSlot, 1, 6), data, wire.CRC32C(data)))
	merged, err := MergeLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot)
	require.Error(t, err)
	require.Empty(t, merged)
}

// TestMergeSplitsByCost: a merge holds lines up to mergeMaxBytes as
// lineCost counts them, then starts another merged object; every chunk is
// merged and every line read once.
func TestMergeSplitsByCost(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	w := NewWriter(m, "p", "c")
	for i := int64(0); i < 5; i++ {
		require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(10*i+1, 10*i+10)))
	}
	old := mergeMaxBytes
	mergeMaxBytes = 2 * 10 * lineCost(lines(1, 1)[0]) // two chunks a merged object
	t.Cleanup(func() { mergeMaxBytes = old })
	merged, err := MergeLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot)
	require.NoError(t, err)
	require.Len(t, merged, 5)
	for _, r := range [][2]int64{{1, 20}, {21, 40}, {41, 50}} {
		require.True(t, exists(t, m, LogMergedKey("p", "ns", "u", "n", 1, PlainSlot, r[0], r[1])), "%v", r)
	}
	keys := make([]string, len(merged))
	for i, o := range merged {
		keys[i] = o.Key
	}
	require.NoError(t, m.DeleteMany(ctx, keys))
	all, next, err := ReadLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot, 0, 0)
	require.NoError(t, err)
	require.Equal(t, lines(1, 50), all)
	require.Equal(t, int64(50), next)
}

// TestMergeBoundsEncodedSize: lines of NUL and '<' bytes encode to far
// more than their raw size (a NUL is \u0000); a merge counts what they
// encode to, so every merged object decompresses to at most mergeMaxBytes
// plus one chunk, and the lines read back once.
func TestMergeBoundsEncodedSize(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	w := NewWriter(m, "p", "c")
	heavy := func(from, to int64) []LogLine {
		ls := lines(from, to)
		for i := range ls {
			ls[i].Msg = strings.Repeat("\x00<", 100)
		}
		return ls
	}
	var biggest int64
	for i := int64(0); i < 5; i++ {
		require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, heavy(10*i+1, 10*i+10)))
	}
	objs, err := m.List(ctx, LogAttemptDir("p", "ns", "u", "n", 1, PlainSlot))
	require.NoError(t, err)
	for _, o := range objs {
		biggest = max(biggest, o.Size)
	}
	raw, err := ndjson(heavy(1, 1))
	require.NoError(t, err)
	old := mergeMaxBytes
	mergeMaxBytes = 15 * int64(len(raw)) // a chunk and a half of encoded lines
	t.Cleanup(func() { mergeMaxBytes = old })

	merged, err := MergeLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot)
	require.NoError(t, err)
	require.Len(t, merged, 5)
	keys := make([]string, len(merged))
	for i, o := range merged {
		keys[i] = o.Key
	}
	require.NoError(t, m.DeleteMany(ctx, keys))
	objs, err = m.List(ctx, LogAttemptDir("p", "ns", "u", "n", 1, PlainSlot))
	require.NoError(t, err)
	require.Greater(t, len(objs), 1, "split into several merged objects")
	dec, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer dec.Close()
	for _, o := range objs {
		data, _, err := m.Get(ctx, o.Key)
		require.NoError(t, err)
		plain, err := dec.DecodeAll(data, nil)
		require.NoError(t, err)
		require.LessOrEqual(t, int64(len(plain)), mergeMaxBytes+biggest, o.Key)
	}
	all, _, err := ReadLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot, 0, 0)
	require.NoError(t, err)
	require.Equal(t, heavy(1, 50), all)
}

// TestMergeLeavesLargeChunks: a chunk over mergeMaxChunk is not merged,
// and is read as a chunk.
func TestMergeLeavesLargeChunks(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	w := NewWriter(m, "p", "c")
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(1, 2)))
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(3, 40)))
	small, _, err := m.Head(ctx, LogChunkKey("p", "ns", "u", "n", 1, PlainSlot, 1))
	require.NoError(t, err)
	old := mergeMaxChunk
	mergeMaxChunk = small
	t.Cleanup(func() { mergeMaxChunk = old })
	merged, err := MergeLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot)
	require.NoError(t, err)
	require.Len(t, merged, 1)
	require.Equal(t, LogChunkKey("p", "ns", "u", "n", 1, PlainSlot, 1), merged[0].Key)
	all, _, err := ReadLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot, 0, 0)
	require.NoError(t, err)
	require.Equal(t, lines(1, 40), all)
}

// TestReadLogsBigMergedSmallLimit: a page of a large merged object, from
// its middle, holds only the lines asked for.
func TestReadLogsBigMergedSmallLimit(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	const n = 50000
	require.NoError(t, putMerged(ctx, m, LogMergedKey("p", "ns", "u", "n", 1, PlainSlot, 1, n), lines(1, n)))
	w := NewWriter(m, "p", "c")
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "n", 1, PlainSlot, lines(n-1, n+2))) // a chunk sent again, and later lines
	got, next, err := ReadLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot, 25000, 5)
	require.NoError(t, err)
	require.Equal(t, lines(25001, 25005), got)
	require.Equal(t, int64(25005), next)
	got, next, err = ReadLogs(ctx, m, "p", "ns", "u", "n", 1, PlainSlot, n-2, 10)
	require.NoError(t, err)
	require.Equal(t, lines(n-1, n+2), got)
	require.Equal(t, int64(n+2), next)
}

// TestReadSamples: samples are read in pages by Seq.
func TestReadSamples(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	w := NewWriter(m, "p", "c")
	require.NoError(t, w.PutSamples(ctx, "ns", "u", "n", 2, "3", []Sample{{Seq: 1}, {Seq: 2}}))
	require.NoError(t, w.PutSamples(ctx, "ns", "u", "n", 2, "3", []Sample{{Seq: 3}}))
	got, next, err := ReadSamples(ctx, m, "p", "ns", "u", "n", 2, "3", 1, 0)
	require.NoError(t, err)
	require.Equal(t, []Sample{{Seq: 2}, {Seq: 3}}, got)
	require.Equal(t, int64(3), next)
}

func TestLogAttempts(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	w := NewWriter(m, "p", "c")
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "a", 1, PlainSlot, lines(1, 1)))
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "a", 1, PlainSlot, lines(2, 2)))
	require.NoError(t, w.PutLogChunk(ctx, "ns", "u", "b", 3, "2", lines(1, 1)))
	got, err := LogAttempts(ctx, m, "p", "ns", "u")
	require.NoError(t, err)
	require.Equal(t, []Attempt{{"a", 1, PlainSlot}, {"b", 3, "2"}}, got)
}

func exists(t *testing.T, m *objstore.Mem, key string) bool {
	t.Helper()
	_, _, err := m.Head(context.Background(), key)
	return err == nil
}
