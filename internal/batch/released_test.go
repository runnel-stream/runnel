package batch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// putParts writes parts of execution e of the batch at inStart on port and
// returns their PortOutput.
func putParts(t *testing.T, s objstore.Store, port string, inStart uint64, e Execution, parts ...string) PortOutput {
	t.Helper()
	for seq, p := range parts {
		require.NoError(t, PutPart(context.Background(), s, fixture, inStart, e, port, seq, []byte(p)))
	}
	return output(parts...)
}

// releaseBatch writes parts of execution e of the batch at inStart and
// releases them through o.
func releaseBatch(t *testing.T, s objstore.Store, o *Output, inStart uint64, e Execution, parts ...string) PortOutput {
	t.Helper()
	p := putParts(t, s, o.port, inStart, e, parts...)
	require.NoError(t, o.Release(context.Background(), inStart, e, p))
	return p
}

// rawRelease writes parts and a release record with the given placement
// and running checksum, bypassing Output: for stores no Output would
// write.
func rawRelease(t *testing.T, s objstore.Store, outStart, inStart uint64, streamCRC uint32, e Execution, parts ...string) PortOutput {
	t.Helper()
	p := putParts(t, s, "out", inStart, e, parts...)
	require.NoError(t, release(context.Background(), s, fixture, "out", outStart, inStart, streamCRC, e, p))
	return p
}

// putRecord writes body at the release record key outStart.inStart.
func putRecord(t *testing.T, s objstore.Store, outStart, inStart uint64, body any) string {
	t.Helper()
	data, err := json.Marshal(body)
	require.NoError(t, err)
	key := releaseKey(fixture, "out", outStart, inStart)
	require.NoError(t, s.PutIfAbsent(context.Background(), key, data, wire.CRC32C(data)))
	return key
}

// threeBatches releases "abc" (one part), nothing, and "de"+"fgh"+"i".
func threeBatches(t *testing.T, s objstore.Store, o *Output) string {
	e := Execution{Slot: 1, Attempt: 2, Seq: 3}
	releaseBatch(t, s, o, 0, e, "abc")
	releaseBatch(t, s, o, 100, Execution{Slot: 0, Attempt: 1})
	releaseBatch(t, s, o, 200, e, "de", "fgh", "i")
	return "abcdefghi"
}

// requireReads checks every offset of o against all, whose parts end at
// partEnds: a read of 1 byte, and a large read, which stops at the end of
// the part holding the offset.
func requireReads(t *testing.T, o *Output, all string, partEnds ...uint64) {
	t.Helper()
	ctx := context.Background()
	require.Equal(t, uint64(len(all)), o.End())
	for off := range uint64(len(all)) {
		got, err := o.ReadAt(ctx, off, 1)
		require.NoError(t, err)
		require.Equal(t, all[off:off+1], string(got), "offset %d", off)
		got, err = o.ReadAt(ctx, off, 100)
		require.NoError(t, err)
		var partEnd uint64
		for _, e := range partEnds {
			if e > off {
				partEnd = e
				break
			}
		}
		require.Equal(t, all[off:partEnd], string(got), "offset %d", off)
	}
}

func TestOutputReadAcrossBatches(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		o := mustOpen(t, s)
		require.Zero(t, o.End())
		all := threeBatches(t, s, o)
		requireReads(t, o, all, 3, 5, 8, 9)
		requireReads(t, mustOpen(t, s), all, 3, 5, 8, 9)
		_, err := o.ReadAt(ctx, 0, 0)
		require.Error(t, err)
	})
}

// TestOutputZeroLengthRecords: empty batches at the start, several in a
// row in the middle and at the end take no bytes and are passed over.
func TestOutputZeroLengthRecords(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		o := mustOpen(t, s)
		e := Execution{Slot: 2, Attempt: 1}
		releaseBatch(t, s, o, 0, e)
		releaseBatch(t, s, o, 10, e)
		releaseBatch(t, s, o, 20, e, "ab")
		releaseBatch(t, s, o, 30, e)
		releaseBatch(t, s, o, 40, e)
		releaseBatch(t, s, o, 50, e)
		releaseBatch(t, s, o, 60, e, "c", "de")
		releaseBatch(t, s, o, 70, e)
		releaseBatch(t, s, o, 80, e)
		requireReads(t, o, "abcde", 2, 3, 5)
		reopened := mustOpen(t, s)
		require.Equal(t, len(o.recs), len(reopened.recs))
		requireReads(t, reopened, "abcde", 2, 3, 5)
		require.NoError(t, Seal(context.Background(), s, fixture, "out", reopened))
		_, crc, _ := reopened.Sealed()
		require.Equal(t, wire.CRC32C([]byte("abcde")), crc)

		// Only empty batches: a stream of no bytes.
		only := mustOpenPort(t, s, "err")
		for in := range uint64(3) {
			require.NoError(t, only.Release(context.Background(), in*10, e, PortOutput{}))
		}
		require.Zero(t, only.End())
		require.Zero(t, mustOpenPort(t, s, "err").End())
	})
}

// TestOutputReadWaitsForRelease: a read at End blocks until a Release
// covers it, and ends with its context.
func TestOutputReadWaitsForRelease(t *testing.T) {
	s := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, s)

	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err := o.ReadAt(short, 0, 10)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	got := make(chan string, 1)
	go func() {
		data, err := o.ReadAt(ctx, 3, 10)
		if err != nil {
			got <- err.Error()
			return
		}
		got <- string(data)
	}()
	releaseBatch(t, s, o, 0, Execution{}, "abc")
	select {
	case v := <-got:
		t.Fatalf("read at 3 returned %q before byte 3 was released", v)
	case <-time.After(20 * time.Millisecond):
	}
	releaseBatch(t, s, o, 10, Execution{}, "de")
	require.Equal(t, "de", <-got)
}

// TestOutputBrokenWakesReaders: a reader blocked at End gets the error of a
// release that breaks the Output.
func TestOutputBrokenWakesReaders(t *testing.T) {
	s := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, s)
	releaseBatch(t, s, o, 100, Execution{}, "abc")
	errc := make(chan error, 1)
	go func() {
		_, err := o.ReadAt(ctx, 3, 10)
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	require.Error(t, o.Release(ctx, 50, Execution{}, PortOutput{}))
	select {
	case err := <-errc:
		require.ErrorContains(t, err, "not after batch 100")
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked reader was not woken")
	}
	require.Error(t, Seal(ctx, s, fixture, "out", o))
}

// TestOutputSealedEnd: after Seal, or on a sealed port, a read at the end
// is stream.ErrEOF and one beyond it an error, as for a stream.Log.
func TestOutputSealedEnd(t *testing.T) {
	s := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, s)
	releaseBatch(t, s, o, 0, Execution{}, "abc")

	eof := make(chan error, 1)
	go func() {
		_, err := o.ReadAt(ctx, 3, 10)
		eof <- err
	}()
	require.NoError(t, Seal(ctx, s, fixture, "out", o))
	require.ErrorIs(t, <-eof, stream.ErrEOF)
	length, sealed := o.SealedLength()
	require.Equal(t, uint64(3), length)
	require.True(t, sealed)

	reopened := mustOpen(t, s)
	for _, src := range []stream.Source{o, reopened} {
		_, err := src.ReadAt(ctx, 3, 1)
		require.ErrorIs(t, err, stream.ErrEOF)
		_, err = src.ReadAt(ctx, 4, 1)
		require.Error(t, err)
		require.NotErrorIs(t, err, stream.ErrEOF)
		require.False(t, src.Fenced())
		require.Equal(t, uint64(3), src.Released())
	}
	// A batch after the seal breaks the output instead of moving the end.
	require.Error(t, o.Release(ctx, 10, Execution{}, PortOutput{}))
	_, err := o.ReadAt(ctx, 0, 1)
	require.ErrorContains(t, err, "sealed")
}

// TestOutputReopen: a fresh OpenOutput equals the released Output, using
// one LIST and one GET of the newest record, however many batches were
// released; sealing it then costs one PUT and nothing else, and on a
// sealed port opening costs one more GET and sealing nothing.
func TestOutputReopen(t *testing.T) {
	const batches = 1000
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		o := mustOpen(t, s)
		var all strings.Builder
		for i := range uint64(batches) {
			var parts []string
			if i%3 != 1 { // every third batch has no output
				parts = []string{fmt.Sprintf("<%d>", i)}
			}
			releaseBatch(t, s, o, i*10, Execution{Slot: int(i % 4)}, parts...)
			all.WriteString(strings.Join(parts, ""))
		}
		counts := func(c *counting) [5]int64 {
			return [5]int64{c.puts.Load(), c.gets.Load(), c.heads.Load(), c.lists.Load(), c.deletes.Load()}
		}

		c := &counting{Store: s}
		reopened, err := OpenOutput(ctx, c, fixture, "out", nil)
		require.NoError(t, err)
		require.Equal(t, [5]int64{0, 1, 0, 2, 0}, counts(c), "puts, gets, heads, lists (the port, the trim markers), deletes")
		require.Len(t, reopened.recs, batches)
		for i := range o.recs {
			require.Equal(t, [2]uint64{o.recs[i].out, o.recs[i].in}, [2]uint64{reopened.recs[i].out, reopened.recs[i].in})
		}
		require.Equal(t, o.End(), reopened.End())
		require.Equal(t, uint64(all.Len()), reopened.End())
		require.NoError(t, Seal(ctx, c, fixture, "out", reopened))
		require.Equal(t, [5]int64{1, 1, 0, 2, 0}, counts(c), "puts, gets, heads, lists, deletes")
		for _, off := range []uint64{0, 5, uint64(all.Len()) / 2, uint64(all.Len()) - 1} {
			a, err := o.ReadAt(ctx, off, 1)
			require.NoError(t, err)
			b, err := reopened.ReadAt(ctx, off, 1)
			require.NoError(t, err)
			require.Equal(t, all.String()[off:off+1], string(a))
			require.Equal(t, a, b)
		}

		c = &counting{Store: s}
		sealedOut, err := OpenOutput(ctx, c, fixture, "out", nil)
		require.NoError(t, err)
		require.NoError(t, Seal(ctx, c, fixture, "out", sealedOut))
		require.Equal(t, [5]int64{0, 2, 0, 2, 0}, counts(c), "puts, gets, heads, lists, deletes")
		l1, c1, s1 := reopened.Sealed()
		l2, c2, s2 := sealedOut.Sealed()
		require.True(t, s1)
		require.Equal(t, [3]any{l1, c1, s1}, [3]any{l2, c2, s2})
		require.Equal(t, wire.CRC32C([]byte(all.String())), c2)
		require.NoError(t, Seal(ctx, s, fixture, "out", o))
	})
}

func TestOutputDetectsCorruptPart(t *testing.T) {
	mem := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, mem)
	e := Execution{Slot: 1, Attempt: 2, Seq: 3}
	all := threeBatches(t, mem, o)

	// Part 1 of the third batch ("fgh") replaced by other bytes of its size.
	key := PartKey(fixture, 200, e, "out", 1)
	require.NoError(t, mem.Delete(ctx, key))
	require.NoError(t, mem.PutIfAbsent(ctx, key, []byte("FGH"), wire.CRC32C([]byte("FGH"))))
	for _, src := range []*Output{o, mustOpen(t, mem)} {
		_, err := src.ReadAt(ctx, 6, 1)
		require.ErrorContains(t, err, key)
		got, err := src.ReadAt(ctx, 3, 10) // the part before it is intact
		require.NoError(t, err)
		require.Equal(t, all[3:5], string(got))
	}
	// A missing part is an error too.
	require.NoError(t, mem.Delete(ctx, key))
	_, err := o.ReadAt(ctx, 5, 1)
	require.ErrorContains(t, err, key)
}

// TestOutputDetectsBadRecords: a record whose body disagrees with the
// index or with the running checksum, records out of order, and stray
// objects are errors naming the record or object.
func TestOutputDetectsBadRecords(t *testing.T) {
	ctx := context.Background()
	crc := func(s string) uint32 { return wire.CRC32C([]byte(s)) }

	// The keys give the first record 5 bytes; its body says 3.
	mem := objstore.NewMem()
	rawRelease(t, mem, 0, 0, crc("abc"), Execution{}, "abc")
	rawRelease(t, mem, 5, 100, crc("abc??de"), Execution{}, "de")
	o := mustOpen(t, mem)
	require.Equal(t, uint64(7), o.End())
	got, err := o.ReadAt(ctx, 5, 10)
	require.NoError(t, err)
	require.Equal(t, "de", string(got))
	_, err = o.ReadAt(ctx, 0, 1)
	require.ErrorContains(t, err, releaseKey(fixture, "out", 0, 0))

	// A running checksum that the stream before it does not give: found
	// when the record is read after its predecessor.
	mem = objstore.NewMem()
	rawRelease(t, mem, 0, 0, crc("abc"), Execution{}, "abc")
	rawRelease(t, mem, 3, 100, crc("XYZde"), Execution{}, "de")
	rawRelease(t, mem, 5, 200, crc("XYZdef"), Execution{}, "f")
	o = mustOpen(t, mem)
	_, err = o.ReadAt(ctx, 0, 1)
	require.NoError(t, err)
	_, err = o.ReadAt(ctx, 3, 1)
	require.ErrorContains(t, err, releaseKey(fixture, "out", 3, 100))
	// The only record, read at open, is checked against the empty stream.
	mem = objstore.NewMem()
	rawRelease(t, mem, 0, 0, 1234, Execution{}, "abc")
	_, err = OpenOutput(ctx, mem, fixture, "out", nil)
	require.ErrorContains(t, err, releaseKey(fixture, "out", 0, 0))

	// Parts that do not add up to the record's length.
	mem = objstore.NewMem()
	key := putRecord(t, mem, 0, 0, releaseRecord{PortOutput: PortOutput{Bytes: 4, CRC32C: crc("abc"),
		Parts: []Part{{Len: 3, CRC32C: crc("abc")}}}, StreamCRC32C: crc("abc")})
	_, err = OpenOutput(ctx, mem, fixture, "out", nil)
	require.ErrorContains(t, err, key)

	// Input offsets must increase with output offsets.
	mem = objstore.NewMem()
	rawRelease(t, mem, 0, 100, crc("abc"), Execution{}, "abc")
	rawRelease(t, mem, 3, 50, crc("abcde"), Execution{}, "de")
	_, err = OpenOutput(ctx, mem, fixture, "out", nil)
	require.ErrorContains(t, err, releaseKey(fixture, "out", 3, 50))

	// Two records of one batch.
	mem = objstore.NewMem()
	rawRelease(t, mem, 0, 0, crc("abc"), Execution{}, "abc")
	rawRelease(t, mem, 3, 0, crc("abcde"), Execution{Seq: 1}, "de")
	_, err = OpenOutput(ctx, mem, fixture, "out", nil)
	require.Error(t, err)

	// An object that is not a release record.
	mem = objstore.NewMem()
	stray := stream.SegmentKey(fixture.Prefix, stream.Key{Namespace: fixture.Namespace, RunUID: fixture.RunUID, Node: fixture.Node, Port: "out"}, 1, 0)
	require.NoError(t, mem.PutIfAbsent(ctx, stray, []byte("x"), wire.CRC32C([]byte("x"))))
	_, err = OpenOutput(ctx, mem, fixture, "out", nil)
	require.ErrorContains(t, err, stray)
}

// TestOutputLengthOverflow: lengths whose sum would wrap are errors.
func TestOutputLengthOverflow(t *testing.T) {
	ctx := context.Background()
	half := uint64(math.MaxInt64)
	two := output()
	for _, c := range []uint32{11, 22} {
		two.Parts = append(two.Parts, Part{Len: half, CRC32C: c})
		two.CRC32C = wire.CRC32CCombine(two.CRC32C, c, int64(half))
		two.Bytes += half
	}
	require.NoError(t, two.check(), "2^64-2 bytes do not wrap")
	three := two
	three.Parts = append(append([]Part(nil), two.Parts...), Part{Len: half, CRC32C: 33})
	require.ErrorContains(t, three.check(), "overflow")
	tooLong := PortOutput{Bytes: math.MaxUint64, Parts: []Part{{Len: math.MaxUint64, CRC32C: 1}}}
	require.ErrorContains(t, tooLong.check(), "overflow")

	// A crafted newest record at 10 holding 2^64-2 bytes.
	mem := objstore.NewMem()
	key := putRecord(t, mem, 10, 0, releaseRecord{PortOutput: two, StreamCRC32C: two.CRC32C})
	_, err := OpenOutput(ctx, mem, fixture, "out", nil)
	require.ErrorContains(t, err, key)
	require.ErrorContains(t, err, "overflow")

	// A release that would carry End past 2^64.
	mem = objstore.NewMem()
	o := mustOpen(t, mem)
	releaseBatch(t, mem, o, 0, Execution{}, "abc")
	require.ErrorContains(t, o.Release(ctx, 10, Execution{}, two), "overflow")
	require.Equal(t, uint64(3), o.End(), "unchanged")
	releaseBatch(t, mem, o, 20, Execution{}, "de")
}

// TestReleaseFailureLeavesOutput: a failed write changes nothing and the
// same release can be retried.
func TestReleaseFailureLeavesOutput(t *testing.T) {
	mem := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, mem)
	releaseBatch(t, mem, o, 0, Execution{}, "abc")
	p := putParts(t, mem, "out", 10, Execution{}, "de")
	mem.FailNext("put", 1, errors.New("store down"))
	require.ErrorContains(t, o.Release(ctx, 10, Execution{}, p), "store down")
	require.Equal(t, uint64(3), o.End())
	require.NoError(t, o.Release(ctx, 10, Execution{}, p))
	requireReads(t, o, "abcde", 3, 5)

	// Another body already at the record's key breaks the Output.
	q := putParts(t, mem, "out", 20, Execution{}, "f")
	rawRelease(t, mem, 5, 20, 99, Execution{}, "f")
	require.ErrorIs(t, o.Release(ctx, 20, Execution{}, q), errOtherBody)
	_, err := o.ReadAt(ctx, 0, 1)
	require.ErrorIs(t, err, errOtherBody)
}

func TestReleaseTwiceIsHarmless(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		o := mustOpen(t, s)
		e := Execution{Slot: 1, Attempt: 2, Seq: 3}
		b0 := releaseBatch(t, s, o, 0, e, "abc")
		releaseBatch(t, s, o, 100, e)
		b2 := releaseBatch(t, s, o, 200, e, "de", "fgh", "i")
		// The newest and older batches released again.
		require.NoError(t, o.Release(ctx, 200, e, b2))
		require.NoError(t, o.Release(ctx, 0, e, b0))
		require.NoError(t, o.Release(ctx, 100, e, PortOutput{}))
		requireReads(t, o, "abcdefghi", 3, 5, 8, 9)
		reopened := mustOpen(t, s)
		require.Equal(t, len(o.recs), len(reopened.recs))
		requireReads(t, reopened, "abcdefghi", 3, 5, 8, 9)
		require.NoError(t, reopened.Release(ctx, 200, e, b2))
		require.ErrorIs(t, mustOpen(t, s).Release(ctx, 200, Execution{Slot: 7}, b2), errOtherBody)

		// The newest again with another winner: the store holds another
		// body at its key.
		require.ErrorIs(t, o.Release(ctx, 200, Execution{Slot: 7}, b2), errOtherBody)
		_, err := o.ReadAt(ctx, 0, 1)
		require.Error(t, err)
		// An older one again with another length breaks the output too.
		require.ErrorContains(t, reopened.Release(ctx, 0, e, output("ab")), "released again")
	})
}

// TestReleaseRecordBody: the record's JSON, with the running checksum,
// and byte-identical for the same inputs.
func TestReleaseRecordBody(t *testing.T) {
	mem := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, mem)
	e := Execution{Slot: 1, Attempt: 2, Seq: 3}
	releaseBatch(t, mem, o, 0, e, "abc")
	releaseBatch(t, mem, o, 100, e)
	releaseBatch(t, mem, o, 200, e, "de")
	data, _, err := mem.Get(ctx, releaseKey(fixture, "out", 3, 200))
	require.NoError(t, err)
	want := fmt.Sprintf(`{"execution":"s1-a2-3","bytes":2,"crc32c":%d,"parts":[{"len":2,"crc32c":%d}],"streamCRC32C":%d}`,
		wire.CRC32C([]byte("de")), wire.CRC32C([]byte("de")), wire.CRC32C([]byte("abcde")))
	require.Equal(t, want, string(data))
	data, _, err = mem.Get(ctx, releaseKey(fixture, "out", 3, 100))
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf(`{"execution":"s1-a2-3","bytes":0,"crc32c":0,"streamCRC32C":%d}`, wire.CRC32C([]byte("abc"))), string(data))
	again, err := encode(releaseRecord{Execution: e, PortOutput: output("de"), StreamCRC32C: wire.CRC32C([]byte("abcde"))})
	require.NoError(t, err)
	require.Equal(t, want, string(again))
}

func TestSealChecksum(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		o := mustOpen(t, s)
		all := threeBatches(t, s, o)
		require.NoError(t, Seal(ctx, s, fixture, "out", o))
		require.NoError(t, Seal(ctx, s, fixture, "out", o)) // repeatable

		data, _, err := s.Get(ctx, o.sealedKey())
		require.NoError(t, err)
		length, crc, err := stream.ParseSealedMarker(data)
		require.NoError(t, err)
		require.Equal(t, uint64(len(all)), length)
		require.Equal(t, wire.CRC32C([]byte(all)), crc)
		l, c, sealed := o.Sealed()
		require.Equal(t, [3]any{length, crc, true}, [3]any{l, c, sealed})

		reopened := mustOpen(t, s)
		l, c, sealed = reopened.Sealed()
		require.Equal(t, [3]any{length, crc, true}, [3]any{l, c, sealed})
		require.NoError(t, Seal(ctx, s, fixture, "out", reopened))

		// The empty stream, opened before anything was released.
		empty := mustOpenPort(t, s, "err")
		require.NoError(t, Seal(ctx, s, fixture, "err", empty))
		l, c, sealed = empty.Sealed()
		require.Equal(t, [3]any{uint64(0), wire.CRC32C(nil), true}, [3]any{l, c, sealed})

		// A sealed.json with other values stands, and Seal says so: when
		// it appears under a Seal, and when OpenOutput found it.
		other := mustOpenPort(t, s, "other")
		releaseBatch(t, s, other, 0, Execution{}, "abc")
		body, err := stream.SealedMarker(3, 1234)
		require.NoError(t, err)
		require.NoError(t, s.PutIfAbsent(ctx, other.sealedKey(), body, wire.CRC32C(body)))
		require.ErrorContains(t, Seal(ctx, s, fixture, "other", other), other.sealedKey())
		_, _, sealed = other.Sealed()
		require.False(t, sealed)
		require.ErrorContains(t, Seal(ctx, s, fixture, "other", mustOpenPort(t, s, "other")), other.sealedKey())

		require.Error(t, Seal(ctx, s, fixture, "err", o), "another port's output")
	})
}

// TestOutputConcurrentReaders: readers following a writer see every byte in
// order (run with -race).
func TestOutputConcurrentReaders(t *testing.T) {
	s := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, s)
	const batches = 50
	var want strings.Builder
	for i := range batches {
		if i%5 != 2 {
			fmt.Fprintf(&want, "[%d]", i)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			var got []byte
			for {
				data, err := o.ReadAt(ctx, uint64(len(got)), 3)
				if errors.Is(err, stream.ErrEOF) {
					break
				}
				if err != nil {
					errs <- err
					return
				}
				got = append(got, data...)
			}
			if string(got) != want.String() {
				errs <- fmt.Errorf("read %q", got)
			}
		})
	}
	for i := range uint64(batches) {
		var parts []string
		if i%5 != 2 {
			parts = []string{fmt.Sprintf("[%d", i), "]"}
		}
		releaseBatch(t, s, o, i, Execution{}, parts...)
	}
	require.NoError(t, Seal(ctx, s, fixture, "out", o))
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func mustOpen(t *testing.T, s objstore.Store) *Output { return mustOpenPort(t, s, "out") }

func mustOpenPort(t *testing.T, s objstore.Store, port string) *Output {
	t.Helper()
	o, err := OpenOutput(context.Background(), s, fixture, port, nil)
	require.NoError(t, err)
	return o
}

// A downstream reader reading a parallel node's output in steps smaller
// than its parts (here 64 KiB of 1 MiB parts, as 256 KiB of the default
// 8 MiB) fetches each part, and each release record, once.
func TestOutputFetchesEachPartOnce(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMem()
	w := mustOpen(t, mem)
	const part = 1 << 20
	var all []byte
	for b := range 4 {
		var parts []string
		for i := range 2 {
			p := strings.Repeat(string(rune('a'+2*b+i)), part)
			parts = append(parts, p)
			all = append(all, p...)
		}
		releaseBatch(t, mem, w, uint64(100*b), Execution{Slot: 1, Attempt: 1, Seq: uint64(b)}, parts...)
	}
	r, err := OpenOutput(ctx, mem, fixture, "out", segcache.New(64<<20, nil))
	require.NoError(t, err)
	gets := mem.Calls(objstore.OpGet)
	var got []byte
	for off := uint64(0); off < uint64(len(all)); {
		p, err := r.ReadAt(ctx, off, 256<<10/4)
		require.NoError(t, err)
		got = append(got, p...)
		off += uint64(len(p))
	}
	require.Equal(t, all, got)
	// 8 parts, and the bodies of the 3 records OpenOutput did not read.
	require.Equal(t, 8+3, mem.Calls(objstore.OpGet)-gets)
}

// The release records an Output writes enter its cache, so reading the
// output back fetches none of them.
func TestReleaseRecordsEnterTheCache(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMem()
	c := segcache.New(1<<20, nil)
	o, err := OpenOutput(ctx, mem, fixture, "out", c)
	require.NoError(t, err)
	all := threeBatches(t, mem, o)
	for _, k := range [][2]uint64{{0, 0}, {3, 100}, {3, 200}} {
		_, ok := c.Peek(releaseKey(fixture, "out", k[0], k[1]))
		require.True(t, ok, "record %d.%d", k[0], k[1])
	}
	gets := mem.Calls(objstore.OpGet)
	requireReads(t, o, all, 3, 5, 8, 9)
	require.Equal(t, gets+4, mem.Calls(objstore.OpGet), "the 4 parts, once each")
}

// Without a cache budget, a reader of a parallel node's output reading in
// steps smaller than its parts still fetches each part once: it keeps the
// part it reads until it moves on.
func TestOutputReaderHoldsItsPartWithoutABudget(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMem()
	w := mustOpen(t, mem)
	const part = 64 << 10
	var all []byte
	for b := range 3 {
		p := strings.Repeat(string(rune('a'+b)), part)
		all = append(all, p...)
		releaseBatch(t, mem, w, uint64(100*b), Execution{Slot: 1, Attempt: 1, Seq: uint64(b)}, p, p)
		all = append(all, p...)
	}
	r, err := OpenOutput(ctx, mem, fixture, "out", segcache.New(0, nil))
	require.NoError(t, err)
	gets := mem.Calls(objstore.OpGet)
	rd := r.NewReader()
	defer rd.Close()
	var got []byte
	for off := uint64(0); off < uint64(len(all)); {
		p, err := rd.ReadAt(ctx, off, 4<<10)
		require.NoError(t, err)
		got = append(got, p...)
		off += uint64(len(p))
	}
	require.Equal(t, all, got)
	// 6 parts once each, and the 3 record bodies once each (the one
	// OpenOutput read is no longer the last read when its turn comes, and
	// nothing is kept without a budget).
	require.Equal(t, 6+3, mem.Calls(objstore.OpGet)-gets)
}
