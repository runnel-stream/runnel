package history

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/cost"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

func newTestWriter() (*Writer, *objstore.Mem) {
	m := objstore.NewMem()
	return NewWriter(m, "p", "runnel-coordinator-0"), m
}

func getRecord(t *testing.T, s objstore.Store, key string) Record {
	t.Helper()
	data, _, err := s.Get(context.Background(), key)
	require.NoError(t, err, key)
	var r Record
	require.NoError(t, json.Unmarshal(data, &r))
	return r
}

func TestPutRunKey(t *testing.T) {
	w, m := newTestWriter()
	at := time.Date(2026, 12, 10, 8, 0, 0, 5, time.UTC)
	r := Record{V: SchemaVersion, UID: "u-1", Name: "r", Namespace: "ns", Pipeline: "p", Phase: PhaseRunning, RecordedAt: at}
	require.NoError(t, w.PutRun(t.Context(), r))

	got := getRecord(t, m, "p/history/runs/day=2026-12-10/u-1/01796889600000000005.json")
	require.Equal(t, "u-1", got.UID)
	require.True(t, got.RecordedAt.Equal(at))
}

// TestRecordRunSameNanos: two different records of one run with the same
// RecordedAt are both kept, the second at RecordedAt+1ns.
func TestRecordRunSameNanos(t *testing.T) {
	w, m := newTestWriter()
	at := time.Date(2026, 12, 10, 8, 0, 0, 5, time.UTC)
	a := Record{V: SchemaVersion, UID: "u-1", Phase: PhaseRunning, RecordedAt: at}
	b := a
	b.Phase = PhaseSucceeded
	require.NoError(t, w.PutRun(t.Context(), a))
	require.NoError(t, w.PutRun(t.Context(), b))

	objs, err := m.List(t.Context(), "p/history/runs/")
	require.NoError(t, err)
	require.Len(t, objs, 2)
	require.Equal(t, PhaseRunning, getRecord(t, m, RunKey("p", a)).Phase)
	second := getRecord(t, m, "p/history/runs/day=2026-12-10/u-1/01796889600000000006.json")
	require.Equal(t, PhaseSucceeded, second.Phase)
	require.True(t, second.RecordedAt.Equal(at.Add(time.Nanosecond)), "the record says when it is kept")

	// b sent again (the operator's retry) is the object at +1ns: nothing new.
	require.NoError(t, w.PutRun(t.Context(), b))
	objs, err = m.List(t.Context(), "p/history/runs/")
	require.NoError(t, err)
	require.Len(t, objs, 2)
}

func TestPutRunIdempotent(t *testing.T) {
	w, m := newTestWriter()
	r := Record{V: SchemaVersion, UID: "u-1", Phase: PhaseRunning, RecordedAt: time.Unix(1, 2)}
	require.NoError(t, w.PutRun(t.Context(), r))
	require.NoError(t, w.PutRun(t.Context(), r))
	objs, err := m.List(t.Context(), "p/history/runs/")
	require.NoError(t, err)
	require.Len(t, objs, 1)
}

// TestPutRunGivesUp: after 8 retries, all taken by other records, the write
// fails.
func TestPutRunGivesUp(t *testing.T) {
	w, _ := newTestWriter()
	at := time.Unix(100, 0)
	for i := range maxRunRetries + 1 {
		r := Record{V: SchemaVersion, UID: "u-1", Message: string(rune('a' + i)), RecordedAt: at}
		require.NoError(t, w.PutRun(t.Context(), r), i)
	}
	err := w.PutRun(t.Context(), Record{V: SchemaVersion, UID: "u-1", Message: "late", RecordedAt: at})
	require.ErrorIs(t, err, objstore.ErrExists)
}

func TestPutRunInvalid(t *testing.T) {
	w, _ := newTestWriter()
	for _, r := range []Record{
		{UID: "", RecordedAt: time.Unix(1, 0)},
		{UID: "a/b", RecordedAt: time.Unix(1, 0)},
		{UID: "..", RecordedAt: time.Unix(1, 0)},
		{UID: "u"},
	} {
		require.ErrorIs(t, w.PutRun(t.Context(), r), ErrInvalid, "%+v", r)
	}
}

func TestPutRunStoreError(t *testing.T) {
	w, m := newTestWriter()
	boom := errors.New("boom")
	m.FailNext(objstore.OpPut, 1, boom)
	require.ErrorIs(t, w.PutRun(t.Context(), Record{UID: "u", RecordedAt: time.Unix(1, 0)}), boom)
}

func ndjsonLines(t *testing.T, s objstore.Store, key string) [][]byte {
	t.Helper()
	data, _, err := s.Get(context.Background(), key)
	require.NoError(t, err, key)
	var out [][]byte
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		out = append(out, append([]byte(nil), sc.Bytes()...))
	}
	require.NoError(t, sc.Err())
	return out
}

func TestPutLogChunkKey(t *testing.T) {
	w, m := newTestWriter()
	ts := time.Unix(10, 0).UTC()
	lines := []LogLine{
		{Seq: 17, TS: ts, Node: "fetch", Attempt: 2, Slot: "0", Msg: "one"},
		{Seq: 18, TS: ts, Node: "fetch", Attempt: 2, Slot: "0", Msg: "two"},
	}
	require.NoError(t, w.PutLogChunk(t.Context(), "ns", "u-1", "fetch", 2, "0", lines))
	got := ndjsonLines(t, m, "p/history/logs/ns/u-1/fetch/000002/0/000000000017.ndjson")
	require.Len(t, got, 2)
	var l LogLine
	require.NoError(t, json.Unmarshal(got[1], &l))
	require.Equal(t, "two", l.Msg)

	// The same chunk again (two owners, or a resend) is success.
	require.NoError(t, w.PutLogChunk(t.Context(), "ns", "u-1", "fetch", 2, "0", lines))
	// Nothing to write is nothing written.
	require.NoError(t, w.PutLogChunk(t.Context(), "ns", "u-1", "fetch", 2, "0", nil))
	objs, err := m.List(t.Context(), "p/history/logs/")
	require.NoError(t, err)
	require.Len(t, objs, 1)

	require.ErrorIs(t, w.PutLogChunk(t.Context(), "ns", "u-1", "a/b", 2, "0", lines), ErrInvalid)
	require.ErrorIs(t, w.PutLogChunk(t.Context(), "ns", "u-1", "fetch", -1, "0", lines), ErrInvalid)
}

func TestPutSamplesKey(t *testing.T) {
	w, m := newTestWriter()
	samples := []Sample{{Seq: 3, TS: time.Unix(10, 0).UTC(), MemCurrent: 1}, {Seq: 4, TS: time.Unix(40, 0).UTC(), MemCurrent: 2}}
	require.NoError(t, w.PutSamples(t.Context(), "ns", "u-1", "fetch", 1, "2", samples))
	require.NoError(t, w.PutSamples(t.Context(), "ns", "u-1", "fetch", 1, "2", samples))
	require.Len(t, ndjsonLines(t, m, "p/history/samples/ns/u-1/fetch/000001/2/000000000003.ndjson"), 2)
}

// TestPutMints: mints are written in one chunk per UTC day of their TS, and
// two calls never share a key.
func TestPutMints(t *testing.T) {
	w, m := newTestWriter()
	d1 := time.Date(2026, 12, 10, 23, 0, 0, 0, time.UTC)
	d2 := d1.Add(2 * time.Hour)
	mints := []Mint{
		{TS: d1, Namespace: "ns", Run: "r", Node: "n", Credential: "c", Kind: "gcp", Outcome: "ok"},
		{TS: d2, Namespace: "ns", Run: "r", Node: "n", Credential: "c", Kind: "gcp", Outcome: "ok"},
		{TS: d1, Namespace: "ns", Run: "r2", Node: "n", Credential: "c", Kind: "gcp", Outcome: "denied"},
	}
	require.NoError(t, w.PutMints(t.Context(), mints))
	require.NoError(t, w.PutMints(t.Context(), mints[:1]))
	require.NoError(t, w.PutMints(t.Context(), nil))
	require.ErrorIs(t, w.PutMints(t.Context(), []Mint{{Run: "r"}}), ErrInvalid, "no time, no day")

	day1, err := m.List(t.Context(), "p/history/mints/day=2026-12-10/")
	require.NoError(t, err)
	require.Len(t, day1, 2)
	require.Len(t, append(ndjsonLines(t, m, day1[0].Key), ndjsonLines(t, m, day1[1].Key)...), 3)
	day2, err := m.List(t.Context(), "p/history/mints/day=2026-12-11/")
	require.NoError(t, err)
	require.Len(t, day2, 1)
	require.Regexp(t, `^p/history/mints/day=2026-12-11/runnel-coordinator-0-\d+\.ndjson$`, day2[0].Key)
}

// TestPutMintsTakenKey: a mint chunk whose key is taken by other content
// moves on to the next sequence number instead of being lost.
func TestPutMintsTakenKey(t *testing.T) {
	w, m := newTestWriter()
	ts := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	next := w.mintSeq.Load() + 1
	key := MintKey("p", ts, "runnel-coordinator-0", next)
	require.NoError(t, m.PutIfAbsent(t.Context(), key, []byte("other\n"), crc([]byte("other\n"))))
	require.NoError(t, w.PutMints(t.Context(), []Mint{{TS: ts, Run: "r", Outcome: "ok"}}))
	objs, err := m.List(t.Context(), "p/history/mints/")
	require.NoError(t, err)
	require.Len(t, objs, 2)
}

// TestPutCostOneChunkPerDay: cost points are written in one chunk per UTC
// day of their TS, as mints, and two calls never share a key.
func TestPutCostOneChunkPerDay(t *testing.T) {
	w, m := newTestWriter()
	d1 := time.Date(2026, 12, 10, 23, 58, 0, 0, time.UTC)
	d2 := d1.Add(2 * time.Minute)
	amount := int64(1250)
	points := []CostPoint{
		{V: cost.SchemaVersion, TS: d1, Line: cost.LineProject, Project: "p", Run: "u-1", Machine: "n-1",
			MachineSeconds: 30, AmountMicros: &amount, Currency: "USD"},
		{V: cost.SchemaVersion, TS: d2, Line: cost.LineTick},
		{V: cost.SchemaVersion, TS: d1, Line: cost.LineIdle, Machine: "n-1", MachineSeconds: 30},
		{V: cost.SchemaVersion, TS: d1, Line: cost.LineSystem, Machine: "n-2", MachineSeconds: 60},
	}
	require.NoError(t, w.PutCost(t.Context(), points))
	require.NoError(t, w.PutCost(t.Context(), points[:1]))
	require.NoError(t, w.PutCost(t.Context(), nil))

	day1, err := m.List(t.Context(), "p/history/cost/day=2026-12-10/")
	require.NoError(t, err)
	require.Len(t, day1, 2)
	require.Len(t, append(ndjsonLines(t, m, day1[0].Key), ndjsonLines(t, m, day1[1].Key)...), 4)
	day2, err := m.List(t.Context(), "p/history/cost/day=2026-12-11/")
	require.NoError(t, err)
	require.Len(t, day2, 1)
	require.Regexp(t, `^p/history/cost/day=2026-12-11/runnel-coordinator-0-\d+\.ndjson$`, day2[0].Key)
	tick := ndjsonLines(t, m, day2[0].Key)
	require.Len(t, tick, 1)
	require.Equal(t, `{"v":1,"ts":"2026-12-11T00:00:00Z","line":"tick"}`, string(tick[0]), "a tick has only v, ts and line")
}

// TestPutCostRefusesBadPoint: a point without a time or with a line
// outside the four fails the whole call before anything is written.
func TestPutCostRefusesBadPoint(t *testing.T) {
	w, m := newTestWriter()
	ts := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	good := CostPoint{V: cost.SchemaVersion, TS: ts, Line: cost.LineTick}
	require.ErrorIs(t, w.PutCost(t.Context(), []CostPoint{good, {V: 1, Line: cost.LineIdle}}), ErrInvalid, "no time")
	require.ErrorIs(t, w.PutCost(t.Context(), []CostPoint{good, {V: 1, TS: ts, Line: "gpu"}}), ErrInvalid, "unknown line")
	require.ErrorIs(t, w.PutCost(t.Context(), []CostPoint{good, {V: 1, TS: ts}}), ErrInvalid, "no line")
	objs, err := m.List(t.Context(), "p/history/")
	require.NoError(t, err)
	require.Empty(t, objs)
}

func crc(b []byte) uint32 { return wire.CRC32C(b) }
