package readapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/stream"
)

// trim trims node's port of run r in namespace ns to upTo as its owner
// would (released to released), and deletes the garbage unless keep.
func trim(t *testing.T, f *fixture, ns, node, port string, mode stream.Mode, released, upTo uint64, keep bool) {
	t.Helper()
	ctx := context.Background()
	k := stream.Key{Namespace: ns, RunUID: "uid-" + ns, Node: node, Port: port}
	l, err := stream.Open(ctx, f.mem, prefix, k, mode, stream.Options{SegmentBytes: segBytes})
	require.NoError(t, err)
	defer func() { require.NoError(t, l.Close()) }()
	l.Release(released)
	start, garbage, err := l.Trim(ctx, upTo, nil)
	require.NoError(t, err)
	require.Equal(t, upTo, start)
	if !keep {
		for _, o := range garbage {
			require.NoError(t, f.mem.Delete(ctx, o.Key))
		}
	}
}

func requireGone(t *testing.T, code int, body []byte, trimmed uint64) {
	t.Helper()
	require.Equal(t, http.StatusGone, code, string(body))
	var got struct {
		Trimmed *uint64 `json:"trimmed"`
	}
	require.NoError(t, json.Unmarshal(body, &got), string(body))
	require.NotNil(t, got.Trimmed)
	require.Equal(t, trimmed, *got.Trimmed)
}

func TestStreamListShowsTheTrimPoint(t *testing.T) {
	f := newFixture(t)
	trim(t, f, "a", "fin", "out", stream.ModeAtomic, 7, 4, false)
	w := f.get(t, runPath("a", "r")+"/streams", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var got struct {
		Streams []struct {
			Node, Port string
			Length     uint64
			Trimmed    *uint64 `json:"trimmed"`
		}
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	for _, s := range got.Streams {
		require.NotNil(t, s.Trimmed, "%s/%s", s.Node, s.Port)
		want := uint64(0)
		if s.Node == "fin" {
			want = 4
		}
		require.Equal(t, want, *s.Trimmed, "%s/%s", s.Node, s.Port)
		if s.Node == "fin" {
			require.Equal(t, uint64(7), s.Length, "the length stays the stream's whole length")
		}
	}
}

// A range that begins below the trim point is 410 Gone with the trim point
// in the body; one that begins at or above it is served.
func TestReadBelowTheTrimPointIsGone(t *testing.T) {
	f := newFixture(t)
	a := content("a")
	trim(t, f, "a", "fin", "out", stream.ModeAtomic, 7, 4, false)
	for _, q := range []string{"", "offset=0&limit=2", "offset=3", "offset=3&limit=0"} {
		w := f.get(t, readPath("a", "fin", "out", q), tokGood)
		requireGone(t, w.Code, w.Body.Bytes(), 4)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"), q)
	}
	requireBytes(t, f.get(t, readPath("a", "fin", "out", "offset=4"), tokGood), a["fin/out"][4:], 7, true)
	requireBytes(t, f.get(t, readPath("a", "fin", "out", "offset=5&limit=1"), tokGood), a["fin/out"][5:6], 7, true)

	// The crash rule holds here too: the segments below the marker still
	// present (a deletion cut short) are not served.
	g := newFixture(t)
	trim(t, g, "a", "fin", "out", stream.ModeAtomic, 7, 4, true)
	w := g.get(t, readPath("a", "fin", "out", "offset=1"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 4)
}

// trimOnGet trims (with deletion) a's agg/out to 4 the first time the
// handler fetches the segment at 0, as a coordinator trimming meanwhile
// would: between the handler's listing and its GET.
type trimOnGet struct {
	objstore.Store
	f    *fixture
	t    *testing.T
	once atomic.Bool
}

func (s *trimOnGet) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.HasSuffix(key, "/agg/ports/out/0000000001/00000000000000000000.seg") && s.once.CompareAndSwap(false, true) {
		trim(s.t, s.f, "a", "agg", "out", stream.ModeCheckpoint, 5, 4, false)
	}
	return s.Store.Get(ctx, key)
}

// vanishOnce answers the first GET of key with ErrNotFound (a segment
// that disappeared between the listing and the GET), then the truth.
type vanishOnce struct {
	objstore.Store
	key   string
	times int
	n     atomic.Int32
}

func (s *vanishOnce) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.HasSuffix(key, s.key) && int(s.n.Add(1)) <= s.times {
		return nil, 0, objstore.ErrNotFound
	}
	return s.Store.Get(ctx, key)
}

// A segment that vanishes between the handler's listing and its GET,
// before the first byte went out: the handler lists once more; a range now
// below the trim point is 410, one still in the stream is served, and only
// a segment still missing is a server error.
func TestSegmentVanishedBeforeTheFirstByte(t *testing.T) {
	f := newFixture(t)
	h := readapi.NewHandler(&trimOnGet{Store: f.store, f: f, t: t}, nil, prefix, f.runs, f.authz.authorize, t.Logf)
	f.h = h
	w := f.get(t, readPath("a", "agg", "out", "offset=1&limit=3"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 4)

	g := newFixture(t)
	g.h = readapi.NewHandler(&vanishOnce{Store: g.store, key: "/agg/ports/out/0000000001/00000000000000000000.seg", times: 1},
		nil, prefix, g.runs, g.authz.authorize, t.Logf)
	requireBytes(t, g.get(t, readPath("a", "agg", "out", "offset=1&limit=3"), tokGood), content("a")["agg/out"][1:4], 5, false)

	b := newFixture(t)
	b.h = readapi.NewHandler(&vanishOnce{Store: b.store, key: "/agg/ports/out/0000000001/00000000000000000000.seg", times: 2},
		nil, prefix, b.runs, b.authz.authorize, t.Logf)
	w = b.get(t, readPath("a", "agg", "out", "offset=1&limit=3"), tokGood)
	require.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
}

// trimParallel trims the parallel node emb of run a/par to its batch at
// 100 (the newest released on both ports): out then begins at 3, err at 2.
// Its garbage is returned, not deleted.
func trimParallel(t *testing.T, f *fixture) []objstore.ObjectInfo {
	t.Helper()
	ctx := context.Background()
	k := batch.Key{Prefix: prefix, Namespace: "a", RunUID: "uid-a", Node: "emb"}
	v, err := batch.ListReleased(ctx, f.mem, k, []string{"out", "err"})
	require.NoError(t, err)
	require.Len(t, v.Batches, 2)
	rec, err := v.Marker(ctx, f.mem, k, 1)
	require.NoError(t, err)
	garbage, err := batch.Trim(ctx, f.mem, k, 100, rec, nil)
	require.NoError(t, err)
	return garbage
}

// TestTrimmedParallelPort: a trimmed parallel node's ports are listed with
// their trim points, a range below one is 410 with it, one at or above is
// served; a part a trim deleted after the handler's listing is 410 too.
func TestTrimmedParallelPort(t *testing.T) {
	f := newParallelFixture(t)
	garbage := trimParallel(t, f)
	w := f.get(t, runPath("a", "par")+"/streams", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var got struct {
		Streams []struct {
			Node, Port string
			Length     uint64
			Trimmed    uint64 `json:"trimmed"`
		}
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	trimmed := map[string]uint64{}
	for _, s := range got.Streams {
		if s.Node == "emb" {
			trimmed[s.Port] = s.Trimmed
		}
	}
	require.Equal(t, map[string]uint64{"out": 3, "err": 2}, trimmed)

	// The garbage is still there: a range below the trim point is gone all
	// the same, one above it is served.
	w = f.get(t, parPath("out", "offset=1"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 3)
	requireBytes(t, f.get(t, parPath("out", "offset=3"), tokGood), []byte("defghi"), 9, false)
	for _, o := range garbage {
		require.NoError(t, f.mem.Delete(context.Background(), o.Key))
	}
	requireBytes(t, f.get(t, parPath("out", "offset=4&limit=2"), tokGood), []byte("ef"), 9, false)
	w = f.get(t, parPath("err", "offset=0"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 2)
}

// trimPartOnGet trims (with deletion) a/par's emb the first time the
// handler fetches a part, as a coordinator trimming meanwhile would.
type trimPartOnGet struct {
	objstore.Store
	f    *fixture
	t    *testing.T
	once atomic.Bool
}

func (s *trimPartOnGet) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.HasSuffix(key, ".part") && s.once.CompareAndSwap(false, true) {
		for _, o := range trimParallel(s.t, s.f) {
			require.NoError(s.t, s.f.mem.Delete(ctx, o.Key))
		}
	}
	return s.Store.Get(ctx, key)
}

// TestParallelPartTrimmedSinceTheListing: the handler opened the output
// before a trim deleted the part it reads: 410 with the new trim point.
func TestParallelPartTrimmedSinceTheListing(t *testing.T) {
	f := newParallelFixture(t)
	f.h = readapi.NewHandler(&trimPartOnGet{Store: f.store, f: f, t: t}, nil, prefix, f.runs, f.authz.authorize, t.Logf)
	w := f.get(t, parPath("out", "offset=0"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 3)
}

// headRun writes run a/h: node hd (checkpoint mode, one port out) wrote
// epoch 1 [0, 8) as "AAAAAAAA" in segments of 4, then epoch 2 from 4 on,
// "BBBBBBBB" [4, 12), so that epoch 1's segment at 4 is dead. The port is
// then trimmed to 8 with keep bytes kept (stream.KeepRecorded) and the
// rest of the garbage deleted. The run's topology trims with recordBytes
// keep.
func headRun(t *testing.T, f *fixture, keep uint64) {
	t.Helper()
	ctx := context.Background()
	k := stream.Key{Namespace: "a", RunUID: "uid-h", Node: "hd", Port: "out"}
	l1, err := stream.Open(ctx, f.mem, prefix, k, stream.ModeCheckpoint, stream.Options{SegmentBytes: segBytes})
	require.NoError(t, err)
	require.NoError(t, l1.StartEpoch(ctx, 1, 0))
	require.NoError(t, l1.Append(0, []byte("AAAAAAAA")))
	require.NoError(t, l1.Flush(ctx))
	require.NoError(t, l1.Close())
	l2, err := stream.Open(ctx, f.mem, prefix, k, stream.ModeCheckpoint, stream.Options{SegmentBytes: segBytes})
	require.NoError(t, err)
	require.NoError(t, l2.StartEpoch(ctx, 2, 4))
	require.NoError(t, l2.Append(4, []byte("BBBBBBBB")))
	require.NoError(t, l2.Flush(ctx))
	l2.Release(12)
	start, garbage, err := l2.Trim(ctx, 8, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(8), start)
	require.NoError(t, l2.Seal(ctx))
	require.NoError(t, l2.Close())
	for _, o := range stream.KeepRecorded(garbage, keep) {
		require.NoError(t, f.mem.Delete(ctx, o.Key))
	}
	f.runs.runs["a/h"] = coord.RunTopology{Namespace: "a", RunUID: "uid-h", TrimConsumed: true, RecordBytes: keep,
		Nodes: []coord.NodeSpec{{ID: "hd", Mode: stream.ModeCheckpoint, Outputs: []string{"out"}}}}
}

func headPath(query string) string {
	p := runPath("a", "h") + "/streams/hd/out"
	if query != "" {
		p += "?" + query
	}
	return p
}

// TestReadKeptHeadOfATrimmedPort: with recordBytes, the first bytes of a
// trimmed port stay in the store below the trim point (the kept head) and
// are served, the epochs resolved as the view resolves them: the dead
// segment of epoch 1 at 4 is never served. A head that reaches the trim
// point reads on into the stream in one answer.
func TestReadKeptHeadOfATrimmedPort(t *testing.T) {
	f := newFixture(t)
	headRun(t, f, 8)
	requireBytes(t, f.get(t, headPath("offset=0"), tokGood), []byte("AAAABBBBBBBB"), 12, true)
	requireBytes(t, f.get(t, headPath("offset=2&limit=4"), tokGood), []byte("AABB"), 12, true)
	requireBytes(t, f.get(t, headPath("offset=5&limit=2"), tokGood), []byte("BB"), 12, true)
	requireBytes(t, f.get(t, headPath("offset=8"), tokGood), []byte("BBBB"), 12, true)
}

// TestReadKeptHeadWithAGap: a head that ends below the trim point (the
// segments between recordBytes and the trim point are gone) is served up
// to its end; a range that begins in the gap is 410 with the trim point.
func TestReadKeptHeadWithAGap(t *testing.T) {
	f := newFixture(t)
	headRun(t, f, 4)
	requireBytes(t, f.get(t, headPath("offset=0"), tokGood), []byte("AAAA"), 12, true)
	requireBytes(t, f.get(t, headPath("offset=1&limit=2"), tokGood), []byte("AA"), 12, true)
	w := f.get(t, headPath("offset=4"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 8)
	requireBytes(t, f.get(t, headPath("offset=8"), tokGood), []byte("BBBB"), 12, true)

	// Without recordBytes nothing below the trim point is served, present
	// or not.
	rt := f.runs.runs["a/h"]
	rt.RecordBytes, rt.TrimConsumed = 0, false
	f.runs.runs["a/h"] = rt
	w = f.get(t, headPath("offset=0"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 8)
}

// TestReadKeptHeadOfATrimmedParallelPort: a trimmed parallel node's kept
// head (the release records below recordBytes and the parts of the
// executions they name) is served; a losing execution's parts never are.
func TestReadKeptHeadOfATrimmedParallelPort(t *testing.T) {
	f := newParallelFixture(t)
	ctx := context.Background()
	k := batch.Key{Prefix: prefix, Namespace: "a", RunUID: "uid-a", Node: "emb"}
	// A losing execution of batch 0 wrote other bytes.
	require.NoError(t, batch.PutPart(ctx, f.mem, k, 0, batch.Execution{Slot: 2, Attempt: 1}, "out", 0, []byte("XYZ")))
	garbage := trimParallel(t, f)
	for _, o := range batch.KeepRecorded(k, []string{"out", "err"}, garbage, 3) {
		require.NoError(t, f.mem.Delete(ctx, o.Key))
	}
	rt := f.runs.runs["a/par"]
	rt.TrimConsumed, rt.RecordBytes = true, 3
	f.runs.runs["a/par"] = rt
	requireBytes(t, f.get(t, parPath("out", "offset=0"), tokGood), []byte("abcdefghi"), 9, false)
	requireBytes(t, f.get(t, parPath("out", "offset=1&limit=3"), tokGood), []byte("bcd"), 9, false)
	requireBytes(t, f.get(t, parPath("err", "offset=0"), tokGood), []byte("xy"), 2, true)

	// Without recordBytes it is 410, as before.
	rt.TrimConsumed, rt.RecordBytes = false, 0
	f.runs.runs["a/par"] = rt
	w := f.get(t, parPath("out", "offset=0"), tokGood)
	requireGone(t, w.Code, w.Body.Bytes(), 3)
}
