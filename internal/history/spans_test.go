package history

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

const (
	traceA   = "0123456789abcdef0123456789abcdef"
	spanUIDA = "01234567-89ab-cdef-0123-456789abcdef"
	traceB   = "fedcba9876543210fedcba9876543210"
	spanUIDB = "fedcba98-7654-3210-fedc-ba9876543210"
)

var spanT0 = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

func testSpan(ns, trace, id, name string, start time.Time) Span {
	s := Span{V: 1, TraceID: trace, SpanID: id, Name: name, Start: start, End: start.Add(time.Second),
		Status: SpanStatus{Code: "ok"}, From: SpanFromCoordinator}
	if ns != "" {
		s.Attrs = map[string]any{"namespace": ns}
	}
	return s
}

// readLines decodes every span of the object at key.
func readLines(t *testing.T, s objstore.Store, key string) []Span {
	t.Helper()
	data, _, err := s.Get(context.Background(), key)
	require.NoError(t, err, key)
	var out []Span
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		var sp Span
		require.NoError(t, json.Unmarshal(line, &sp), string(line))
		out = append(out, sp)
	}
	return out
}

func spanIDs(spans []Span) []string {
	out := make([]string, len(spans))
	for i, s := range spans {
		out[i] = s.SpanID
	}
	return out
}

func TestSpanRun(t *testing.T) {
	ns, uid, ok := SpanRun(testSpan("team", traceA, "s1", "run", spanT0))
	require.True(t, ok)
	require.Equal(t, "team", ns)
	require.Equal(t, spanUIDA, uid)

	_, _, ok = SpanRun(testSpan("", traceA, "s1", "run", spanT0))
	require.False(t, ok, "no namespace")
	for _, bad := range []string{"..", "a/b", ""} {
		s := testSpan("x", traceA, "s1", "run", spanT0)
		s.Attrs["namespace"] = bad
		_, _, ok = SpanRun(s)
		require.False(t, ok, "namespace %q", bad)
	}
	for _, bad := range []string{strings.Repeat("0", 32), traceA[:31], "g" + traceA[1:]} {
		_, _, ok = SpanRun(testSpan("team", bad, "s1", "run", spanT0))
		require.False(t, ok, "trace id %q", bad)
	}
}

func TestLimitSpan(t *testing.T) {
	s := Span{Attrs: map[string]any{}}
	for i := 0; i < 70; i++ {
		s.Attrs[fmt.Sprintf("k%02d", i)] = i
	}
	for i := 0; i < 130; i++ {
		s.Events = append(s.Events, SpanEvent{TS: spanT0, Name: fmt.Sprintf("e%d", i)})
	}
	// 4,095 ASCII bytes, then a 3-byte rune that crosses the 4,096 limit.
	long := strings.Repeat("a", 4095) + "€" + strings.Repeat("b", 5000-4098)
	require.Len(t, long, 5000)
	s.Attrs["k00"] = long
	s.Events[0].Attrs = map[string]any{"msg": long}

	LimitSpan(&s)
	require.Equal(t, 1, s.V)
	require.Len(t, s.Attrs, 64)
	for i := 0; i < 64; i++ {
		require.Contains(t, s.Attrs, fmt.Sprintf("k%02d", i))
	}
	require.Len(t, s.Events, 128)
	require.Equal(t, "e127", s.Events[127].Name)
	v := s.Attrs["k00"].(string)
	require.LessOrEqual(t, len(v), MaxSpanValueBytes)
	require.Equal(t, 4095, len(v), "cut before the rune that crosses the limit")
	require.True(t, utf8.ValidString(v))
	ev := s.Events[0].Attrs["msg"].(string)
	require.Equal(t, 4095, len(ev))
	require.True(t, utf8.ValidString(ev))

	// An ASCII value of 5,000 bytes is cut at exactly 4,096.
	s = Span{Attrs: map[string]any{"a": strings.Repeat("x", 5000)}}
	LimitSpan(&s)
	require.Len(t, s.Attrs["a"].(string), MaxSpanValueBytes)
}

func TestSpanWriterFlush(t *testing.T) {
	w, m := newTestWriter()
	ctx := context.Background()
	sw := NewSpanWriter(w, SpanOptions{})
	sw.Put([]Span{
		testSpan("team", traceA, "a1", "run", spanT0),
		testSpan("team", traceB, "b1", "run", spanT0),
		testSpan("team", traceA, "a2", "node attempt", spanT0),
	})
	sw.Put([]Span{testSpan("team", traceA, "a3", "session", spanT0)})
	require.NoError(t, sw.Close(ctx))

	keysA := m.Keys(SpanRunDir("p", "team", spanUIDA))
	require.Len(t, keysA, 1)
	require.True(t, strings.HasPrefix(keysA[0], SpanRunDir("p", "team", spanUIDA)+"runnel-coordinator-0-"), keysA[0])
	require.Equal(t, []string{"a1", "a2", "a3"}, spanIDs(readLines(t, m, keysA[0])))
	keysB := m.Keys(SpanRunDir("p", "team", spanUIDB))
	require.Len(t, keysB, 1)
	require.Equal(t, []string{"b1"}, spanIDs(readLines(t, m, keysB[0])))

	// Another writer of the same name writes another object.
	sw2 := NewSpanWriter(NewWriter(m, "p", "runnel-coordinator-0"), SpanOptions{})
	sw2.Put([]Span{testSpan("team", traceA, "a4", "session", spanT0)})
	require.NoError(t, sw2.Close(ctx))
	keysA2 := m.Keys(SpanRunDir("p", "team", spanUIDA))
	require.Len(t, keysA2, 2)
	require.Contains(t, keysA2, keysA[0])
	require.Equal(t, []string{"a1", "a2", "a3"}, spanIDs(readLines(t, m, keysA[0])), "first object unchanged")
}

func TestSpanWriterEmptyName(t *testing.T) {
	m := objstore.NewMem()
	sw := NewSpanWriter(NewWriter(m, "p", ""), SpanOptions{})
	sw.Put([]Span{testSpan("team", traceA, "a1", "run", spanT0)})
	require.NoError(t, sw.Close(context.Background()))
	keys := m.Keys(SpanRunDir("p", "team", spanUIDA))
	require.Len(t, keys, 1)
	require.True(t, strings.HasPrefix(keys[0], SpanRunDir("p", "team", spanUIDA)+"coordinator-"), keys[0])
}

func TestSpanWriterSize(t *testing.T) {
	w, m := newTestWriter()
	sw := NewSpanWriter(w, SpanOptions{FlushBytes: 1 << 10, FlushEvery: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sw.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	pad := strings.Repeat("x", 200)
	for i := 0; i < 16; i++ { // 16 spans of more than 256 bytes: over 4 KiB
		s := testSpan("team", traceA, fmt.Sprintf("s%d", i), "session", spanT0)
		s.Attrs["pad"] = pad
		sw.Put([]Span{s})
	}
	require.Eventually(t, func() bool {
		return len(m.Keys(SpanRunDir("p", "team", spanUIDA))) > 0
	}, 10*time.Second, 5*time.Millisecond, "objects written before Close")
	require.NoError(t, sw.Close(context.Background()))
}

func TestSpanWriterDrops(t *testing.T) {
	ctx := context.Background()
	var dropped atomic.Int64
	opts := SpanOptions{Dropped: func(n int) { dropped.Add(int64(n)) }}

	t.Run("no namespace", func(t *testing.T) {
		dropped.Store(0)
		w, m := newTestWriter()
		sw := NewSpanWriter(w, opts)
		sw.Put([]Span{testSpan("", traceA, "a1", "run", spanT0)})
		require.NoError(t, sw.Close(ctx))
		require.EqualValues(t, 1, dropped.Load())
		require.Empty(t, m.Keys("p/history/spans/"))
	})

	t.Run("per run limit", func(t *testing.T) {
		dropped.Store(0)
		w, m := newTestWriter()
		sw := NewSpanWriter(w, opts)
		for i := 0; i < MaxRunSpans+1; i++ {
			sw.Put([]Span{testSpan("team", traceA, fmt.Sprintf("s%d", i), "session", spanT0)})
		}
		require.NoError(t, sw.Close(ctx))
		require.EqualValues(t, 1, dropped.Load())
		n := 0
		for _, k := range m.Keys(SpanRunDir("p", "team", spanUIDA)) {
			n += len(readLines(t, m, k))
		}
		require.Equal(t, MaxRunSpans, n)
	})

	t.Run("store fails", func(t *testing.T) {
		dropped.Store(0)
		w, m := newTestWriter()
		m.FailNext(objstore.OpPut, 1000, errBoom)
		sw := NewSpanWriter(w, opts)
		sw.Put([]Span{
			testSpan("team", traceA, "a1", "run", spanT0),
			testSpan("team", traceA, "a2", "session", spanT0),
		})
		require.ErrorIs(t, sw.flush(ctx, true), errBoom)
		require.ErrorIs(t, sw.flush(ctx, true), errBoom)
		require.EqualValues(t, 0, dropped.Load(), "kept for another try")
		err := sw.Close(ctx)
		require.ErrorIs(t, err, errBoom)
		require.EqualValues(t, 2, dropped.Load())
		require.Equal(t, 3, m.Calls(objstore.OpPut), "three tries")
		require.Empty(t, m.Keys("p/history/spans/"))
	})

	t.Run("after close", func(t *testing.T) {
		dropped.Store(0)
		w, m := newTestWriter()
		sw := NewSpanWriter(w, opts)
		require.NoError(t, sw.Close(ctx))
		sw.Put([]Span{testSpan("team", traceA, "a1", "run", spanT0)})
		require.EqualValues(t, 1, dropped.Load())
		require.Empty(t, m.Keys("p/history/spans/"))
	})
}

func putSpanChunk(t *testing.T, m *objstore.Mem, key string, data []byte) {
	t.Helper()
	require.NoError(t, m.PutIfAbsent(context.Background(), key, data, wire.CRC32C(data)))
}

func spanLines(t *testing.T, spans ...Span) []byte {
	t.Helper()
	data, err := ndjson(spans)
	require.NoError(t, err)
	return data
}

func TestReadSpans(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	at := func(s int) time.Time { return spanT0.Add(time.Duration(s) * time.Second) }

	first := testSpan("team", traceA, "run1", "run", at(0))
	first.Attrs["which"] = "first"
	dup := first
	dup.Attrs = map[string]any{"namespace": "team", "which": "second"}

	// "b-" sorts after "a-": the copy in the a- chunk wins.
	putSpanChunk(t, m, SpanKey("p", "team", spanUIDA, "b", 1), spanLines(t,
		dup,
		testSpan("team", traceA, "att2", "node attempt", at(3)),
		testSpan("team", traceA, "sess2", "session", at(4)),
	))
	putSpanChunk(t, m, SpanKey("p", "team", spanUIDA, "a", 1), spanLines(t,
		testSpan("team", traceA, "sess1", "session", at(2)),
		first,
		testSpan("team", traceA, "att1", "node attempt", at(1)),
	))

	spans, truncated, err := ReadSpans(ctx, m, "p", "team", spanUIDA, 0)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Equal(t, []string{"run1", "att1", "att2", "sess1", "sess2"}, spanIDs(spans))
	require.Equal(t, "first", spans[0].Attrs["which"])

	spans, truncated, err = ReadSpans(ctx, m, "p", "team", spanUIDA, 3)
	require.NoError(t, err)
	require.True(t, truncated)
	require.Equal(t, []string{"run1", "att1", "att2"}, spanIDs(spans))

	spans, truncated, err = ReadSpans(ctx, m, "p", "team", spanUIDB, 0)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Empty(t, spans)

	// A broken line is skipped; the rest of its chunk is read.
	broken := append(spanLines(t, testSpan("team", traceB, "x1", "run", at(0))), []byte("{broken\n")...)
	broken = append(broken, spanLines(t, testSpan("team", traceB, "x2", "session", at(1)))...)
	putSpanChunk(t, m, SpanKey("p", "team", spanUIDB, "a", 1), broken)
	spans, truncated, err = ReadSpans(ctx, m, "p", "team", spanUIDB, 0)
	require.NoError(t, err)
	require.False(t, truncated)
	require.Equal(t, []string{"x1", "x2"}, spanIDs(spans))

	_, _, err = ReadSpans(ctx, m, "p", "..", spanUIDA, 0)
	require.ErrorIs(t, err, ErrInvalid)
}

// TestSpanRunNamespaceIsALabel: the namespace of a span's run is a
// DNS-1123 label.
func TestSpanRunNamespaceIsALabel(t *testing.T) {
	for _, good := range []string{"team", "team-a", "a", "0", strings.Repeat("a", 63)} {
		_, _, ok := SpanRun(testSpan(good, traceA, "s1", "run", spanT0))
		require.True(t, ok, "namespace %q", good)
	}
	for _, bad := range []string{strings.Repeat("a", 64), "Team", "team\n", "-team", "team-", "te_am", "te.am"} {
		_, _, ok := SpanRun(testSpan(bad, traceA, "s1", "run", spanT0))
		require.False(t, ok, "namespace %q", bad)
		_, _, err := ReadSpans(context.Background(), objstore.NewMem(), "p", bad, spanUIDA, 0)
		require.ErrorIs(t, err, ErrInvalid, "namespace %q", bad)
	}
}

// TestLimitSpanHostile: the name, the status message and event names are
// cut at 4 KiB, and strings, lists and maps inside attribute values are
// bounded in length and depth.
func TestLimitSpanHostile(t *testing.T) {
	long := strings.Repeat("x", 10000)
	var deep any = "leaf"
	for i := 0; i < 10; i++ {
		deep = []any{deep}
	}
	list := make([]any, 1000)
	for i := range list {
		list[i] = long
	}
	m := map[string]any{}
	for i := 0; i < 1000; i++ {
		m[fmt.Sprintf("k%04d", i)] = long
	}
	s := Span{Name: long, Status: SpanStatus{Code: "error", Message: long},
		Attrs:  map[string]any{"deep": deep, "list": list, "map": m, "nested": map[string]any{"l": []any{long}}},
		Events: []SpanEvent{{Name: long, Attrs: map[string]any{"list": list}}}}
	LimitSpan(&s)
	require.Len(t, s.Name, MaxSpanValueBytes)
	require.Len(t, s.Status.Message, MaxSpanValueBytes)
	require.Len(t, s.Events[0].Name, MaxSpanValueBytes)

	l := s.Attrs["list"].([]any)
	require.Len(t, l, MaxSpanListLen)
	require.Len(t, l[0].(string), MaxSpanValueBytes)
	require.Len(t, s.Events[0].Attrs["list"].([]any), MaxSpanListLen)
	mm := s.Attrs["map"].(map[string]any)
	require.Len(t, mm, MaxSpanListLen)
	require.Contains(t, mm, "k0000")
	require.Len(t, mm["k0000"].(string), MaxSpanValueBytes)
	require.Len(t, s.Attrs["nested"].(map[string]any)["l"].([]any)[0].(string), MaxSpanValueBytes)

	// Depth 1 is the attribute's own list: four levels are kept, the
	// fifth is cut.
	v := s.Attrs["deep"]
	for d := 1; d <= MaxSpanValueDepth; d++ {
		lv, ok := v.([]any)
		require.True(t, ok, "depth %d kept", d)
		v = lv[0]
	}
	require.Equal(t, SpanValueCut, v)
	require.Len(t, list[0].(string), 10000, "the input is not changed")
}

// TestSpanWriterLongIDs: a span whose span or parent id is longer than 32
// characters is dropped and counted.
func TestSpanWriterLongIDs(t *testing.T) {
	var dropped atomic.Int64
	w, m := newTestWriter()
	sw := NewSpanWriter(w, SpanOptions{Dropped: func(n int) { dropped.Add(int64(n)) }})
	longID := testSpan("team", traceA, strings.Repeat("a", 33), "session", spanT0)
	longParent := testSpan("team", traceA, "s2", "session", spanT0)
	longParent.ParentSpanID = strings.Repeat("b", 33)
	sw.Put([]Span{longID, longParent, testSpan("team", traceA, strings.Repeat("c", 32), "session", spanT0)})
	require.NoError(t, sw.Close(context.Background()))
	require.EqualValues(t, 2, dropped.Load())
	keys := m.Keys(SpanRunDir("p", "team", spanUIDA))
	require.Len(t, keys, 1)
	require.Len(t, readLines(t, m, keys[0]), 1)

	sw.Dropped(5)
	require.EqualValues(t, 7, dropped.Load(), "Dropped counts as the writer's own drops")
}

// TestSpanWriterRunSpansExempt: run and node attempt spans are kept past
// MaxRunSpans of a run's other spans.
func TestSpanWriterRunSpansExempt(t *testing.T) {
	var dropped atomic.Int64
	w, m := newTestWriter()
	sw := NewSpanWriter(w, SpanOptions{Dropped: func(n int) { dropped.Add(int64(n)) }, FlushEvery: time.Hour})
	batch := make([]Span, 0, MaxRunSpans)
	for i := 0; i < MaxRunSpans; i++ {
		batch = append(batch, testSpan("team", traceA, fmt.Sprintf("s%d", i), "session", spanT0))
	}
	sw.Put(batch)
	sw.Put([]Span{
		testSpan("team", traceA, "late-session", "session", spanT0),
		testSpan("team", traceA, "att1", "node attempt", spanT0),
		testSpan("team", traceA, "run1", "run", spanT0),
	})
	require.NoError(t, sw.Close(context.Background()))
	require.EqualValues(t, 1, dropped.Load(), "only the session past the limit")
	kept := map[string]bool{}
	for _, k := range m.Keys(SpanRunDir("p", "team", spanUIDA)) {
		for _, sp := range readLines(t, m, k) {
			kept[sp.SpanID] = true
		}
	}
	require.Len(t, kept, MaxRunSpans+2)
	require.True(t, kept["run1"])
	require.True(t, kept["att1"])
	require.False(t, kept["late-session"])
}

// TestReadSpansPastTheBudget: sessions filling more than 16 MiB followed,
// in key order, by the chunk of the run span: the run span is still
// returned, and the answer is truncated.
func TestReadSpansPastTheBudget(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	pad := strings.Repeat("p", 4000)
	const perChunk = 250 // about 1 MiB a chunk
	seq := int64(1)
	written := 0
	for written <= spanReadBytes {
		var batch []Span
		for i := 0; i < perChunk; i++ {
			s := testSpan("team", traceA, fmt.Sprintf("s%d", seq+int64(i)), "session", spanT0)
			s.Attrs["pad"] = pad
			batch = append(batch, s)
		}
		data := spanLines(t, batch...)
		putSpanChunk(t, m, SpanKey("p", "team", spanUIDA, "a", seq), data)
		written += len(data)
		seq += perChunk
	}
	putSpanChunk(t, m, SpanKey("p", "team", spanUIDA, "z", 1), spanLines(t,
		testSpan("team", traceA, "late-session", "session", spanT0),
		testSpan("team", traceA, "run1", "run", spanT0.Add(time.Second))))

	spans, truncated, err := ReadSpans(ctx, m, "p", "team", spanUIDA, 0)
	require.NoError(t, err)
	require.True(t, truncated)
	require.NotEmpty(t, spans)
	require.Equal(t, "run1", spans[0].SpanID, "the run span past the budget is kept")
	for _, sp := range spans {
		require.NotEqual(t, "late-session", sp.SpanID, "a session past the budget is not")
	}
}

// getCounter is a store counting the Gets of each key.
type getCounter struct {
	objstore.Store
	mu   sync.Mutex
	gets map[string]int
}

func (g *getCounter) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	g.mu.Lock()
	g.gets[key]++
	g.mu.Unlock()
	return g.Store.Get(ctx, key)
}

// TestReadSpansPastTheBudgetHoldsMax: past 16 MiB of chunks, once max run
// and node attempt spans are held the scan stops: no more are appended,
// later chunks are not read, and the answer is truncated.
func TestReadSpansPastTheBudgetHoldsMax(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	pad := strings.Repeat("p", 4000)
	const perChunk = 250
	seq := int64(1)
	written := 0
	for written <= spanReadBytes {
		var batch []Span
		for i := 0; i < perChunk; i++ {
			s := testSpan("team", traceA, fmt.Sprintf("s%d", seq+int64(i)), "session", spanT0)
			s.Attrs["pad"] = pad
			batch = append(batch, s)
		}
		data := spanLines(t, batch...)
		putSpanChunk(t, m, SpanKey("p", "team", spanUIDA, "a", seq), data)
		written += len(data)
		seq += perChunk
	}
	var attempts []Span
	for i := 0; i < 10; i++ {
		attempts = append(attempts, testSpan("team", traceA, fmt.Sprintf("att%d", i), "node attempt", spanT0.Add(time.Duration(10-i)*time.Second)))
	}
	putSpanChunk(t, m, SpanKey("p", "team", spanUIDA, "x", 1), spanLines(t, attempts...))
	lateKey := SpanKey("p", "team", spanUIDA, "z", 1)
	putSpanChunk(t, m, lateKey, spanLines(t, testSpan("team", traceA, "run1", "run", spanT0)))

	g := &getCounter{Store: m, gets: map[string]int{}}
	spans, truncated, err := ReadSpans(ctx, g, "p", "team", spanUIDA, 5)
	require.NoError(t, err)
	require.True(t, truncated)
	require.Len(t, spans, 5)
	got := map[string]bool{}
	for _, sp := range spans {
		got[sp.SpanID] = true
	}
	for i := 0; i < 5; i++ {
		require.True(t, got[fmt.Sprintf("att%d", i)], "the first five held, in read order: att%d", i)
	}
	require.Zero(t, g.gets[lateKey], "the chunk past the fifth is not read")
}
