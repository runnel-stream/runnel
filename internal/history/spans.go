package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// Span is one OpenTelemetry span of a run (the run, a node attempt, a
// session), as kept in history: one JSON line of a chunk under SpanRunDir.
type Span struct {
	V            int            `json:"v"`       // 1
	TraceID      string         `json:"traceId"` // 32 hex
	SpanID       string         `json:"spanId"`  // 16 hex
	ParentSpanID string         `json:"parentSpanId,omitempty"`
	Name         string         `json:"name"`
	Start        time.Time      `json:"start"`
	End          time.Time      `json:"end"`
	Status       SpanStatus     `json:"status"`
	Attrs        map[string]any `json:"attrs,omitempty"`
	Events       []SpanEvent    `json:"events,omitempty"`
	From         string         `json:"from"` // SpanFromOperator | SpanFromCoordinator
}

// SpanStatus is a span's status; Code is "unset", "ok" or "error".
type SpanStatus struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
}

// SpanEvent is an event of a span.
type SpanEvent struct {
	TS    time.Time      `json:"ts"`
	Name  string         `json:"name"`
	Attrs map[string]any `json:"attrs,omitempty"`
}

// Where a span came from.
const (
	SpanFromOperator    = "operator"
	SpanFromCoordinator = "coordinator"
)

// Limits of spans: of one span (LimitSpan), of one run's stored spans
// (SpanWriter), and of one read (ReadSpans). MaxSpanListLen and
// MaxSpanValueDepth bound the lists and maps inside an attribute value:
// the first MaxSpanListLen entries are kept, and a list or map nested
// deeper than MaxSpanValueDepth (an attribute's own value is at depth 1)
// is replaced by SpanValueCut. MaxSpanIDLen bounds the id strings of a
// span; a span with a longer one is dropped.
const (
	MaxSpanAttrs      = 64
	MaxSpanEvents     = 128
	MaxSpanValueBytes = 4 << 10
	MaxSpanListLen    = 64
	MaxSpanValueDepth = 4
	MaxSpanIDLen      = 32
	MaxRunSpans       = 20000
	MaxReadSpans      = 5000
)

// SpanBufferBytes bounds the bytes a SpanWriter holds, buffered and waiting
// for another try; past it, incoming spans are dropped.
const SpanBufferBytes = 64 << 20

// SpanValueCut stands for a list or map nested deeper than
// MaxSpanValueDepth.
const SpanValueCut = "…"

const (
	// spanWriteTries is how many flushes try to write a chunk before its
	// spans are dropped.
	spanWriteTries = 3
	// spanCountTTL is how long a SpanWriter remembers a run's span count
	// after its last span.
	spanCountTTL = time.Hour
	// spanReadBytes bounds the chunk bytes of which one ReadSpans keeps
	// every span; spanScanBytes the chunk bytes it reads in all, keeping
	// only the run and node attempt spans of those past spanReadBytes.
	spanReadBytes = 16 << 20
	spanScanBytes = 64 << 20
	// defaultSpanWriter names a SpanWriter whose Writer has no
	// coordinator name (or one that cannot be part of a key).
	defaultSpanWriter = "coordinator"
)

// leadingSpan reports whether a span of this name is a run or node
// attempt span: not counted against MaxRunSpans, and read first.
func leadingSpan(name string) bool {
	return name == names.SpanRun || name == names.SpanNodeAttempt
}

// SpanRun is the run a span belongs to: its "namespace" attribute and its
// trace id as a run UID (8-4-4-4-12, lower case). ok is false without a
// namespace, with one that is not a DNS-1123 label (a Kubernetes
// namespace name), or with a trace id that is not 32 hex digits or is all
// zero.
func SpanRun(s Span) (ns, uid string, ok bool) {
	ns, _ = s.Attrs["namespace"].(string)
	if !dnsLabel(ns) {
		return "", "", false
	}
	t := strings.ToLower(s.TraceID)
	if len(t) != 32 {
		return "", "", false
	}
	zero := true
	for i := 0; i < len(t); i++ {
		switch c := t[i]; {
		case c == '0':
		case c >= '1' && c <= '9', c >= 'a' && c <= 'f':
			zero = false
		default:
			return "", "", false
		}
	}
	if zero {
		return "", "", false
	}
	return ns, t[0:8] + "-" + t[8:12] + "-" + t[12:16] + "-" + t[16:20] + "-" + t[20:], true
}

// dnsLabel reports whether s is a DNS-1123 label: 1 to 63 characters of
// a-z, 0-9 and '-', starting and ending with a letter or digit.
func dnsLabel(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '-' && i > 0 && i < len(s)-1:
		default:
			return false
		}
	}
	return true
}

// LimitSpan keeps the first MaxSpanAttrs attributes of s in key order and
// its first MaxSpanEvents events (each with at most MaxSpanAttrs
// attributes), cuts the span's name, its status message, its events'
// names and every string inside an attribute value, the span's and its
// events', at MaxSpanValueBytes on a UTF-8 boundary, keeps the first
// MaxSpanListLen entries of a list or map inside a value (a map's in key
// order) down to MaxSpanValueDepth, and sets V to 1. The maps and slices
// are replaced by new ones, so those s shared with others are not
// changed.
func LimitSpan(s *Span) {
	s.V = 1
	s.Name = cutUTF8(s.Name, MaxSpanValueBytes)
	s.Status.Message = cutUTF8(s.Status.Message, MaxSpanValueBytes)
	s.Attrs = limitAttrs(s.Attrs)
	if len(s.Events) == 0 {
		return
	}
	events := s.Events
	if len(events) > MaxSpanEvents {
		events = events[:MaxSpanEvents]
	}
	s.Events = make([]SpanEvent, len(events))
	for i, e := range events {
		e.Name = cutUTF8(e.Name, MaxSpanValueBytes)
		e.Attrs = limitAttrs(e.Attrs)
		s.Events[i] = e
	}
}

// limitAttrs returns a copy of the first MaxSpanAttrs entries of m in key
// order, each value limited by limitValue at depth 1.
func limitAttrs(m map[string]any) map[string]any {
	if len(m) == 0 {
		return m
	}
	return limitMap(m, MaxSpanAttrs, 1)
}

// limitMap returns a copy of the first n entries of m in key order, each
// value limited by limitValue at depth.
func limitMap(m map[string]any, n, depth int) map[string]any {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) > n {
		keys = keys[:n]
	}
	out := make(map[string]any, len(keys))
	for _, k := range keys {
		out[k] = limitValue(m[k], depth)
	}
	return out
}

// limitValue is v, a value at depth, with its strings cut at
// MaxSpanValueBytes and its lists and maps cut to MaxSpanListLen entries;
// a list or map deeper than MaxSpanValueDepth is SpanValueCut.
func limitValue(v any, depth int) any {
	switch x := v.(type) {
	case string:
		return cutUTF8(x, MaxSpanValueBytes)
	case []any:
		if depth > MaxSpanValueDepth {
			return SpanValueCut
		}
		if len(x) > MaxSpanListLen {
			x = x[:MaxSpanListLen]
		}
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = limitValue(e, depth+1)
		}
		return out
	case map[string]any:
		if depth > MaxSpanValueDepth {
			return SpanValueCut
		}
		return limitMap(x, MaxSpanListLen, depth+1)
	default:
		return v
	}
}

// cutUTF8 cuts s to at most n bytes, not inside a multi-byte rune.
func cutUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	i := n
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// SpanOptions tune a SpanWriter; a zero field takes its default.
type SpanOptions struct {
	// FlushEvery is how often Run writes what is buffered (5 s).
	FlushEvery time.Duration
	// FlushBytes is the size of a run's buffer that is written at once
	// (256 KiB).
	FlushBytes int
	// Dropped is told how many spans were dropped (a no-op).
	Dropped func(n int)
	// Logf logs failed writes and drops (a no-op).
	Logf func(string, ...any)
	// now is the clock of the per-run span counts (time.Now).
	now func() time.Time
}

// spanRunID names a run in a SpanWriter.
type spanRunID struct{ ns, uid string }

// spanChunk is the NDJSON lines of n spans of one run, written as one
// object; tries counts the flushes that failed to write it.
type spanChunk struct {
	run   spanRunID
	data  []byte
	n     int
	tries int
}

// spanCount is how many spans of a run a SpanWriter took, and when it
// took the last.
type spanCount struct {
	n    int
	last time.Time
}

// SpanWriter writes the spans of runs into history, grouped by run, as
// create-only NDJSON chunks under SpanRunDir, keyed by the writer's name
// and a sequence number (SpanKey). Put buffers; only Run and Close write.
type SpanWriter struct {
	w    *Writer
	o    SpanOptions
	name string
	// seq is the last sequence number given to a span. It starts at the
	// Unix nanoseconds of NewSpanWriter, so a writer restarted under the
	// same name does not reuse the keys of its previous life.
	seq atomic.Int64
	// wake tells Run that a run's buffer reached FlushBytes.
	wake chan struct{}

	// flushMu makes flushes one at a time.
	flushMu sync.Mutex

	mu     sync.Mutex
	runs   map[spanRunID]*spanChunk // buffered, not yet tried
	retry  []*spanChunk             // failed, to be tried again
	counts map[spanRunID]*spanCount
	bytes  int // of runs and retry
	closed bool
}

// NewSpanWriter writes spans with w's store and prefix, named in keys by
// w's coordinator name ("coordinator" when it is empty).
func NewSpanWriter(w *Writer, o SpanOptions) *SpanWriter {
	if o.FlushEvery <= 0 {
		o.FlushEvery = 5 * time.Second
	}
	if o.FlushBytes <= 0 {
		o.FlushBytes = 256 << 10
	}
	if o.Dropped == nil {
		o.Dropped = func(int) {}
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	if o.now == nil {
		o.now = time.Now
	}
	name := w.coordinator
	if pathElement("writer", name) != nil {
		name = defaultSpanWriter
	}
	sw := &SpanWriter{
		w: w, o: o, name: name,
		wake:   make(chan struct{}, 1),
		runs:   map[spanRunID]*spanChunk{},
		counts: map[spanRunID]*spanCount{},
	}
	sw.seq.Store(o.now().UnixNano())
	return sw
}

// Put takes spans without blocking on the store: each is limited
// (LimitSpan), assigned to its run, and buffered; spans without a run
// (SpanRun), spans with a span or parent id longer than MaxSpanIDLen,
// spans past MaxRunSpans for their run (run and node attempt spans are
// not counted against it), spans that would take the buffer past 64 MiB,
// and spans put after Close are dropped and counted.
func (sw *SpanWriter) Put(spans []Span) {
	type line struct {
		run     spanRunID
		data    []byte
		leading bool
	}
	dropped := 0
	lines := make([]line, 0, len(spans))
	for _, s := range spans {
		ns, uid, ok := SpanRun(s)
		if !ok || len(s.SpanID) > MaxSpanIDLen || len(s.ParentSpanID) > MaxSpanIDLen {
			dropped++
			continue
		}
		LimitSpan(&s)
		data, err := ndjson([]Span{s})
		if err != nil {
			dropped++
			continue
		}
		lines = append(lines, line{spanRunID{ns, uid}, data, leadingSpan(s.Name)})
	}
	full := false
	now := sw.o.now()
	sw.mu.Lock()
	for _, l := range lines {
		c := sw.counts[l.run]
		if sw.closed || (!l.leading && c != nil && c.n >= MaxRunSpans) || sw.bytes+len(l.data) > SpanBufferBytes {
			dropped++
			continue
		}
		if c == nil {
			c = &spanCount{}
			sw.counts[l.run] = c
		}
		if !l.leading {
			c.n++
		}
		c.last = now
		b := sw.runs[l.run]
		if b == nil {
			b = &spanChunk{run: l.run}
			sw.runs[l.run] = b
		}
		b.data = append(b.data, l.data...)
		b.n++
		sw.bytes += len(l.data)
		if len(b.data) >= sw.o.FlushBytes {
			full = true
		}
	}
	sw.mu.Unlock()
	if full {
		select {
		case sw.wake <- struct{}{}:
		default:
		}
	}
	sw.drop(dropped, "of no run, past a limit, or put after close")
}

// Run flushes on the timer, and a run's buffer as soon as it reaches
// FlushBytes, until ctx ends. Close flushes what is buffered, within ctx.
func (sw *SpanWriter) Run(ctx context.Context) {
	t := time.NewTicker(sw.o.FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = sw.flush(ctx, true)
		case <-sw.wake:
			_ = sw.flush(ctx, false)
		}
	}
}

// Close drops spans put from now on and writes what is buffered, failed
// chunks included, within ctx; what it fails to write is dropped and
// counted, and the first error is returned.
func (sw *SpanWriter) Close(ctx context.Context) error {
	sw.flushMu.Lock()
	defer sw.flushMu.Unlock()
	sw.mu.Lock()
	sw.closed = true
	sw.mu.Unlock()
	return sw.flushLocked(ctx, true)
}

// flush writes the buffers of runs, every one when all is set (with the
// chunks that failed before, and forgetting the counts of runs quiet for
// spanCountTTL), else those that reached FlushBytes.
func (sw *SpanWriter) flush(ctx context.Context, all bool) error {
	sw.flushMu.Lock()
	defer sw.flushMu.Unlock()
	return sw.flushLocked(ctx, all)
}

// flushLocked is flush; the caller holds flushMu. A chunk that fails is
// tried again by the next flush of all, at most spanWriteTries times in
// all, then dropped; after Close it is dropped at once.
func (sw *SpanWriter) flushLocked(ctx context.Context, all bool) error {
	sw.mu.Lock()
	final := sw.closed
	var chunks []*spanChunk
	if all {
		chunks, sw.retry = sw.retry, nil
		now := sw.o.now()
		for id, c := range sw.counts {
			if now.Sub(c.last) > spanCountTTL {
				delete(sw.counts, id)
			}
		}
	}
	for id, b := range sw.runs {
		if all || len(b.data) >= sw.o.FlushBytes {
			chunks = append(chunks, b)
			delete(sw.runs, id)
		}
	}
	sw.mu.Unlock()
	if len(chunks) == 0 {
		return nil
	}

	var firstErr error
	var failed []*spanChunk
	released, dropped := 0, 0
	for _, c := range chunks {
		err := sw.write(ctx, c)
		if err == nil {
			released += len(c.data)
			continue
		}
		if firstErr == nil {
			firstErr = err
		}
		c.tries++
		if final || c.tries >= spanWriteTries {
			sw.o.Logf("history: dropping %d spans of run %s/%s after %d tries: %v", c.n, c.run.ns, c.run.uid, c.tries, err)
			released += len(c.data)
			dropped += c.n
			continue
		}
		sw.o.Logf("history: writing %d spans of run %s/%s (try %d of %d): %v", c.n, c.run.ns, c.run.uid, c.tries, spanWriteTries, err)
		failed = append(failed, c)
	}
	sw.mu.Lock()
	sw.bytes -= released
	sw.retry = append(sw.retry, failed...)
	sw.mu.Unlock()
	if dropped > 0 {
		sw.o.Dropped(dropped)
	}
	return firstErr
}

// write writes c under the key of its first span's sequence number; a
// taken key is tried once more with the next numbers.
func (sw *SpanWriter) write(ctx context.Context, c *spanChunk) error {
	var key string
	var err error
	for i := 0; i < 2; i++ {
		first := sw.seq.Add(int64(c.n)) - int64(c.n) + 1
		key = SpanKey(sw.w.prefix, c.run.ns, c.run.uid, sw.name, first)
		err = sw.w.s.PutIfAbsent(ctx, key, c.data, wire.CRC32C(c.data))
		if !errors.Is(err, objstore.ErrExists) {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("history: writing %s: %w", key, err)
	}
	return nil
}

// Dropped counts n spans dropped before they reached Put (by the spans
// route, past its limit of a request), as the spans Put drops.
func (sw *SpanWriter) Dropped(n int) { sw.drop(n, "past the limit of a request") }

// drop counts and logs n dropped spans.
func (sw *SpanWriter) drop(n int, why string) {
	if n == 0 {
		return
	}
	sw.o.Logf("history: dropped %d spans %s", n, why)
	sw.o.Dropped(n)
}

// ReadSpans returns a run's spans: one per spanId (the first read wins,
// chunks in key order), "run" and "node attempt" spans first (by start),
// then the rest by start, at most max (MaxReadSpans when max is not in
// 1..MaxReadSpans). Every span of the first 16 MiB of chunks is read; past
// them the chunks up to 64 MiB in all are read for their run and node
// attempt spans alone, until max such spans are held (those of the first
// 16 MiB counted), and those past 64 MiB not at all. truncated is set
// when spans were left out or more than 16 MiB of chunks exist. A line
// that does not decode, or has no spanId, is skipped. ns must be a DNS-1123
// label.
func ReadSpans(ctx context.Context, s objstore.Store, prefix, ns, uid string, max int) (spans []Span, truncated bool, err error) {
	if !dnsLabel(ns) {
		return nil, false, fmt.Errorf("%w: namespace %q", ErrInvalid, ns)
	}
	if err := pathElement("uid", uid); err != nil {
		return nil, false, err
	}
	if max <= 0 || max > MaxReadSpans {
		max = MaxReadSpans
	}
	dir := SpanRunDir(prefix, ns, uid)
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, false, fmt.Errorf("history: listing %s: %w", dir, err)
	}
	sort.Slice(objs, func(i, j int) bool { return objs[i].Key < objs[j].Key })
	seen := map[string]bool{}
	var total int64
	leadingOnly := false
	leading := 0 // run and node attempt spans held
scan:
	for _, o := range objs {
		name, found := strings.CutPrefix(o.Key, dir)
		if !found || strings.Contains(name, "/") || !strings.HasSuffix(name, ".ndjson") {
			continue
		}
		if total+o.Size > spanScanBytes {
			truncated = true
			break
		}
		if !leadingOnly && total+o.Size > spanReadBytes {
			leadingOnly, truncated = true, true
		}
		total += o.Size
		data, _, err := s.Get(ctx, o.Key)
		if errors.Is(err, objstore.ErrNotFound) {
			continue // gone since the listing (the run's data swept)
		}
		if err != nil {
			return nil, false, fmt.Errorf("history: reading %s: %w", o.Key, err)
		}
		for len(data) > 0 {
			var line []byte
			line, data, _ = bytes.Cut(data, []byte("\n"))
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				continue
			}
			var sp Span
			if json.Unmarshal(line, &sp) != nil || sp.SpanID == "" || seen[sp.SpanID] {
				continue
			}
			lead := leadingSpan(sp.Name)
			if leadingOnly && !lead {
				continue
			}
			if leadingOnly && leading >= max {
				// Only run and node attempt spans are kept here, and max
				// of them are held: the answer holds no more.
				truncated = true
				break scan
			}
			seen[sp.SpanID] = true
			spans = append(spans, sp)
			if lead {
				leading++
			}
		}
	}
	rank := func(sp Span) int {
		if leadingSpan(sp.Name) {
			return 0
		}
		return 1
	}
	sort.SliceStable(spans, func(i, j int) bool {
		a, b := spans[i], spans[j]
		if ra, rb := rank(a), rank(b); ra != rb {
			return ra < rb
		}
		if !a.Start.Equal(b.Start) {
			return a.Start.Before(b.Start)
		}
		return a.SpanID < b.SpanID
	})
	if len(spans) > max {
		spans = spans[:max]
		truncated = true
	}
	return spans, truncated, nil
}
