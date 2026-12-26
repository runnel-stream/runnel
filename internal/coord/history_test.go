package coord

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/history/rec"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// withHistory merges open attempts every mergeEvery and retries history
// writes without waiting.
func withHistory(mergeEvery time.Duration) func(*Config) {
	return func(c *Config) {
		c.historyMergeEvery = mergeEvery
		c.historyBackoff = time.Millisecond
	}
}

// shimLines returns lines from..to as the shim sends them: numbered, no
// node, attempt or slot.
func shimLines(from, to int64) []rec.LogLine {
	var out []rec.LogLine
	for q := from; q <= to; q++ {
		out = append(out, rec.LogLine{Seq: q, TS: time.Unix(1_000_000+q, 0).UTC(), Level: "info", Msg: fmt.Sprintf("line %d", q)})
	}
	return out
}

func isHistoryKey(key string) bool { return strings.Contains(key, "/history/") }

// historyKeys lists the keys under p/history/<kind>/ (every history key
// for kind "").
func (e *testEnv) historyKeys(kind string) []string {
	e.t.Helper()
	dir := e.cfg.Prefix + "/history/"
	if kind != "" {
		dir += kind + "/"
	}
	objs, err := e.mem.List(context.Background(), dir)
	require.NoError(e.t, err)
	var keys []string
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	return keys
}

// readLogs reads every log line of node's attempt and slot.
func (e *testEnv) readLogs(node string, attempt int32, slot string) []history.LogLine {
	e.t.Helper()
	lines, _, err := history.ReadLogs(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, node, attempt, slot, 0, history.MaxReadLimit)
	require.NoError(e.t, err)
	return lines
}

// requireLines checks that got is lines from..to of node's attempt and
// slot, each once, stamped with them.
func requireLines(t *testing.T, got []history.LogLine, node string, attempt int32, slot string, from, to int64) {
	t.Helper()
	want := shimLines(from, to)
	for i := range want {
		want[i].Node, want[i].Attempt, want[i].Slot = node, attempt, slot
	}
	require.Equal(t, want, got)
}

func (e *testEnv) logChunk(node string, attempt int32, slot string, first int64) string {
	return history.LogChunkKey(e.cfg.Prefix, testNS, testRun, node, attempt, slot, first)
}

func (e *testEnv) logMerged(node string, attempt int32, slot string, first, last int64) string {
	return history.LogMergedKey(e.cfg.Prefix, testNS, testRun, node, attempt, slot, first, last)
}

// TestLogFrameWritesChunk: the HELLO_ACK lists the history feature; each
// LOG is one chunk keyed by its first line, under the session's run, node,
// attempt and slot ("0" for a plain node, the replica slot for a parallel
// one), every line stamped with them.
func TestLogFrameWritesChunk(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour))
	src := dial(t, e.addr)
	ack := src.hello(token("src", 3), false)
	require.Contains(t, ack.Features, names.FeatureHistory)
	src.send(&wire.LogBatch{Lines: shimLines(1, 3)})
	src.send(&wire.LogBatch{Lines: shimLines(4, 5)})
	src.ping()
	e.eventually(func() bool { return e.exists(e.logChunk("src", 3, "0", 1)) && e.exists(e.logChunk("src", 3, "0", 4)) },
		"both chunks written")
	requireLines(t, e.readLogs("src", 3, "0"), "src", 3, "0", 1, 5)

	p := parEnv(t, parNodes(4, 100), withHistory(time.Hour))
	r := dialReplica(t, p, 2, 1)
	r.send(&wire.LogBatch{Lines: shimLines(1, 2)})
	r.ping()
	p.eventually(func() bool { return p.exists(p.logChunk(parNode, 1, "2", 1)) }, "replica chunk written")
	requireLines(t, p.readLogs(parNode, 1, "2"), parNode, 1, "2", 1, 2)
}

// TestLogFrameIgnoresPayloadIdentity: the attempt and slot of the batch
// and the node, attempt and slot of its lines are not used: the chunk is
// filed under the session's identity only.
func TestLogFrameIgnoresPayloadIdentity(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	lines := shimLines(1, 2)
	for i := range lines {
		lines[i].Node, lines[i].Attempt, lines[i].Slot = "sink", 9, "../x"
	}
	src.send(&wire.LogBatch{Attempt: 7, Slot: "5", Lines: lines})
	src.ping()
	e.eventually(func() bool { return e.exists(e.logChunk("src", 1, "0", 1)) }, "chunk written")
	require.Equal(t, []string{e.logChunk("src", 1, "0", 1)}, e.historyKeys(""))
	requireLines(t, e.readLogs("src", 1, "0"), "src", 1, "0", 1, 2)
}

// TestSamplesChunk: a SAMPLE is one chunk of samples under the session's
// identity, keyed by its first sample.
func TestSamplesChunk(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour))
	src := dial(t, e.addr)
	src.hello(token("src", 2), false)
	samples := []rec.Sample{
		{Seq: 1, TS: time.Unix(1_000_000, 0).UTC(), MemCurrent: 10, MemPeak: 20, MemLimit: 100, CPUSeconds: 0.5},
		{Seq: 2, TS: time.Unix(1_000_030, 0).UTC(), MemCurrent: 11, MemPeak: 20, MemLimit: 100, CPUSeconds: 1.5, OOM: true},
	}
	src.send(&wire.SampleBatch{Attempt: 8, Slot: "3", Samples: samples})
	src.ping()
	key := history.SampleKey(e.cfg.Prefix, testNS, testRun, "src", 2, "0", 1)
	e.eventually(func() bool { return e.exists(key) }, "sample chunk written")
	require.Equal(t, []string{key}, e.historyKeys(""))
	got, next, err := history.ReadSamples(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src", 2, "0", 0, 0)
	require.NoError(t, err)
	require.Equal(t, samples, got)
	require.Equal(t, int64(2), next)
}

// TestSamplesGPU: the GPU readings of a sample are kept with it, those of
// at most rec.MaxGPUs GPUs, whatever a shim sends.
func TestSamplesGPU(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	util, used := int64(87), int64(3<<30)
	many := make([]rec.GPU, rec.MaxGPUs+5)
	for i := range many {
		many[i] = rec.GPU{Index: i, UtilPercent: &util, MemUsed: &used}
	}
	ts := time.Unix(1_000_000, 0).UTC()
	src.send(&wire.SampleBatch{Samples: []rec.Sample{{Seq: 1, TS: ts, GPUs: many[:1]}, {Seq: 2, TS: ts}, {Seq: 3, TS: ts, GPUs: many}}})
	src.ping()
	key := history.SampleKey(e.cfg.Prefix, testNS, testRun, "src", 1, "0", 1)
	e.eventually(func() bool { return e.exists(key) }, "sample chunk written")
	got, _, err := history.ReadSamples(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src", 1, "0", 0, 0)
	require.NoError(t, err)
	require.Equal(t, []rec.Sample{{Seq: 1, TS: ts, GPUs: many[:1]}, {Seq: 2, TS: ts}, {Seq: 3, TS: ts, GPUs: many[:rec.MaxGPUs]}}, got)
}

// historyStore fails (fail) or holds until cancelled (hang) the history
// writes, and counts them; failDeletes fails deleting history objects.
type historyStore struct {
	objstore.Store
	fail, hang, failDeletes atomic.Bool
	puts                    atomic.Int64
}

func (s *historyStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if isHistoryKey(key) {
		s.puts.Add(1)
		if s.hang.Load() {
			<-ctx.Done()
			return ctx.Err()
		}
		if s.fail.Load() {
			return errors.New("the store refuses history")
		}
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

func (s *historyStore) DeleteMany(ctx context.Context, keys []string) error {
	if s.failDeletes.Load() && len(keys) > 0 && isHistoryKey(keys[0]) {
		return errors.New("the store refuses deletions")
	}
	return s.Store.DeleteMany(ctx, keys)
}

func (s *historyStore) Delete(ctx context.Context, key string) error {
	if s.failDeletes.Load() && isHistoryKey(key) {
		return errors.New("the store refuses deletions")
	}
	return s.Store.Delete(ctx, key)
}

func withStore(hs *historyStore) func(*Config) {
	return func(c *Config) {
		hs.Store = c.Store
		c.Store = hs
	}
}

// TestLogWriteFailureDoesNotBlock: a failing write is tried 4 times (3
// retries), then dropped and counted; a store that hangs fills the queue,
// and what does not fit is dropped and counted. The session's data flows
// throughout.
func TestLogWriteFailureDoesNotBlock(t *testing.T) {
	m, scrape := promMetrics(t)
	hs := &historyStore{}
	hs.fail.Store(true)
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour), withStore(hs), withMetrics(m))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.LogBatch{Lines: shimLines(1, 2)})
	src.send(&wire.SampleBatch{Samples: []rec.Sample{{Seq: 1, TS: time.Unix(1, 0).UTC()}}})
	src.sendData(out, 0, payload(10, 1))
	src.waitAck(out, 10)
	src.ping()
	e.eventually(func() bool {
		log, _ := promValue(scrape(), promHistoryDropped, "kind", "log")
		sample, _ := promValue(scrape(), promHistoryDropped, "kind", "sample")
		return log == 1 && sample == 1
	}, "both dropped after their retries")
	require.Equal(t, int64(2*4), hs.puts.Load())
	require.Empty(t, e.historyKeys(""))

	hs.fail.Store(false)
	hs.hang.Store(true)
	const frames = historyShardQueue + 50
	for i := range int64(frames) {
		src.send(&wire.LogBatch{Lines: shimLines(3+i, 3+i)})
	}
	src.sendData(out, 10, payload(10, 2))
	start := time.Now()
	src.waitAck(out, 20)
	src.ping()
	require.Less(t, time.Since(start), 2*time.Second, "the session waited for history")
	e.eventually(func() bool {
		log, _ := promValue(scrape(), promHistoryDropped, "kind", "log")
		return log >= 1+50-1 // one job may be taken off the queue, hanging
	}, "frames beyond the queue dropped")
}

// promHistoryDropped is the Prometheus name of the history drop counter.
const promHistoryDropped = names.HistoryDroppedMetric + "_total"

// TestMergeOnAttemptEnd: an attempt's chunks become one merged object, and
// are deleted, when a newer attempt of its node and slot starts (also when
// this coordinator wrote none of them), when the node completes (plain or
// parallel), and when the run is released (every attempt of the run).
func TestMergeOnAttemptEnd(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.LogBatch{Lines: shimLines(1, 3)})
	src.send(&wire.LogBatch{Lines: shimLines(4, 6)})
	src.ping()
	e.eventually(func() bool { return e.exists(e.logChunk("src", 1, "0", 4)) }, "chunks written")
	src.close()

	// Superseded.
	src = dial(t, e.addr)
	src.hello(token("src", 2), false)
	e.eventually(func() bool { return e.exists(e.logMerged("src", 1, "0", 1, 6)) }, "attempt 1 merged")
	e.eventually(func() bool { return !e.exists(e.logChunk("src", 1, "0", 1)) && !e.exists(e.logChunk("src", 1, "0", 4)) },
		"attempt 1 chunks deleted")
	requireLines(t, e.readLogs("src", 1, "0"), "src", 1, "0", 1, 6)

	// Node complete.
	src.send(&wire.LogBatch{Lines: shimLines(1, 2)})
	src.sendData(out, 0, payload(10, 1))
	src.send(&wire.EOS{Port: out, Bytes: 10})
	src.waitAck(out, 10)
	src.ping()
	src.close()
	e.eventually(func() bool { return e.exists(e.logMerged("src", 2, "0", 1, 2)) }, "attempt 2 merged at completion")
	e.eventually(func() bool { return !e.exists(e.logChunk("src", 2, "0", 1)) }, "attempt 2 chunk deleted")
	requireLines(t, e.readLogs("src", 2, "0"), "src", 2, "0", 1, 2)

	// Run released: the live attempt of sink, and an attempt whose chunks
	// an earlier coordinator wrote.
	w := history.NewWriter(e.mem, e.cfg.Prefix, "earlier")
	old := shimLines(1, 4)
	for i := range old {
		old[i].Node, old[i].Attempt, old[i].Slot = "sink", 1, "0"
	}
	ctx := context.Background()
	require.NoError(t, w.PutLogChunk(ctx, testNS, testRun, "sink", 1, "0", old[:2]))
	require.NoError(t, w.PutLogChunk(ctx, testNS, testRun, "sink", 1, "0", old[2:]))
	sink := dial(t, e.addr)
	sink.hello(token("sink", 4), false)
	sink.send(&wire.LogBatch{Lines: shimLines(1, 1)})
	sink.ping()
	e.eventually(func() bool { return e.exists(e.logChunk("sink", 4, "0", 1)) }, "sink chunk written")
	now := time.Now()
	require.NoError(t, e.srv.Release(ctx, testNS, testRun,
		&Ended{Run: "run", Phase: names.PhaseFailed, EndedAt: now, DeleteAfter: now.Add(time.Hour)}))
	e.eventually(func() bool {
		return e.exists(e.logMerged("sink", 4, "0", 1, 1)) && e.exists(e.logMerged("sink", 1, "0", 1, 4))
	}, "released run merged")
	e.eventually(func() bool {
		for _, k := range e.historyKeys("logs") {
			if !strings.Contains(k, "/merged-") {
				return false
			}
		}
		return true
	}, "every chunk deleted")
	requireLines(t, e.readLogs("sink", 1, "0"), "sink", 1, "0", 1, 4)

	// A parallel node done: each replica's attempt is merged when its
	// session ends.
	p := parEnv(t, parNodes(1, 100), withHistory(time.Hour))
	source(t, p, payload(50, 1), true)
	r := dialReplica(t, p, 0, 1)
	r.send(&wire.LogBatch{Lines: shimLines(1, 2)})
	r.runLast(r.take())
	expect[wire.Finish](r)
	r.close()
	p.eventually(func() bool { return p.exists(p.logMerged(parNode, 1, "0", 1, 2)) }, "replica attempt merged")
	p.eventually(func() bool { return !p.exists(p.logChunk(parNode, 1, "0", 1)) }, "replica chunk deleted")
}

// TestMergeHourly: an attempt open longer than the merge interval has its
// chunks merged while it runs; later chunks are merged into another
// object at the next interval.
func TestMergeHourly(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(50*time.Millisecond))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.LogBatch{Lines: shimLines(1, 2)})
	src.ping()
	e.eventually(func() bool { return e.exists(e.logMerged("src", 1, "0", 1, 2)) }, "first hour merged")
	e.eventually(func() bool { return !e.exists(e.logChunk("src", 1, "0", 1)) }, "first chunk deleted")
	src.send(&wire.LogBatch{Lines: shimLines(3, 5)})
	src.ping()
	e.eventually(func() bool { return e.exists(e.logMerged("src", 1, "0", 3, 5)) }, "second hour merged")
	e.eventually(func() bool { return !e.exists(e.logChunk("src", 1, "0", 3)) }, "second chunk deleted")
	requireLines(t, e.readLogs("src", 1, "0"), "src", 1, "0", 1, 5)
	src.ping() // the session is untouched
}

// TestMergeCrashLeavesBoth: a merge that wrote its merged object and could
// not delete the chunks leaves both; a reader returns each line once, and
// the next merge finds the merged key taken by the same lines and deletes
// the chunks.
func TestMergeCrashLeavesBoth(t *testing.T) {
	hs := &historyStore{}
	hs.failDeletes.Store(true)
	var mu sync.Mutex
	var logged []string
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour), withStore(hs), func(c *Config) {
		c.Logf = func(format string, args ...any) {
			mu.Lock()
			defer mu.Unlock()
			logged = append(logged, fmt.Sprintf(format, args...))
		}
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.LogBatch{Lines: shimLines(1, 3)})
	src.send(&wire.LogBatch{Lines: shimLines(4, 6)})
	src.ping()
	e.eventually(func() bool { return e.exists(e.logChunk("src", 1, "0", 4)) }, "chunks written")
	src.close()
	src = dial(t, e.addr)
	src.hello(token("src", 2), false)
	e.eventually(func() bool { return e.exists(e.logMerged("src", 1, "0", 1, 6)) }, "merged")
	e.eventually(func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(strings.Join(logged, "\n"), "refuses deletions")
	}, "the deletion failed")
	require.True(t, e.exists(e.logChunk("src", 1, "0", 1)))
	require.True(t, e.exists(e.logChunk("src", 1, "0", 4)))
	requireLines(t, e.readLogs("src", 1, "0"), "src", 1, "0", 1, 6)
	lines, next, err := history.ReadLogs(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src", 1, "0", 2, 3)
	require.NoError(t, err)
	requireLines(t, lines, "src", 1, "0", 3, 5)
	require.Equal(t, int64(5), next)

	hs.failDeletes.Store(false)
	now := time.Now()
	require.NoError(t, e.srv.Release(context.Background(), testNS, testRun,
		&Ended{Run: "run", Phase: names.PhaseSucceeded, EndedAt: now, DeleteAfter: now.Add(time.Hour)}))
	e.eventually(func() bool { return !e.exists(e.logChunk("src", 1, "0", 1)) && !e.exists(e.logChunk("src", 1, "0", 4)) },
		"chunks deleted by the next merge")
	require.Equal(t, []string{e.logMerged("src", 1, "0", 1, 6)}, e.historyKeys("logs"))
	requireLines(t, e.readLogs("src", 1, "0"), "src", 1, "0", 1, 6)
}

// TestMergesDoNotBlockChunkWrites: merges run on their own pool. While
// every merger is held, the chunk writes of another attempt go on, more of
// them than a writer shard queues, and none is dropped; the merges then
// complete.
func TestMergesDoNotBlockChunkWrites(t *testing.T) {
	m, scrape := promMetrics(t)
	hold := make(chan struct{})
	var started atomic.Int32
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour), withMetrics(m), func(c *Config) {
		c.historyMergeHook = func(ctx context.Context) {
			started.Add(1)
			select {
			case <-hold:
			case <-ctx.Done():
			}
		}
	})
	released := false
	t.Cleanup(func() {
		if !released {
			close(hold)
		}
	})
	// Attempts 1..20 each end with a chunk, so that 20 merges are asked
	// for: on any writer shard they would hold it.
	const last = 21
	for a := 1; a < last; a++ {
		c := dial(t, e.addr)
		c.hello(token("src", a), false)
		c.send(&wire.LogBatch{Lines: shimLines(1, 2)})
		c.ping()
		e.eventually(func() bool { return e.exists(e.logChunk("src", int32(a), "0", 1)) }, "chunk written")
		c.close()
	}
	src := dial(t, e.addr)
	src.hello(token("src", last), false)
	e.eventually(func() bool { return started.Load() == historyMergers }, "every merger held")

	// More chunks than a shard queues, in steps the writer keeps up with
	// even under the race detector.
	const frames, step = historyShardQueue + 64, 64
	for i := int64(1); i <= frames; i++ {
		src.send(&wire.LogBatch{Lines: shimLines(i, i)})
		if i%step == 0 {
			e.eventually(func() bool { return e.exists(e.logChunk("src", last, "0", i)) }, "chunks written")
		}
	}
	for i := int64(1); i <= frames; i++ {
		require.True(t, e.exists(e.logChunk("src", last, "0", i)), "chunk %d", i)
	}
	dropped, _ := promValue(scrape(), promHistoryDropped, "kind", "log")
	require.Zero(t, dropped)

	close(hold)
	released = true
	e.eventually(func() bool {
		for a := int32(1); a < last; a++ {
			if !e.exists(e.logMerged("src", a, "0", 1, 2)) {
				return false
			}
		}
		return true
	}, "every merge done")
}

// TestLogFrameTooManyLines: a LOG of more lines than maxHistoryLines is
// dropped and counted, decoded by the sink's writer; the session goes on.
func TestLogFrameTooManyLines(t *testing.T) {
	m, scrape := promMetrics(t)
	e := newTestEnv(t, pipeline(stream.ModeReplay), withHistory(time.Hour), withMetrics(m))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.LogBatch{Lines: shimLines(1, maxHistoryLines+1)})
	src.send(&wire.LogBatch{Lines: shimLines(maxHistoryLines+2, maxHistoryLines+2)})
	src.ping()
	e.eventually(func() bool { return e.exists(e.logChunk("src", 1, "0", maxHistoryLines+2)) }, "the next chunk written")
	require.False(t, e.exists(e.logChunk("src", 1, "0", 1)))
	e.eventually(func() bool {
		v, _ := promValue(scrape(), promHistoryDropped, "kind", "log")
		return v == 1
	}, "the large LOG counted")
}
