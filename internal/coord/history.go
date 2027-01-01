package coord

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/wire"
)

// The run history's log lines and resource samples (wire LOG and SAMPLE
// frames). A session files each frame as one chunk under its own run,
// node, attempt and slot (history.PlainSlot for a node that is not
// parallel, the replica slot for a parallel one), never under what the
// frame says: a shim writes history only for its own attempt. Nothing of
// it holds up the session: the frame's payload is handed, undecoded, to
// the process's historySink, whose queue drops what does not fit; its
// writers decode one payload at a time each, so what is queued is counted
// as received, and write each chunk, tried historyRetries more times
// before it is dropped. Every drop is counted
// (runnel_history_dropped_total{kind}).
//
// The sink also merges the log chunks of a node attempt and slot into
// zstd objects (history.MergeLogs) when the attempt ends for good, which
// only the run's owner sees: a newer attempt of its node and slot is
// accepted (attempts are numbered per node, and per slot for a parallel
// node's replicas), the node completes (a plain node's session ends with
// the node complete; a parallel node's replica session ends once the node
// is done), or the run is released with its end. Attempts open longer
// than historyMergeEvery are merged about every historyMergeEvery too,
// while this replica holds their run, each on its own schedule (from its
// first chunk, with jitter), so that they are spread over the interval.
//
// Merges run on their own pool (historyMergers), never on the writers of
// chunks: a merge reads every chunk of an attempt and takes seconds. The
// merge of an attempt that ended is queued behind its chunks: a barrier
// job on the attempt's writer shard hands it to the pool once the chunks
// queued before it are written. The merged chunks are then deleted
// (through the deleter); a merge that fails, or whose deletion does,
// leaves chunks that readers accept beside merged objects and that the
// next merge picks up. Samples are few (one chunk per 5 minutes) and are
// not merged.

const (
	// historyShards is how many writers of chunks the sink runs. Each job
	// goes to the shard of its attempt and slot, so that the chunks of one
	// attempt and slot, and the barrier of its merge, are taken in order.
	historyShards = 8
	// historyShardQueue is the most jobs waiting for one shard.
	historyShardQueue = 256
	// historyQueueBytes bounds the payload bytes of the jobs waiting in all
	// shards.
	historyQueueBytes = 64 << 20
	// historyMergers is how many merges run at once.
	historyMergers = 2
	// historyMergeQueue is the most merges waiting (each attempt and slot
	// is queued once).
	historyMergeQueue = 4096
	// historyRetries is how many times a failed chunk write is tried again
	// before it is dropped.
	historyRetries = 3
	// defaultHistoryBackoff is the wait before the first retry; it doubles
	// for each next one.
	defaultHistoryBackoff = 200 * time.Millisecond
	// historyTryTimeout bounds one try of a chunk write.
	historyTryTimeout = 10 * time.Second
	// historyMergeTimeout bounds one merge of an attempt and slot.
	historyMergeTimeout = 2 * time.Minute
	// defaultHistoryMergeEvery is how often attempts open that long are
	// merged.
	defaultHistoryMergeEvery = time.Hour
	// historyTicks is how many times per historyMergeEvery the sink looks
	// for attempts due for their periodic merge.
	historyTicks = 60
	// historyDrain bounds how long Shutdown lets the sink write what is
	// queued.
	historyDrain = 2 * time.Second
	// maxHistoryFrame is the largest LOG or SAMPLE payload kept; the shim
	// sends at most about 256 KiB of lines, as encoded, or one line of 64 KiB,
	// which takes up to 384 KiB when every byte is escaped.
	maxHistoryFrame = inboundBytes
	// maxHistoryLines and maxHistorySamples are the most items of a LOG or
	// SAMPLE kept (the shim sends at most about 2,000 lines, and 10
	// samples).
	maxHistoryLines   = 4096
	maxHistorySamples = 1024
	// historyWarnEvery is the least time between two logged drops of
	// invalid chunks.
	historyWarnEvery = time.Minute

	historyKindLog    = "log"
	historyKindSample = "sample"
)

// histKey names one node attempt and slot of a run; with node "", the
// whole run (a merge of every attempt of it).
type histKey struct {
	ns, uid, node string
	attempt       int32
	slot          string
}

func (k histKey) String() string {
	if k.node == "" {
		return k.ns + "/" + k.uid
	}
	return fmt.Sprintf("%s/%s node %s attempt %d slot %s", k.ns, k.uid, k.node, k.attempt, k.slot)
}

// histJob is one job of a writer shard: a frame payload of k to decode and
// write as a chunk of kind, or (barrier) the hand-off of k's merge to the
// merge pool.
type histJob struct {
	k       histKey
	kind    string
	payload []byte
	barrier bool
}

// mergeJob is a merge of k's log chunks; for a whole run (k.node ""),
// of every attempt of it but those in skip (merged on their own).
type mergeJob struct {
	k    histKey
	skip map[histKey]bool
}

// historySink is the process's writer of history chunks and merges.
type historySink struct {
	srv        *Server
	w          *history.Writer
	backoff    time.Duration
	mergeEvery time.Duration

	shards   []chan histJob
	queued   atomic.Int64 // payload bytes of the jobs queued
	merges   chan mergeJob
	closed   atomic.Bool // no job is taken any more
	draining chan struct{}
	ctx      context.Context // ends when the drain is over
	cancel   context.CancelFunc
	workers  sync.WaitGroup // writers of chunks
	mergers  sync.WaitGroup
	ticker   sync.WaitGroup
	stopTick chan struct{}
	once     sync.Once
	lastWarn atomic.Int64 // unix nanos of the last logged invalid chunk

	// The mutex is a leaf: nothing else is locked under it.
	mu sync.Mutex
	// open holds the attempts and slots this process wrote log chunks for
	// and has not merged for good, each with when its periodic merge is
	// due.
	open map[histKey]time.Time
	// pending holds the merges queued and not started.
	pending map[histKey]bool
}

func newHistorySink(s *Server) *historySink {
	c := s.cfg
	w := c.History
	if w == nil {
		w = history.NewWriter(c.Store, c.Prefix, "")
	}
	h := &historySink{srv: s, w: w, backoff: c.historyBackoff, mergeEvery: c.historyMergeEvery,
		merges: make(chan mergeJob, historyMergeQueue), draining: make(chan struct{}), stopTick: make(chan struct{}),
		open: map[histKey]time.Time{}, pending: map[histKey]bool{}}
	if h.backoff <= 0 {
		h.backoff = defaultHistoryBackoff
	}
	if h.mergeEvery <= 0 {
		h.mergeEvery = defaultHistoryMergeEvery
	}
	h.ctx, h.cancel = context.WithCancel(context.Background())
	for range historyShards {
		q := make(chan histJob, historyShardQueue)
		h.shards = append(h.shards, q)
		h.workers.Add(1)
		go h.work(q)
	}
	for range historyMergers {
		h.mergers.Add(1)
		go h.mergeLoop()
	}
	h.ticker.Add(1)
	go h.tick()
	return h
}

// stop takes no more jobs, writes the chunks queued for at most
// historyDrain (or until ctx ends), then abandons the rest, and the
// merges queued.
func (h *historySink) stop(ctx context.Context) {
	h.once.Do(func() {
		h.closed.Store(true)
		close(h.stopTick)
		close(h.draining)
	})
	h.ticker.Wait()
	done := make(chan struct{})
	go func() {
		h.workers.Wait()
		close(done)
	}()
	t := time.NewTimer(historyDrain)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
	case <-ctx.Done():
	}
	h.cancel()
	<-done
	h.mergers.Wait()
}

func (h *historySink) work(q chan histJob) {
	defer h.workers.Done()
	for {
		select {
		case j := <-q:
			h.do(j)
		case <-h.draining:
			for {
				select {
				case j := <-q:
					h.do(j)
				default:
					return
				}
			}
		}
	}
}

// enqueue queues j on its shard; false when it does not fit (or the sink
// is stopped).
func (h *historySink) enqueue(j histJob) bool {
	if h.closed.Load() {
		return false
	}
	size := int64(len(j.payload))
	if h.queued.Add(size) > historyQueueBytes {
		h.queued.Add(-size)
		return false
	}
	f := fnv.New32a()
	_, _ = f.Write([]byte(j.k.ns + "/" + j.k.uid + "/" + j.k.node + "/" + strconv.Itoa(int(j.k.attempt)) + "/" + j.k.slot))
	select {
	case h.shards[f.Sum32()%historyShards] <- j:
		return true
	default:
		h.queued.Add(-size)
		return false
	}
}

func (h *historySink) dropped(kind string) { h.srv.cfg.Metrics.historyDroppedChunk(kind) }

// refuse counts an invalid chunk of k dropped, and logs it unless one was
// logged within historyWarnEvery.
func (h *historySink) refuse(k histKey, kind, why string) {
	h.dropped(kind)
	now := time.Now().UnixNano()
	if last := h.lastWarn.Load(); now-last >= int64(historyWarnEvery) && h.lastWarn.CompareAndSwap(last, now) {
		h.srv.cfg.Logf("history: a %s chunk of %s dropped: %s (drops of invalid chunks are logged at most once a minute)", kind, k, why)
	}
}

// put queues the payload of a LOG or SAMPLE frame of k.
func (h *historySink) put(k histKey, kind string, payload []byte) {
	if !h.enqueue(histJob{k: k, kind: kind, payload: payload}) {
		h.dropped(kind)
		return
	}
	if kind != historyKindLog {
		return
	}
	h.mu.Lock()
	if _, ok := h.open[k]; !ok {
		h.open[k] = h.due(time.Now())
	}
	h.mu.Unlock()
}

// due is when an attempt merged (or first written) at now is due for its
// periodic merge: after mergeEvery, and up to a tenth of it later, so that
// attempts that started together are not merged together.
func (h *historySink) due(now time.Time) time.Time {
	return now.Add(h.mergeEvery + time.Duration(rand.Int64N(int64(h.mergeEvery)/10+1)))
}

// endMerge queues the merge of k, whose attempt has ended for good, behind
// the chunks of k queued so far, and forgets k. It reports whether the
// merge is behind them: false when k's shard is full, and the merge is
// queued at once, possibly ahead of some of them.
func (h *historySink) endMerge(k histKey) bool {
	h.mu.Lock()
	delete(h.open, k)
	h.mu.Unlock()
	if !h.enqueue(histJob{k: k, barrier: true}) {
		h.queueMerge(mergeJob{k: k})
		return false
	}
	return true
}

// queueMerge queues m on the merge pool, unless the same merge is queued
// and not started.
func (h *historySink) queueMerge(m mergeJob) {
	if h.closed.Load() {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pending[m.k] {
		return
	}
	select {
	case h.merges <- m:
		h.pending[m.k] = true
	default:
		h.srv.cfg.Logf("history: merge of the logs of %s not queued (queue full); its chunks stay", m.k)
	}
}

func (h *historySink) mergeLoop() {
	defer h.mergers.Done()
	for {
		select {
		case <-h.ctx.Done():
			return
		case m := <-h.merges:
			h.mu.Lock()
			delete(h.pending, m.k) // a merge asked for from now on is queued again
			h.mu.Unlock()
			if m.k.node == "" {
				h.mergeRun(m)
			} else {
				h.mergeAttempt(m.k)
			}
		}
	}
}

// attemptStarted is told of an accepted HELLO of k: the older attempts of
// its node and slot have ended for good (a parallel node's replicas are
// numbered per slot: Hello of attempt a in slot n supersedes slot n's
// older attempts only). Those this process wrote chunks for are merged,
// and so is the previous attempt in any case (written by another
// coordinator, or before a restart).
func (h *historySink) attemptStarted(k histKey) {
	var older []histKey
	h.mu.Lock()
	for o := range h.open {
		if o.ns == k.ns && o.uid == k.uid && o.node == k.node && o.slot == k.slot && o.attempt < k.attempt {
			older = append(older, o)
		}
	}
	h.mu.Unlock()
	if prev := (histKey{k.ns, k.uid, k.node, k.attempt - 1, k.slot}); prev.attempt >= 1 && !slices.Contains(older, prev) {
		older = append(older, prev)
	}
	for _, o := range older {
		h.endMerge(o)
	}
}

// releaseRun is told that the run ns/uid this process owns was released
// with its end: every attempt of it is merged, those this process wrote
// chunks for behind their chunks, the others found in the store (and so
// is an attempt whose merge could not be put behind its chunks: the
// run's merge, queued later, queues it again unless it is still waiting).
func (h *historySink) releaseRun(ns, uid string) {
	var keys []histKey
	h.mu.Lock()
	for k := range h.open {
		if k.ns == ns && k.uid == uid {
			keys = append(keys, k)
		}
	}
	h.mu.Unlock()
	skip := map[histKey]bool{}
	for _, k := range keys {
		if h.endMerge(k) {
			skip[k] = true
		}
	}
	h.queueMerge(mergeJob{k: histKey{ns: ns, uid: uid}, skip: skip})
}

// tick looks historyTicks times per mergeEvery for the open attempts due
// for their periodic merge: those of runs this process still holds are
// merged (not behind their chunks: the attempt goes on, and a chunk the
// merge misses waits for the next) and due again a mergeEvery later;
// those of runs it no longer holds (another replica owns them now) are
// forgotten.
func (h *historySink) tick() {
	defer h.ticker.Done()
	t := time.NewTicker(max(h.mergeEvery/historyTicks, time.Millisecond))
	defer t.Stop()
	for {
		select {
		case <-h.stopTick:
			return
		case <-t.C:
		}
		now := time.Now()
		var due []histKey
		h.mu.Lock()
		for k, at := range h.open {
			if !now.Before(at) {
				due = append(due, k)
			}
		}
		h.mu.Unlock()
		for _, k := range due {
			held := h.srv.lookupRun(k.ns, k.uid) != nil
			h.mu.Lock()
			_, open := h.open[k]
			switch {
			case open && !held:
				delete(h.open, k)
			case open:
				h.open[k] = h.due(now)
			}
			h.mu.Unlock()
			if open && held {
				h.queueMerge(mergeJob{k: k})
			}
		}
	}
}

func (h *historySink) do(j histJob) {
	defer h.queued.Add(-int64(len(j.payload)))
	k, logf := j.k, h.srv.cfg.Logf
	if j.barrier {
		h.queueMerge(mergeJob{k: k})
		return
	}
	write := h.decode(j)
	if write == nil {
		return
	}
	if err := h.retry(write); err != nil {
		h.dropped(j.kind)
		logf("history: %s chunk of %s dropped: %v", j.kind, k, err)
	}
}

// decode decodes j's payload and returns the write of its chunk; nil when
// it is dropped (invalid) or empty.
func (h *historySink) decode(j histJob) func(ctx context.Context) error {
	k := j.k
	typ := wire.TLog
	if j.kind == historyKindSample {
		typ = wire.TSample
	}
	m, err := wire.Decode(wire.Frame{Type: typ, Payload: j.payload})
	if err != nil {
		h.refuse(k, j.kind, err.Error())
		return nil
	}
	switch b := m.(type) {
	case *wire.LogBatch:
		switch {
		case len(b.Lines) == 0:
			return nil
		case len(b.Lines) > maxHistoryLines:
			h.refuse(k, j.kind, fmt.Sprintf("%d lines; at most %d", len(b.Lines), maxHistoryLines))
			return nil
		case !increasing(b.Lines, func(l history.LogLine) int64 { return l.Seq }):
			h.refuse(k, j.kind, "lines not numbered in increasing order from 1")
			return nil
		}
		lines := b.Lines
		for i := range lines {
			lines[i].Node, lines[i].Attempt, lines[i].Slot = k.node, k.attempt, k.slot
		}
		return func(ctx context.Context) error {
			return h.w.PutLogChunk(ctx, k.ns, k.uid, k.node, k.attempt, k.slot, lines)
		}
	case *wire.SampleBatch:
		switch {
		case len(b.Samples) == 0:
			return nil
		case len(b.Samples) > maxHistorySamples:
			h.refuse(k, j.kind, fmt.Sprintf("%d samples; at most %d", len(b.Samples), maxHistorySamples))
			return nil
		case !increasing(b.Samples, func(x history.Sample) int64 { return x.Seq }):
			h.refuse(k, j.kind, "samples not numbered in increasing order from 1")
			return nil
		}
		for i := range b.Samples {
			if s := &b.Samples[i]; len(s.GPUs) > history.MaxGPUs {
				s.GPUs = s.GPUs[:history.MaxGPUs]
			}
		}
		return func(ctx context.Context) error {
			return h.w.PutSamples(ctx, k.ns, k.uid, k.node, k.attempt, k.slot, b.Samples)
		}
	}
	return nil
}

// retry calls f, and again up to historyRetries times while it fails,
// waiting backoff, then twice as long each time; an invalid chunk is not
// tried again.
func (h *historySink) retry(f func(ctx context.Context) error) error {
	for i := 0; ; i++ {
		ctx, cancel := context.WithTimeout(h.ctx, historyTryTimeout)
		err := f(ctx)
		cancel()
		if err == nil || errors.Is(err, history.ErrInvalid) || i == historyRetries {
			return err
		}
		if sleepCtx(h.ctx, h.backoff<<i) != nil {
			return err
		}
	}
}

// mergeAttempt merges k's log chunks and queues the deletion of those
// merged.
func (h *historySink) mergeAttempt(k histKey) {
	ctx, cancel := context.WithTimeout(h.ctx, historyMergeTimeout)
	defer cancel()
	c := h.srv.cfg
	if c.historyMergeHook != nil {
		c.historyMergeHook(ctx)
	}
	merged, err := history.MergeLogs(ctx, c.Store, c.Prefix, k.ns, k.uid, k.node, k.attempt, k.slot)
	if err != nil {
		c.Logf("history: merging the logs of %s: %v", k, err)
	}
	if len(merged) == 0 {
		return
	}
	h.srv.deleter.enqueueThen(reasonHistory, merged, func(err error) {
		if err != nil {
			c.Logf("history: deleting %d merged log chunks of %s: %v", len(merged), k, err)
		}
	})
}

// mergeRun queues the merge of every attempt and slot of the run m.k that
// has logs, but those in m.skip.
func (h *historySink) mergeRun(m mergeJob) {
	c := h.srv.cfg
	attempts, err := history.LogAttempts(h.ctx, c.Store, c.Prefix, m.k.ns, m.k.uid)
	if err != nil {
		c.Logf("history: listing the logs of %s to merge them: %v", m.k, err)
		return
	}
	for _, a := range attempts {
		if k := (histKey{m.k.ns, m.k.uid, a.Node, a.Attempt, a.Slot}); !m.skip[k] {
			h.queueMerge(mergeJob{k: k})
		}
	}
}

// histKey is the attempt and slot the session's history is filed under.
func (s *session) histKey() histKey {
	slot := history.PlainSlot
	if s.rep != nil {
		slot = strconv.Itoa(s.id.Slot)
	}
	return histKey{ns: s.id.Namespace, uid: s.id.RunUID, node: s.id.Node, attempt: int32(s.id.Attempt), slot: slot}
}

// onHistory hands a LOG or SAMPLE frame of the session to the sink,
// undecoded; it never fails the session. A frame too large, whose skipped bytes
// were not kept, is counted here; the sink's writer decodes the rest.
func (s *session) onHistory(f wire.Frame, skipped int) {
	h := s.srv.hist
	kind := historyKindLog
	if f.Type == wire.TSample {
		kind = historyKindSample
	}
	k := s.histKey()
	switch {
	case skipped > 0:
		h.refuse(k, kind, fmt.Sprintf("%d bytes; at most %d", skipped, maxHistoryFrame))
	case s.id.Attempt > math.MaxInt32:
		h.refuse(k, kind, "attempt out of range")
	default:
		h.put(k, kind, f.Payload)
	}
}

// increasing reports whether the Seq of items increases strictly from at
// least 1.
func increasing[T any](items []T, seq func(T) int64) bool {
	var last int64
	for _, it := range items {
		q := seq(it)
		if q <= last {
			return false
		}
		last = q
	}
	return true
}

// nodeDoneLocked reports whether node n is complete: every output sealed
// or, for a node without outputs, its consumer finished. A closed log
// (nil) is not sealed. The caller holds runState.mu.
func nodeDoneLocked(n *nodeState) bool {
	if len(n.outputs) == 0 {
		return n.cons != nil && n.cons.finished
	}
	for _, st := range n.outputs {
		if st.log == nil {
			return false
		}
		if sealed, _ := st.log.Sealed(); !sealed {
			return false
		}
	}
	return true
}
