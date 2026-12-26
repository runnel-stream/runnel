package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// Store reads per segment (design done criterion 7 and section 6),
// measured with
//
//	RUNNEL_MEASURE_CACHE=1 RUNNEL_TEST_S3_ENDPOINT=... go test ./test/e2e/ \
//	    -run '^TestCacheMeasure$' -count=3 -v -timeout 60m
//
// RUNNEL_MEASURE_SCALE scales every size (a number or a fraction such as
// 1/16); at 1/16 the test runs in seconds. Each case runs on its own
// cluster, whose bucket and every object in it are deleted when the case
// ends, failed or not.
var (
	envMeasureCache = names.EnvPrefix + "MEASURE_CACHE" // "1" runs TestCacheMeasure
	envMeasureScale = names.EnvPrefix + "MEASURE_SCALE" // scales its sizes; default 1
)

const (
	// measureSegment is the coordinator's segment size in the cases, small
	// so that the sizes below are many segments.
	measureSegment = 1 << 20
	// The sizes of the cases at scale 1: how far the consumer of (a) lags,
	// what the replay node of (b) replays, the input of the parallel node
	// of (c), the stream of (d) and how far apart its two readers are.
	lagBytes      = 1 << 30
	replayBytes   = 2 << 30
	parallelBytes = 1 << 30
	twoBytes      = 1 << 30
	twoApart      = 512 << 20
	// The parallel node of (c).
	measureReplicas = 8
	measureBatch    = 64 << 10
	// The two readers of (d) are paced: gen writes lines of pacedLine
	// bytes and each reader sleeps pacedSleep after each line, so that one
	// 256 KiB delivery chunk (4 lines, 16 ms) takes longer than a GET of
	// one segment. Their chunks of one segment are then spread out in
	// time, and the other reader's fetches come between them.
	pacedLine  = 64 << 10
	pacedSleep = "4ms"

	// maxGetsPerRead is design done criterion 7's bound: store reads per
	// object read, in every case.
	maxGetsPerRead = 1.2
	// maxSentPerInput bounds the bytes sent to the replicas of (c) per
	// byte of their input.
	maxSentPerInput = 2.0
	// defaultCacheBytes is the coordinator's default --segment-cache-bytes.
	defaultCacheBytes = 256 << 20

	// What a case's denominator counts.
	unitSegment = "segment" // segments of an ordinary stream
	unitObject  = "object"  // release records and parts of a parallel node's output

	// streamDelivered counts the bytes sent to a consumer's shim, labelled
	// with the consumer node (Prometheus name of coord's
	// runnel_stream_delivered).
	streamDelivered = names.Product + "_stream_delivered_bytes_total"
	labelConsumer   = "consumer"

	// The layout of a parallel node's part objects, as internal/batch
	// writes them (checked against batch.PartKey):
	// …/batches/out/<start>/<execution>/<port>/<seq>.part.
	batchOutDir  = "out/"
	batchPartExt = ".part"
)

// noLagLimit is a lag limit no case reaches: a held consumer must not
// throttle its producer.
var noLagLimit uint64 = 1 << 62

// caseResult is a measured phase of a case: the store requests the
// coordinator made in it, what the measured reader read and how much was
// delivered to it.
type caseResult struct {
	Name  string
	Unit  string // unitSegment or unitObject: what Count counts
	Count uint64 // the objects the reader had to read; never 0
	Gets  uint64
	Heads uint64
	Bytes uint64 // delivered to the measured reader (for c: the input stream's length)
	// Sent is, for c, the bytes the coordinator sent to the replicas for
	// that input (more than Bytes when leases are sent input past their
	// batch's end).
	Sent uint64
	// Seconds is the phase's length.
	Seconds float64
	// Then are the case's later measured phases (b-downstream,
	// c-downstream), in order.
	Then []caseResult
}

// GetsPerRead is the figure criterion 7 bounds: store GETs per object the
// reader had to read.
func (r caseResult) GetsPerRead() float64 { return float64(r.Gets) / float64(r.Count) }

// MiBPerSecond is the measured reader's throughput.
func (r caseResult) MiBPerSecond() float64 {
	if r.Seconds == 0 {
		return 0
	}
	return float64(r.Bytes) / (1 << 20) / r.Seconds
}

// storeSnapshot is coordinator 0's store request counts at an instant.
type storeSnapshot struct {
	at  time.Time
	req map[string]uint64
}

func snapshot(c *harness.Cluster) storeSnapshot {
	return storeSnapshot{at: time.Now(), req: c.StoreRequests(0)}
}

// phase is the result of the requests between from and to, for a reader
// that had count objects of unit to read and was delivered bytes.
func phase(t *testing.T, name, unit string, count uint64, from, to storeSnapshot, delivered uint64) caseResult {
	t.Helper()
	require.NotZero(t, count, "case %s: no %ss to read", name, unit)
	return caseResult{Name: name, Unit: unit, Count: count, Bytes: delivered, Seconds: to.at.Sub(from.at).Seconds(),
		Gets:  to.req[objstore.OpGet] - from.req[objstore.OpGet],
		Heads: to.req[objstore.OpHead] - from.req[objstore.OpHead]}
}

// measurement is where a case's run puts the bounds of its measured phase
// (by default the whole run), what its reader had to read (count of unit;
// required), the bytes sent to the replicas (c only) and the results of
// later phases.
type measurement struct {
	c        *harness.Cluster
	from, to *storeSnapshot
	unit     string
	count    uint64
	sent     uint64
	then     []caseResult
}

func (m *measurement) begin() { s := snapshot(m.c); m.from = &s }
func (m *measurement) end()   { s := snapshot(m.c); m.to = &s }

var measurements sync.Map // *harness.Cluster → *measurement

// measured returns the measurement of c's case, for its run function.
func measured(c *harness.Cluster) *measurement {
	m, _ := measurements.Load(c)
	return m.(*measurement)
}

// measureCase runs a case on a fresh cluster with measureSegment segments:
// run builds the case's pipeline, marks its measured phase and its count
// (measured(c)), adds any later phases, and returns the bytes delivered to
// the measured reader in the phase. It logs the case's lines and returns
// its figures. The cluster, and with it every object the case wrote, is
// removed when t ends.
func measureCase(t *testing.T, name string, scale float64, run func(c *harness.Cluster) (deliveredBytes uint64)) caseResult {
	t.Helper()
	opts := harness.Options{Segment: stream.Options{SegmentBytes: measureSegment}}
	if scale != 1 {
		// The budget scales with the sizes, so that a quick run is as
		// much a guard as a full one; at scale 1 the coordinator's default.
		opts.SegmentCacheBytes = strconv.FormatInt(scaled(defaultCacheBytes, scale), 10)
	}
	c := harness.Start(t, opts)
	m := &measurement{c: c, unit: unitSegment}
	measurements.Store(c, m)
	defer measurements.Delete(c)
	from := snapshot(c)
	delivered := run(c)
	to := snapshot(c)
	if m.from != nil {
		from = *m.from
	}
	if m.to != nil {
		to = *m.to
	}
	res := phase(t, name, m.unit, m.count, from, to, delivered)
	res.Sent, res.Then = m.sent, m.then
	for _, r := range append([]caseResult{res}, res.Then...) {
		logCase(t, r)
	}
	for _, r := range append([]caseResult{res}, res.Then...) {
		require.LessOrEqual(t, r.GetsPerRead(), maxGetsPerRead, "case %s: store GETs per %s read", r.Name, r.Unit)
	}
	return res
}

func logCase(t *testing.T, r caseResult) {
	t.Helper()
	t.Logf("case=%s %ss=%d gets=%d gets_per_%s=%.3f seconds=%.1f mib_per_s=%.1f",
		r.Name, r.Unit, r.Count, r.Gets, r.Unit, r.GetsPerRead(), r.Seconds, r.MiBPerSecond())
	if r.Sent != 0 {
		t.Logf("case=%s heads=%d bytes=%d sent_bytes=%d", r.Name, r.Heads, r.Bytes, r.Sent)
		return
	}
	t.Logf("case=%s heads=%d bytes=%d", r.Name, r.Heads, r.Bytes)
}

// measureScale reads $RUNNEL_MEASURE_SCALE.
func measureScale(t *testing.T) float64 {
	t.Helper()
	s := os.Getenv(envMeasureScale)
	if s == "" {
		return 1
	}
	num, den, frac := strings.Cut(s, "/")
	v, err := strconv.ParseFloat(num, 64)
	require.NoError(t, err, envMeasureScale)
	if frac {
		d, err := strconv.ParseFloat(den, 64)
		require.NoError(t, err, envMeasureScale)
		v /= d
	}
	require.Positive(t, v, envMeasureScale)
	return v
}

// scaled is n bytes times scale, in whole segments, at least one.
func scaled(n int64, scale float64) int64 {
	return max(int64(float64(n)*scale)/measureSegment, 1) * measureSegment
}

// TestCacheMeasure measures the coordinator's store reads per object read
// in the cases of design done criterion 7, and in the case section 6
// opens with (two readers of one stream), and asserts criterion 7's bound
// on every one of them.
func TestCacheMeasure(t *testing.T) {
	if os.Getenv(envMeasureCache) != "1" {
		t.Skipf("set %s=1 to measure", envMeasureCache)
	}
	scale := measureScale(t)
	t.Logf("scale %g, segments of %d bytes", scale, measureSegment)
	t.Run("a", func(t *testing.T) { measureCase(t, "a", scale, measureLagging(t, scaled(lagBytes, scale))) })
	t.Run("b", func(t *testing.T) { measureCase(t, "b", scale, measureReplay(t, scaled(replayBytes, scale))) })
	t.Run("c", func(t *testing.T) { measureCase(t, "c", scale, measureParallel(t, scaled(parallelBytes, scale))) })
	t.Run("c-downstream", func(t *testing.T) {
		measureCase(t, "c-downstream", scale, measureParallelDownstream(t, scaled(parallelBytes, scale)))
	})
	t.Run("d", func(t *testing.T) {
		measureCase(t, "d", scale, measureTwoReaders(t, scaled(twoBytes, scale), scaled(twoApart, scale)))
	})
}

// heldCmd runs cmd once the file gate exists. Until then the process reads
// nothing: its shim takes what fits in its window and the rest of the
// input waits in the store.
func heldCmd(gate string, cmd ...string) []string {
	return append([]string{"sh", "-c", `while [ ! -e "$0" ]; do sleep 0.05; done; exec "$@"`, gate}, cmd...)
}

// onceCmd runs cmd; the first time it succeeds the process then creates
// marker and waits to be killed, later attempts exit with cmd. So the
// first attempt never ends on its own, and its output is never sealed.
func onceCmd(marker string, cmd ...string) []string {
	return append([]string{"sh", "-c",
		`"$@" || exit; [ -e "$0" ] && exit 0; : > "$0"; exec sleep 3600`, marker}, cmd...)
}

// heldSink is a loader without outputs reading from's output, held by
// gate, whose lag never throttles from.
func heldSink(c *harness.Cluster, id, from, gate string) harness.Node {
	return harness.Node{ID: id, Cmd: heldCmd(gate, c.Prog("ctl"), "discard"), NoOutputs: true,
		Input: &coord.EdgeRef{Node: from, Port: "output", LagLimit: &noLagLimit}}
}

// pacedSink is heldSink sleeping pacedSleep after each line.
func pacedSink(c *harness.Cluster, id, from, gate string) harness.Node {
	n := heldSink(c, id, from, gate)
	n.Cmd = append(n.Cmd, "sleep-per-line="+pacedSleep)
	return n
}

func touch(t *testing.T, path string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, nil, 0o600))
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// deliveredTo is how many bytes coordinator 0 has sent to consumer's
// shims.
func deliveredTo(t *testing.T, c *harness.Cluster, consumer string) uint64 {
	t.Helper()
	v, err := harness.ScrapeSum(c.Scrape(0), streamDelivered, map[string]string{labelConsumer: consumer})
	require.NoError(t, err)
	return uint64(v)
}

// coordinatorDone reports whether the coordinator says node is done: for a
// parallel node, every batch released and every port sealed.
func coordinatorDone(r *harness.Run, node string) bool {
	st, found, err := r.Status(node)
	return err == nil && found && st.Done
}

// measureLagging is case (a): a consumer held until its producer has
// written size bytes, then released: it reads size bytes behind. Its
// segments are the bytes delivered in the phase / measureSegment.
func measureLagging(t *testing.T, size int64) func(c *harness.Cluster) uint64 {
	return func(c *harness.Cluster) uint64 {
		gate := filepath.Join(t.TempDir(), "release")
		r := c.Run([]harness.Node{{ID: "gen", Cmd: genCmd(c, size, 71)}, heldSink(c, "sink", "gen", gate)})
		waitFor(t, waitTimeout(size), "gen to write its output", func() bool { return r.NodeDone("gen") })
		m := measured(c)
		before := deliveredTo(t, c, "sink")
		m.begin()
		touch(t, gate)
		require.NoError(t, r.Wait(waitTimeout(size)))
		m.end()
		delivered := deliveredTo(t, c, "sink") - before
		m.count = delivered / measureSegment
		return delivered
	}
}

// measureReplay is case (b): mid, a replay node copying gen's output, is
// killed after it has written size bytes; its replacement reads its input
// again from offset 0, size bytes, and verifies what it regenerates against
// the stored segments by their checksums (the coordinator sends segment
// references; nothing is read back for that). The reader measured is mid's
// input. Then a consumer of mid held until then reads mid's output, size
// bytes behind: phase b-downstream.
func measureReplay(t *testing.T, size int64) func(c *harness.Cluster) uint64 {
	return func(c *harness.Cluster) uint64 {
		dir := t.TempDir()
		gate, marker := filepath.Join(dir, "release"), filepath.Join(dir, "copied")
		r := c.Run([]harness.Node{
			{ID: "gen", Cmd: genCmd(c, size, 72)},
			{ID: "mid", Cmd: onceCmd(marker, "cat"), Input: edge("gen")},
			heldSink(c, "sink", "mid", gate),
		})
		waitFor(t, waitTimeout(size), "mid to write its whole output", func() bool {
			return exists(marker) && released(r, "mid", "output") == uint64(size)
		})
		m := measured(c)
		before := deliveredTo(t, c, "mid")
		m.begin()
		require.True(t, r.Kill("mid"), "mid's first attempt runs")
		waitFor(t, waitTimeout(size), "mid's replacement to replay", func() bool { return r.NodeDone("mid") })
		m.end()
		replayed := deliveredTo(t, c, "mid") - before
		m.count = replayed / measureSegment
		require.Equal(t, 2, r.Attempts("mid"))

		from, held := snapshot(c), deliveredTo(t, c, "sink")
		touch(t, gate)
		require.NoError(t, r.Wait(waitTimeout(size)))
		read := deliveredTo(t, c, "sink") - held
		m.then = append(m.then, phase(t, "b-downstream", unitSegment, read/measureSegment, from, snapshot(c), read))
		return replayed
	}
}

// parallelNodes is the pipeline of (c): par, a parallel node with
// measureReplicas replicas and measureBatch batches, copies gen's size
// bytes; then any nodes given.
func parallelNodes(c *harness.Cluster, size int64, more ...harness.Node) []harness.Node {
	return append([]harness.Node{
		{ID: "gen", Cmd: genCmd(c, size, 73)},
		{ID: "par", Cmd: []string{"cat"}, Input: edge("gen"), Replicas: measureReplicas,
			Parallel: &coord.ParallelSpec{MaxReplicas: measureReplicas, BatchBytes: measureBatch, Process: names.ProcessBatch}},
	}, more...)
}

// measureParallel is case (c): the replicas of par reading gen's stream,
// from the start until the coordinator says par is done, per segment of
// gen's stream (size / measureSegment: scaled sizes are whole segments).
// Nothing reads par's output in this run, so every GET of the phase is a
// read of par's input (or of the run's own start).
func measureParallel(t *testing.T, size int64) func(c *harness.Cluster) uint64 {
	return func(c *harness.Cluster) uint64 {
		r := c.Run(parallelNodes(c, size))
		waitFor(t, waitTimeout(size), "par to release its whole output", func() bool { return coordinatorDone(r, "par") })
		m := measured(c)
		m.end()
		m.count = uint64(size) / measureSegment
		// What the replicas were sent for the input; the phase's
		// throughput is that of the stream.
		m.sent = deliveredTo(t, c, "par")
		// A lease is credited its batch plus what finishes the record
		// straddling its end (the shim's batchSlack, doubling while the
		// record goes on), not a whole stdin buffer.
		require.Less(t, m.sent, uint64(maxSentPerInput*float64(size)), "bytes sent to the replicas for the input")
		require.NoError(t, r.Wait(waitTimeout(size)))
		return uint64(size)
	}
}

// measureParallelDownstream is case c-downstream, on a cluster of its own:
// the pipeline of (c) with sink, held until par is done, reading par's
// output. Measured: from sink's release to the end of the run, per object
// it reads in the phase (each release record and each part, less those
// its shim took into its window while held, read before the phase).
func measureParallelDownstream(t *testing.T, size int64) func(c *harness.Cluster) uint64 {
	return func(c *harness.Cluster) uint64 {
		gate := filepath.Join(t.TempDir(), "release")
		r := c.Run(parallelNodes(c, size, heldSink(c, "sink", "par", gate)))
		waitFor(t, waitTimeout(size), "par to release its whole output", func() bool { return coordinatorDone(r, "par") })
		m := measured(c)
		m.unit = unitObject
		held := deliveredTo(t, c, "sink")
		records, parts, before := releasedObjects(t, c, r, "par", "output", held)
		m.count = records + parts - before
		t.Logf("case=c-downstream sink took %d bytes (%d objects) before its release; records=%d parts=%d", held, before, records, parts)
		m.begin()
		touch(t, gate)
		require.NoError(t, r.Wait(waitTimeout(size)))
		m.end()
		return deliveredTo(t, c, "sink") - held
	}
}

// measureTwoReaders is case (d): two paced consumers of one stream at
// different places (see pacedLine). gen writes size bytes with both held;
// s1 is released, and once it has been delivered apart bytes s2 is
// released too. Measured: the phase in which both read, from s2's release
// until s1 is done, per segment either of them was delivered (bytes
// delivered to both / measureSegment).
func measureTwoReaders(t *testing.T, size, apart int64) func(c *harness.Cluster) uint64 {
	return func(c *harness.Cluster) uint64 {
		dir := t.TempDir()
		gate1, gate2 := filepath.Join(dir, "release1"), filepath.Join(dir, "release2")
		r := c.Run([]harness.Node{
			{ID: "gen", Cmd: genCmd(c, size, 74, "-line", strconv.Itoa(pacedLine))},
			pacedSink(c, "s1", "gen", gate1),
			pacedSink(c, "s2", "gen", gate2),
		})
		waitFor(t, waitTimeout(size), "gen to write its output", func() bool { return r.NodeDone("gen") })
		ahead := deliveredTo(t, c, "s2") // what s2's shim took before its process reads
		touch(t, gate1)
		waitFor(t, waitTimeout(size), fmt.Sprintf("s1 to be %d bytes ahead of s2", apart), func() bool {
			return deliveredTo(t, c, "s1") >= ahead+uint64(apart)
		})
		m := measured(c)
		before := deliveredTo(t, c, "s1") + deliveredTo(t, c, "s2")
		m.begin()
		touch(t, gate2)
		waitFor(t, waitTimeout(size), "s1 to finish", func() bool { return r.NodeDone("s1") })
		m.end()
		delivered := deliveredTo(t, c, "s1") + deliveredTo(t, c, "s2") - before
		m.count = delivered / measureSegment
		require.NoError(t, r.Wait(waitTimeout(size)))
		return delivered
	}
}

// releasedObjects counts the objects a reader of node's port output reads,
// and how many of them a reader that has read [0, held) has read already:
// its release records, and the parts of the winning executions, from the
// part objects; where more than one execution of a batch left parts, from
// the batch's commit record.
func releasedObjects(t *testing.T, c *harness.Cluster, r *harness.Run, node, port string, held uint64) (records, parts, before uint64) {
	t.Helper()
	ctx := context.Background()
	k := r.BatchKey(node)
	recs, err := c.Store().List(ctx, batch.ReleasedPrefix(k, port))
	require.NoError(t, err)
	var touched []uint64 // input starts of the records a reader of [0, held) reads
	for _, o := range recs {
		outStart, in, ok := batch.ParseReleaseKey(strings.TrimPrefix(o.Key, batch.ReleasedPrefix(k, port)))
		require.True(t, ok, "unexpected object %s among the release records", o.Key)
		records++
		if outStart < held {
			touched = append(touched, in)
		}
	}

	out := r.BatchesPrefix(node) + batchOutDir
	execs := map[uint64]map[string]uint64{} // batch start → execution → parts
	for _, key := range c.BatchObjects(r, node) {
		rest, ok := strings.CutPrefix(key, out)
		if !ok {
			continue
		}
		f := strings.Split(rest, "/") // <start>/<execution>/<port>/<seq>.part
		if len(f) != 4 || f[2] != port {
			continue
		}
		seq, isPart := strings.CutSuffix(f[3], batchPartExt)
		start, err := strconv.ParseUint(f[0], 10, 64)
		require.NoError(t, err, key)
		e, ok := batch.ParseExecution(f[1])
		require.True(t, ok, key)
		n, err := strconv.Atoi(seq)
		require.True(t, isPart && err == nil, key)
		require.Equal(t, batch.PartKey(k, start, e, port, n), key, "the part layout this test parses")
		if execs[start] == nil {
			execs[start] = map[string]uint64{}
		}
		execs[start][f[1]]++
	}
	partsOf := map[uint64]uint64{}
	for start, byExec := range execs {
		if len(byExec) == 1 {
			for _, n := range byExec {
				partsOf[start] = n
			}
		} else {
			commit, err := batch.LoadCommit(ctx, c.Store(), k, start)
			require.NoError(t, err)
			require.NotNil(t, commit, "batch %d has parts of several executions and no commit", start)
			partsOf[start] = uint64(len(commit.Ports[port].Parts))
		}
		parts += partsOf[start]
	}
	// Read before the phase: each record a reader of [0, held) read, and its
	// parts (all of them: a batch of the measured case has one part).
	for _, in := range touched {
		before += 1 + partsOf[in]
	}
	return records, parts, before
}

// The memory test's sizes: streams through one coordinator, and the bytes
// of each; the coordinator's --memory-limit, and how far above it its
// resident memory may go (what the Go runtime does not count against its
// limit: stacks, fragmentation, the binary).
const (
	memoryStreams     = 32
	memoryStreamBytes = 64 << 20
	memoryLimit       = "2Gi"
	memoryLimitBytes  = 2 << 30
	memoryAbovePct    = 10
)

// TestCoordinatorMemoryWithCache runs memoryStreams streams of
// memoryStreamBytes each through one coordinator with the default cache
// budget and segment size, half of them read by a consumer that keeps up
// and half by one that starts once its producer is done (so that it reads
// through the cache and the store): once with --memory-limit memoryLimit,
// asserting that the run completes with the coordinator's peak resident
// memory under the limit plus memoryAbovePct percent, and once without a limit,
// whose peak is logged for the measurements page. It runs with
// TestCacheMeasure (RUNNEL_MEASURE_CACHE=1), not in the ordinary suite: it
// writes 2 × 2 GiB.
func TestCoordinatorMemoryWithCache(t *testing.T) {
	if os.Getenv(envMeasureCache) != "1" {
		t.Skipf("set %s=1 to measure (writes 4 GiB)", envMeasureCache)
	}
	var off uint64
	t.Run("no-limit", func(t *testing.T) { off = memoryRun(t, "") })
	t.Run("limit", func(t *testing.T) {
		peak := memoryRun(t, memoryLimit)
		bound := uint64(memoryLimitBytes) * (100 + memoryAbovePct) / 100
		require.Less(t, peak, bound, "peak resident memory with --memory-limit %s", memoryLimit)
	})
	t.Logf("coordinator peak resident memory: %d MiB without a limit, see the limit run above", off>>20)
}

// memoryRun runs the memory test's pipeline on a cluster of its own whose
// coordinator has --memory-limit limit ("" for none), and returns the
// coordinator's peak resident memory, sampled every 50 ms.
func memoryRun(t *testing.T, limit string) uint64 {
	c := harness.Start(t, harness.Options{MemoryLimit: limit})
	gate := filepath.Join(t.TempDir(), "release")
	var nodes []harness.Node
	for i := range memoryStreams {
		src, sink := fmt.Sprintf("gen%d", i), fmt.Sprintf("sink%d", i)
		nodes = append(nodes, harness.Node{ID: src, Cmd: genCmd(c, memoryStreamBytes, 100+i)})
		if i%2 == 0 {
			nodes = append(nodes, heldSink(c, sink, src, gate))
		} else {
			nodes = append(nodes, harness.Node{ID: sink, Cmd: []string{c.Prog("ctl"), "discard"}, NoOutputs: true,
				Input: &coord.EdgeRef{Node: src, Port: "output", LagLimit: &noLagLimit}})
		}
	}
	pid := c.CoordinatorPID()
	var peak atomic.Uint64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			if rss, err := harness.RSS(pid); err == nil && rss > peak.Load() {
				peak.Store(rss)
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	r := c.Run(nodes)
	size := int64(memoryStreams * memoryStreamBytes)
	waitFor(t, waitTimeout(size), "every producer to finish", func() bool {
		for i := range memoryStreams {
			if !r.NodeDone(fmt.Sprintf("gen%d", i)) {
				return false
			}
		}
		return true
	})
	touch(t, gate)
	require.NoError(t, r.Wait(waitTimeout(size)))
	close(stop)
	<-sampled
	require.NotZero(t, peak.Load())
	t.Logf("coordinator resident memory with --memory-limit %q: peak %d MiB (%d streams of %d MiB)",
		limit, peak.Load()>>20, memoryStreams, memoryStreamBytes>>20)
	return peak.Load()
}
