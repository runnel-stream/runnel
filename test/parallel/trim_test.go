package parallel

import (
	"context"
	"crypto/sha256"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/harness"
)

// The trimmed parallel run (Task 10, design B3 and done criterion 6): gen
// (replay) → copy (ctl, checkpoint: the checkpointing source of par) → par
// (tr as a parallel node, 4 replicas, 64 KiB batches) → sink (ctl,
// checkpoint, a copier whose output is the run's result), with a 4 MiB lag
// limit on both of par's edges and trimConsumed.
const (
	ptSeed     = 83
	ptBatch    = 64 << 10
	ptLag      = 4 << 20
	ptSegment  = 256 << 10
	ptCkpt     = 640 // lines between checkpoints: 64 KiB of 100-byte lines
	ptInterval = 200 * time.Millisecond
	ptSettle   = time.Second
	ptGrace    = 2 * time.Second // the batch lease grace
	// ptMargin is what a trimmed stream or par's records may hold beyond
	// the lag limit and what flowed in ptWindow: a checkpoint interval of
	// the producer and of the consumer each, the segments (parts) the trim
	// point rounds down by and that are partly written, the batches the
	// four replicas hold and their losers' parts, and the newest released
	// batch, which is always kept.
	ptMargin = 2*ptCkpt*parLine + 3*ptSegment + 2*4*ptBatch + ptBatch
	// ptWindow is how long the store may go without a trim while bytes
	// flow: two trim intervals, the settle period of a coordinator that
	// has just started, and a sampling period.
	ptWindow = 2*ptInterval + ptSettle + time.Second
	// twoOwnersTrimWithin bounds the wait for a trim of par while both
	// coordinators hold the run. The replicas were killed just before, so
	// par's in-order release waits until their batches are claimed again
	// or their leases lapse (ptGrace); a trim then comes within ptWindow.
	// Twice that, as an outer timeout: what the phase checks is that par
	// is trimmed while two coordinators hold the run, not how fast.
	twoOwnersTrimWithin = 2 * (ptGrace + ptWindow)
)

// envTrimFull runs TestParallelTrim in its full form: 1 GiB and more chaos.
var envTrimFull = names.EnvPrefix + "PARALLEL_TRIM_FULL"

// ptScale is how much TestParallelTrim moves and disturbs.
type ptScale struct {
	bytes int64
	pace  time.Duration // gen is paced to last about this long
	// kills are the replica kills before the owner's restart, after it and
	// after the two-owner phase; gap is the least time between two, plus
	// up to as much again.
	kills      [3]int
	gap        time.Duration
	minSamples int
}

// ptScaleOf is the default form (an eighth of the full form's data, at a
// third of its pace, with fewer kills: about a minute, so that
// test/parallel stays well within go test's default timeout) or, with
// envTrimFull set, the full one (1 GiB).
func ptScaleOf() ptScale {
	if os.Getenv(envTrimFull) != "" {
		return ptScale{bytes: (1 << 30) / parLine * parLine, pace: 40 * time.Second, kills: [3]int{4, 2, 3},
			gap: 2 * time.Second, minSamples: 20}
	}
	return ptScale{bytes: (128 << 20) / parLine * parLine, pace: 16 * time.Second, kills: [3]int{2, 1, 1},
		gap: time.Second, minSamples: 10}
}

// ptSample is one look at the store.
type ptSample struct {
	at                    time.Time
	copyStored, parStored int64
	copyEnd               uint64 // the end of copy's stream: what entered par's input
	copyTrim, parTrim     uint64
}

// sampleTrim lists copy's port and par's node prefix.
func sampleTrim(c *harness.Cluster, r *harness.Run) (ptSample, error) {
	ctx := context.Background()
	s := ptSample{at: time.Now()}
	objs, err := c.Store().List(ctx, r.StreamPrefix("copy", "output"))
	if err != nil {
		return s, err
	}
	for _, o := range objs {
		s.copyStored += o.Size
		if at, ok := stream.ParseTrimKey(o.Key); ok {
			s.copyTrim = max(s.copyTrim, at)
		}
		if _, at, ok := stream.ParseSegmentKey(o.Key); ok {
			s.copyEnd = max(s.copyEnd, at+uint64(o.Size))
		}
	}
	prefix := stream.NodePrefix(c.Prefix(), harness.Namespace, r.Topology().RunUID, "par")
	objs, err = c.Store().List(ctx, prefix)
	if err != nil {
		return s, err
	}
	for _, o := range objs {
		s.parStored += o.Size
		if rel, ok := strings.CutPrefix(o.Key, prefix+"batches/trim/"); ok {
			if in, err := strconv.ParseUint(rel, 10, 64); err == nil {
				s.parTrim = max(s.parTrim, in)
			}
		}
	}
	return s, nil
}

// TestParallelTrim (Task 10): 128 MiB (1 GiB with envTrimFull set) flows
// through a parallel node whose
// input and records are trimmed, while replicas are killed every few
// seconds, the run's owner is restarted in the middle (it loads the
// trimmed node) and, for a few seconds, both coordinators believe they own
// the run (both trim). The bytes stored under copy's stream and under par's
// node prefix stay within the lag limit plus a margin and what flowed in
// the last ptWindow, sampled every second through the store; the sink's
// output is byte-identical to the pipe without Runnel (gen | tr), and par's
// port seals to the checksum of all of it.
func TestParallelTrim(t *testing.T) {
	sc := ptScaleOf()
	ptBytes := sc.bytes
	t.Logf("%d bytes paced over %v (set %s for the full form)", ptBytes, sc.pace, envTrimFull)
	c := harness.Start(t, harness.Options{
		Coordinators:    2,
		Segment:         stream.Options{SegmentBytes: ptSegment, SegmentAge: 100 * time.Millisecond},
		TrimInterval:    ptInterval,
		TrimSettle:      ptSettle,
		BatchLeaseGrace: ptGrace,
	})
	genArgs := append(genCmd(c, ptBytes, ptSeed), "-line", strconv.Itoa(parLine))
	want, wantCRC := pipeSums(t, genArgs, upper)
	lag := uint64(ptLag)
	ckpt := "ckpt-every=" + strconv.Itoa(ptCkpt)
	rate := strconv.FormatInt(int64(float64(ptBytes)/sc.pace.Seconds()), 10)
	// count-file has ctl flush after every line, so that each checkpoint
	// reaches the shim when it is made.
	dir := t.TempDir()
	nodes := []harness.Node{
		{ID: "gen", Cmd: append(genArgs, "-rate", rate)},
		{ID: "copy", Cmd: []string{c.Prog("ctl"), ckpt, "count-file=" + filepath.Join(dir, "copy")},
			Mode: stream.ModeCheckpoint, Input: edge("gen")},
		{ID: "par", Cmd: upper, Input: &coord.EdgeRef{Node: "copy", Port: "output", LagLimit: &lag},
			Parallel: &coord.ParallelSpec{MaxReplicas: parMax, BatchBytes: ptBatch, Process: names.ProcessBatch},
			Replicas: parReplicas},
		{ID: "sink", Cmd: []string{c.Prog("ctl"), ckpt, "count-file=" + filepath.Join(dir, "sink")},
			Mode: stream.ModeCheckpoint, Input: &coord.EdgeRef{Node: "par", Port: "output", LagLimit: &lag}},
	}
	// Owned by coordinator 1, the shims' home being coordinator 0: so the
	// split below can make 0 believe it owns the run too.
	var r *harness.Run
	for r == nil {
		run := c.RunWith(nodes, harness.RunOptions{TrimConsumed: true})
		if c.OwnerOf(run, 0, 1) == 1 {
			r = run
			continue
		}
		run.Stop()
	}

	var (
		mu      sync.Mutex
		samples []ptSample
	)
	stop, sampled := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Second):
			}
			if s, err := sampleTrim(c, r); err == nil {
				mu.Lock()
				samples = append(samples, s)
				mu.Unlock()
			}
		}
	}()
	last := func() ptSample {
		mu.Lock()
		defer mu.Unlock()
		if len(samples) == 0 {
			return ptSample{}
		}
		return samples[len(samples)-1]
	}

	// The gate opens; both par's input and its records are trimmed.
	waitFor(t, 30*time.Second, "par's input and records trimmed", func() bool {
		s := last()
		return s.copyTrim > 0 && s.parTrim > 0
	})
	rng := chaosRNG(t)
	killReplicas := func(n int) {
		for range n {
			time.Sleep(sc.gap + time.Duration(rng.Int64N(int64(sc.gap))))
			slot := rng.IntN(parReplicas)
			if r.KillReplica("par", slot) {
				t.Logf("chaos: killed par/r%d", slot)
			}
		}
	}
	killReplicas(sc.kills[0])

	// The owner restarts and loads the trimmed node; trimming goes on.
	restartedAt := last().parTrim
	c.KillCoordinatorN(1)
	c.StartCoordinatorN(1)
	t.Logf("chaos: restarted the owner at par's trim start %d", restartedAt)
	waitFor(t, 60*time.Second, "par trimmed after the owner's restart", func() bool { return last().parTrim > restartedAt })
	killReplicas(sc.kills[1])

	// Both coordinators hold the run for a few seconds, and par is trimmed
	// meanwhile (by either: both hold it loaded and decide from the store).
	c.SetMembers(0, 0)
	time.Sleep(membersPickup)
	for slot := range 2 {
		waitFor(t, convergeTimeout, "par/r"+strconv.Itoa(slot)+" runs", func() bool { return r.KillReplica("par", slot) })
	}
	awaitHolders(t, c, r, []int{0, 1}, "both coordinators hold the run")
	split, err := sampleTrim(c, r)
	require.NoError(t, err)
	var during ptSample
	waitFor(t, twoOwnersTrimWithin, "a trim of par while both coordinators hold the run", func() bool {
		during, err = sampleTrim(c, r)
		return err == nil && during.parTrim > split.parTrim
	})
	require.Equal(t, []int{0, 1}, c.Holder(r), "both still hold the run")
	time.Sleep(2 * time.Second)
	c.SetMembers(0, 0, 1)
	awaitHolders(t, c, r, []int{1}, "after the views converge")
	t.Logf("par's trim start %d when both held the run, %d while they did, %d after", split.parTrim, during.parTrim, last().parTrim)
	killReplicas(sc.kills[2])
	require.False(t, r.NodeDone("gen"), "gen finished before the chaos ended")

	require.NoError(t, r.Wait(waitTimeout(ptBytes)))
	close(stop)
	<-sampled

	// Bounded throughout, from a second after the first trim of each on.
	var (
		maxCopy, maxPar int64
		first           time.Time
		checked         int
	)
	fixed := int64(ptLag + ptMargin)
	mu.Lock()
	for i, s := range samples {
		if s.copyTrim == 0 || s.parTrim == 0 {
			continue
		}
		if first.IsZero() {
			first = s.at
		}
		if s.at.Sub(first) <= time.Second {
			continue
		}
		j := i
		for j > 0 && s.at.Sub(samples[j].at) < ptWindow {
			j--
		}
		flowed := int64(s.copyEnd) - int64(samples[j].copyEnd)
		flowed = max(flowed, 0)
		maxCopy, maxPar = max(maxCopy, s.copyStored), max(maxPar, s.parStored)
		require.Less(t, s.copyStored, fixed+flowed, "sample %d (+%v): copy's stream holds %d, %d flowed in the last %v",
			i, s.at.Sub(first), s.copyStored, flowed, ptWindow)
		require.Less(t, s.parStored, fixed+flowed, "sample %d (+%v): par's records hold %d, %d flowed in the last %v",
			i, s.at.Sub(first), s.parStored, flowed, ptWindow)
		checked++
	}
	mu.Unlock()
	t.Logf("stored at most %d bytes under copy's stream and %d under par's records (fixed part of the bound %d) over %d samples, of %d flowed",
		maxCopy, maxPar, fixed, checked, ptBytes)
	require.GreaterOrEqual(t, checked, sc.minSamples)
	// Many times what is stored flowed (the bound above does not grow with
	// the data; the lag limit and the margin are fixed).
	require.Less(t, 4*maxPar, ptBytes)
	require.Less(t, 4*maxCopy, ptBytes)

	// The output is the pipe's, and par's port seals to its checksum.
	require.Equal(t, want, r.StreamDigest("sink", "output"), "sink")
	require.True(t, r.Sealed("par", "output"))
	k := stream.Key{Namespace: harness.Namespace, RunUID: r.Topology().RunUID, Node: "par", Port: "output"}
	body, _, err := c.Store().Get(context.Background(), stream.SealedKey(c.Prefix(), k))
	require.NoError(t, err)
	length, crc, err := stream.ParseSealedMarker(body)
	require.NoError(t, err)
	require.Equal(t, want.Len, length)
	require.Equal(t, wantCRC, crc, "par sealed with the checksum of its whole output")
	st, err := batch.Load(context.Background(), c.Store(), r.BatchKey("par"))
	require.NoError(t, err)
	require.Positive(t, st.TrimStart, "par's records are trimmed")
	t.Logf("par's records begin at batch %d of %d bytes of input; %d batches kept", st.TrimStart, ptBytes, len(st.Cuts))
}

// pipeSums runs cmds as a shell pipe and returns the digest and the
// CRC-32C of the last one's output.
func pipeSums(t *testing.T, cmds ...[]string) (harness.Digest, uint32) {
	t.Helper()
	var procs []*exec.Cmd
	var prev io.Reader
	for _, args := range cmds {
		cmd := exec.Command(args[0], args[1:]...)
		cmd.Stdin = prev
		out, err := cmd.StdoutPipe()
		require.NoError(t, err)
		prev = out
		procs = append(procs, cmd)
	}
	for _, p := range procs {
		require.NoError(t, p.Start())
	}
	h := sha256.New()
	var crc uint32
	var d harness.Digest
	buf := make([]byte, 1<<20)
	for {
		n, err := prev.Read(buf)
		h.Write(buf[:n])
		crc = wire.CRC32CUpdate(crc, buf[:n])
		d.Len += uint64(n)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}
	for _, p := range procs {
		require.NoError(t, p.Wait())
	}
	h.Sum(d.SHA256[:0])
	return d, crc
}
