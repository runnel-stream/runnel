package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/harness"
)

// The trimmed run (design B3, done criterion 6, with real processes): gen
// (replay) → copy (ctl, checkpoint, a copier) → sink (ctl, checkpoint,
// discarding), the copy→sink edge trimmable, with a small lag limit.
const (
	trimBytes    = 32 << 20
	trimFor      = 24 * time.Second // gen is paced to last about this long
	trimSeed     = 71
	trimLag      = 512 << 10
	trimSegment  = 64 << 10
	trimCkpt     = 1000 // lines between checkpoints: 64 KiB of gen's 64-byte lines
	trimInterval = 200 * time.Millisecond
	trimSettle   = time.Second
)

// trimBound is what the trimmed stream may hold: the lag limit, the
// producer's bytes past its last checkpoint and the consumer's past its
// last checkpoint (a checkpoint interval each), a segment the trim point
// rounds down by and one partly written, and what flows between two trim
// passes; doubled the last as slack for the store's and the scheduler's
// timing.
const trimBound = trimLag + 2*trimCkpt*64 + 2*trimSegment + 2*int64(trimBytes)*int64(trimInterval)/int64(trimFor)

// TestTrimmedRunWithRealProcesses (fix round 1, ruling P18): two
// coordinators, real shims checkpointing, trimConsumed, a short trim
// interval and settle period. The gate opens and the timer trims; the
// stored bytes of the trimmed stream stay bounded while many times the
// bound flows; the run's owner is killed mid-run and the other coordinator
// takes over, the producer and consumer resuming without loss; the
// finished stream is sealed with the checksum of the whole stream (equal
// to its input's), and the read API reports its full length and trim
// point and answers 410 below it.
func TestTrimmedRunWithRealProcesses(t *testing.T) {
	c := harness.Start(t, harness.Options{
		Coordinators: 2,
		Segment:      stream.Options{SegmentBytes: trimSegment, SegmentAge: 100 * time.Millisecond},
		TrimInterval: trimInterval,
		TrimSettle:   trimSettle,
	})
	lag := uint64(trimLag)
	ckpt := "ckpt-every=" + strconv.Itoa(trimCkpt)
	rate := strconv.FormatInt(int64(trimBytes/trimFor.Seconds()), 10)
	// count-file has ctl flush after every line, so that each checkpoint
	// reaches the shim when it is made, not when ctl's buffer fills (which
	// would hold the producer's release, and the consumer's confirmed
	// position, dozens of checkpoints back).
	dir := t.TempDir()
	nodes := []harness.Node{
		{ID: "gen", Cmd: genCmd(c, trimBytes, trimSeed, "-rate", rate)},
		{ID: "copy", Cmd: []string{c.Prog("ctl"), ckpt, "count-file=" + filepath.Join(dir, "copy")},
			Mode: stream.ModeCheckpoint, Input: edge("gen")},
		{ID: "sink", Cmd: []string{c.Prog("ctl"), ckpt, "discard", "count-file=" + filepath.Join(dir, "sink")},
			Mode: stream.ModeCheckpoint, NoOutputs: true,
			Input: &coord.EdgeRef{Node: "copy", Port: "output", LagLimit: &lag}},
	}
	// The run must be owned by coordinator 1, so that killing its owner
	// leaves the shims' home, coordinator 0, to take over.
	var r *harness.Run
	for r == nil {
		run := c.RunWith(nodes, harness.RunOptions{TrimConsumed: true})
		if c.OwnerOf(run, 0, 1) == 1 {
			r = run
			continue
		}
		run.Stop()
	}
	prefix := r.StreamPrefix("copy", "output")
	store := c.Store()

	// Sample the trimmed stream's stored bytes and trim point through the
	// store while the run goes on.
	type sample struct {
		at      time.Time
		stored  int64
		trimmed uint64
	}
	var (
		mu      sync.Mutex
		samples []sample
	)
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
			objs, err := store.List(context.Background(), prefix)
			if err != nil {
				continue
			}
			s := sample{at: time.Now()}
			for _, o := range objs {
				s.stored += o.Size
				if at, ok := stream.ParseTrimKey(o.Key); ok {
					s.trimmed = max(s.trimmed, at)
				}
			}
			mu.Lock()
			samples = append(samples, s)
			mu.Unlock()
		}
	}()
	trimmedTo := func() uint64 {
		mu.Lock()
		defer mu.Unlock()
		if len(samples) == 0 {
			return 0
		}
		return samples[len(samples)-1].trimmed
	}

	// The gate opens and the timer trims.
	require.Eventually(t, func() bool { return trimmedTo() > 2*uint64(trimBound) }, 30*time.Second, 50*time.Millisecond,
		"the copy's output is trimmed")
	require.False(t, r.NodeDone("gen"), "gen finished before the kill")

	// The owner dies mid-run; coordinator 0 takes over once the membership
	// says so.
	killedAt := trimmedTo()
	c.KillCoordinatorN(1)
	time.Sleep(2 * time.Second)
	handover := time.Now()
	c.SetMembersAll(0)
	// The sink's first checkpoint at the new owner (the only coordinator
	// left, so its status is the new owner's): until then, and for two trim
	// intervals after it, nothing can be trimmed.
	var firstCkpt time.Time
	require.Eventually(t, func() bool {
		st, found, err := r.Status("sink")
		if err == nil && found && !st.LastCheckpoint.IsZero() {
			firstCkpt = time.Now()
			return true
		}
		return false
	}, 60*time.Second, 20*time.Millisecond, "the sink checkpoints at the new owner")
	require.Eventually(t, func() bool { return trimmedTo() > killedAt+2*uint64(trimBound) }, 60*time.Second, 50*time.Millisecond,
		"trimming goes on at the new owner")

	require.NoError(t, r.Wait(3*time.Minute))
	close(stop)
	<-sampled
	for _, n := range []string{"gen", "copy", "sink"} {
		require.Equal(t, 1, r.Attempts(n), "%s resumed in its first attempt", n)
	}

	// Bounded while many times the bound flowed, from a second after the
	// first trim on (before it the gate was settling and the stream grew
	// freely). Each sample against the bound with its last term measured:
	// what flowed into the stream (the growth of its end) over the flow
	// window before it, plus a segment of slack for the sampling. That
	// term is what grows in bursts: gen, held back while the owner was
	// dead, catches up with its pace after the hand-over, at many times it,
	// and the copy follows within its producer window (16 MiB), which the
	// lag limit does not cut short once granted. Away from the hand-over
	// the window is two trim intervals, a trim pass's own time
	// (passAllowance) and 50 ms of sampling. Around it the
	// window is derived from the test's own events: the sink checkpoints
	// nothing at the new owner until it has reconnected (the shim's
	// reconnect backoff against the dead period decides when), so nothing
	// can be trimmed from the membership change until its first checkpoint
	// there and two trim intervals after; that span is the window of every
	// sample from the membership change until one such span after the
	// first checkpoint (the bytes held back meanwhile flow in a burst once
	// the producer reconnects, before the first trim at the new owner).
	var (
		maxStored, worst int64
		first            time.Time
		checked          int
	)
	const (
		fixed = trimLag + 2*trimCkpt*64 + 3*trimSegment
		// passAllowance is one trim pass's own store requests (its
		// listings, the checkpoint reads and the marker's PUT) on a loaded
		// machine, as test/trimchaos states it: about four times the worst
		// measured there (253-275 ms at load 8-21).
		passAllowance = time.Second
		flowWindow    = 2*trimInterval + passAllowance + 50*time.Millisecond
	)
	handoverWindow := firstCkpt.Sub(handover) + 2*trimInterval + passAllowance
	windowAt := func(at time.Time) time.Duration {
		if !at.Before(handover) && !at.After(firstCkpt.Add(handoverWindow)) {
			return handoverWindow
		}
		return flowWindow
	}
	t.Logf("hand-over: the sink's first checkpoint at the new owner %v after the membership change; window %v there, %v elsewhere",
		firstCkpt.Sub(handover), handoverWindow, flowWindow)
	mu.Lock()
	for i, s := range samples {
		if s.trimmed == 0 {
			continue
		}
		if first.IsZero() {
			first = s.at
		}
		if s.at.Sub(first) <= time.Second {
			continue
		}
		window := windowAt(s.at)
		j := i
		for j > 0 && s.at.Sub(samples[j].at) < window {
			j--
		}
		end := func(x sample) int64 { return int64(x.trimmed) + x.stored }
		flowed := max(0, end(s)-end(samples[j]))
		maxStored = max(maxStored, s.stored)
		worst = max(worst, s.stored-flowed)
		require.Less(t, s.stored, int64(fixed)+flowed, "sample %d (+%v): %d stored, %d flowed in the last %v",
			i, s.at.Sub(first), s.stored, flowed, window)
		checked++
	}
	mu.Unlock()
	t.Logf("trimmed stream: at most %d bytes stored (%d beyond what flowed in the sample's window; fixed part of the bound %d; paced bound %d) over %d samples, of %d flowed",
		maxStored, worst, fixed, trimBound, checked, trimBytes)
	require.Less(t, maxStored, int64(trimBytes/8))
	require.Greater(t, int64(trimBytes), 20*int64(trimBound), "many times the bound flows")

	// Sealed with the checksum of the whole stream: the copy's input,
	// gen's stream (replay: never trimmed), byte for byte.
	input := r.Stream("gen", "output")
	require.Len(t, input, trimBytes)
	require.True(t, r.Sealed("copy", "output"))
	k := stream.Key{Namespace: harness.Namespace, RunUID: r.Topology().RunUID, Node: "copy", Port: "output"}
	body, _, err := store.Get(context.Background(), stream.SealedKey(c.Prefix(), k))
	require.NoError(t, err)
	length, crc, err := stream.ParseSealedMarker(body)
	require.NoError(t, err)
	require.Equal(t, uint64(trimBytes), length)
	require.Equal(t, wire.CRC32C(input), crc, "the sealed checksum is the whole stream's")

	// Read back through the read API.
	topo := r.Topology()
	h := readapi.NewHandler(store, nil, c.Prefix(), trimRuns{topo}, func(context.Context, string, string, string) error { return nil }, t.Logf)
	srv := httptest.NewServer(h)
	defer srv.Close()
	base := srv.URL + names.ReadAPIPrefix + "/namespaces/" + harness.Namespace + "/runs/trimmed"
	code, data := trimGet(t, base+"/streams")
	require.Equal(t, http.StatusOK, code, string(data))
	var list struct {
		Streams []struct {
			Node, Port string
			Length     uint64
			Sealed     bool
			Trimmed    uint64
		}
	}
	require.NoError(t, json.Unmarshal(data, &list))
	var trimmed uint64
	for _, s := range list.Streams {
		if s.Node == "copy" {
			require.Equal(t, uint64(trimBytes), s.Length, "the full length")
			require.True(t, s.Sealed)
			trimmed = s.Trimmed
		}
		if s.Node == "gen" {
			require.Zero(t, s.Trimmed, "a replay producer's stream is never trimmed")
		}
	}
	require.Greater(t, trimmed, uint64(trimBytes/2))
	code, data = trimGet(t, base+"/streams/copy/output?offset=0")
	require.Equal(t, http.StatusGone, code, string(data))
	var gone struct{ Trimmed uint64 }
	require.NoError(t, json.Unmarshal(data, &gone))
	require.Equal(t, trimmed, gone.Trimmed)
	var tail []byte
	for off := trimmed; off < trimBytes; {
		code, data = trimGet(t, fmt.Sprintf("%s/streams/copy/output?offset=%d&limit=%d", base, off, 16<<20))
		require.Equal(t, http.StatusOK, code, string(data))
		require.NotEmpty(t, data)
		tail = append(tail, data...)
		off += uint64(len(data))
	}
	require.Equal(t, input[trimmed:], tail, "the tail through the read API is the input's")
}

// trimRuns serves the one run under any name.
type trimRuns struct{ t coord.RunTopology }

func (r trimRuns) Lookup(context.Context, string, string) (coord.RunTopology, error) { return r.t, nil }

func trimGet(t *testing.T, url string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer test")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, data
}

// trimPointOf is the trim point of the stream whose objects lie under
// prefix: its highest trim marker (0: none), from a listing of the store.
func trimPointOf(t *testing.T, c *harness.Cluster, prefix string) uint64 {
	t.Helper()
	objs, err := c.Store().List(context.Background(), prefix)
	require.NoError(t, err)
	var at uint64
	for _, o := range objs {
		if off, ok := stream.ParseTrimKey(o.Key); ok {
			at = max(at, off)
		}
	}
	return at
}

// TestTrimmedRunNodesRestart (fix round 2): nodes restarted after a trim
// resume above the marker with real processes. gen (replay) → a → b →
// sink, a, b and the sink in checkpoint mode, so that a→b and b→sink are
// trimmed and b consumes one trimmed stream and produces another. After
// the first trims the sink is killed (attempt 2 resumes at its checkpoint,
// above the marker); then it is restarted twice with its process held
// before it reads anything, so that its newest attempt has stored no
// checkpoint: the trim point of b→sink holds until the hold is lifted and
// that attempt checkpoints, and then moves; then b is killed (its attempt
// 2 resumes its input above a→b's marker and starts its epoch above
// b→sink's). Trimming goes on after every restart, no node fails (no lost,
// no exit 89: the run would fail), and both trimmed streams seal with the
// checksum of gen's whole stream.
func TestTrimmedRunNodesRestart(t *testing.T) {
	c := harness.Start(t, harness.Options{
		Segment:      stream.Options{SegmentBytes: trimSegment, SegmentAge: 100 * time.Millisecond},
		TrimInterval: trimInterval,
		TrimSettle:   trimSettle,
	})
	lag := uint64(trimLag)
	ckpt := "ckpt-every=" + strconv.Itoa(trimCkpt)
	rate := strconv.FormatInt(int64(trimBytes/trimFor.Seconds()), 10)
	dir := t.TempDir()
	gate := filepath.Join(dir, "sink-gate")
	require.NoError(t, os.WriteFile(gate, nil, 0o600))
	count := func(n string) string { return "count-file=" + filepath.Join(dir, n) }
	nodes := []harness.Node{
		{ID: "gen", Cmd: genCmd(c, trimBytes, trimSeed, "-rate", rate)},
		{ID: "a", Cmd: []string{c.Prog("ctl"), ckpt, count("a")}, Mode: stream.ModeCheckpoint, Input: edge("gen")},
		{ID: "b", Cmd: []string{c.Prog("ctl"), ckpt, count("b")}, Mode: stream.ModeCheckpoint,
			Input: &coord.EdgeRef{Node: "a", Port: "output", LagLimit: &lag}},
		{ID: "sink", Cmd: heldCmd(gate, c.Prog("ctl"), ckpt, "discard", count("sink")), Mode: stream.ModeCheckpoint, NoOutputs: true,
			Input: &coord.EdgeRef{Node: "b", Port: "output", LagLimit: &lag}},
	}
	r := c.RunWith(nodes, harness.RunOptions{TrimConsumed: true})
	uid := r.Topology().RunUID
	ab, bs := r.StreamPrefix("a", "output"), r.StreamPrefix("b", "output")
	const wait = 30 * time.Second
	movesPast := func(prefix string, from uint64, what string) uint64 {
		t.Helper()
		var at uint64
		require.Eventually(t, func() bool { at = trimPointOf(t, c, prefix); return at > from }, wait, 20*time.Millisecond, what)
		return at
	}
	newest := func(node string) int {
		t.Helper()
		attempts, err := stream.ListAttempts(context.Background(), c.Store(), c.Prefix(), harness.Namespace, uid, node)
		require.NoError(t, err)
		if len(attempts) == 0 {
			return 0
		}
		return attempts[len(attempts)-1]
	}
	checkpointed := func(node string, attempt int) bool {
		t.Helper()
		ctx := context.Background()
		seqs, err := stream.ListCheckpoints(ctx, c.Store(), c.Prefix(), harness.Namespace, uid, node)
		require.NoError(t, err)
		for _, seq := range seqs {
			data, _, err := c.Store().Get(ctx, stream.CheckpointKey(c.Prefix(), harness.Namespace, uid, node, seq))
			if errors.Is(err, objstore.ErrNotFound) {
				continue // cleaned up since the listing: an older one
			}
			require.NoError(t, err)
			var ck stream.Checkpoint
			require.NoError(t, json.Unmarshal(data, &ck))
			if ck.Epoch == attempt {
				return true
			}
		}
		return false
	}

	// The first trims of both streams.
	movesPast(ab, 0, "a→b is trimmed")
	movesPast(bs, 0, "b→sink is trimmed")

	// The sink's attempt 2 resumes above the marker; trimming goes on. The
	// baseline is read once attempt 2 has checkpointed: a trim decided from
	// attempt 1's checkpoints may still land after the kill.
	require.True(t, r.Kill("sink"))
	require.Eventually(t, func() bool { return r.Attempts("sink") == 2 }, wait, 20*time.Millisecond)
	require.Eventually(t, func() bool { return checkpointed("sink", 2) }, wait, 20*time.Millisecond, "attempt 2 checkpoints")
	time.Sleep(3 * trimInterval) // a pass decided before the checkpoint lands meanwhile
	movesPast(bs, trimPointOf(t, c, bs), "b→sink is trimmed after the sink's restart")

	// Restarts whose newest attempt has stored no checkpoint: the process
	// is held before it reads anything.
	require.NoError(t, os.Remove(gate))
	require.True(t, r.Kill("sink"))
	require.Eventually(t, func() bool { return newest("sink") == 3 }, wait, 20*time.Millisecond, "attempt 3 recorded")
	// A decision taken from a listing before the record may still land.
	time.Sleep(3 * trimInterval)
	held := trimPointOf(t, c, bs)
	require.True(t, r.Kill("sink")) // again, quickly: attempt 4, also held
	require.Eventually(t, func() bool { return newest("sink") == 4 }, wait, 20*time.Millisecond, "attempt 4 recorded")
	for deadline := time.Now().Add(10 * trimInterval); time.Now().Before(deadline); time.Sleep(trimInterval / 2) {
		require.Equal(t, held, trimPointOf(t, c, bs), "the trim point holds while the newest attempt has stored no checkpoint")
	}
	require.False(t, checkpointed("sink", 3), "attempt 3 never read")
	require.False(t, checkpointed("sink", 4), "attempt 4 has not read yet")
	require.NoError(t, os.WriteFile(gate, nil, 0o600))
	require.Eventually(t, func() bool { return checkpointed("sink", 4) }, wait, 20*time.Millisecond, "attempt 4 checkpoints")
	movesPast(bs, held, "b→sink is trimmed once the newest attempt checkpointed")

	// b, consumer of a→b and producer of b→sink, restarts. The baselines are
	// read once its attempt 2 has checkpointed, as above.
	require.True(t, r.Kill("b"))
	require.Eventually(t, func() bool { return r.Attempts("b") == 2 }, wait, 20*time.Millisecond)
	require.Eventually(t, func() bool { return checkpointed("b", 2) }, wait, 20*time.Millisecond, "b's attempt 2 checkpoints")
	time.Sleep(3 * trimInterval)
	atAB := trimPointOf(t, c, ab)
	at := trimPointOf(t, c, bs)
	movesPast(ab, atAB, "a→b is trimmed after b's restart")
	movesPast(bs, at, "b→sink is trimmed after b's restart")

	require.NoError(t, r.Wait(3*time.Minute), "no node failed (no lost, no exit 89)")
	require.Equal(t, 1, r.Attempts("gen"))
	require.Equal(t, 1, r.Attempts("a"))
	require.Equal(t, 2, r.Attempts("b"))
	require.Equal(t, 4, r.Attempts("sink"))

	input := r.Stream("gen", "output")
	require.Len(t, input, trimBytes)
	for _, n := range []string{"a", "b"} {
		require.NotZero(t, trimPointOf(t, c, r.StreamPrefix(n, "output")), "%s's output was trimmed", n)
		k := stream.Key{Namespace: harness.Namespace, RunUID: uid, Node: n, Port: "output"}
		body, _, err := c.Store().Get(context.Background(), stream.SealedKey(c.Prefix(), k))
		require.NoError(t, err, "%s sealed", n)
		length, crc, err := stream.ParseSealedMarker(body)
		require.NoError(t, err)
		require.Equal(t, uint64(trimBytes), length, n)
		require.Equal(t, wire.CRC32C(input), crc, "%s: the sealed checksum is the whole stream's, gen's", n)
		// What is left is the input's tail.
		tail := r.Stream(n, "output")
		require.Equal(t, input[len(input)-len(tail):], tail, n)
	}
}
