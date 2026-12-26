package coord

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// segmentsOutsideView lists node's port and returns the segment objects
// the stream's valid view does not hold, and the view.
func (e *testEnv) segmentsOutsideView(node, port string) ([]string, stream.Index) {
	e.t.Helper()
	objs, err := e.mem.List(context.Background(), stream.PortPrefix(e.cfg.Prefix, e.key(node, port)))
	require.NoError(e.t, err)
	ix, err := stream.BuildIndex(objs)
	require.NoError(e.t, err)
	in := map[string]bool{}
	for _, s := range ix.Segments {
		in[s.Key] = true
	}
	var out []string
	for _, o := range objs {
		if strings.HasSuffix(o.Key, ".seg") && !in[o.Key] {
			out = append(out, o.Key)
		}
	}
	return out, ix
}

// noSegmentOutsideView waits until the store holds no segment of node's
// port outside its valid view, flushing the server's deleter each time.
func (e *testEnv) noSegmentOutsideView(node, port string) {
	e.t.Helper()
	e.eventually(func() bool {
		require.NoError(e.t, e.srv.deleter.flush(context.Background()))
		out, _ := e.segmentsOutsideView(node, port)
		return len(out) == 0
	}, "no segment outside the valid view")
}

// killedAttempt runs attempt a of the checkpoint-mode src: from where its
// epoch starts it writes n bytes of want, checkpoints (seq) ck bytes in,
// waits until all of it is durable and the checkpoint released, and is
// killed: the bytes past the checkpoint were in flight. It returns where
// the epoch started.
func killedAttempt(t *testing.T, e *testEnv, a int, seq uint64, want []byte, n, ck uint64) uint64 {
	t.Helper()
	c := dial(t, e.addr)
	ack := c.hello(token("src", a), false)
	at := ack.Outputs[0].Durable
	c.sendData(out, at, want[at:at+n])
	checkpointTo(c, seq, 0, at+ck, `{}`)
	c.waitAck(out, at+n)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == at+ck }, "checkpoint released")
	c.close()
	return at
}

// TestDeadSegmentsDeleted (design done criterion 5, first half): a
// checkpoint node killed ten times with output in flight each time leaves
// no segment outside the valid view once the deleter has run, and its
// output is byte-identical to an undisturbed run's.
func TestDeadSegmentsDeleted(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), withMetrics(m))
	const kills, n, ck = 10, 3000, 1000
	want := payload(kills*ck+n, 41)
	for a := 1; a <= kills; a++ {
		at := killedAttempt(t, e, a, uint64(a), want, n, ck)
		require.Equal(t, uint64((a-1)*ck), at)
	}
	c := dial(t, e.addr)
	ack := c.hello(token("src", kills+1), false)
	at := ack.Outputs[0].Durable
	require.Equal(t, uint64(kills*ck), at)
	c.sendData(out, at, want[at:])
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(want))})
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")

	e.noSegmentOutsideView("src", "output")
	require.Equal(t, want, e.content("src", "output"))
	deleted, _ := value(collect(), metricDeletedObjects, attrReason, reasonEpoch)
	require.GreaterOrEqual(t, deleted, int64(kills), "each kill left at least one whole segment past its checkpoint")

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 30)
	require.Equal(t, uint64(len(want)), sink.waitInputEOS())
	require.Equal(t, want, sink.input, "the output as an undisturbed run writes it")
}

// brokenDeletes is a Store whose first DeleteMany goes to the store (where
// Mem.FailDeleteManyAfter cuts it short) and whose later ones fail without
// effect until it is healed.
type brokenDeletes struct {
	objstore.Store
	mu     sync.Mutex
	calls  int
	healed bool
}

func (b *brokenDeletes) DeleteMany(ctx context.Context, keys []string) error {
	b.mu.Lock()
	b.calls++
	pass := b.calls == 1 || b.healed
	b.mu.Unlock()
	if !pass {
		return errors.New("the store refuses deletes")
	}
	return b.Store.DeleteMany(ctx, keys)
}

func (b *brokenDeletes) heal() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.healed = true
}

func (b *brokenDeletes) requests() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

// TestDeadSegmentsCrash (Review Focus 1): the deletion of dead segments
// fails halfway and the coordinator restarts; the stream opens to the same
// view meanwhile, and the next open finishes the job.
func TestDeadSegmentsCrash(t *testing.T) {
	var broken *brokenDeletes
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		broken = &brokenDeletes{Store: c.Store}
		c.Store = broken
	})
	want := payload(6000, 42)
	killedAttempt(t, e, 1, 1, want, 5000, 1000)
	dead, before := e.segmentsOutsideView("src", "output")
	require.Empty(t, dead)
	require.Equal(t, uint64(5000), before.End)

	e.mem.FailDeleteManyAfter(1, errors.New("cut short"))
	c := dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	e.eventually(func() bool { return broken.requests() >= 1 }, "the deletion was tried")
	dead, ix := e.segmentsOutsideView("src", "output")
	require.GreaterOrEqual(t, len(dead), 2, "epoch 1 left at least three whole segments past 1000; one was deleted")
	require.Equal(t, uint64(1000), ix.End, "the stream opens to the same view")
	require.Equal(t, want[:1000], e.content("src", "output"))

	broken.heal()
	e.restart()
	c = dial(t, e.addr)
	ack = c.hello(token("src", 2), true)
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	e.noSegmentOutsideView("src", "output")
	c.sendData(out, 1000, want[1000:])
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(want))})
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
	require.Equal(t, want, e.content("src", "output"))
}

// gatedDeletes is a Store that records the keys of every DeleteMany
// request and, while held, stops each request before the store until
// opened.
type gatedDeletes struct {
	objstore.Store
	mu       sync.Mutex
	held     bool
	release  chan struct{}
	entered  chan []string
	requests [][]string
}

func newGatedDeletes(s objstore.Store) *gatedDeletes {
	return &gatedDeletes{Store: s, release: make(chan struct{}), entered: make(chan []string, 64)}
}

func (g *gatedDeletes) DeleteMany(ctx context.Context, keys []string) error {
	g.mu.Lock()
	g.requests = append(g.requests, append([]string(nil), keys...))
	held, release := g.held, g.release
	g.mu.Unlock()
	if held {
		g.entered <- keys
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return g.Store.DeleteMany(ctx, keys)
}

func (g *gatedDeletes) hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held = true
}

func (g *gatedDeletes) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held {
		g.held = false
		close(g.release)
	}
}

func (g *gatedDeletes) keys() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []string
	for _, r := range g.requests {
		out = append(out, r...)
	}
	return out
}

// epochOf is the epoch of segment key k.
func epochOf(t *testing.T, k string) int {
	t.Helper()
	epoch, _, ok := stream.ParseSegmentKey(k)
	require.True(t, ok, k)
	return epoch
}

// TestDeadSegmentsTwoOwners (Review Focus 2): coordinators A and B both
// believe they own the run.
//
//  1. A's janitor lists the stream (epochs 1 and 2) and its deletion is
//     held before the store; then B starts epoch 3 and writes its first
//     segment; then A's deletion goes on. What A's listing called dead is
//     of epoch 1 only: nothing of epoch 3, nothing epoch 3's view holds.
//  2. A, its view still at epoch 2, runs its janitor again: it lists,
//     sees epoch 3, and deletes epoch 2's segments that epoch 3 excludes
//     (B's own deletions are held meanwhile), never a segment of epoch 3
//     nor one of the valid view.
func TestDeadSegmentsTwoOwners(t *testing.T) {
	var ga *gatedDeletes
	ea := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		ga = newGatedDeletes(c.Store)
		c.Store = ga
	})
	gb := newGatedDeletes(ea.mem)
	cfgB := ea.cfg
	cfgB.Store = gb
	eb := &testEnv{t: t, mem: ea.mem, cfg: cfgB}
	eb.start()
	want := payload(5000, 43)

	// Epoch 1 on A: 0–3000, checkpoint at 1000, killed.
	killedAttempt(t, ea, 1, 1, want, 3000, 1000)

	// Epoch 2 on A at 1000; A's janitor lists and is held.
	ga.hold()
	a2 := dial(t, ea.addr)
	ack := a2.hello(token("src", 2), false)
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	var listedByA []string
	select {
	case listedByA = <-ga.entered:
	case <-ctxTimeout(t).Done():
		t.Fatal("A's deletion did not start")
	}
	require.NotEmpty(t, listedByA)
	for _, k := range listedByA {
		require.Equal(t, 1, epochOf(t, k), "A's listing held epochs 1 and 2: only epoch 1 is dead in it")
	}
	a2.sendData(out, 1000, want[1000:4000])
	checkpointTo(a2, 2, 0, 2000, `{}`)
	a2.waitAck(out, 4000)
	ea.eventually(func() bool { return ea.status("src").Ports[0].Released == 2000 }, "A released 2000")

	// B starts epoch 3 at A's checkpoint and writes its first segment; B's
	// deletions are held.
	gb.hold()
	b3 := dial(t, eb.addr)
	ack = b3.hello(token("src", 3), false)
	require.Equal(t, uint64(2000), ack.Outputs[0].Durable)
	b3.sendData(out, 2000, want[2000:2500])
	b3.waitAck(out, 2500)
	_, view := ea.segmentsOutsideView("src", "output")
	require.Equal(t, uint64(2500), view.End)
	valid := map[string]bool{}
	for _, s := range view.Segments {
		valid[s.Key] = true
	}

	// A's held deletion goes on: epoch 1's dead segments only.
	ga.open()
	require.NoError(t, ea.srv.deleter.flush(context.Background()))
	for _, k := range listedByA {
		require.False(t, ea.exists(k), "deleted %s", k)
	}
	require.Equal(t, want[:2500], ea.content("src", "output"), "epoch 3 and the view it holds are intact")

	// A's view is still epoch 2's.
	ra := ea.srv.lookupRun(testNS, testRun)
	la := ra.stream("src", "output").log
	require.Equal(t, 2, la.MaxEpoch(), "A's view is old")
	require.Equal(t, uint64(4000), la.Durable())
	outside, _ := ea.segmentsOutsideView("src", "output")
	require.NotEmpty(t, outside, "epoch 2's segments past 2000 are dead in the store, not deleted yet")
	for _, k := range outside {
		require.Equal(t, 2, epochOf(t, k))
	}
	ra.janitor.kick()
	ea.noSegmentOutsideView("src", "output")
	require.Equal(t, want[:2500], ea.content("src", "output"))

	for name, g := range map[string]*gatedDeletes{"A": ga, "B": gb} {
		for _, k := range g.keys() {
			require.Less(t, epochOf(t, k), 3, "%s never deletes a segment of the newest epoch: %s", name, k)
			require.False(t, valid[k], "%s never deletes a segment of the valid view: %s", name, k)
		}
	}
	gb.open()
	require.NoError(t, eb.srv.deleter.flush(context.Background()))
	eb.noSegmentOutsideView("src", "output")
	require.Equal(t, want[:2500], ea.content("src", "output"))
	for _, s := range view.Segments {
		require.True(t, ea.exists(s.Key), "valid segment %s kept", s.Key)
	}
}

// ctxTimeout returns a context that ends after waitFor.
func ctxTimeout(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	t.Cleanup(cancel)
	return ctx
}

// A run's janitor does not outlive the run's state: evicting the run ends
// its goroutine, and a kick afterwards starts none.
func TestJanitorEndsWithTheRun(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	killedAttempt(t, e, 1, 1, payload(3000, 44), 3000, 1000)
	r := e.srv.lookupRun(testNS, testRun)
	require.NotNil(t, r)
	j := r.janitor
	j.mu.Lock()
	started := j.started
	j.mu.Unlock()
	require.True(t, started, "kicked at the stream's open and epoch start")

	require.NoError(t, e.srv.Evict(context.Background(), testNS, testRun))
	select {
	case <-j.done:
	case <-ctxTimeout(t).Done():
		t.Fatal("the janitor outlived its run")
	}
	j.kick()
	select {
	case <-j.done:
	default:
		t.Fatal("done reopened")
	}
}

// TestOldViewReaderMeetsADeletedSegment (two owners, replay, a cache that
// keeps nothing): coordinator A runs src's attempt 1 and has released 3072
// bytes; another owner, whose view stopped at 1024, starts epoch 2 there
// and its janitor deletes epoch 1's segments at and above 1024, dead in
// the store's view. A's consumer then reads one of them from the store.
// It must end cleanly within a bound, not retry for ever: the store's view
// no longer holds what A released, so A is fenced and its sessions get
// ERROR{not_owner}.
func TestOldViewReaderMeetsADeletedSegment(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.Segment = slowSegments
		c.Cache = segcache.New(0, nil)
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(3*1024, 45)
	src.sendData(out, 0, data[:1024])
	src.waitAck(out, 1024)

	// The other owner's view: the stream as it is now, at 1024.
	other, err := stream.Open(ctx, e.mem, e.cfg.Prefix, e.key("src", "output"), stream.ModeReplay, stream.Options{SegmentBytes: 1024})
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })

	src.sendData(out, 1024, data[1024:])
	src.waitAck(out, 3*1024)
	require.Equal(t, uint64(3*1024), e.status("src").Ports[0].Released, "A released all of it (replay)")

	require.NoError(t, other.StartEpoch(ctx, 2, 1024))
	require.NoError(t, other.Append(1024, payload(500, 46)))
	require.NoError(t, other.Flush(ctx))
	dead, err := other.DeadSegments(ctx)
	require.NoError(t, err)
	require.Len(t, dead, 2, "epoch 1's segments at 1024 and 2048")
	keys := make([]string, len(dead))
	for i, o := range dead {
		keys[i] = o.Key
	}
	require.NoError(t, e.mem.DeleteMany(ctx, keys))

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.expectError(wire.KindNotOwner)
	// What reached the shim before the ERROR (the fence does not wait for
	// queued DATA) is a prefix of the bytes below the other owner's start.
	require.LessOrEqual(t, len(sink.input), 1024)
	// bytes.Equal: nothing may have arrived, and a nil slice equals an empty one.
	require.True(t, bytes.Equal(data[:len(sink.input)], sink.input), "the sink's input is a prefix of the stream")
}

// TestReaderMeetsALostSegment: a segment the store's view needs is gone
// from the store (lost, not deleted by any rule). The consumer's attempt is
// stopped for good, with the stream, the offset and the object named: a
// shim that lists names.FeatureLost gets ERROR{lost}, an older shim
// ERROR{protocol}; both are final in their versions (the shim exits 89,
// which fails the node), so the node does not reconnect for ever.
func TestReaderMeetsALostSegment(t *testing.T) {
	for _, tc := range []struct {
		name     string
		features []string
		kind     string
	}{
		{"a shim of this version", []string{names.FeatureLost}, wire.KindLost},
		{"an older shim", nil, wire.KindProtocol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
				c.Segment = slowSegments
				c.Cache = segcache.New(0, nil)
			})
			src := dial(t, e.addr)
			src.hello(token("src", 1), false)
			src.sendData(out, 0, payload(3*1024, 47))
			src.waitAck(out, 3*1024)
			lost := stream.SegmentKey(e.cfg.Prefix, e.key("src", "output"), 1, 1024)
			require.NoError(t, e.mem.Delete(ctx, lost))

			sink := dial(t, e.addr)
			sink.helloWith(&wire.Hello{Token: token("sink", 1), Features: tc.features})
			sink.grant(1 << 20)
			m := sink.expectError(tc.kind)
			require.Contains(t, m.Message, lost, "the object, which names the stream")
			require.Contains(t, m.Message, "offset 1024")
			// The bytes before it may or may not reach the shim: the ERROR
			// ends the session without waiting for queued DATA.
			require.LessOrEqual(t, sink.inputEnd(), uint64(1024), "nothing past the lost segment")
			require.Equal(t, string(payload(3*1024, 47)[:len(sink.input)]), string(sink.input), "and what came is the stream's own prefix")
			st := e.status("sink")
			require.NotNil(t, st.LastError)
			require.Equal(t, tc.kind, st.LastError.Kind)
		})
	}
}
