package coord

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// twoServers starts two servers that both own every run, over one store, as
// two coordinators do while their views of the membership disagree.
func twoServers(t *testing.T, tune ...func(*Config)) (a, b *testEnv) {
	t.Helper()
	return twoServersOf(t, pipeline(stream.ModeReplay), tune...)
}

// twoServersOf is twoServers for nodes.
func twoServersOf(t *testing.T, nodes []NodeSpec, tune ...func(*Config)) (a, b *testEnv) {
	t.Helper()
	a = newTestEnv(t, nodes, tune...)
	b = &testEnv{t: t, mem: a.mem, cfg: a.cfg}
	b.start()
	return a, b
}

// TestWriterResumesOnStaleCoordinator: a reader opens the producer's log on
// server A; the producer writes through server B; then it reconnects, in
// the same attempt, to A. A must resume the epoch against what is in the
// store, not against the log it opened for the reader.
func TestWriterResumesOnStaleCoordinator(t *testing.T) {
	a, b := twoServers(t)
	sink := dial(t, a.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)

	data := payload(5000, 3)
	src := dial(t, b.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, data[:3000])
	src.waitAck(out, 3000)
	src.close()

	src = dial(t, a.addr)
	ack := src.hello(token("src", 1), true)
	require.Len(t, ack.Outputs, 1)
	require.EqualValues(t, 3000, ack.Outputs[0].Durable, "A resumed against a stale view")
	src.sendData(out, 3000, data[3000:])
	src.send(&wire.EOS{Port: out, Bytes: 5000})
	src.waitAck(out, 5000)
	require.Equal(t, uint64(5000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
	require.Equal(t, data, a.content("src", "output"))
}

// TestReaderOnStaleCoordinatorSeesSeal: a reader on server A of a stream
// that server B writes and seals receives every byte and the EOS, while A
// keeps the run.
func TestReaderOnStaleCoordinatorSeesSeal(t *testing.T) {
	a, b := twoServers(t, func(c *Config) { c.Segment.RefreshInterval = 20 * time.Millisecond })
	sink := dial(t, a.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)

	data := payload(4000, 5)
	src := dial(t, b.addr)
	src.hello(token("src", 1), false)
	produce(src, data)

	require.Equal(t, uint64(4000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
}

// TestSameAttemptReconnectsBesideItsZombie: the producer's session on A is
// dead but A has not noticed; the same attempt wrote on through B and now
// reconnects to A. A must resume against the store, not against the log
// its zombie session left.
func TestSameAttemptReconnectsBesideItsZombie(t *testing.T) {
	a, b := twoServers(t)
	data := payload(3500, 6)
	zombie := dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, data[:1000])
	zombie.waitAck(out, 1000)

	src := dial(t, b.addr)
	require.EqualValues(t, 1000, src.hello(token("src", 1), true).Outputs[0].Durable)
	src.sendData(out, 1000, data[1000:3000])
	src.waitAck(out, 3000)
	src.close()

	src = dial(t, a.addr)
	ack := src.hello(token("src", 1), true)
	require.EqualValues(t, 3000, ack.Outputs[0].Durable, "A resumed against its zombie's view")
	src.sendData(out, 3000, data[3000:])
	src.send(&wire.EOS{Port: out, Bytes: 3500})
	src.waitAck(out, 3500)
	require.Equal(t, data, a.content("src", "output"))
}

// TestNewerAttemptBesideAZombie: attempt 1's session on A is dead but A has
// not noticed; attempt 2 wrote on through B; attempt 3 starts on A. Its
// epoch must start where the store's stream ends, not where attempt 1 left
// A's log, which would cut what attempt 2 released.
func TestNewerAttemptBesideAZombie(t *testing.T) {
	a, b := twoServers(t)
	data := payload(3200, 7)
	zombie := dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, data[:1000])
	zombie.waitAck(out, 1000)

	src := dial(t, b.addr)
	require.EqualValues(t, 1000, src.hello(token("src", 2), false).Outputs[0].Durable)
	src.sendData(out, 1000, data[1000:3000])
	src.waitAck(out, 3000)
	src.close()

	src = dial(t, a.addr)
	ack := src.hello(token("src", 3), false)
	require.EqualValues(t, 3000, ack.Outputs[0].Durable, "attempt 3 started against a stale view")
	src.sendData(out, 3000, data[3000:])
	src.send(&wire.EOS{Port: out, Bytes: 3200})
	src.waitAck(out, 3200)
	require.Equal(t, data, a.content("src", "output"))
}

// TestReaderReleasesCheckpointOfTheStore: a checkpoint-mode producer wrote
// attempt 1 through A, then attempt 2 through B from attempt 1's
// checkpoint. A reader that then connects to A must be released what the
// store's checkpoints release, over the store's epochs: attempt 2's bytes
// beyond the checkpoint, not attempt 1's that they replaced.
func TestReaderReleasesCheckpointOfTheStore(t *testing.T) {
	a, b := twoServersOf(t, pipeline(stream.ModeCheckpoint))
	first, second := payload(2000, 8), payload(500, 9)
	src := dial(t, a.addr)
	ack := src.hello(token("src", 1), false)
	src.sendData(out, 0, first)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1000, `{}`)
	a.eventually(func() bool { return a.status("src").Ports[0].Released == 1000 }, "A released 1000")
	src.close()
	// The reader below connects once A has ended attempt 1's session (with
	// it live, see TestReaderBesideStaleProducerSession).
	a.eventually(func() bool { return !a.status("src").Connected }, "attempt 1's session on A ended")

	src = dial(t, b.addr)
	ack = src.hello(token("src", 2), false)
	require.EqualValues(t, 1000, ack.Outputs[0].Durable)
	src.sendData(out, 1000, second)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1500, `{}`)
	b.eventually(func() bool { return b.status("src").Ports[0].Released == 1500 }, "B released 1500")
	src.close()

	sink := dial(t, a.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(1500)
	require.True(t, bytes.Equal(append(first[:1000:1000], second...), sink.input), "the reader got bytes of the replaced epoch")
}

// TestReaderBesideStaleProducerSession: as above, but attempt 1's session
// on A is still live (its connection not yet seen to end, or its end still
// flushing) when the reader connects to A. A does not refresh the
// producer's log beside a live session, so the log holds attempt 1's bytes
// beyond the cut and no epoch 2. A checkpoint of attempt 2 must not
// release them. Attempt 2 is recorded, newer than the live session's: A
// releases nothing and fences the run, sending the reader and attempt 1
// away; the reader's next HELLO, on the reloaded run with no session of
// the producer live, is released attempt 2's bytes.
func TestReaderBesideStaleProducerSession(t *testing.T) {
	a, b := twoServersOf(t, pipeline(stream.ModeCheckpoint))
	first, second := payload(2000, 8), payload(500, 9)
	stale := dial(t, a.addr)
	ack := stale.hello(token("src", 1), false)
	stale.sendData(out, 0, first)
	checkpointTo(stale, ack.NextCheckpointSeq, 0, 1000, `{}`)
	stale.waitAck(out, 2000)
	a.eventually(func() bool { return a.status("src").Ports[0].Released == 1000 }, "A released 1000")

	src := dial(t, b.addr)
	ack = src.hello(token("src", 2), false)
	require.EqualValues(t, 1000, ack.Outputs[0].Durable)
	src.sendData(out, 1000, second)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1500, `{}`)
	b.eventually(func() bool { return b.status("src").Ports[0].Released == 1500 }, "B released 1500")
	src.close()

	require.True(t, a.status("src").Connected, "attempt 1's session on A is live")
	sink := dial(t, a.addr)
	sink.send(&wire.Hello{Token: token("sink", 1)}) // the release is decided in the HELLO
	sink.expectError(wire.KindNotOwner)
	require.Empty(t, sink.input, "A released attempt 1's bytes that attempt 2 replaced")
	stale.expectError(wire.KindNotOwner)

	sink = dial(t, a.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(1500)
	require.True(t, bytes.Equal(append(first[:1000:1000], second...), sink.input), "the reader got bytes of the replaced epoch")
}

// gatedPortList holds one LIST of the prefix it watches once armed: that
// LIST takes its listing at once (it started then), signals entered and
// returns only when release is closed or its context ends.
type gatedPortList struct {
	objstore.Store
	prefix  string
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
	isIn    bool // entered is closed
	once    sync.Once
}

// waited is a stream.Options.RefreshWaitHook: once the held LIST has
// begun, a refresh that starts waiting for it releases it.
func (g *gatedPortList) waited() {
	g.mu.Lock()
	in := g.isIn
	g.mu.Unlock()
	if in {
		g.once.Do(func() { close(g.release) })
	}
}

func (g *gatedPortList) arm() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.armed = true
}

func (g *gatedPortList) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	g.mu.Lock()
	held := g.armed && prefix == g.prefix
	if held {
		g.armed = false
	}
	g.mu.Unlock()
	objs, err := g.Store.List(ctx, prefix)
	if !held {
		return objs, err
	}
	g.mu.Lock()
	g.isIn = true
	g.mu.Unlock()
	close(g.entered)
	select {
	case <-g.release:
		return objs, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestReaderHelloDuringFollowRefresh: a checkpoint-mode producer wrote
// attempt 1 through B; a reader on A follows the producer's log. While A's
// follow refresh is in a LIST that began before attempt 2 (through B,
// from attempt 1's checkpoint) cut the stream and checkpointed beyond it, a
// new reader attempt connects to A. Its release must use the store's epochs
// (attempt 2's bytes beyond the cut), not the stale view the follow refresh
// is about to adopt: it waits for that refresh and lists the store again.
// The held LIST is released only when the HELLO's refresh starts waiting for
// it (RefreshWaitHook), so the order does not depend on timing.
func TestReaderHelloDuringFollowRefresh(t *testing.T) {
	gate := &gatedPortList{
		prefix:  stream.PortPrefix("p", stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"}),
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	a := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		c.Segment.RefreshInterval = 20 * time.Millisecond
		c.Segment.RefreshWaitHook = gate.waited
		gate.Store = c.Store
		c.Store = gate
	})
	bcfg := a.cfg
	bcfg.Store = a.mem
	bcfg.Segment.RefreshWaitHook = nil
	b := &testEnv{t: t, mem: a.mem, cfg: bcfg}
	b.start()

	first, second := payload(2000, 10), payload(500, 11)
	src := dial(t, b.addr)
	ack := src.hello(token("src", 1), false)
	src.sendData(out, 0, first)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1000, `{}`)
	b.eventually(func() bool { return b.status("src").Ports[0].Released == 1000 }, "B released 1000")
	src.close()

	sink := dial(t, a.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(1000) // the reader now waits on A: A's log follows

	gate.arm()
	<-gate.entered // a follow refresh is in its LIST, of epoch 1 only

	src = dial(t, b.addr)
	ack = src.hello(token("src", 2), false)
	require.EqualValues(t, 1000, ack.Outputs[0].Durable)
	src.sendData(out, 1000, second)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1500, `{}`)
	b.eventually(func() bool { return b.status("src").Ports[0].Released == 1500 }, "B released 1500")
	src.close()

	// The follow refresh's LIST answers only once the new reader's HELLO
	// waits for it (gate.waited).
	sink2 := dial(t, a.addr)
	sink2.hello(token("sink", 2), false)
	sink2.grant(1 << 20)
	sink2.waitInput(1500)
	require.True(t, bytes.Equal(append(first[:1000:1000], second...), sink2.input), "the reader got bytes of the replaced epoch")
}

// zombieWithBuffer starts servers A and B over one store: A flushes only
// whole segments of 1 KiB (its log keeps bytes buffered), B flushes at
// once. Attempt 1 of src says HELLO to A and sends 500 bytes, which stay
// buffered on A; its connection is then dead without A noticing (it stays
// open).
func zombieWithBuffer(t *testing.T, mode stream.Mode, data []byte) (a, b *testEnv) {
	t.Helper()
	a = newTestEnv(t, pipeline(mode), func(c *Config) { c.Segment = slowSegments })
	bcfg := a.cfg
	bcfg.Segment = fastSegments
	b = &testEnv{t: t, mem: a.mem, cfg: bcfg}
	b.start()
	zombie := dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, data[:500])
	zombie.ping() // A holds the 500 bytes, buffered
	return a, b
}

// portEpochs returns the epochs of every object of src's output in the
// store.
func portEpochs(t *testing.T, e *testEnv) map[int]bool {
	t.Helper()
	pfx := stream.PortPrefix(e.cfg.Prefix, e.key("src", "output"))
	objs, err := e.mem.List(context.Background(), pfx)
	require.NoError(t, err)
	out := map[int]bool{}
	for _, o := range objs {
		rest := strings.TrimPrefix(o.Key, pfx)
		ep, _, ok := strings.Cut(rest, "/")
		if _, isNext := stream.ParseSuccessorKey(o.Key); !ok || isNext {
			continue // sealed.json, or a successor key (named by its predecessor, not its epoch)
		}
		n, err := strconv.Atoi(ep)
		require.NoError(t, err, o.Key)
		out[n] = true
	}
	return out
}

// TestOlderAttemptBesideABufferingZombie: attempt 1's session on A holds
// bytes buffered; attempt 3 started through B at 0. Attempt 2 then says
// HELLO to A: once attempt 1's session is superseded, A flushes its bytes,
// refreshes, sees epoch 3 and answers superseded; attempt 2 writes nothing.
// In replay mode the flush released attempt 1's bytes, which epoch 3
// contradicts: A fences the run (not_owner, retried), and the retry, on a
// fresh load, is superseded.
func TestOlderAttemptBesideABufferingZombie(t *testing.T) {
	for _, mode := range []stream.Mode{stream.ModeCheckpoint, stream.ModeReplay} {
		t.Run(string(mode), func(t *testing.T) {
			data := payload(3000, 12)
			a, b := zombieWithBuffer(t, mode, data)
			src := dial(t, b.addr)
			require.EqualValues(t, 0, src.hello(token("src", 3), false).Outputs[0].Durable)
			src.sendData(out, 0, data[:2048])
			src.waitAck(out, 2048)
			src.close()

			old := dial(t, a.addr)
			old.send(&wire.Hello{Token: token("src", 2)})
			if mode == stream.ModeReplay {
				old.expectError(wire.KindNotOwner)
				old = dial(t, a.addr)
				old.send(&wire.Hello{Token: token("src", 2)})
			}
			old.expectError(wire.KindSuperseded)
			require.False(t, portEpochs(t, a)[2], "attempt 2 wrote to the store")
			require.Equal(t, data[:2048], a.content("src", "output"))
		})
	}
}

// TestOlderAttemptBesideAFlushingZombie: as TestOlderAttemptBesideABufferingZombie
// in checkpoint mode, but the superseded session's own last flush
// (flushOutputs, run once its connection ends) holds the log's write token
// at the moment attempt 2's HELLO, between its post-supersede flush and its
// refresh, refreshes. The refresh must wait for that flush, which ends
// promptly, and decide on the store's epochs (epoch 3: superseded), not
// skip and decide on the stale view. The interleaving is forced by hooks:
// the HELLO's hook ends the zombie's connection and waits until its flush
// holds the token; that flush is let go only once the refresh has found the
// token busy.
func TestOlderAttemptBesideAFlushingZombie(t *testing.T) {
	data := payload(3000, 15)
	var (
		armed        atomic.Bool
		zombie       *testClient
		held         = make(chan struct{})
		release      = make(chan struct{})
		heldOnce     sync.Once
		releaseOnce  sync.Once
		releaseFlush = func() { releaseOnce.Do(func() { close(release) }) }
	)
	t.Cleanup(releaseFlush)
	a := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		c.Segment = slowSegments
		c.Segment.FlushHook = func() {
			if armed.Load() {
				heldOnce.Do(func() {
					close(held)
					<-release
				})
			}
		}
		c.Segment.TokenBusyHook = func() {
			if armed.Load() {
				releaseFlush()
			}
		}
		c.supersedeHook = func() {
			armed.Store(true)
			zombie.close() // its session's reader ends: flushOutputs
			select {
			case <-held:
			case <-time.After(waitFor):
				t.Error("the zombie's flush never took the token")
			}
		}
	})
	bcfg := a.cfg
	bcfg.Segment, bcfg.supersedeHook = fastSegments, nil
	b := &testEnv{t: t, mem: a.mem, cfg: bcfg}
	b.start()
	zombie = dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, data[:500])
	zombie.ping() // A holds the 500 bytes, buffered

	src := dial(t, b.addr)
	require.EqualValues(t, 0, src.hello(token("src", 3), false).Outputs[0].Durable)
	src.sendData(out, 0, data[:2048])
	src.waitAck(out, 2048)
	src.close()

	old := dial(t, a.addr)
	old.send(&wire.Hello{Token: token("src", 2)})
	old.expectError(wire.KindSuperseded)
	require.False(t, portEpochs(t, a)[2], "attempt 2 wrote to the store")
	require.Equal(t, data[:2048], a.content("src", "output"))
}

// TestReconnectBesideABufferingZombie: attempt 1's session on A holds 500
// bytes buffered when its connection dies unnoticed; the shim reconnects
// to B, which resumes epoch 1 at the store's durable length 0, and writes
// 2048 bytes through it; then it reconnects to A. A's zombie bytes are bytes
// the shim resent to B: flushing them meets B's segment at the same key
// with other content, which fences the run on A (ERROR not_owner, which the
// shim retries). The retry loads the run from the store and resumes at
// 2048; the stream ends exactly the writer's, with a valid index.
func TestReconnectBesideABufferingZombie(t *testing.T) {
	data := payload(3000, 13)
	a, b := zombieWithBuffer(t, stream.ModeReplay, data)
	src := dial(t, b.addr)
	require.EqualValues(t, 0, src.hello(token("src", 1), true).Outputs[0].Durable)
	src.sendData(out, 0, data[:2048])
	src.waitAck(out, 2048)
	src.close()

	var ack *wire.HelloAck
	for try := 0; ack == nil; try++ {
		require.Less(t, try, 10, "no HELLO_ACK from A")
		c := dial(t, a.addr)
		c.send(&wire.Hello{Token: token("src", 1), Reconnect: true})
		switch m := c.recv().(type) {
		case *wire.HelloAck:
			require.EqualValues(t, 2048, m.Outputs[0].Durable, "A resumed against its zombie's view")
			src, ack = c, m
		case *wire.ErrorMsg:
			require.Equal(t, wire.KindNotOwner, m.Kind, "error: %s", m.Message)
			c.close()
		default:
			t.Fatalf("want HELLO_ACK or ERROR, got %#v", m)
		}
	}
	src.waitWindow(out, 1)
	src.sendData(out, 2048, data[2048:])
	src.send(&wire.EOS{Port: out, Bytes: 3000})
	src.waitAck(out, 3000)
	require.Equal(t, data, a.content("src", "output"))
	_, err := stream.Open(context.Background(), a.mem, a.cfg.Prefix, a.key("src", "output"), stream.ModeReplay, stream.Options{})
	require.NoError(t, err)
}

// TestNewerReconnectBesideABufferingZombie: attempt 1's session on A holds
// bytes buffered; attempt 2 started through B and wrote 2048 bytes; it then
// reconnects to A. Its epoch check waits for the refresh after attempt 1's
// session is superseded, so it resumes at the store's 2048 instead of
// meeting a protocol error on A's stale epoch.
func TestNewerReconnectBesideABufferingZombie(t *testing.T) {
	data := payload(3000, 14)
	a, b := zombieWithBuffer(t, stream.ModeCheckpoint, data)
	src := dial(t, b.addr)
	require.EqualValues(t, 0, src.hello(token("src", 2), false).Outputs[0].Durable)
	src.sendData(out, 0, data[:2048])
	src.waitAck(out, 2048)
	src.close()

	src = dial(t, a.addr)
	ack := src.hello(token("src", 2), true)
	require.EqualValues(t, 2048, ack.Outputs[0].Durable, "A resumed against a stale view")
	src.sendData(out, 2048, data[2048:])
	src.send(&wire.EOS{Port: out, Bytes: 3000})
	src.waitAck(out, 3000)
	require.Equal(t, data, a.content("src", "output"))
	_, err := stream.Open(context.Background(), a.mem, a.cfg.Prefix, a.key("src", "output"), stream.ModeCheckpoint, stream.Options{})
	require.NoError(t, err)
}
