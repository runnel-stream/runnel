package coord

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// stallBound is the StoreBound of the stall tests; an answer is due within
// stallAnswer.
const (
	stallBound  = 300 * time.Millisecond
	stallAnswer = time.Second
)

func withStoreBound(d time.Duration) func(*Config) {
	return func(c *Config) { c.StoreBound = d }
}

// firstError sends h and expects the first frame back to be the retryable
// ERROR{store} within stallAnswer of sending, then the connection to close.
func firstError(t *testing.T, addr string, h *wire.Hello) {
	t.Helper()
	c := dial(t, addr)
	start := time.Now()
	c.send(h)
	m := c.recv()
	took := time.Since(start)
	t.Logf("HELLO answered after %v (StoreBound %v)", took.Round(time.Millisecond), stallBound)
	e, ok := m.(*wire.ErrorMsg)
	require.True(t, ok, "want ERROR, got %#v", m)
	require.Equal(t, wire.KindStore, e.Kind, "a store that does not answer is temporary: %s", e.Message)
	require.Less(t, took, stallAnswer, "HELLO not bounded by StoreBound")
	c.expectClosed()
}

// TestHelloBoundedWhenStoreStalls: with every store call stalled, a HELLO
// is answered with the retryable ERROR{store} within the bound, for an
// ordinary node and for a parallel one; once the store answers again a new
// HELLO is admitted and the run completes with the expected bytes.
func TestHelloBoundedWhenStoreStalls(t *testing.T) {
	t.Run("ordinary", func(t *testing.T) {
		e := newTestEnv(t, pipeline(stream.ModeReplay), withStoreBound(stallBound))
		release := e.mem.Stall()
		firstError(t, e.addr, &wire.Hello{Token: token("src", 1)})
		release()

		data := payload(3000, 5)
		source(t, e, data, true)
		sink := dial(t, e.addr)
		sink.hello(token("sink", 1), false)
		sink.grant(1 << 20)
		sink.waitInput(uint64(len(data)))
		require.Equal(t, data, sink.input)
		require.Equal(t, uint64(len(data)), sink.waitInputEOS())
	})
	t.Run("parallel", func(t *testing.T) {
		e := parEnv(t, parNodes(2, 100), withStoreBound(stallBound))
		data := payload(300, 2)
		source(t, e, data, true)
		release := e.mem.Stall()
		firstError(t, e.addr, &wire.Hello{Token: rtok(0, 1)})
		release()

		r := dialReplica(t, e, 0, 1)
		for range 2 {
			r.run(r.take())
		}
		r.runLast(r.take())
		expect[wire.Finish](r)
		require.Equal(t, data, e.parContent("output"))
	})
}

// TestStallDuringSeal: a HELLO that must complete a seal (one interrupted
// when its session closed, or the remaining outputs of a node one of whose
// outputs is sealed) while the store does not take writes is answered
// ERROR{store} within the bound; afterwards the node completes.
func TestStallDuringSeal(t *testing.T) {
	t.Run("interrupted seal", func(t *testing.T) {
		e := newTestEnv(t, pipeline(stream.ModeReplay), withStoreBound(stallBound))
		data := payload(2000, 3)
		src := dial(t, e.addr)
		src.hello(token("src", 1), false)
		src.sendData(out, 0, data)
		src.waitAck(out, uint64(len(data)))
		puts := e.mem.Calls(objstore.OpPut)
		release := e.mem.Stall(objstore.OpPut)
		defer release()
		src.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
		e.eventually(func() bool { return e.mem.Calls(objstore.OpPut) > puts }, "sealed.json being written")
		src.close()

		// The next attempt supersedes the stuck session, whose seal is then
		// interrupted, and settles the seal under the stalled store.
		firstError(t, e.addr, &wire.Hello{Token: token("src", 2)})
		release()
		c := dial(t, e.addr)
		require.True(t, c.hello(token("src", 2), false).Complete)
		sink := dial(t, e.addr)
		sink.hello(token("sink", 1), false)
		sink.grant(1 << 20)
		sink.waitInput(uint64(len(data)))
		require.Equal(t, data, sink.input)
		require.Equal(t, uint64(len(data)), sink.waitInputEOS())
	})
	t.Run("remaining outputs", func(t *testing.T) {
		nodes := []NodeSpec{
			{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output", "extra"}},
			{ID: "sink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}},
		}
		e := newTestEnv(t, nodes, withStoreBound(stallBound))
		data, extra := payload(1500, 1), payload(700, 2)
		src := dial(t, e.addr)
		src.hello(token("src", 1), false)
		src.sendData(1, 0, data)
		src.sendData(2, 0, extra)
		src.waitAck(1, uint64(len(data)))
		src.waitAck(2, uint64(len(extra)))
		src.send(&wire.EOS{Port: 1, Bytes: uint64(len(data))})
		src.ping()
		src.close()
		e.eventually(func() bool { return !e.status("src").Connected }, "session ended")

		release := e.mem.Stall(objstore.OpPut)
		defer release()
		firstError(t, e.addr, &wire.Hello{Token: token("src", 2)})
		release()
		c := dial(t, e.addr)
		require.True(t, c.hello(token("src", 2), false).Complete)
		require.Equal(t, extra, e.content("src", "extra"))
		st := e.status("src")
		for _, p := range st.Ports {
			require.True(t, p.Sealed, p.Name)
		}
	})
}

// landsThenHangs, once armed, lets the next write of a key ending in
// suffix reach the store and then does not answer until the call's
// context ends, as a store whose reply was lost does.
type landsThenHangs struct {
	objstore.Store
	suffix string
	armed  atomic.Bool
	landed atomic.Int32
}

func (s *landsThenHangs) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if !strings.HasSuffix(key, s.suffix) || !s.armed.CompareAndSwap(true, false) {
		return s.Store.PutIfAbsent(ctx, key, data, crc)
	}
	if err := s.Store.PutIfAbsent(ctx, key, data, crc); err != nil {
		return err
	}
	s.landed.Add(1)
	<-ctx.Done()
	return ctx.Err()
}

// TestSealThatLandedIsRecognised: a HELLO must seal a node's remaining
// output; the sealed.json write reaches the store but its answer never
// comes, and the HELLO bound ends it: the answer is ERROR{store}. The retry
// finds its own marker (ErrExists with equal content), completes the node,
// and the stream is sealed once, at its length.
func TestSealThatLandedIsRecognised(t *testing.T) {
	nodes := []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output", "extra"}},
		{ID: "sink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}},
	}
	st := &landsThenHangs{suffix: "/extra/sealed.json"}
	e := newTestEnv(t, nodes, withStoreBound(stallBound), func(c *Config) {
		st.Store = c.Store
		c.Store = st
	})
	data, extra := payload(1500, 1), payload(700, 2)
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(1, 0, data)
	src.sendData(2, 0, extra)
	src.waitAck(1, uint64(len(data)))
	src.waitAck(2, uint64(len(extra)))
	src.send(&wire.EOS{Port: 1, Bytes: uint64(len(data))})
	src.ping()
	src.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "session ended")

	st.armed.Store(true)
	firstError(t, e.addr, &wire.Hello{Token: token("src", 2)})
	require.Equal(t, int32(1), st.landed.Load(), "the marker reached the store")
	c := dial(t, e.addr)
	require.True(t, c.hello(token("src", 2), false).Complete)

	key := stream.SealedKey(e.cfg.Prefix, e.key("src", "extra"))
	body, _, err := e.mem.Get(context.Background(), key)
	require.NoError(t, err)
	length, crc, err := stream.ParseSealedMarker(body)
	require.NoError(t, err)
	require.Equal(t, uint64(len(extra)), length)
	require.Equal(t, wire.CRC32C(extra), crc)
	require.Equal(t, extra, e.content("src", "extra"))
	for _, p := range e.status("src").Ports {
		require.True(t, p.Sealed, p.Name)
	}
}

// slowStore delays every call by d, as a slow but working store does.
type slowStore struct {
	objstore.Store
	d time.Duration
}

func (s *slowStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	time.Sleep(s.d)
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

func (s *slowStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	time.Sleep(s.d)
	return s.Store.Get(ctx, key)
}

func (s *slowStore) Head(ctx context.Context, key string) (int64, uint32, error) {
	time.Sleep(s.d)
	return s.Store.Head(ctx, key)
}

func (s *slowStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	time.Sleep(s.d)
	return s.Store.List(ctx, prefix)
}

func (s *slowStore) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	time.Sleep(s.d)
	return s.Store.ListPages(ctx, prefix, after, fn)
}

func (s *slowStore) Delete(ctx context.Context, key string) error {
	time.Sleep(s.d)
	return s.Store.Delete(ctx, key)
}

func (s *slowStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	time.Sleep(s.d)
	return s.Store.ListDirs(ctx, prefix)
}

func (s *slowStore) DeleteMany(ctx context.Context, keys []string) error {
	time.Sleep(s.d)
	return s.Store.DeleteMany(ctx, keys)
}

// TestSlowStoreIsNotAnError: with every store call taking 100 ms and a
// bound of 300 ms, a run of an ordinary and a parallel node completes
// without a single ERROR frame (every helper fails on one).
func TestSlowStoreIsNotAnError(t *testing.T) {
	e := parEnv(t, parNodes(2, 100), withStoreBound(stallBound), func(c *Config) {
		c.Store = &slowStore{Store: c.Store, d: 100 * time.Millisecond}
	})
	data := payload(300, 7)
	source(t, e, data, true)
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	r0.run(r0.take())
	r1.run(r1.take())
	r0.run(r0.take())
	expect[wire.Finish](r0)
	sink.waitInput(uint64(len(data)))
	require.Equal(t, data, sink.input)
	require.Equal(t, uint64(len(data)), sink.waitInputEOS())
}
