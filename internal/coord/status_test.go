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

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

func TestRunStatusAllNodes(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	_, ok := e.srv.RunStatus(testNS, testRun)
	require.False(t, ok, "no run held before any HELLO")

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	sink := dial(t, e.addr)
	sink.hello(token("sink", 2), false)

	nodes, ok := e.srv.RunStatus(testNS, testRun)
	require.True(t, ok)
	require.Len(t, nodes, 2)
	require.Equal(t, 1, nodes["src"].Attempt)
	require.True(t, nodes["src"].Connected)
	require.Equal(t, "output", nodes["src"].Ports[0].Name)
	require.Equal(t, 2, nodes["sink"].Attempt)
	require.True(t, nodes["sink"].Connected)

	_, ok = e.srv.RunStatus(testNS, "other")
	require.False(t, ok, "unknown run")
	_, ok = e.srv.RunStatus("other", testRun)
	require.False(t, ok, "unknown namespace")
}

func TestRunStatusOmitsNodesNotSeen(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	nodes, ok := e.srv.RunStatus(testNS, testRun)
	require.True(t, ok)
	require.Len(t, nodes, 1)
	require.Contains(t, nodes, "src")
}

func TestEvictReloads(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	data := payload(5000, 11)
	c.sendData(out, 0, data[:3000])
	c.waitAck(out, 3000)

	require.NoError(t, e.srv.Evict(context.Background(), testNS, testRun))
	c.expectError(wire.KindNotOwner)
	_, ok := e.srv.RunStatus(testNS, testRun)
	require.False(t, ok, "evicted run is not held")
	require.NoError(t, e.srv.Evict(context.Background(), testNS, testRun)) // idempotent
	require.NoError(t, e.srv.Evict(context.Background(), testNS, "never-held"))

	c = dial(t, e.addr)
	ack := c.hello(token("src", 1), true)
	require.Equal(t, 1, ack.Epoch)
	require.Equal(t, uint64(3000), ack.Outputs[0].Durable)
	c.sendData(out, 3000, data[3000:])
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	c.waitAck(out, uint64(len(data)))
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
	require.Equal(t, data, e.content("src", "output"))
	nodes, ok := e.srv.RunStatus(testNS, testRun)
	require.True(t, ok, "reloaded")
	require.Equal(t, 1, nodes["src"].Attempt)
}

// holdingStore holds checkpoint writes of node "src" while armed, until
// released, whatever their context says: a write already in flight.
type holdingStore struct {
	objstore.Store
	prefix  string
	armed   atomic.Bool
	held    chan struct{} // closed when a write is being held
	release chan struct{}
	once    sync.Once
}

func (h *holdingStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if h.armed.Load() && strings.HasPrefix(key, stream.CheckpointPrefix(h.prefix, testNS, testRun, "src")) {
		h.once.Do(func() { close(h.held) })
		<-h.release
	}
	return h.Store.PutIfAbsent(ctx, key, data, crc)
}

// Evict un-registers the run only once its checkpoint workers have stopped:
// until then a HELLO meets the dropped state (ERROR{not_owner}, retried),
// so a reload never overlaps a write of the evicted state.
func TestEvictWaitsForInflightCheckpoint(t *testing.T) {
	hs := &holdingStore{held: make(chan struct{}), release: make(chan struct{})}
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint), func(c *Config) {
		hs.Store, hs.prefix = c.Store, c.Prefix
		c.Store = hs
	})
	feed(e, 1000)
	c := dial(t, e.addr)
	ack := c.hello(token("src", 1), false)
	require.Equal(t, uint64(1), ack.NextCheckpointSeq)
	receiveAll(c)
	data := payload(2000, 13)
	c.sendData(out, 0, data[:1000])
	c.waitAck(out, 1000)
	hs.armed.Store(true)
	checkpointTo(c, 1, 500, 1000, `{"k":1}`)
	<-hs.held

	evicted := make(chan error, 1)
	go func() { evicted <- e.srv.Evict(context.Background(), testNS, testRun) }()
	c.expectError(wire.KindNotOwner)

	// While the old worker's write is in flight, a reconnect is turned away.
	for range 3 {
		r := dial(t, e.addr)
		r.send(&wire.Hello{Token: token("src", 1), Reconnect: true})
		r.expectError(wire.KindNotOwner)
	}
	select {
	case err := <-evicted:
		t.Fatalf("Evict returned while a checkpoint write was in flight: %v", err)
	default:
	}

	// A bounded Evict gives up waiting but the teardown goes on.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, e.srv.Evict(ctx, testNS, testRun), context.DeadlineExceeded)

	hs.armed.Store(false)
	close(hs.release)
	require.NoError(t, <-evicted)
	_, held := e.srv.RunStatus(testNS, testRun)
	require.False(t, held)

	// The fresh state sees the stored checkpoint and is not fenced.
	c = dial(t, e.addr)
	ack = c.hello(token("src", 1), true)
	require.Equal(t, uint64(2), ack.NextCheckpointSeq, "follows the checkpoint stored during eviction")
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	receiveAll(c)
	c.sendData(out, 1000, data[1000:])
	c.waitAck(out, 2000)
	checkpointTo(c, 2, 1000, 2000, `{"k":2}`)
	c.ping()
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 2000 }, "second checkpoint stored")
	require.Equal(t, data, e.content("src", "output"))
	require.Nil(t, e.status("src").LastError)
}

func TestLastCheckpoint(t *testing.T) {
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
	feed(e, 1000)
	c := dial(t, e.addr)
	ack := c.hello(token("src", 1), false)
	require.True(t, e.status("src").LastCheckpoint.IsZero(), "no checkpoint yet")
	receiveAll(c)
	c.sendData(out, 0, payload(1000, 12))
	c.waitAck(out, 1000)

	before := time.Now()
	checkpointTo(c, ack.NextCheckpointSeq, 500, 1000, `{"k":1}`)
	e.eventually(func() bool { return !e.status("src").LastCheckpoint.IsZero() }, "checkpoint stored")
	got := e.status("src").LastCheckpoint
	require.False(t, got.Before(before), "stored after it was sent")
	require.False(t, got.After(time.Now()))
	require.True(t, e.status("up").LastCheckpoint.IsZero(), "a replay node has none")

	// The time is this process's: a fresh server has none.
	c.close()
	e.restart()
	c = dial(t, e.addr)
	c.hello(token("src", 1), true)
	require.True(t, e.status("src").LastCheckpoint.IsZero())
}

// funcAuth authenticates with f.
type funcAuth func(token string) (Identity, error)

func (f funcAuth) Authenticate(_ context.Context, tok string) (Identity, error) { return f(tok) }

func TestUnavailableAuthIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		kind string
	}{
		{"unavailable", fmt.Errorf("token review: %w", ErrUnavailable), wire.KindStore},
		{"rejected", errors.New("token rejected"), wire.KindAuth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
				c.Auth = funcAuth(func(string) (Identity, error) { return Identity{}, tc.err })
			})
			c := dial(t, e.addr)
			c.send(&wire.Hello{Token: token("src", 1)})
			c.expectError(tc.kind)
		})
	}
}

// errTopology fails every lookup with err.
type errTopology struct{ err error }

func (t errTopology) Get(context.Context, string, string) (RunTopology, error) {
	return RunTopology{}, t.err
}

func TestUnavailableTopologyIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		kind string
	}{
		{"unavailable", fmt.Errorf("listing runs: %w", ErrUnavailable), wire.KindStore},
		{"missing", errors.New("no such run"), wire.KindAuth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
				c.Topology = errTopology{tc.err}
			})
			c := dial(t, e.addr)
			c.send(&wire.Hello{Token: token("src", 1)})
			c.expectError(tc.kind)
		})
	}
}
