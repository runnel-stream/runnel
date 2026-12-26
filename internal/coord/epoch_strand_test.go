package coord

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// hangingEpoch, once armed, makes the next epoch-marker write hang until the
// call's context ends; with land it first reaches the store (its answer is
// lost), without it it never does (a full disk). With onKey it is the next
// successor-key write instead, the first write of an epoch start: a start
// whose key hangs without landing never reached the store at all.
type hangingEpoch struct {
	objstore.Store
	land   bool
	onKey  bool
	armed  atomic.Bool
	landed atomic.Int32
}

func (s *hangingEpoch) gated(key string) bool {
	if s.onKey {
		_, ok := stream.ParseSuccessorKey(key)
		return ok
	}
	return strings.HasSuffix(key, ".epoch")
}

func (s *hangingEpoch) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if !s.gated(key) || !s.armed.CompareAndSwap(true, false) {
		return s.Store.PutIfAbsent(ctx, key, data, crc)
	}
	if s.land {
		if err := s.Store.PutIfAbsent(ctx, key, data, crc); err != nil {
			return err
		}
		s.landed.Add(1)
	}
	<-ctx.Done()
	return ctx.Err()
}

func epochCases() map[string]bool {
	return map[string]bool{"marker lands then hangs": true, "marker hangs": false}
}

// readAll has a sink read src's whole output and returns it with the
// sealed length.
func readAll(t *testing.T, e *testEnv, n int) ([]byte, uint64) {
	t.Helper()
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(uint64(n))
	return sink.input, sink.waitInputEOS()
}

// TestUnconfirmedEpochStartDoesNotStrand: attempt 1's epoch-marker write
// hangs and its HELLO is answered ERROR{store}; the store then answers
// again and the pod is replaced. Attempt 2's HELLO confirms attempt 1's
// start, starts its own epoch, and the run completes with the exact bytes.
func TestUnconfirmedEpochStartDoesNotStrand(t *testing.T) {
	for name, land := range epochCases() {
		t.Run(name, func(t *testing.T) {
			he := &hangingEpoch{land: land}
			e := newTestEnv(t, pipeline(stream.ModeAtomic), withStoreBound(stallBound), func(c *Config) {
				he.Store = c.Store
				c.Store = he
			})
			he.armed.Store(true)
			firstError(t, e.addr, &wire.Hello{Token: token("src", 1)})
			require.False(t, he.armed.Load(), "the marker write was attempted")

			data := payload(2500, 4)
			src := dial(t, e.addr)
			ack := src.hello(token("src", 2), false)
			require.Equal(t, 2, ack.Epoch)
			src.sendData(out, 0, data)
			src.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
			src.waitAck(out, uint64(len(data)))

			got, length := readAll(t, e, len(data))
			require.Equal(t, data, got)
			require.Equal(t, uint64(len(data)), length)
			require.Equal(t, data, e.content("src", "output"))
			require.True(t, e.exists(stream.EpochKey(e.cfg.Prefix, e.key("src", "output"), 1, 0)),
				"attempt 1's start confirmed")
		})
	}
}

// TestStallWhileProducingThenNewAttempt (done criterion 8, a write cut off
// mid-run): a source has produced part of its output when the store stops
// taking writes; more bytes are in flight and the pod is replaced. The new
// attempt's HELLO is answered ERROR{store} within the bound. Once the store
// answers again an attempt after it is admitted, resends from what is
// durable, and the reader gets every byte once. "segments" stalls every
// put; the other cases cut off only the new attempt's epoch marker.
func TestStallWhileProducingThenNewAttempt(t *testing.T) {
	cases := map[string]*bool{"segments": nil}
	for name, land := range epochCases() {
		cases[name] = &land
	}
	for name, land := range cases {
		t.Run(name, func(t *testing.T) {
			he := &hangingEpoch{}
			if land != nil {
				he.land = *land
			}
			e := newTestEnv(t, pipeline(stream.ModeReplay), withStoreBound(stallBound), func(c *Config) {
				he.Store = c.Store
				c.Store = he
			})
			data := payload(6000, 9)
			half := 3000
			src := dial(t, e.addr)
			src.hello(token("src", 1), false)
			src.sendData(out, 0, data[:half])
			src.waitAck(out, uint64(half))

			release := func() {}
			if land == nil {
				release = e.mem.Stall(objstore.OpPut)
				src.sendData(out, uint64(half), data[half:half+1500])
				src.ping()
			} else {
				he.armed.Store(true)
			}
			src.close()
			firstError(t, e.addr, &wire.Hello{Token: token("src", 2)})
			release()
			require.False(t, he.armed.Load(), "the epoch marker write was attempted")

			c := dial(t, e.addr)
			ack := c.hello(token("src", 3), false)
			require.Len(t, ack.Outputs, 1)
			at := ack.Outputs[0].Durable
			require.GreaterOrEqual(t, at, uint64(half), "acknowledged bytes are kept")
			c.sendData(out, at, data[at:])
			c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
			c.waitAck(out, uint64(len(data)))

			got, length := readAll(t, e, len(data))
			require.Equal(t, data, got)
			require.Equal(t, uint64(len(data)), length)
			require.Equal(t, data, e.content("src", "output"))
		})
	}
}

// TestSettledStartIsRefreshedBeforeTheNextEpoch: coordinator A holds an
// unconfirmed start of epoch 2 at 1000 (its write hung: the marker's after
// it landed, or the successor key's before it did, so that the start never
// reached the store and does not stand in B's way). Meanwhile
// coordinator B, which also believes it owns the run, starts epoch 3 and
// writes and releases bytes up to 1500. Attempt 4's HELLO on A confirms
// the pending start, then brings the log up to date before deciding: the
// epoch starts at 1500, released bytes are never cut, the run is not
// fenced, and the reader gets every byte once.
func TestSettledStartIsRefreshedBeforeTheNextEpoch(t *testing.T) {
	for name, land := range epochCases() {
		t.Run(name, func(t *testing.T) {
			he := &hangingEpoch{land: land, onKey: !land}
			a := newTestEnv(t, pipeline(stream.ModeReplay), withStoreBound(stallBound), func(c *Config) {
				he.Store = c.Store
				c.Store = he
			})
			data := payload(3000, 5)
			src := dial(t, a.addr)
			src.hello(token("src", 1), false)
			src.sendData(out, 0, data[:1000])
			src.waitAck(out, 1000)
			src.close()
			he.armed.Store(true)
			firstError(t, a.addr, &wire.Hello{Token: token("src", 2)})

			b := a.second()
			c := dial(t, b.addr)
			ack := c.hello(token("src", 3), false)
			require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
			c.sendData(out, 1000, data[1000:1500])
			c.waitAck(out, 1500)
			c.close()
			b.eventually(func() bool { return !b.status("src").Connected }, "B's session ended")

			c = dial(t, a.addr)
			ack = c.hello(token("src", 4), false)
			require.Equal(t, uint64(1500), ack.Outputs[0].Durable, "the epoch starts where the store is, not where A's view was")
			c.sendData(out, 1500, data[1500:])
			c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
			c.waitAck(out, uint64(len(data)))

			got, length := readAll(t, a, len(data))
			require.Equal(t, data, got)
			require.Equal(t, uint64(len(data)), length)
			require.Equal(t, data, a.content("src", "output"))
		})
	}
}

// TestReconnectAfterSettledStart: as above (the start's successor key
// hangs without landing), but the attempt that wrote through coordinator B
// reconnects to A (Reconnect). A settles its pending start of epoch 2,
// refreshes, and resumes epoch 3 where B left it; before the settle,
// ResumeEpoch was refused while the start was pending.
func TestReconnectAfterSettledStart(t *testing.T) {
	he := &hangingEpoch{onKey: true}
	a := newTestEnv(t, pipeline(stream.ModeReplay), withStoreBound(stallBound), func(c *Config) {
		he.Store = c.Store
		c.Store = he
	})
	data := payload(2000, 7)
	src := dial(t, a.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, data[:1000])
	src.waitAck(out, 1000)
	src.close()
	he.armed.Store(true)
	firstError(t, a.addr, &wire.Hello{Token: token("src", 2)})

	b := a.second()
	c := dial(t, b.addr)
	c.hello(token("src", 3), false)
	c.sendData(out, 1000, data[1000:1500])
	c.waitAck(out, 1500)
	c.close()
	b.eventually(func() bool { return !b.status("src").Connected }, "B's session ended")

	c = dial(t, a.addr)
	ack := c.hello(token("src", 3), true)
	require.Equal(t, 3, ack.Epoch)
	require.Equal(t, uint64(1500), ack.Outputs[0].Durable)
	c.sendData(out, 1500, data[1500:])
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	c.waitAck(out, uint64(len(data)))
	got, length := readAll(t, a, len(data))
	require.Equal(t, data, got)
	require.Equal(t, uint64(len(data)), length)
}
