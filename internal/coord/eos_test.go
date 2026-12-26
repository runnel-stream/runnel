package coord

import (
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// waitEOSEcho reads frames until port has received n EOS echoes.
func (c *testClient) waitEOSEcho(port uint8, n int) []uint64 {
	c.t.Helper()
	for len(c.eosEchoes[port]) < n {
		m := c.recv()
		if e, ok := m.(*wire.ErrorMsg); ok {
			c.t.Fatalf("waiting for EOS echo on port %d: %+v", port, e)
		}
	}
	return c.eosEchoes[port]
}

func TestOutputEOSEchoedAfterSeal(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(3000, 40))
	c.send(&wire.EOS{Port: out, Bytes: 3000})
	require.Equal(t, []uint64{3000}, c.waitEOSEcho(out, 1))
	require.True(t, e.status("src").Ports[0].Sealed, "echo before seal")
}

// An EOS repeated after the stream was sealed is echoed again; one at
// another length is a protocol error. A reconnect after a seal is answered
// complete (R47), so only the same session can repeat it. The node has a
// second, unsealed port.
func TestOutputEOSIdempotent(t *testing.T) {
	for _, mode := range []stream.Mode{stream.ModeReplay, stream.ModeCheckpoint, stream.ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			nodes := []NodeSpec{{ID: "src", Mode: mode, Outputs: []string{"output", "other"}}}
			e := newTestEnv(t, nodes)
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			data := payload(2500, 41)
			c.sendData(out, 0, data)
			c.send(&wire.EOS{Port: out, Bytes: 2500})
			c.waitEOSEcho(out, 1)
			c.send(&wire.EOS{Port: out, Bytes: 2500})
			require.Equal(t, []uint64{2500, 2500}, c.waitEOSEcho(out, 2))
			c.send(&wire.EOS{Port: out, Bytes: 2400})
			c.expectError(wire.KindProtocol)
			require.Equal(t, data, e.content("src", "output"))
		})
	}
}

func TestInputEOSEchoed(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, payload(4000, 42))
	src.waitAck(out, 4000)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1000)
	sink.waitInput(1000)
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: 600})
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: 700})
	sink.ping()
	require.NotNil(t, sink.inputEOS, "no echo before the PING reply")
	require.Equal(t, uint64(700), *sink.inputEOS)
	require.True(t, e.status("sink").InputPosition == 700)
	sink.close()

	// A reconnect to the same coordinator finds the node, which has no
	// outputs, complete (F1): the shim exits without resending its EOS.
	sink = dial(t, e.addr)
	sink.expectComplete(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: 700})
	sink.close()
	e.eventually(func() bool { return e.status("sink").Done }, "done")
}
