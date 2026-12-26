package coord

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
)

// staleCheckpointScenario: attempt 1 writes 3000 bytes and checkpoints at
// out 1000; attempt 2 starts at 1000; attempt 1's checkpoint at out 3000
// lands afterwards (a dead worker's write); attempt 2 writes 1000..3000
// without a checkpoint. It returns attempt 2's bytes.
func staleCheckpointScenario(t *testing.T, e *testEnv) []byte {
	t.Helper()
	feed(e, 1000)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	receiveAll(c)
	c.sendData(out, 0, payload(3000, 40))
	c.waitAck(out, 3000)
	checkpointTo(c, 1, 100, 1000, `{"a":1}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 1000 }, "released 1000")
	c.close()

	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	require.NoError(t, stream.SaveCheckpoint(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src",
		stream.Checkpoint{Seq: 2, Epoch: 1, In: 300, Out: map[string]uint64{"output": 3000}, State: json.RawMessage(`{"a":2}`)}))
	two := payload(2000, 41)
	c.sendData(out, 1000, two)
	c.waitAck(out, 3000)
	c.close()
	return two
}

// F2: a checkpoint of a dead attempt stored after a newer attempt started
// below its Out releases nothing and is not resumed from.
func TestStaleEpochCheckpointIgnored(t *testing.T) {
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
	staleCheckpointScenario(t, e)
	e.restart()

	// The consumer, connecting first, sees only what the valid checkpoint
	// released.
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(1000)
	sink.expectNoInput()
	require.Equal(t, payload(3000, 40)[:1000], sink.input)

	c := dial(t, e.addr)
	ack := c.hello(token("src", 2), true)
	require.Equal(t, uint64(1000), ack.Outputs[0].Released)
	require.Equal(t, uint64(3000), ack.Outputs[0].Durable)
	require.Equal(t, uint64(3), ack.NextCheckpointSeq, "follows the highest stored sequence")
	require.Equal(t, uint64(1000), e.status("src").Ports[0].Released)
	c.close()

	// A new attempt resumes from the valid checkpoint, not the stale one.
	c = dial(t, e.addr)
	ack = c.hello(token("src", 3), false)
	require.Equal(t, uint64(100), ack.InputStart)
	require.JSONEq(t, `{"a":1}`, string(ack.State))
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	require.Equal(t, uint64(1000), ack.Outputs[0].Released)
	require.Equal(t, uint64(3), ack.NextCheckpointSeq)
	require.Equal(t, payload(3000, 40)[:1000], e.content("src", "output"))
}

// F2: once the live attempt checkpoints after the stale checkpoint, its
// own checkpoint releases its bytes.
func TestStaleEpochCheckpointThenOwnCheckpoint(t *testing.T) {
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
	two := staleCheckpointScenario(t, e)
	e.restart()

	c := dial(t, e.addr)
	ack := c.hello(token("src", 2), true)
	require.Equal(t, uint64(1000), ack.Outputs[0].Released)
	receiveAll(c)
	checkpointTo(c, ack.NextCheckpointSeq, 200, 3000, `{"b":1}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 3000 }, "released 3000")
	require.Equal(t, append(payload(3000, 40)[:1000:1000], two...), e.content("src", "output"))
	c.close()

	c = dial(t, e.addr)
	ack = c.hello(token("src", 3), false)
	require.Equal(t, uint64(200), ack.InputStart)
	require.JSONEq(t, `{"b":1}`, string(ack.State))
	require.Equal(t, uint64(3000), ack.Outputs[0].Durable)
}

// F2: a checkpoint of an older epoch whose Out lies at or below the newer
// epoch's start stays valid and is used, also by a fresh coordinator.
func TestOlderEpochCheckpointStillValid(t *testing.T) {
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
	feed(e, 1000)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	receiveAll(c)
	c.sendData(out, 0, payload(3000, 42))
	c.waitAck(out, 3000)
	checkpointTo(c, 1, 100, 1000, `{"a":1}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 1000 }, "released 1000")
	c.close()

	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	c.sendData(out, 1000, payload(500, 43))
	c.waitAck(out, 1500)
	c.close()
	e.restart()

	c = dial(t, e.addr)
	ack = c.hello(token("src", 2), true)
	require.Equal(t, uint64(1000), ack.Outputs[0].Released)
	require.Equal(t, uint64(1500), ack.Outputs[0].Durable)
	c.close()

	c = dial(t, e.addr)
	ack = c.hello(token("src", 3), false)
	require.Equal(t, uint64(100), ack.InputStart)
	require.JSONEq(t, `{"a":1}`, string(ack.State))
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	require.Equal(t, uint64(1000), ack.Outputs[0].Released)
	require.Equal(t, uint64(2), ack.NextCheckpointSeq)
}
