package coord

import (
	"fmt"
	"sync/atomic"
	"time"

	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// checkpointPipeline is src → sink, both in checkpoint mode: the shape
// whose edge may be trimmed.
func checkpointPipeline() []NodeSpec {
	return []NodeSpec{
		{ID: "src", Mode: stream.ModeCheckpoint, Outputs: []string{"output"}},
		{ID: "sink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "output"}},
	}
}

// trimOutside trims src's output to upTo as another owner would (a Log of
// its own on the store, released to released) and deletes the garbage.
func (e *testEnv) trimOutside(upTo, released uint64) {
	e.t.Helper()
	ctx := context.Background()
	l, err := stream.Open(ctx, e.mem, e.cfg.Prefix, e.key("src", "output"), stream.ModeCheckpoint, stream.Options{SegmentBytes: 1024})
	require.NoError(e.t, err)
	defer func() { _ = l.Close() }()
	l.Release(released)
	start, garbage, err := l.Trim(ctx, upTo, nil)
	require.NoError(e.t, err)
	require.Equal(e.t, upTo, start)
	for _, o := range garbage {
		require.NoError(e.t, e.mem.Delete(ctx, o.Key))
	}
}

// writeAndCheckpoint has src's attempt 1 write n bytes and checkpoint all
// of them; it returns the client, still connected.
func writeAndCheckpoint(t *testing.T, e *testEnv, n int) *testClient {
	t.Helper()
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, payload(n, 51))
	src.waitAck(out, uint64(n))
	checkpointTo(src, 1, 0, uint64(n), `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == uint64(n) }, "checkpoint released")
	return src
}

// TestHelloBelowTheTrimPoint (design B3, "Reads below the trim point"): a
// consumer whose attempt would start below its input's trim point (here
// its first attempt, at 0, of an input trimmed to 2048 by hand) is refused
// at HELLO for good, with both offsets named: ERROR{lost} to a shim of this
// version, ERROR{protocol} to an older one. It is never served a gap.
func TestHelloBelowTheTrimPoint(t *testing.T) {
	for _, tc := range []struct {
		name     string
		features []string
		kind     string
	}{
		{"a shim of this version", []string{names.FeatureLost}, wire.KindLost},
		{"an older shim", nil, wire.KindProtocol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, checkpointPipeline(), func(c *Config) { c.Segment = slowSegments })
			src := writeAndCheckpoint(t, e, 3*1024)
			src.close()
			e.trimOutside(2048, 3*1024)
			e.restart()

			sink := dial(t, e.addr)
			sink.send(&wire.Hello{Token: token("sink", 1), Features: tc.features})
			m := sink.expectError(tc.kind)
			require.Contains(t, m.Message, "input start 0")
			require.Contains(t, m.Message, "trim point 2048")
			require.Empty(t, sink.input)

			// The producer's status reports the trim point.
			src2 := dial(t, e.addr)
			src2.hello(token("src", 2), false)
			require.Equal(t, uint64(2048), e.status("src").Ports[0].Trimmed)
		})
	}
}

// TestDeliveryMeetsTheTrimPoint: the stream is trimmed under a live
// coordinator's feet (by another owner; the coordinator's view still
// begins at 0). Delivery from 0 finds the segment gone, learns from the
// store that it was trimmed, and stops the consumer for good, naming both
// offsets; it is not retried and not taken for a lost segment.
func TestDeliveryMeetsTheTrimPoint(t *testing.T) {
	e := newTestEnv(t, checkpointPipeline(), func(c *Config) {
		c.Segment = slowSegments
		c.Cache = segcache.New(0, nil)
	})
	writeAndCheckpoint(t, e, 3*1024)
	e.trimOutside(2048, 3*1024)

	sink := dial(t, e.addr)
	sink.helloWith(&wire.Hello{Token: token("sink", 1), Features: []string{names.FeatureLost}})
	sink.grant(1 << 20)
	m := sink.expectError(wire.KindLost)
	require.Contains(t, m.Message, "offset 0 is below 2048")
	require.NotContains(t, m.Message, "missing from the store")
	require.Empty(t, sink.input)
	require.Equal(t, wire.KindLost, e.status("sink").LastError.Kind)
}

// contradict writes, as a second owner would that resumed src from an older
// checkpoint without seeing the trim marker, an epoch-start marker of epoch
// 2 at 1024, below the marker at 2048 (fix round 2, ruling P17).
func (e *testEnv) contradict() {
	e.t.Helper()
	k := e.key("src", "output")
	require.NoError(e.t, e.mem.PutIfAbsent(context.Background(), stream.EpochKey(e.cfg.Prefix, k, 2, 1024), nil, wire.CRC32C(nil)))
}

// TestContradictedStreamFailsItsNodes: a stream whose trim marker is
// contradicted (an epoch above the marker's started below it) is lost.
// Every session that meets it is answered with the final kind lost
// (protocol to a shim without the feature), naming the marker and the
// epoch: the consumer whose delivery meets it, the producer whose log is
// then lost, and, after a restart, both HELLOs. The run is not fenced.
func TestContradictedStreamFailsItsNodes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		features []string
		kind     string
	}{
		{"a shim of this version", []string{names.FeatureLost}, wire.KindLost},
		{"an older shim", nil, wire.KindProtocol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, checkpointPipeline(), func(c *Config) {
				c.Segment = slowSegments
				c.Cache = segcache.New(0, nil)
			})
			src := writeAndCheckpoint(t, e, 3*1024)
			e.trimOutside(2048, 3*1024)
			e.contradict()

			sink := dial(t, e.addr)
			sink.helloWith(&wire.Hello{Token: token("sink", 1), Features: tc.features})
			sink.grant(1 << 20)
			m := sink.expectError(tc.kind)
			require.Contains(t, m.Message, "epoch 2 starts at 1024, below the trim marker at 2048")
			require.Empty(t, sink.input)
			// The producer's live session: its log is lost, it fails for good
			// (it said HELLO without the feature: protocol).
			pm := src.expectError(wire.KindProtocol)
			require.Contains(t, pm.Message, "below the trim marker at 2048")
			require.Equal(t, wire.KindProtocol, e.status("src").LastError.Kind)

			// A restarted coordinator: Open refuses the stream, finally.
			e.restart()
			src2 := dial(t, e.addr)
			src2.send(&wire.Hello{Token: token("src", 2), Features: tc.features})
			m = src2.expectError(tc.kind)
			require.Contains(t, m.Message, "below the trim marker at 2048")
			sink2 := dial(t, e.addr)
			sink2.send(&wire.Hello{Token: token("sink", 2), Features: tc.features})
			m = sink2.expectError(tc.kind)
			require.Contains(t, m.Message, "below the trim marker at 2048")
		})
	}
}

// Only the contradiction is final: a stream with a gap (a segment missing
// in the middle, as a listing taken mid-write may show) still answers the
// retryable store error.
func TestAStreamWithAGapIsRetried(t *testing.T) {
	e := newTestEnv(t, checkpointPipeline(), func(c *Config) { c.Segment = slowSegments })
	src := writeAndCheckpoint(t, e, 3*1024)
	src.close()
	require.NoError(t, e.mem.Delete(context.Background(), stream.SegmentKey(e.cfg.Prefix, e.key("src", "output"), 1, 1024)))
	e.restart()
	sink := dial(t, e.addr)
	sink.send(&wire.Hello{Token: token("sink", 1), Features: []string{names.FeatureLost}})
	m := sink.expectError(wire.KindStore)
	require.Contains(t, m.Message, "starts at 2048, expected 1024")
}

// lossEnv is a test env of checkpointPipeline whose run is named
// testRunName and whose log lines are collected.
const testRunName = "my-run"

func lossEnv(t *testing.T, tune ...func(*Config)) (*testEnv, *logLines) {
	logs := &logLines{}
	e := newTestEnv(t, checkpointPipeline(), append([]func(*Config){func(c *Config) {
		c.Segment = slowSegments
		c.Cache = segcache.New(0, nil)
		c.Logf = logs.logf
		c.Topology = staticTopology{RunTopology{Namespace: testNS, RunUID: testRun, Run: testRunName, Nodes: checkpointPipeline()}}
	}}, tune...)...)
	return e, logs
}

// lossLine is what the one loss line of a session holds: the run by
// namespace, UID and name, the node, the attempt, the stream and the
// whole message.
func lossLine(where, node string, attempt int, stream, msg string) []string {
	return []string{where + " " + lostLogPhrase, testNS + "/" + testRun + " (" + testRunName + ")",
		"node " + node + ",", fmt.Sprintf("attempt %d,", attempt), "stream " + stream + ":", msg}
}

// TestFinalLossAtHelloIsLogged (ruling P25): a HELLO answered with the
// final loss is logged by the coordinator, once, with the run, the node,
// the attempt, the stream and the whole message, whatever kind the shim is
// sent (lost, or protocol to an older shim): the pod that got it may be
// gone before an operator looks, and no metric names a loss.
func TestFinalLossAtHelloIsLogged(t *testing.T) {
	for _, features := range [][]string{{names.FeatureLost}, nil} {
		e, logs := lossEnv(t)
		src := writeAndCheckpoint(t, e, 3*1024)
		e.trimOutside(2048, 3*1024)
		e.contradict()
		src.close()
		e.restart() // Open now meets the contradiction at the HELLO

		src2 := dial(t, e.addr)
		src2.send(&wire.Hello{Token: token("src", 2), Features: features})
		m := src2.expectError(map[bool]string{true: wire.KindLost, false: wire.KindProtocol}[features != nil])
		require.Contains(t, m.Message, "below the trim marker at 2048")
		require.Regexp(t, `^epoch \d+ starts at \d+, below the trim marker at 2048`, m.Message, "the facts first")
		require.Eventually(t, func() bool { return logs.count(lossLine("HELLO", "src", 2, "src/output", m.Message)...) == 1 },
			waitFor, 10*time.Millisecond)
		require.Equal(t, 1, logs.count(lostLogPhrase), "one line per session answered with a loss")
	}

	// A consumer whose input would start below the trim point, at its HELLO.
	e, logs := lossEnv(t)
	writeAndCheckpoint(t, e, 3*1024)
	e.trimOutside(2048, 3*1024)
	e.restart()
	sink := dial(t, e.addr)
	sink.send(&wire.Hello{Token: token("sink", 1), Features: []string{names.FeatureLost}})
	m := sink.expectError(wire.KindLost)
	require.Eventually(t, func() bool { return logs.count(lossLine("HELLO", "sink", 1, "src/output", m.Message)...) == 1 },
		waitFor, 10*time.Millisecond)
	require.Equal(t, 1, logs.count(lostLogPhrase))
}

// TestFinalLossInSessionIsLogged (ruling P25): a loss met after the HELLO
// is logged once per session too: the producer's live session whose log
// becomes lost, and the consumer's, whether its delivery's read meets the
// loss or it is idle (waiting for credit, not reading) when another pass
// finds it. Never twice:
// a session with several goroutines that meet it logs one line.
func TestFinalLossInSessionIsLogged(t *testing.T) {
	t.Run("the consumer's read meets it", func(t *testing.T) {
		e, logs := lossEnv(t)
		src := writeAndCheckpoint(t, e, 3*1024)
		e.trimOutside(2048, 3*1024)
		e.contradict()
		sink := dial(t, e.addr)
		sink.helloWith(&wire.Hello{Token: token("sink", 1), Features: []string{names.FeatureLost}})
		sink.grant(1 << 20)
		m := sink.expectError(wire.KindLost)
		pm := src.expectError(wire.KindProtocol)
		require.Eventually(t, func() bool {
			return logs.count(lossLine("session", "sink", 1, "src/output", m.Message)...) == 1 &&
				logs.count(lossLine("session", "src", 1, "src/output", pm.Message)...) == 1
		}, waitFor, 10*time.Millisecond)
		require.Equal(t, 2, logs.count(lostLogPhrase), "one line per session")
	})
	t.Run("an idle consumer and the producer", func(t *testing.T) {
		e, logs := lossEnv(t)
		src := writeAndCheckpoint(t, e, 3*1024)
		sink := dial(t, e.addr)
		sink.helloWith(&wire.Hello{Token: token("sink", 1), Features: []string{names.FeatureLost}})
		sink.grant(3 * 1024)     // its whole window: the delivery then waits for credit,
		sink.waitInput(3 * 1024) // not in a read, when the loss is found
		e.trimOutside(2048, 3*1024)
		e.contradict()
		// Another pass reads the stream from the store and finds the
		// contradiction: the dead-segment pass of the run's janitor.
		r := e.srv.lookupRun(testNS, testRun)
		require.NotNil(t, r)
		r.janitor.pass()
		m := sink.expectError(wire.KindLost)
		pm := src.expectError(wire.KindProtocol)
		require.Contains(t, m.Message, "below the trim marker at 2048")
		require.Regexp(t, `^epoch \d+ starts at \d+, below the trim marker at 2048`, m.Message, "the facts first")
		require.Eventually(t, func() bool {
			return logs.count(lossLine("session", "sink", 1, "src/output", m.Message)...) == 1 &&
				logs.count(lossLine("session", "src", 1, "src/output", pm.Message)...) == 1
		}, waitFor, 10*time.Millisecond)
		require.Equal(t, 2, logs.count(lostLogPhrase), "one line per session")
	})
}

// TestProducerLossFromItsFramesIsLogged (ruling P25): a producer whose
// DATA or EOS meets its lost Log is answered the loss by its reader
// goroutine, not by its watch; the session still writes exactly one line.
// The watch is held in its loop body (past its check of the Log) while the
// Log becomes lost, so it is the frame that meets the loss; released, the
// watch finds the session closing and adds nothing.
func TestProducerLossFromItsFramesIsLogged(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame func(*testClient)
	}{
		{"DATA", func(c *testClient) { c.send(&wire.Data{Port: out, Offset: 3 * 1024, Bytes: payload(16, 52)}) }},
		{"EOS", func(c *testClient) { c.send(&wire.EOS{Port: out, Bytes: 3 * 1024}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				armed   atomic.Bool
				entered = make(chan struct{})
				release = make(chan struct{})
			)
			e, logs := lossEnv(t, func(c *Config) {
				c.watchHook = func(attempt int) {
					if attempt == 1 && armed.CompareAndSwap(true, false) {
						close(entered)
						<-release
					}
				}
			})
			src := writeAndCheckpoint(t, e, 3*1024)
			r := e.srv.lookupRun(testNS, testRun)
			require.NotNil(t, r)
			armed.Store(true)
			r.updateConsumer("src", "output", "sink", 0, false) // wakes the watch
			<-entered                                           // past its check of the Log
			e.trimOutside(2048, 3*1024)
			e.contradict()
			r.janitor.pass() // the Log is lost
			tc.frame(src)
			pm := src.expectError(wire.KindProtocol)
			require.Contains(t, pm.Message, "below the trim marker at 2048")
			close(release)
			require.Eventually(t, func() bool {
				return logs.count(lossLine("session", "src", 1, "src/output", pm.Message)...) == 1
			}, waitFor, 10*time.Millisecond)
			e.eventually(func() bool { return e.status("src").LastError != nil }, "the session ended")
			time.Sleep(50 * time.Millisecond) // a second line would follow the release
			require.Equal(t, 1, logs.count(lostLogPhrase), "one line per session")
		})
	}
}

// TestRetriedHelloIsNotLogged: the retryable answer to a HELLO of a stream
// with a gap is not logged as a loss (nor at all by the HELLO path).
func TestRetriedHelloIsNotLogged(t *testing.T) {
	logs := &logLines{}
	e := newTestEnv(t, checkpointPipeline(), func(c *Config) {
		c.Segment = slowSegments
		c.Logf = logs.logf
	})
	src := writeAndCheckpoint(t, e, 3*1024)
	src.close()
	require.NoError(t, e.mem.Delete(context.Background(), stream.SegmentKey(e.cfg.Prefix, e.key("src", "output"), 1, 1024)))
	e.restart()
	for range 3 {
		sink := dial(t, e.addr)
		sink.send(&wire.Hello{Token: token("sink", 1), Features: []string{names.FeatureLost}})
		sink.expectError(wire.KindStore)
	}
	require.Zero(t, logs.count(lostLogPhrase))
	require.Zero(t, logs.count("expected 1024"))
}

// TestLostLogPhrase pins the phrase of the coordinator's log line for a
// session answered with a final loss: test/kind's soak looks for this
// literal in the coordinators' logs, and a rename here would disarm it.
func TestLostLogPhrase(t *testing.T) {
	require.Equal(t, "answered with a final loss", lostLogPhrase, "change test/kind/soak_test.go's lostLogPhrase with it")
}
