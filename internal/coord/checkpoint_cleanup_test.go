package coord

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// checkpointPass runs one timed pass of the run's janitor over the old
// checkpoints and waits for the deleter.
func (e *testEnv) checkpointPass() {
	e.t.Helper()
	r := e.srv.lookupRun(testNS, testRun)
	require.NotNil(e.t, r, "run not held")
	r.janitor.checkpointPass()
	require.NoError(e.t, e.srv.deleter.flush(context.Background()))
}

// checkpointSeqs lists node's stored checkpoint sequence numbers.
func (e *testEnv) checkpointSeqs(node string) []uint64 {
	e.t.Helper()
	seqs, err := stream.ListCheckpoints(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, node)
	require.NoError(e.t, err)
	return seqs
}

// lateCheckpoint stores a checkpoint of an older attempt directly, as a
// write that was in flight when the attempt was replaced lands.
func (e *testEnv) lateCheckpoint(node string, ck stream.Checkpoint) {
	e.t.Helper()
	require.NoError(e.t, stream.SaveCheckpoint(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, node, ck))
}

// checkpointsTo has src's client c checkpoint seq from..to with out
// growing by step from base, waiting until each is stored.
func checkpointsTo(e *testEnv, c *testClient, from, to, base, step uint64) {
	e.t.Helper()
	for seq := from; seq <= to; seq++ {
		checkpointTo(c, seq, 0, base+(seq-from+1)*step, `{}`)
		e.eventually(func() bool { return slices.Contains(e.checkpointSeqs("src"), seq) }, "checkpoint stored")
	}
}

func seqs(from, to uint64, more ...uint64) []uint64 {
	var out []uint64
	for s := from; s <= to; s++ {
		out = append(out, s)
	}
	return append(out, more...)
}

// recordingStore watches the attempt records of node src and the listings
// of its checkpoints: it can fail the record writes, and hold a listing of
// the checkpoints after reporting whether the record of attempt existed
// when it began.
type recordingStore struct {
	objstore.Store
	ckDir, record string

	mu         sync.Mutex
	failRecord bool
	hold       chan struct{} // nil: listings pass
	listed     chan bool     // per held listing: the record existed
	ops        []string      // "record", "list" in order
}

// arm resets the calls seen and holds the next listings of the
// checkpoints, which report whether record exists.
func (s *recordingStore) arm(record string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record, s.ops = record, nil
	s.hold, s.listed = make(chan struct{}), make(chan bool, 4)
}

func (s *recordingStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	s.mu.Lock()
	watched, fail := key == s.record, s.failRecord
	if watched {
		s.ops = append(s.ops, "record")
	}
	s.mu.Unlock()
	if watched && fail {
		return errors.New("the store refuses the record")
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

func (s *recordingStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if prefix == s.ckDir {
		s.mu.Lock()
		s.ops = append(s.ops, "list")
		hold, record, listed := s.hold, s.record, s.listed
		s.mu.Unlock()
		if hold != nil {
			_, _, err := s.Store.Head(ctx, record)
			listed <- err == nil
			select {
			case <-hold:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return s.Store.List(ctx, prefix)
}

func (s *recordingStore) calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.ops...)
}

// TestAttemptRecordedBeforeChoice: the attempt record of a checkpoint-mode
// node exists before its checkpoints are listed for its resume point, and a
// HELLO whose record cannot be written is answered retryably without
// choosing.
func TestAttemptRecordedBeforeChoice(t *testing.T) {
	rec := &recordingStore{}
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		rec.Store = c.Store
		rec.ckDir = stream.CheckpointPrefix(c.Prefix, testNS, testRun, "src")
		rec.record = stream.AttemptKey(c.Prefix, testNS, testRun, "src", 1)
		c.Store = rec
	})

	rec.mu.Lock()
	rec.failRecord = true
	rec.mu.Unlock()
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 1)})
	c.expectError(wire.KindStore)
	require.Equal(t, []string{"record"}, rec.calls(), "nothing was listed to choose from")

	rec.mu.Lock()
	rec.failRecord = false
	rec.mu.Unlock()
	// hello has a client say HELLO for attempt a with the listing held and
	// checks the order of calls.
	hello := func(a int, reconnect bool) (*testClient, *wire.HelloAck) {
		t.Helper()
		rec.arm(stream.AttemptKey(e.cfg.Prefix, testNS, testRun, "src", a))
		c := dial(t, e.addr)
		acked := make(chan *wire.HelloAck, 1)
		go func() { acked <- c.hello(token("src", a), reconnect) }()
		require.True(t, <-rec.listed, "the record exists when the listing begins")
		rec.mu.Lock()
		close(rec.hold)
		rec.mu.Unlock()
		ack := <-acked
		require.Equal(t, []string{"record", "list"}, rec.calls())
		require.True(t, e.exists(stream.AttemptKey(e.cfg.Prefix, testNS, testRun, "src", a)))
		return c, ack
	}
	_, ack := hello(1, false)
	require.Equal(t, uint64(1), ack.NextCheckpointSeq)
	// A reconnect to a fresh coordinator records (finding its record)
	// before it lists.
	e.restart()
	c, _ = hello(1, true)
	// The supersede path: attempt 2 while attempt 1's session is live.
	hello(2, false)
	c.close()
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	require.Empty(t, e.mem.Keys(stream.AttemptsPrefix(e.cfg.Prefix, testNS, testRun, "sink")), "a replay node records nothing")
}

// TestLateCheckpointNotResumed (design done criterion 5, second half): a
// checkpoint of attempt 1 stored after attempt 2 started and checkpointed,
// with a higher sequence number and an older in, is not resumed from:
// attempt 3, and attempt 4 after a coordinator restart (attempt 3 stored
// nothing), resume from attempt 2's checkpoint and get their input from
// there, intact.
func TestLateCheckpointNotResumed(t *testing.T) {
	t.Run("node with outputs", func(t *testing.T) {
		e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
		feed(e, 1000)
		input := payload(1000, 99)
		one, two := payload(1000, 40), payload(500, 41)

		c := dial(t, e.addr)
		c.hello(token("src", 1), false)
		receiveAll(c)
		c.sendData(out, 0, one)
		c.waitAck(out, 1000)
		checkpointTo(c, 1, 100, 1000, `{"a":1}`)
		e.eventually(func() bool { return e.status("src").Ports[0].Released == 1000 }, "released 1000")
		c.close()

		c = dial(t, e.addr)
		ack := c.hello(token("src", 2), false)
		require.Equal(t, uint64(100), ack.InputStart)
		require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
		receiveAll(c)
		c.sendData(out, 1000, two)
		c.waitAck(out, 1500)
		checkpointTo(c, ack.NextCheckpointSeq, 300, 1500, `{"b":1}`)
		e.eventually(func() bool { return e.status("src").Ports[0].Released == 1500 }, "released 1500")
		// Attempt 1's write that was in flight lands: valid (its out is
		// epoch 2's start), with a jumped sequence number and an older in.
		e.lateCheckpoint("src", stream.Checkpoint{Seq: 900, Epoch: 1, In: 200, Out: map[string]uint64{"output": 1000},
			State: json.RawMessage(`{"a":2}`)})
		c.close()

		resumes := func(c *testClient, a int) {
			t.Helper()
			ack := c.hello(token("src", a), false)
			require.Equal(t, uint64(300), ack.InputStart)
			require.JSONEq(t, `{"b":1}`, string(ack.State))
			require.Equal(t, uint64(1500), ack.Outputs[0].Durable)
			require.Equal(t, uint64(1500), ack.Outputs[0].Released)
			require.Equal(t, uint64(901), ack.NextCheckpointSeq)
			receiveAll(c)
			require.Equal(t, input[300:], c.input, "the input from attempt 2's checkpoint, intact")
		}
		c = dial(t, e.addr)
		resumes(c, 3)
		c.close()
		e.restart()
		c = dial(t, e.addr)
		resumes(c, 4)
		require.Equal(t, append(one[:1000:1000], two...), e.content("src", "output"))
	})

	t.Run("sink", func(t *testing.T) {
		e := newTestEnv(t, []NodeSpec{
			{ID: "up", Mode: stream.ModeReplay, Outputs: []string{"output"}},
			{ID: "sink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "up", Port: "output"}},
		})
		feed(e, 1000)
		input := payload(1000, 99)
		stored := func(n int) {
			t.Helper()
			e.eventually(func() bool { return e.storedCheckpoints("sink") == n }, "checkpoint stored")
		}

		c := dial(t, e.addr)
		c.hello(token("sink", 1), false)
		receiveAll(c)
		c.send(&wire.Checkpoint{Seq: 1, In: 100, State: json.RawMessage(`{"a":1}`)})
		stored(1)
		c.close()

		c = dial(t, e.addr)
		ack := c.hello(token("sink", 2), false)
		require.Equal(t, uint64(100), ack.InputStart)
		receiveAll(c)
		c.send(&wire.Checkpoint{Seq: ack.NextCheckpointSeq, In: 300, State: json.RawMessage(`{"b":1}`)})
		stored(2)
		// For a node without outputs every checkpoint is valid.
		e.lateCheckpoint("sink", stream.Checkpoint{Seq: 900, Epoch: 1, In: 200, State: json.RawMessage(`{"a":2}`)})
		c.close()

		resumes := func(c *testClient, a int) {
			t.Helper()
			ack := c.hello(token("sink", a), false)
			require.Equal(t, uint64(300), ack.InputStart)
			require.JSONEq(t, `{"b":1}`, string(ack.State))
			require.Equal(t, uint64(901), ack.NextCheckpointSeq)
			receiveAll(c)
			require.Equal(t, input[300:], c.input, "the input from attempt 2's checkpoint, intact")
		}
		c = dial(t, e.addr)
		resumes(c, 3)
		c.close()
		e.restart()
		c = dial(t, e.addr)
		resumes(c, 4)
	})
}

// TestOldCheckpointsDeleted: a pass keeps the checkpoint recovery would
// choose, the 16 that order directly below it and what orders above it,
// and deletes the rest; the one with the highest sequence number is kept
// although it orders below the choice by attempt.
func TestOldCheckpointsDeleted(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), withMetrics(m))
	data := payload(1200, 7)

	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, data[:1000])
	c.waitAck(out, 1000)
	checkpointsTo(e, c, 1, 100, 0, 10)
	e.checkpointPass()
	require.Equal(t, seqs(84, 100), e.checkpointSeqs("src"))
	c.close()

	// The next HELLO lists a short directory and resumes from the choice.
	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, uint64(1000), ack.Outputs[0].Durable)
	require.Equal(t, uint64(101), ack.NextCheckpointSeq)
	c.sendData(out, 1000, data[1000:])
	c.waitAck(out, 1200)
	checkpointsTo(e, c, 101, 120, 1000, 10)
	e.lateCheckpoint("src", stream.Checkpoint{Seq: 900, Epoch: 1, Out: map[string]uint64{"output": 1000}})
	e.checkpointPass()
	require.Equal(t, seqs(104, 120, 900), e.checkpointSeqs("src"),
		"attempt 1's 900 orders below 16 of attempt 2's, and is kept as the highest")
	deleted, _ := value(collect(), metricDeletedObjects, attrReason, reasonCheckpoint)
	require.Equal(t, int64(83+20), deleted)
	c.close()

	c = dial(t, e.addr)
	ack = c.hello(token("src", 3), false)
	require.Equal(t, uint64(1200), ack.Outputs[0].Durable)
	require.Equal(t, uint64(901), ack.NextCheckpointSeq, "no sequence number is reused")
	require.Equal(t, data, e.content("src", "output"))
}

// TestCleanupDecidesFromTheStore (Review Focus 2): a coordinator whose
// view is old (it has not seen attempt 3 or its epoch, started through
// another coordinator) decides from the attempt records and epoch markers
// it lists. By its own view (attempt 2 newest, with checkpoints) it would
// delete; by the store attempt 3 is newest and has stored none, so it
// decides nothing. Once attempt 3 has checkpointed, cleanup keeps what a
// fresh coordinator chooses.
func TestCleanupDecidesFromTheStore(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	data := payload(400, 9)

	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, data[:50])
	c.waitAck(out, 50)
	checkpointsTo(e, c, 1, 5, 0, 10)
	c.close()
	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, uint64(50), ack.Outputs[0].Durable)
	c.sendData(out, 50, data[50:400])
	c.waitAck(out, 400)
	checkpointsTo(e, c, 6, 35, 50, 10) // 35 at out 350
	c.close()

	// Another coordinator that also believes it owns the run starts
	// attempt 3 at 350.
	b := e.second()
	c3 := dial(t, b.addr)
	ack = c3.hello(token("src", 3), false)
	require.Equal(t, uint64(350), ack.Outputs[0].Durable)
	// Attempt 2's write in flight lands, past epoch 3's start.
	late := stream.Checkpoint{Seq: 900, Epoch: 2, Out: map[string]uint64{"output": 400}}
	e.lateCheckpoint("src", late)
	r := e.srv.lookupRun(testNS, testRun)
	r.janitor.checkpointStored("src", stream.CheckpointKey(e.cfg.Prefix, testNS, testRun, "src", 900), &late)
	r.mu.Lock()
	require.Equal(t, 2, r.nodes["src"].outputs[0].log.MaxEpoch(), "the first coordinator's view is old")
	r.mu.Unlock()

	e.checkpointPass()
	require.Equal(t, seqs(1, 35, 900), e.checkpointSeqs("src"), "attempt 3, newest in the store, has stored none")

	checkpointsTo(b, c3, 36, 36, 340, 10) // attempt 3's first, at 350
	c3.close()
	b.checkpointPass()
	require.Equal(t, seqs(21, 36, 900), e.checkpointSeqs("src"),
		"36, then 900 (attempt 2, invalid) and 35..21 below it")

	fresh := e.second()
	c = dial(t, fresh.addr)
	ack = c.hello(token("src", 4), false)
	require.Equal(t, uint64(350), ack.Outputs[0].Durable, "a fresh coordinator chooses 36, kept")
	require.Equal(t, uint64(901), ack.NextCheckpointSeq)
}

// TestCleanupCrash (Review Focus 1): the deletion of old checkpoints is cut
// short; the node resumes from the same checkpoint meanwhile, and the next
// pass finishes.
func TestCleanupCrash(t *testing.T) {
	var broken *brokenDeletes
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		broken = &brokenDeletes{Store: c.Store}
		c.Store = broken
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(600, 3))
	c.waitAck(out, 600)
	checkpointsTo(e, c, 1, 60, 0, 10)
	c.close()

	e.mem.FailDeleteManyAfter(20, errors.New("cut short"))
	e.checkpointPass()
	require.Equal(t, seqs(21, 60), e.checkpointSeqs("src"), "half of them deleted")
	e.checkpointPass() // the store refuses deletes now
	require.Equal(t, seqs(21, 60), e.checkpointSeqs("src"))

	broken.heal()
	e.checkpointPass()
	require.Equal(t, seqs(44, 60), e.checkpointSeqs("src"))

	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, uint64(600), ack.Outputs[0].Durable)
	require.Equal(t, uint64(61), ack.NextCheckpointSeq)
}

// TestCleanupOlderRun: a run started by an older version has no attempt
// records; it is still under the old rule and nothing is deleted.
func TestCleanupOlderRun(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(400, 4))
	c.waitAck(out, 400)
	checkpointsTo(e, c, 1, 40, 0, 10)
	c.close()
	// As the previous version left it: no records.
	require.NoError(t, e.mem.DeleteMany(context.Background(), e.mem.Keys(stream.AttemptsPrefix(e.cfg.Prefix, testNS, testRun, "src"))))
	e.checkpointPass()
	require.Equal(t, seqs(1, 40), e.checkpointSeqs("src"))
}

// pendingEpochStore fails every epoch marker write while armed.
type pendingEpochStore struct {
	objstore.Store
	mu   sync.Mutex
	fail bool
}

func (s *pendingEpochStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	s.mu.Lock()
	fail := s.fail && strings.HasSuffix(key, ".epoch")
	s.mu.Unlock()
	if fail {
		return errors.New("the marker write timed out")
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

// TestCleanupWaitsForPendingStart: while an epoch start of the node is
// unconfirmed in this process (the HELLO's choice counts it, the store
// does not show it), nothing is decided; once settled, the next pass does.
func TestCleanupWaitsForPendingStart(t *testing.T) {
	ps := &pendingEpochStore{}
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		ps.Store = c.Store
		c.Store = ps
	}, withWriteTimeout(200*time.Millisecond))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(400, 5))
	c.waitAck(out, 400)
	checkpointsTo(e, c, 1, 40, 0, 10)
	c.close()

	ps.mu.Lock()
	ps.fail = true
	ps.mu.Unlock()
	c = dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindStore)
	e.checkpointPass()
	require.Len(t, e.checkpointSeqs("src"), 40, "nothing decided while the start is pending")

	ps.mu.Lock()
	ps.fail = false
	ps.mu.Unlock()
	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, uint64(400), ack.Outputs[0].Durable)
	e.checkpointPass()
	require.Len(t, e.checkpointSeqs("src"), 40, "attempt 2, recorded, has stored none")
	checkpointsTo(e, c, 41, 41, 390, 10)
	e.checkpointPass()
	require.Equal(t, seqs(25, 41), e.checkpointSeqs("src"))
}

// TestCleanupWaitsForHello: a pass while a HELLO of the node runs decides
// nothing (that attempt may have listed before the pass and write its epoch
// marker after it); the next pass does.
func TestCleanupWaitsForHello(t *testing.T) {
	rec := &recordingStore{}
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		rec.Store = c.Store
		rec.ckDir = stream.CheckpointPrefix(c.Prefix, testNS, testRun, "src")
		rec.record = stream.AttemptKey(c.Prefix, testNS, testRun, "src", 2)
		c.Store = rec
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(400, 6))
	c.waitAck(out, 400)
	checkpointsTo(e, c, 1, 40, 0, 10)
	c.close()

	rec.mu.Lock()
	rec.hold, rec.listed = make(chan struct{}), make(chan bool, 4)
	rec.mu.Unlock()
	c = dial(t, e.addr)
	acked := make(chan *wire.HelloAck, 1)
	go func() { acked <- c.hello(token("src", 2), false) }()
	require.True(t, <-rec.listed)
	e.checkpointPass()
	require.Len(t, e.checkpointSeqs("src"), 40, "nothing decided while a HELLO runs")
	close(rec.hold)
	require.Equal(t, uint64(400), (<-acked).Outputs[0].Durable)
	checkpointsTo(e, c, 41, 41, 390, 10)
	e.checkpointPass()
	require.Equal(t, seqs(25, 41), e.checkpointSeqs("src"))
}

// TestCleanupWaitsForEveryCoordinator: old checkpoints are deleted only
// once every member of the membership has announced names.CapTrim without
// interruption for the settle period (one of the previous version starts
// attempts without recording them); an empty membership or a member
// without it closes the gate at once and restarts the period.
func TestCleanupWaitsForEveryCoordinator(t *testing.T) {
	set := member.NewSet("a")
	clock := newFakeClock()
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		c.CanTrim = func() bool { return member.AllHave(set.Members(), names.CapTrim) }
		c.TrimChanged = set.Changed
		c.trimNow = clock.Now
	})
	trim := []string{names.CapTrim}
	// replace changes the membership and waits until this process has
	// observed it (its watcher may observe later; a pass observes too).
	replace := func(ms ...member.Member) {
		set.Replace(ms)
		e.srv.trimGate.open()
	}
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(600, 8))
	c.waitAck(out, 600)
	checkpointsTo(e, c, 1, 40, 0, 10)

	e.checkpointPass()
	require.Len(t, e.checkpointSeqs("src"), 40, "an empty membership")
	replace(member.Member{ID: "a", Caps: trim}, member.Member{ID: "b"})
	clock.Advance(time.Hour)
	e.checkpointPass()
	require.Len(t, e.checkpointSeqs("src"), 40, "b is of the previous version")
	replace(member.Member{ID: "a", Caps: trim}) // b leaves
	clock.Advance(2*time.Minute - time.Second)
	e.checkpointPass()
	require.Len(t, e.checkpointSeqs("src"), 40, "the settle period is not served yet")
	clock.Advance(time.Second)
	e.checkpointPass()
	require.Equal(t, seqs(24, 40), e.checkpointSeqs("src"), "every member announced it for the settle period")

	checkpointsTo(e, c, 41, 60, 400, 10)
	replace(member.Member{ID: "a", Caps: trim}, member.Member{ID: "c"}) // c of the previous version appears
	replace(member.Member{ID: "a", Caps: trim})                         // and is gone at once
	e.checkpointPass()
	require.Equal(t, seqs(24, 60), e.checkpointSeqs("src"), "the gate closed at once and the period restarted")
	clock.Advance(2 * time.Minute)
	e.checkpointPass()
	require.Equal(t, seqs(44, 60), e.checkpointSeqs("src"))
}

// TestCleanupGateRecheckedBeforeQueueing: the gate is asked again just
// before a decision is queued; one that closed during the pass drops the
// decision, and the node is looked at again.
func TestCleanupGateRecheckedBeforeQueueing(t *testing.T) {
	var (
		mu     sync.Mutex
		answer = []bool{true, true, false} // at New, at the pass's start, before queueing
	)
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		c.TrimSettle = -1
		c.CanTrim = func() bool {
			mu.Lock()
			defer mu.Unlock()
			if len(answer) == 0 {
				return true
			}
			a := answer[0]
			answer = answer[1:]
			return a
		}
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(400, 8))
	c.waitAck(out, 400)
	checkpointsTo(e, c, 1, 40, 0, 10)
	e.checkpointPass()
	require.Len(t, e.checkpointSeqs("src"), 40, "the gate closed during the pass")
	e.checkpointPass()
	require.Equal(t, seqs(24, 40), e.checkpointSeqs("src"))
}

// TestTrimGate: the settle period, measured from this process's own
// observations, starts at the first observation of a process.
func TestTrimGate(t *testing.T) {
	set := member.NewSet("a")
	set.Replace([]member.Member{{ID: "a", Caps: []string{names.CapTrim}}})
	clock := newFakeClock()
	g := newTrimGate(func() bool { return member.AllHave(set.Members(), names.CapTrim) }, set.Changed, time.Minute, clock.Now)
	defer g.close()
	require.False(t, g.open(), "a process that has just started has not served the period")
	clock.Advance(time.Minute)
	require.True(t, g.open())
	set.Replace(nil)
	require.Eventually(t, func() bool { return !g.open() }, waitFor, time.Millisecond, "an empty membership closes it")
	require.True(t, newTrimGate(nil, nil, time.Hour, clock.Now).open(), "no CanTrim: always open")
}

// slowCheckpointGets delays every read of a checkpoint object.
type slowCheckpointGets struct {
	objstore.Store
	delay time.Duration
	mu    sync.Mutex
	gets  int
}

func (s *slowCheckpointGets) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.Contains(key, "/checkpoints/") {
		s.mu.Lock()
		s.gets++
		s.mu.Unlock()
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return s.Store.Get(ctx, key)
}

func (s *slowCheckpointGets) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets
}

// TestSlowStoreChoiceProgresses: a stale attempt 1 stored 300 checkpoints
// past epoch 2's start (all invalid) above the valid one, and the store is
// so slow that the walk does not fit one HELLO's bound. Each HELLO is
// answered retryably, and the next one, with the checkpoints read before
// remembered, gets further, until one chooses.
func TestSlowStoreChoiceProgresses(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(200, 2))
	c.waitAck(out, 200)
	checkpointsTo(e, c, 1, 1, 0, 100)
	c.close()
	c = dial(t, e.addr)
	require.Equal(t, uint64(100), c.hello(token("src", 2), false).Outputs[0].Durable)
	c.close()
	for seq := uint64(2); seq <= 301; seq++ {
		e.lateCheckpoint("src", stream.Checkpoint{Seq: seq, Epoch: 1, Out: map[string]uint64{"output": 200}})
	}

	slow := &slowCheckpointGets{Store: e.cfg.Store, delay: 3 * time.Millisecond}
	e.cfg.Store, e.cfg.StoreBound = slow, 300*time.Millisecond
	e.restart()
	var (
		ack   *wire.HelloAck
		tries int
		reads []int
	)
	for tries = 1; tries <= 40 && ack == nil; tries++ {
		before := slow.count()
		c = dial(t, e.addr)
		c.send(&wire.Hello{Token: token("src", 3)})
		switch m := c.recv().(type) {
		case *wire.HelloAck:
			ack = m
		case *wire.ErrorMsg:
			require.Equal(t, wire.KindStore, m.Kind, m.Message)
		default:
			t.Fatalf("want HELLO_ACK or ERROR, got %#v", m)
		}
		reads = append(reads, slow.count()-before)
		c.close()
	}
	require.NotNil(t, ack, "no HELLO chose; reads per HELLO %v", reads)
	require.Greater(t, len(reads), 1, "the first HELLO did not fit the bound")
	require.Equal(t, uint64(100), ack.Outputs[0].Durable, "resumed from the valid checkpoint below them")
	require.Equal(t, uint64(302), ack.NextCheckpointSeq)
	require.Less(t, reads[len(reads)-1], 301, "the last HELLO read only what it had not read before")
}

// gatedPut holds the write of one key until released.
type gatedPut struct {
	objstore.Store
	key     string
	entered chan struct{}
	release chan struct{}
}

func (g *gatedPut) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if key == g.key {
		close(g.entered)
		<-g.release // the write lands later, whatever the caller does meanwhile
	}
	return g.Store.PutIfAbsent(ctx, key, data, crc)
}

// TestLateCheckpointOfOwnWorker (design done criterion 5): attempt 1's own
// checkpoint worker, at the coordinator that served it, holds a write with
// a jumped sequence number in flight while attempt 2 starts at another
// coordinator and checkpoints; the write then lands. Attempt 3 resumes from
// attempt 2's checkpoint, its input intact.
func TestLateCheckpointOfOwnWorker(t *testing.T) {
	var gate *gatedPut
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint), func(c *Config) {
		gate = &gatedPut{Store: c.Store, key: stream.CheckpointKey(c.Prefix, testNS, testRun, "src", 900),
			entered: make(chan struct{}), release: make(chan struct{})}
		c.Store = gate
	})
	feed(e, 1000)
	input := payload(1000, 99)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	receiveAll(c)
	c.sendData(out, 0, payload(1000, 40))
	c.waitAck(out, 1000)
	checkpointTo(c, 1, 100, 1000, `{"a":1}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 1000 }, "released 1000")
	checkpointTo(c, 900, 200, 1000, `{"a":2}`)
	<-gate.entered
	c.close()

	b := e.second()
	c2 := dial(t, b.addr)
	ack := c2.hello(token("src", 2), false)
	require.Equal(t, uint64(100), ack.InputStart)
	require.Equal(t, uint64(2), ack.NextCheckpointSeq)
	receiveAll(c2)
	c2.sendData(out, 1000, payload(500, 41))
	c2.waitAck(out, 1500)
	checkpointTo(c2, 2, 300, 1500, `{"b":1}`)
	e.eventually(func() bool { return slices.Contains(e.checkpointSeqs("src"), 2) }, "attempt 2's checkpoint stored")
	close(gate.release)
	e.eventually(func() bool { return slices.Contains(e.checkpointSeqs("src"), 900) }, "attempt 1's write landed")
	c2.close()

	c3 := dial(t, b.addr)
	ack = c3.hello(token("src", 3), false)
	require.Equal(t, uint64(300), ack.InputStart)
	require.JSONEq(t, `{"b":1}`, string(ack.State))
	require.Equal(t, uint64(1500), ack.Outputs[0].Durable)
	require.Equal(t, uint64(901), ack.NextCheckpointSeq)
	receiveAll(c3)
	require.Equal(t, input[300:], c3.input)
}

// TestTrimGateStaleYes: an open() that read the view just before a member
// without the capability appeared cannot apply its stale "yes" after the
// watcher's "no": the period counts from that member's departure.
func TestTrimGateStaleYes(t *testing.T) {
	set := member.NewSet("a")
	trim := member.Member{ID: "a", Caps: []string{names.CapTrim}}
	set.Replace([]member.Member{trim})
	clock := newFakeClock()
	var (
		mu      sync.Mutex
		holdOne bool
		entered = make(chan struct{})
		release = make(chan struct{})
	)
	canTrim := func() bool {
		ok := member.AllHave(set.Members(), names.CapTrim)
		mu.Lock()
		hold := holdOne
		holdOne = false
		mu.Unlock()
		if hold {
			close(entered)
			<-release
		}
		return ok
	}
	g := newTrimGate(canTrim, set.Changed, 2*time.Minute, clock.Now)
	defer g.close()
	clock.Advance(2 * time.Minute)

	mu.Lock()
	holdOne = true
	mu.Unlock()
	opened := make(chan bool)
	go func() { opened <- g.open() }() // reads "yes", then waits
	<-entered
	set.Replace([]member.Member{trim, {ID: "b"}}) // b of the previous version appears
	time.Sleep(50 * time.Millisecond)             // the watcher has seen it
	clock.Advance(10 * time.Second)
	close(release)
	<-opened
	require.Eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.since.IsZero()
	}, waitFor, time.Millisecond, "the watcher's no is the last word")
	clock.Advance(90 * time.Second) // b is present for 90 s
	set.Replace([]member.Member{trim})
	require.Eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return !g.since.IsZero()
	}, waitFor, time.Millisecond)
	clock.Advance(30 * time.Second)
	require.False(t, g.open(), "30 s after b left")
	clock.Advance(90 * time.Second)
	require.True(t, g.open(), "2 minutes after b left")
}

// TestTrimGateWatcher: the watcher observes a member without the
// capability that comes and goes between two opens; without it the gate
// would not have restarted the period.
func TestTrimGateWatcher(t *testing.T) {
	set := member.NewSet("a")
	trim := member.Member{ID: "a", Caps: []string{names.CapTrim}}
	set.Replace([]member.Member{trim})
	clock := newFakeClock()
	g := newTrimGate(func() bool { return member.AllHave(set.Members(), names.CapTrim) }, set.Changed, time.Minute, clock.Now)
	defer g.close()
	clock.Advance(time.Hour)
	since := func() time.Time {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.since
	}
	set.Replace([]member.Member{trim, {ID: "b"}})
	require.Eventually(t, func() bool { return since().IsZero() }, waitFor, time.Millisecond, "the watcher saw b")
	set.Replace([]member.Member{trim})
	require.Eventually(t, func() bool { return !since().IsZero() }, waitFor, time.Millisecond, "the watcher saw b leave")
	clock.Advance(59 * time.Second)
	require.False(t, g.open())
	clock.Advance(time.Second)
	require.True(t, g.open())
}

// TestDefaultTrimSettle: the larger of 2 minutes and the Lease duration +
// 30 s + the store bound.
func TestDefaultTrimSettle(t *testing.T) {
	require.Equal(t, 2*time.Minute, DefaultTrimSettle(15*time.Second, 60*time.Second))
	require.Equal(t, 15*time.Second+30*time.Second+10*time.Minute, DefaultTrimSettle(15*time.Second, 10*time.Minute))
	require.Equal(t, 2*time.Minute, Config{}.withDefaults().TrimSettle)
	require.Equal(t, 15*time.Second+30*time.Second+5*time.Minute, Config{StoreBound: 5 * time.Minute}.withDefaults().TrimSettle)
}

// TestCleanupGuardedInQueue: a cleanup job decided while the gate was open
// and reached by the deleter after it closed deletes nothing; it counts as
// dropped, and the next pass with the gate open decides again.
func TestCleanupGuardedInQueue(t *testing.T) {
	var (
		gate  *gatedDeletes
		allow atomic.Bool
	)
	allow.Store(true)
	m, collect := testMetrics(t)
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), withMetrics(m), func(c *Config) {
		gate = newGatedDeletes(c.Store)
		c.Store = gate
		c.TrimSettle = -1
		c.CanTrim = allow.Load
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(400, 8))
	c.waitAck(out, 400)
	checkpointsTo(e, c, 1, 40, 0, 10)

	// The deleter is busy with another job while the cleanup is queued.
	gate.hold()
	e.srv.deleter.enqueue(reasonEpoch, []objstore.ObjectInfo{{Key: "p/unrelated", Size: 1}})
	<-gate.entered
	r := e.srv.lookupRun(testNS, testRun)
	r.janitor.checkpointPass()
	allow.Store(false) // a member of the previous version appears
	gate.open()
	require.NoError(t, e.srv.deleter.flush(context.Background()))
	require.Len(t, e.checkpointSeqs("src"), 40, "the guard dropped the job")
	dropped, _ := value(collect(), metricDeletionsDropped, attrReason, reasonCheckpoint)
	require.Equal(t, int64(1), dropped)

	allow.Store(true)
	e.checkpointPass()
	require.Equal(t, seqs(24, 40), e.checkpointSeqs("src"))
}
