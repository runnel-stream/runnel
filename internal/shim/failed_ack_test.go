package shim

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// parAckFailed is parAck from a coordinator that lists failed-ack.
func parAckFailed(process string) *wire.HelloAck {
	a := parAck(process)
	a.Features = []string{names.FeatureStats, names.FeatureFailedAck}
	return a
}

// leaseOne answers the replica's READY{1} with batch [0, 100) and its
// first record.
func (f *fakeConn) leaseOne() {
	f.t.Helper()
	require.Equal(f.t, uint64(1), await[wire.Ready](f).Seq)
	f.write(&wire.Batch{Start: 0, End: 100, Seq: 1, InputFrom: 0, Durable: map[string]uint64{"output": 0}})
	f.write(&wire.Window{Port: 1, Limit: 1 << 20})
	f.write(&wire.Data{Port: wire.InputPort, Offset: 0, Bytes: []byte("abc\n")})
}

// next reads past PING, STATS, ACK and WINDOW to the shim's next frame.
func (f *fakeConn) next() any {
	f.t.Helper()
	for {
		switch m := f.read().(type) {
		case *wire.Ping, *wire.Stats, *wire.Ack, *wire.Window:
		default:
			return m
		}
	}
}

// closeInOrder reads to the shim's clean EOF and closes.
func (f *fakeConn) closeInOrder() {
	f.t.Helper()
	for {
		require.NoError(f.t, f.c.SetReadDeadline(time.Now().Add(waitFor)))
		if _, err := wire.ReadFrame(f.c); err != nil {
			require.ErrorIs(f.t, err, io.EOF)
			break
		}
	}
	_ = f.c.Close()
}

// requireRunning fails if r exits within d.
func requireRunning(t *testing.T, r *shimRun, d time.Duration) {
	t.Helper()
	select {
	case code := <-r.done:
		r.done <- code
		t.Fatalf("the shim exited %d; stderr:\n%s", code, r.stderr)
	case <-time.After(d):
	}
}

// TestExit92OnlyAfterAck: a worker fails its batch; while the coordinator
// withholds the ack the shim does not exit; on the ack it exits 92.
func TestExit92OnlyAfterAck(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
	f := nextConn(t, conns)
	require.Contains(t, await[wire.Hello](f).Features, names.FeatureFailedAck)
	f.write(parAckFailed(names.ProcessWorker))
	f.leaseOne()
	bf := await[wire.BatchFailed](f)
	require.Equal(t, uint64(1), bf.Seq)
	require.Equal(t, 3, bf.ExitCode)
	requireRunning(t, r, 2*time.Second)
	f.write(&wire.BatchFailedAck{Seq: 1})
	f.closeInOrder()
	r.requireExit(ExitReplace)
}

// TestLostSessionBeforeAckRepeatsReport: the session is lost after
// BATCH_FAILED and before its ack; the shim reconnects and repeats the
// report with the same Seq at once (no READY{Held}), and exits 92 on the
// ack.
func TestLostSessionBeforeAckRepeatsReport(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(parAckFailed(names.ProcessWorker))
	f.leaseOne()
	require.Equal(t, uint64(1), await[wire.BatchFailed](f).Seq)
	_ = f.c.Close()

	f = nextConn(t, conns)
	require.True(t, await[wire.Hello](f).Reconnect)
	f.write(parAckFailed(names.ProcessWorker))
	bf, ok := f.next().(*wire.BatchFailed)
	require.True(t, ok, "the report is repeated first")
	require.Equal(t, uint64(1), bf.Seq)
	f.write(&wire.BatchFailedAck{Seq: 1})
	f.closeInOrder()
	r.requireExit(ExitReplace)
}

// TestNoSessionForReportWithinGivesUp: the session is lost before the ack
// and none can be established within reportWithin: the shim exits with the
// process's failure, as a pod whose report never arrived.
func TestNoSessionForReportWithinGivesUp(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff,
		reportWithin: 500 * time.Millisecond})
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(parAckFailed(names.ProcessWorker))
	f.leaseOne()
	await[wire.BatchFailed](f)
	_ = f.c.Close()
	go func() {
		for f := range conns {
			_ = f.c.Close() // no session is established again
		}
	}()
	r.requireExit(3)
	require.Contains(t, r.stderr.String(), "could not be reported")
}

// TestNoAckFeatureKeepsOldPath: against a coordinator that does not list
// failed-ack, a worker exits 92 once the session closes in order, with no
// ack, and a batch-mode replica asks for its next batch without one.
func TestNoAckFeatureKeepsOldPath(t *testing.T) {
	t.Run("worker", func(t *testing.T) {
		addr, conns := fakeCoord(t)
		r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
		f := nextConn(t, conns)
		await[wire.Hello](f)
		f.write(parAck(names.ProcessWorker))
		f.leaseOne()
		await[wire.BatchFailed](f)
		f.closeInOrder()
		r.requireExit(ExitReplace)
	})
	t.Run("batch", func(t *testing.T) {
		addr, conns := fakeCoord(t)
		(&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
		f := nextConn(t, conns)
		f.helloBatch()
		f.leaseOne()
		await[wire.BatchFailed](f)
		ready, ok := f.next().(*wire.Ready)
		require.True(t, ok)
		require.Equal(t, uint64(2), ready.Seq)
	})
}

// TestBatchModeReadyWaitsForAck: with failed-ack, a batch-mode replica
// sends its next READY only after the ack, or after a DROP of the failed
// execution.
func TestBatchModeReadyWaitsForAck(t *testing.T) {
	for name, answer := range map[string]any{"ack": &wire.BatchFailedAck{Seq: 1}, "drop": &wire.Drop{Seq: 1}} {
		t.Run(name, func(t *testing.T) {
			addr, conns := fakeCoord(t)
			(&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
			f := nextConn(t, conns)
			await[wire.Hello](f)
			f.write(parAckFailed(names.ProcessBatch))
			f.leaseOne()
			await[wire.BatchFailed](f)
			got := make(chan any, 1)
			go func() {
				require.NoError(t, f.c.SetReadDeadline(time.Now().Add(waitFor)))
				for {
					fr, err := wire.ReadFrame(f.c)
					if err != nil {
						got <- err
						return
					}
					if fr.Type == wire.TReady {
						m, _ := wire.Decode(fr)
						got <- m
						return
					}
				}
			}()
			select {
			case m := <-got:
				t.Fatalf("before the answer: %#v", m)
			case <-time.After(500 * time.Millisecond):
			}
			f.write(answer)
			m := <-got
			ready, ok := m.(*wire.Ready)
			require.True(t, ok, "%#v", m)
			require.Equal(t, uint64(2), ready.Seq)
		})
	}
}

// slowFailures is a store whose failure record writes take d.
type slowFailures struct {
	objstore.Store
	d time.Duration
}

func (s *slowFailures) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.Contains(key, "/batches/fail/") {
		time.Sleep(s.d)
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

// TestSlowAckDoesNotEndTheShim: the coordinator's put of the failure
// record takes longer than reportWithin; on a live session the shim waits
// for the ack all the same and exits 92 once the record is stored.
func TestSlowAckDoesNotEndTheShim(t *testing.T) {
	const slow = 1500 * time.Millisecond
	e := newParEnv(t, workerSpecs(1, 300, 0), func(c *coord.Config) { c.Store = &slowFailures{Store: c.Store, d: slow} })
	e.feed("seq", "1", "300")
	calls := filepath.Join(t.TempDir(), "calls")
	at := time.Now()
	r := e.runWith(Options{Token: parTok(0, 1), after: fastBackoff, reportWithin: 300 * time.Millisecond,
		Command: sh("exec " + workerCmd(calls, "-fail-line", "150"))})
	r.requireExit(ExitReplace)
	require.GreaterOrEqual(t, time.Since(at), slow)
	require.Len(t, e.failures(), 1)
}

// reportThenReconnect leases batch 1 to a replica of process mode on a
// coordinator that acks, takes its BATCH_FAILED, loses the session and
// takes the repeated report on the next one, which it returns.
func reportThenReconnect(t *testing.T, conns <-chan *fakeConn, process string) *fakeConn {
	t.Helper()
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(parAckFailed(process))
	f.leaseOne()
	require.Equal(t, uint64(1), await[wire.BatchFailed](f).Seq)
	_ = f.c.Close()
	f = nextConn(t, conns)
	require.True(t, await[wire.Hello](f).Reconnect)
	f.write(parAckFailed(process))
	bf, ok := f.next().(*wire.BatchFailed)
	require.True(t, ok, "the report is repeated first")
	require.Equal(t, uint64(1), bf.Seq)
	return f
}

// TestRepeatAnsweredByDropExitsWithFailure: the repeated report is answered
// DROP (the coordinator cannot place it): the shim exits with the
// process's failure code, in both modes, not 92 and not 0.
func TestRepeatAnsweredByDropExitsWithFailure(t *testing.T) {
	for _, process := range []string{names.ProcessWorker, names.ProcessBatch} {
		t.Run(process, func(t *testing.T) {
			addr, conns := fakeCoord(t)
			r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
			f := reportThenReconnect(t, conns, process)
			f.write(&wire.Drop{Seq: 1})
			r.requireExit(3)
		})
	}
}

// TestBatchModeRepeatIsAcked: a batch-mode failure whose session was lost
// before the ack is repeated on the next session; on the ack the replica
// asks for its next batch.
func TestBatchModeRepeatIsAcked(t *testing.T) {
	addr, conns := fakeCoord(t)
	(&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
	f := reportThenReconnect(t, conns, names.ProcessBatch)
	f.write(&wire.BatchFailedAck{Seq: 1})
	ready, ok := f.next().(*wire.Ready)
	require.True(t, ok)
	require.Equal(t, uint64(2), ready.Seq)
	require.Nil(t, ready.Held)
}

// TestBatchModeNoSessionGivesUp: a batch-mode failure not acknowledged
// whose session is lost, with none established within reportWithin: the
// shim exits with the failure code of the batch's process.
func TestBatchModeNoSessionGivesUp(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff,
		reportWithin: 500 * time.Millisecond})
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(parAckFailed(names.ProcessBatch))
	f.leaseOne()
	await[wire.BatchFailed](f)
	_ = f.c.Close()
	go func() {
		for f := range conns {
			_ = f.c.Close()
		}
	}()
	r.requireExit(3)
	require.Contains(t, r.stderr.String(), "could not be reported")
}

// stallFirstFailure is a store whose first failure record write blocks
// until its context ends (the coordinator shutting down) and fails;
// entered is closed when it arrives.
type stallFirstFailure struct {
	objstore.Store
	entered chan struct{}
	once    atomic.Bool
}

func (s *stallFirstFailure) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.Contains(key, "/batches/fail/") && s.once.CompareAndSwap(false, true) {
		close(s.entered)
		<-ctx.Done()
		return ctx.Err()
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

// TestRestartBeforeRecordDoesNotStall: a single-replica worker node; the
// replica's process fails its first batch without output, and the
// coordinator restarts before the record is stored. The repeated report
// cannot be placed: the pod ends with its failure code, and the batch is
// leased again to its replacement, which completes the node.
func TestRestartBeforeRecordDoesNotStall(t *testing.T) {
	st := &stallFirstFailure{entered: make(chan struct{})}
	e := newParEnv(t, workerSpecs(1, 300, 0), func(c *coord.Config) { st.Store = c.Store; c.Store = st })
	e.feed("seq", "1", "300")
	r := e.runWith(Options{Token: parTok(0, 1), after: fastBackoff, Command: sh("read l; exit 3")})
	select {
	case <-st.entered:
	case <-time.After(waitFor):
		t.Fatal("no failure record was written")
	}
	e.restart()
	r.requireExit(3)
	require.Empty(t, e.failures(), "the operator's report counts it, against the node")
	calls := filepath.Join(t.TempDir(), "calls")
	e.runReplica(0, 2, sh("exec "+workerCmd(calls))...).requireExit(0)
	require.Equal(t, workerOut(seqOutput(1, 300)), e.parOutput("output"))
}
