package harness

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/restart"
	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/internal/stream"
)

// A parallel node (Node.Parallel) runs as replica processes, one shim per
// slot at a time; attempts count per slot from 1. The harness plays the
// operator for them as follows (it does not scale: Node.Replicas slots from
// the start, plus AddReplica, minus StopReplica). When a replica's process
// ends:
//
//   - killed by KillReplica: the slot's next attempt starts, nothing is
//     reported (a deleted pod);
//   - exit 0: the replica is finished (the coordinator said FINISH);
//   - ExitTerminated (stopped) or ExitSuperseded: the slot ends;
//   - ExitReplace: the slot's next attempt starts, nothing is counted;
//   - ExitStartFailed (a worker that failed before it was ready): reported
//     to the coordinator with start set, which charges no batch, and
//     counted against the node, as the operator does;
//   - any other end: the failure is reported to the coordinator
//     (ReplicaFailed) before the next attempt starts; one it did not charge
//     to a batch counts against the node, whose progress is the number of
//     committed batches.
//
// A poller per parallel node reads the coordinator's status: the run fails
// once the node is exhausted (the coordinator stopped leasing it at
// MaxRestarts+1 failures of one batch, the node's maxFailures) or its worst
// batch has more failures than MaxRestarts, and the
// node is done once the coordinator reports it done and every slot has
// ended.

const (
	// parallelPoll paces the poller of a parallel node.
	parallelPoll = 50 * time.Millisecond
	// finishTimeout bounds how long the replicas of a node the coordinator
	// reported done may take to exit.
	finishTimeout = 30 * time.Second
	// reportTimeout bounds reporting one replica failure: retries of an
	// unreachable coordinator, a 503 or a 409 (the session still shows as
	// connected).
	reportTimeout = 30 * time.Second
)

// slot is one replica slot of a parallel node, guarded by Run.mu.
type slot struct {
	index    int
	attempts int
	active   bool     // a supervisor runs the slot
	proc     *process // the running attempt; nil between attempts
	killed   bool     // KillReplica signalled the running attempt
	stopping bool     // StopReplica signalled the slot
	lastExit string
	lastCode int
	exited   bool // an attempt has ended
}

// replicaOutcome is what the harness does after a replica process ended.
type replicaOutcome int

const (
	replicaNext        replicaOutcome = iota // start the slot's next attempt, count nothing
	replicaFinished                          // exit 0: the slot is finished
	replicaEnded                             // stopped or superseded: the slot ends
	replicaReport                            // report the failure, then start the next attempt
	replicaStartFailed                       // report it as a start failure, count it on the node, start the next attempt
)

// classifyReplicaExit classifies the end st of a replica process;
// killRequested is whether KillReplica signalled it. A SIGKILL death that
// KillReplica asked for is a deleted pod; a process that ended on its own
// before the kill landed is judged by its exit.
func classifyReplicaExit(killRequested bool, st *os.ProcessState) replicaOutcome {
	if ws, ok := st.Sys().(syscall.WaitStatus); ok && killRequested && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
		return replicaNext
	}
	switch st.ExitCode() {
	case 0:
		return replicaFinished
	case shim.ExitTerminated, shim.ExitSuperseded:
		return replicaEnded
	case shim.ExitReplace:
		return replicaNext
	case shim.ExitStartFailed:
		return replicaStartFailed
	}
	return replicaReport
}

// startParallel starts n's replicas and its poller. The caller holds r.mu.
func (r *Run) startParallelLocked(n *node) {
	for range max(n.spec.Replicas, 1) {
		r.addSlotLocked(n)
	}
	r.wg.Add(1)
	go r.pollParallel(n)
}

// addSlotLocked starts a supervisor for n's lowest slot that has none and
// returns its index. The caller holds r.mu.
func (r *Run) addSlotLocked(n *node) int {
	i := 0
	for i < len(n.slots) && n.slots[i].active {
		i++
	}
	if i >= n.spec.Parallel.MaxReplicas {
		r.c.t.Fatalf("harness: node %s: every one of its %d slots runs", n.spec.ID, n.spec.Parallel.MaxReplicas)
	}
	if i == len(n.slots) {
		n.slots = append(n.slots, &slot{index: i})
	}
	s := n.slots[i]
	s.active, s.stopping = true, false
	r.wg.Add(1)
	go r.superviseSlot(n, s)
	return i
}

// superviseSlot runs s's attempts until the slot ends, the run fails or it
// is stopped.
func (r *Run) superviseSlot(n *node, s *slot) {
	defer r.wg.Done()
	for {
		p, attempt := r.startReplica(n, s)
		if p == nil {
			return
		}
		<-p.done
		p.kill() // sweep what is left of the process group
		st := p.cmd.ProcessState

		r.mu.Lock()
		outcome := classifyReplicaExit(s.killed, st)
		s.proc, s.killed = nil, false
		s.lastExit, s.lastCode, s.exited = st.String(), st.ExitCode(), true
		n.exits = append(n.exits, st.ExitCode())
		if r.stopped {
			r.mu.Unlock()
			return
		}
		switch outcome {
		case replicaFinished, replicaEnded:
			if outcome == replicaEnded && !s.stopping {
				r.c.t.Logf("harness: %s/r%d#%d ended (%s) without StopReplica; the slot is not restarted", n.spec.ID, s.index, attempt, st)
			}
			s.active = false
			r.checkParallelDoneLocked(n)
			r.mu.Unlock()
			return
		case replicaNext:
			r.mu.Unlock()
			if !r.pause(backoffMin) {
				return
			}
			continue
		}
		r.mu.Unlock()

		charged, err := r.reportReplicaFailure(n.spec.ID, s.index, attempt, st.ExitCode(), "replica "+st.String(), outcome == replicaStartFailed)
		r.mu.Lock()
		if r.stopped {
			r.mu.Unlock()
			return
		}
		if err != nil {
			r.failLocked(fmt.Errorf("node %s slot %d attempt %d ended (%s); reporting it failed: %w", n.spec.ID, s.index, attempt, st, err))
			r.mu.Unlock()
			return
		}
		delay := backoffMin
		if !charged {
			if n.tracker.Failed(true, uint64(max(n.committed, 0))) {
				r.failLocked(fmt.Errorf("node %s gave up after %d failures of replicas that held no batch (%d in a row without a commit); last: slot %d attempt %d: %s",
					n.spec.ID, n.tracker.Consecutive(), n.tracker.Consecutive(), s.index, attempt, st))
				r.mu.Unlock()
				return
			}
			delay = restart.Backoff(n.tracker.Consecutive(), backoffMin, backoffMax)
		}
		r.mu.Unlock()
		if !r.pause(delay) {
			return
		}
	}
}

// pause waits for d; false once the run is stopped.
func (r *Run) pause(d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-r.stop:
		return false
	}
}

// startReplica starts s's next attempt; it returns nil once the run is
// stopped or when the attempt cannot be started (the run then fails).
func (r *Run) startReplica(n *node, s *slot) (*process, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, 0
	}
	s.attempts++
	attempt, index := s.attempts, s.index
	fail := func(err error) (*process, int) {
		r.failLocked(fmt.Errorf("node %s slot %d attempt %d: %w", n.spec.ID, index, attempt, err))
		return nil, 0
	}
	tokenFile, err := r.c.issueToken(identity{Namespace: Namespace, RunUID: r.uid, Node: n.spec.ID, Attempt: attempt, Slot: &index})
	if err != nil {
		return fail(err)
	}
	cmd := exec.Command(filepath.Join(r.c.bin, shimBin), append([]string{"--"}, n.spec.Cmd...)...)
	cmd.Env = append(os.Environ(),
		shim.EnvCoordinatorAddr+"="+r.c.shimAddr(),
		shim.EnvTokenFile+"="+tokenFile,
		shim.EnvStateFile+"="+filepath.Join(r.c.dir, "runs", r.uid, fmt.Sprintf("%s.r%d.state.json", n.spec.ID, index)),
		shim.EnvRedirectAllow+"=127.0.0.1")
	cmd.Env = append(cmd.Env, r.c.shimEnv()...)
	if n.spec.AnnouncesReady {
		cmd.Env = append(cmd.Env, names.EnvAnnouncesReady+"=1")
	}
	cmd.Env = append(cmd.Env, n.spec.Env...)
	p, err := startProcess(r.c.t, cmd, fmt.Sprintf("%s/r%d#%d", n.spec.ID, index, attempt))
	if err != nil {
		return fail(err)
	}
	s.proc = p
	n.starts++
	n.state = stateRunning
	return p, attempt
}

// pollParallel reads n's status from the coordinators until the node is
// done, the run fails or it is stopped. It fails the run once the node is
// exhausted or its worst batch has failed more often than MaxRestarts, and
// remembers the number of
// committed batches as the node's progress. Once the coordinator has
// reported the node done, its replicas get finishTimeout to exit; a slot
// that still runs then fails the run.
func (r *Run) pollParallel(n *node) {
	defer r.wg.Done()
	var finishBy time.Time
	for {
		if !finishBy.IsZero() {
			r.mu.Lock()
			switch {
			case r.stopped || n.state == stateDone:
				r.mu.Unlock()
				return
			case time.Now().After(finishBy):
				var slots []string
				for _, s := range n.slots {
					if s.active {
						slots = append(slots, fmt.Sprintf("r%d (attempt %d)", s.index, s.attempts))
					}
				}
				r.failLocked(fmt.Errorf("node %s: the coordinator reported it done, but slots %s did not end within %v",
					n.spec.ID, strings.Join(slots, ", "), r.finishTimeout()))
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
			if !r.pause(parallelPoll) {
				return
			}
			continue
		}
		st, found, err := r.c.status(r.uid, n.spec.ID)
		if err == nil && found && st.Parallel != nil {
			r.mu.Lock()
			if r.stopped {
				r.mu.Unlock()
				return
			}
			n.committed = st.Parallel.Committed
			w := st.Parallel.Exhausted
			if w == nil && st.Parallel.Worst != nil && st.Parallel.Worst.Failures > r.c.maxRestarts {
				w = st.Parallel.Worst
			}
			if w != nil {
				r.failLocked(fmt.Errorf("node %s: the batch at input offset %d failed %d times, more than %d; last error: %q",
					n.spec.ID, w.InputOffset, w.Failures, r.c.maxRestarts, w.Message))
				r.mu.Unlock()
				return
			}
			if st.Done && !n.coordDone {
				n.coordDone = true
				r.checkParallelDoneLocked(n)
			}
			done := n.coordDone
			r.mu.Unlock()
			if done {
				finishBy = time.Now().Add(r.finishTimeout())
				continue
			}
		}
		if !r.pause(parallelPoll) {
			return
		}
	}
}

// finishTimeout is finishTimeout, or the run's override for tests.
func (r *Run) finishTimeout() time.Duration {
	if r.finishWithin > 0 {
		return r.finishWithin
	}
	return finishTimeout
}

// checkParallelDoneLocked marks n done once the coordinator has reported it
// done and every slot has ended. The caller holds r.mu.
func (r *Run) checkParallelDoneLocked(n *node) {
	if !n.coordDone || n.state == stateDone {
		return
	}
	for _, s := range n.slots {
		if s.active {
			return
		}
	}
	n.state = stateDone
	r.checkDoneLocked()
}

// reportReplicaFailure tells the coordinator that (slot, attempt) of node
// is gone with a failure that counts, as the operator does, and returns
// whether a batch was charged. It asks each running coordinator in turn: one
// that does not own the run redirects, which a plaintext client refuses, and
// is passed over. An unreachable coordinator, a 503 and a 409 (the session
// still shows as connected) are retried for up to reportTimeout.
func (r *Run) reportReplicaFailure(node string, slot, attempt, exitCode int, message string, start bool) (bool, error) {
	deadline := time.Now().Add(reportTimeout)
	var last error
	for {
		for i, api := range r.c.runningAPI() {
			if api == "" {
				continue
			}
			charged, err := r.c.apiClient(api).ReplicaFailed(context.Background(), Namespace, r.uid, node, slot, attempt, exitCode, message, start)
			if err == nil {
				r.c.t.Logf("harness: reported %s/r%d#%d (%s) to coordinator %d: charged %v", node, slot, attempt, message, i, charged)
				return charged, nil
			}
			if !retryableReport(err) {
				return false, err
			}
			last = err
		}
		if time.Now().After(deadline) {
			return false, fmt.Errorf("not reported within %v: %w", reportTimeout, last)
		}
		if !r.pause(100 * time.Millisecond) {
			return false, errors.New("run stopped")
		}
	}
}

// retryableReport reports whether a ReplicaFailed error is worth another
// try: a coordinator that is not the owner (redirect refused), unreachable,
// unavailable, or still showing the session connected.
func retryableReport(err error) bool {
	msg := err.Error()
	return errors.Is(err, coord.ErrUnavailable) || strings.Contains(msg, "refusing redirect") ||
		strings.Contains(msg, "409 ") || !strings.Contains(msg, "coordapi: POST: ")
}

// runningAPI returns the API address of every coordinator, empty for those
// that do not run.
func (c *Cluster) runningAPI() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.coords))
	for i, co := range c.coords {
		if co.proc != nil {
			out[i] = co.api
		}
	}
	return out
}

// apiClient returns a client of the coordinator API at addr, over TLS with
// the cluster's bundle under Options.TLS.
func (c *Cluster) apiClient(addr string) coordapi.Client {
	token := func() (string, error) { return c.apiToken, nil }
	if c.caFile == "" {
		return coordapi.NewClient("http://"+addr, token, nil)
	}
	return coordapi.NewClient("https://"+addr, token, func() (*tls.Config, error) {
		pem, err := os.ReadFile(c.caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("harness: no certificate in the CA bundle")
		}
		return &tls.Config{RootCAs: pool, ServerName: names.CoordinatorServerName, MinVersion: tls.VersionTLS12}, nil
	})
}

// parallelNode returns node, failing the test unless it is a parallel node.
func (r *Run) parallelNode(node string) *node {
	r.c.t.Helper()
	n := r.nodes[node]
	if n == nil || n.spec.Parallel == nil {
		r.c.t.Fatalf("harness: no parallel node %q", node)
	}
	return n
}

// slotOf returns slot i of n, failing the test if there is none. The caller
// holds r.mu.
func (r *Run) slotOf(n *node, i int) *slot {
	r.c.t.Helper()
	if i < 0 || i >= len(n.slots) {
		r.c.t.Fatalf("harness: node %s has no slot %d", n.spec.ID, i)
	}
	return n.slots[i]
}

// KillReplica SIGKILLs the process group of the running attempt of node's
// slot, as when its pod is deleted; the harness starts the slot's next
// attempt and reports nothing. It reports whether it signalled an attempt:
// it does nothing between attempts.
func (r *Run) KillReplica(node string, slot int) bool {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.slotOf(r.parallelNode(node), slot)
	if s.proc == nil || s.killed {
		return false
	}
	s.killed = true
	s.proc.kill()
	return true
}

// StopReplica sends SIGTERM to the shim of node's slot, as the kubelet does
// when a replica is removed; the slot is not restarted once it has ended.
// It reports whether it signalled an attempt.
func (r *Run) StopReplica(node string, slot int) bool {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.slotOf(r.parallelNode(node), slot)
	if s.proc == nil || s.killed {
		return false
	}
	s.stopping = true
	return s.proc.cmd.Process.Signal(syscall.SIGTERM) == nil
}

// AddReplica starts a replica of node in its lowest slot that runs none and
// returns the slot.
func (r *Run) AddReplica(node string) int {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.parallelNode(node)
	if r.stopped {
		r.c.t.Fatalf("harness: AddReplica on a stopped run")
	}
	return r.addSlotLocked(n)
}

// ReplicaStarts returns how many replica processes were started for node so
// far.
func (r *Run) ReplicaStarts(node string) int {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.parallelNode(node).starts
}

// ReplicaExit returns the exit code of the last attempt of node's slot that
// ended (-1 for a death by a signal); exited is false while none has.
func (r *Run) ReplicaExit(node string, slot int) (code int, exited bool) {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.slotOf(r.parallelNode(node), slot)
	return s.lastCode, s.exited
}

// ReplicaRunning reports whether node's slot has a running attempt.
func (r *Run) ReplicaRunning(node string, slot int) bool {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.slotOf(r.parallelNode(node), slot).proc != nil
}

// BatchKey is node's key in the batch layout (internal/batch).
func (r *Run) BatchKey(node string) batch.Key {
	return batch.Key{Prefix: r.c.prefix, Namespace: Namespace, RunUID: r.uid, Node: node}
}

// BatchesPrefix is the directory of node's batch objects: cuts, parts,
// commit markers and failure records.
func (r *Run) BatchesPrefix(node string) string {
	return stream.NodePrefix(r.c.prefix, Namespace, r.uid, node) + "batches/"
}

// BatchObjects returns the keys under node's batches prefix, in order.
func (c *Cluster) BatchObjects(run *Run, node string) []string {
	c.t.Helper()
	objs, err := c.store.List(context.Background(), run.BatchesPrefix(node))
	if err != nil {
		c.t.Fatal(err)
	}
	keys := make([]string, 0, len(objs))
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	sort.Strings(keys)
	return keys
}

// Store is the cluster's object store, for reading batch objects with
// internal/batch.
func (c *Cluster) Store() *objstore.S3 { return c.store }

// slotStates describes n's slots for a timeout message. The caller holds
// r.mu.
func slotStates(n *node) string {
	var out []string
	for _, s := range n.slots {
		d := fmt.Sprintf("r%d attempt %d", s.index, s.attempts)
		switch {
		case s.proc != nil:
			d += " running"
		case s.active:
			d += " between attempts"
		default:
			d += " ended"
		}
		if s.lastExit != "" {
			d += " (previous: " + s.lastExit + ")"
		}
		out = append(out, d)
	}
	return strings.Join(out, ", ")
}
