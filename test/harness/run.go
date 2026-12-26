package harness

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/restart"
	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// Node is one node of a run.
type Node struct {
	ID  string
	Cmd []string
	// Mode defaults to stream.ModeReplay.
	Mode stream.Mode
	// Outputs defaults to ["output"]; set NoOutputs for a node without any.
	Outputs   []string
	NoOutputs bool
	Input     *coord.EdgeRef
	// Parallel makes the node a parallel node, run as replicas (see
	// replicas.go); Mode must then be empty.
	Parallel *coord.ParallelSpec
	// Replicas is how many replica processes of a parallel node the harness
	// runs from the start; zero means 1.
	Replicas int
	// Env is added to the environment of the node's shims (every attempt,
	// and every replica of a parallel node).
	Env []string
	// AnnouncesReady declares, for a parallel node in worker mode, that its
	// worker announces ready (the pipeline's parallel.announcesReady): the
	// harness passes it to the replicas' shims as the operator does.
	AnnouncesReady bool
}

// Run is a pipeline run: one supervised shim process per node.
type Run struct {
	c   *Cluster
	uid string
	// topo is the run's topology as written; Release marks it ended.
	topo coord.RunTopology

	mu       sync.Mutex
	nodes    map[string]*node
	order    []string
	finished bool          // every node is done, or the run failed
	err      error         // why the run failed
	done     chan struct{} // closed when finished becomes true
	stopped  bool          // processes are being killed; no new attempts
	stop     chan struct{} // closed when stopped becomes true

	wg sync.WaitGroup // supervisors

	finishWithin time.Duration // tests: overrides finishTimeout
}

type nodeState string

const (
	stateRunning nodeState = "running"
	stateBackoff nodeState = "backoff"
	stateDone    nodeState = "done"
	stateStopped nodeState = "stopped"
)

// node is one node's supervision state, guarded by Run.mu.
type node struct {
	spec     Node
	outputs  []string
	tracker  *restart.Tracker
	attempts int
	state    nodeState
	proc     *process // the running attempt; nil between attempts
	killed   bool     // Run.Kill signalled the running attempt
	lastExit string   // how the previous attempt ended
	progress uint64   // last progress read from the coordinator
	exits    []int    // exit code of every ended attempt (of every replica), -1 for a signal
	sink     bool     // no other node reads from it: progress is its input position

	// A parallel node's replicas.
	slots     []*slot
	starts    int   // replica processes started
	committed int64 // committed batches, as last read: the node's progress
	coordDone bool  // the coordinator reported the node done
}

// RunOptions are what a run's pipeline sets beyond its nodes.
type RunOptions struct {
	// TrimConsumed is the pipeline's retention.trimConsumed: the
	// coordinators trim consumed input of the run's trimmable streams (once
	// their trim gate has settled; see Options.TrimInterval).
	TrimConsumed bool
}

// Run writes the run's topology and starts every node.
func (c *Cluster) Run(nodes []Node) *Run {
	c.t.Helper()
	return c.RunWith(nodes, RunOptions{})
}

// RunWith is Run with the pipeline's options o.
func (c *Cluster) RunWith(nodes []Node, o RunOptions) *Run {
	c.t.Helper()
	c.mu.Lock()
	c.runs++
	uid := fmt.Sprintf("r%d-%s", c.runs, randHex(4))
	c.mu.Unlock()
	r := &Run{c: c, uid: uid, nodes: map[string]*node{}, done: make(chan struct{}), stop: make(chan struct{})}
	topo := coord.RunTopology{Namespace: Namespace, RunUID: uid, TrimConsumed: o.TrimConsumed}
	for _, spec := range nodes {
		if _, dup := r.nodes[spec.ID]; dup || spec.ID == "" || len(spec.Cmd) == 0 {
			c.t.Fatalf("harness: node %q: empty or duplicate id, or no command", spec.ID)
		}
		switch {
		case spec.Parallel != nil && (spec.Mode != "" || spec.Replicas > spec.Parallel.MaxReplicas):
			c.t.Fatalf("harness: parallel node %q: a mode, or more replicas than maxReplicas", spec.ID)
		case spec.Parallel == nil && spec.Replicas != 0:
			c.t.Fatalf("harness: node %q: replicas without parallel", spec.ID)
		case spec.Parallel == nil && spec.Mode == "":
			spec.Mode = stream.ModeReplay
		}
		outputs := spec.Outputs
		switch {
		case spec.NoOutputs:
			outputs = []string{}
		case len(outputs) == 0:
			outputs = []string{"output"}
		}
		r.nodes[spec.ID] = &node{spec: spec, outputs: outputs, tracker: restart.NewTracker(c.maxRestarts)}
		r.order = append(r.order, spec.ID)
		par := spec.Parallel
		if par != nil && par.MaxFailures == 0 {
			// As the Kubernetes topology does from the Run's maxRestarts.
			p := *par
			p.MaxFailures = c.maxRestarts + 1
			par = &p
		}
		topo.Nodes = append(topo.Nodes, coord.NodeSpec{ID: spec.ID, Mode: spec.Mode, Outputs: outputs, Input: spec.Input, Parallel: par})
	}
	if err := os.MkdirAll(filepath.Join(c.dir, "runs", uid), 0o700); err != nil {
		c.t.Fatal(err)
	}
	if err := c.writeTopology(topo); err != nil {
		c.t.Fatal(err)
	}
	r.topo = topo
	c.t.Cleanup(func() {
		r.mu.Lock()
		r.stopLocked()
		r.mu.Unlock()
		r.wg.Wait()
	})
	for id, sink := range sinks(nodes) {
		r.nodes[id].sink = sink
	}
	r.mu.Lock()
	for _, id := range r.order {
		n := r.nodes[id]
		if n.spec.Parallel != nil {
			r.startParallelLocked(n)
			continue
		}
		r.wg.Add(1)
		go r.supervise(n)
	}
	r.mu.Unlock()
	return r
}

// supervise runs n's attempts until it is done, the run fails or the run
// is stopped. This is the operator's restart policy.
func (r *Run) supervise(n *node) {
	defer r.wg.Done()
	for {
		p, attempt := r.startAttempt(n)
		if p == nil {
			return
		}
		<-p.done
		p.kill() // sweep what is left of the process group
		st := p.cmd.ProcessState
		code := st.ExitCode() // -1 when killed by a signal

		r.mu.Lock()
		counted := countedFailure(n.killed, st)
		n.proc, n.killed, n.lastExit = nil, false, st.String()
		n.exits = append(n.exits, code)
		if r.stopped {
			r.mu.Unlock()
			return
		}
		switch exitOutcome(code, attempt, n.attempts) {
		case outcomeDone:
			n.state = stateDone
			r.checkDoneLocked()
			r.mu.Unlock()
			return
		case outcomePermanent:
			r.failLocked(fmt.Errorf("node %s attempt %d failed permanently: %s (%s)", n.spec.ID, attempt, exitKind(code), st))
			r.mu.Unlock()
			return
		case outcomeIgnore:
			// A newer attempt owns the node; this exit changes nothing.
			// Attempts run one at a time here, so it cannot happen yet.
			r.mu.Unlock()
			return
		}
		n.state = stateBackoff
		r.mu.Unlock()

		progress, ok := r.progress(n, attempt)
		if !ok {
			return
		}
		r.mu.Lock()
		if r.stopped {
			r.mu.Unlock()
			return
		}
		if n.tracker.Failed(counted, progress) {
			r.failLocked(fmt.Errorf("node %s gave up after %d attempts (%d in a row without progress); last exit: %s",
				n.spec.ID, n.attempts, n.tracker.Consecutive(), st))
			r.mu.Unlock()
			return
		}
		delay := restart.Backoff(n.tracker.Consecutive(), backoffMin, backoffMax)
		r.mu.Unlock()
		select {
		case <-time.After(delay):
		case <-r.stop:
			return
		}
	}
}

// startAttempt starts n's next attempt; it returns nil once the run is
// stopped or when the attempt cannot be started (the run then fails).
func (r *Run) startAttempt(n *node) (*process, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, 0
	}
	n.attempts++
	attempt := n.attempts
	fail := func(err error) (*process, int) {
		r.failLocked(fmt.Errorf("node %s attempt %d: %w", n.spec.ID, attempt, err))
		return nil, 0
	}
	tokenFile, err := r.c.issueToken(identity{Namespace: Namespace, RunUID: r.uid, Node: n.spec.ID, Attempt: attempt})
	if err != nil {
		return fail(err)
	}
	cmd := exec.Command(filepath.Join(r.c.bin, shimBin), append([]string{"--"}, n.spec.Cmd...)...)
	cmd.Env = append(os.Environ(),
		shim.EnvCoordinatorAddr+"="+r.c.shimAddr(),
		shim.EnvTokenFile+"="+tokenFile,
		shim.EnvStateFile+"="+r.StateFile(n.spec.ID),
		// Every coordinator listens on a loopback address.
		shim.EnvRedirectAllow+"=127.0.0.1")
	cmd.Env = append(cmd.Env, r.c.shimEnv()...)
	cmd.Env = append(cmd.Env, n.spec.Env...)
	p, err := startProcess(r.c.t, cmd, fmt.Sprintf("%s#%d", n.spec.ID, attempt))
	if err != nil {
		return fail(err)
	}
	n.proc, n.state = p, stateRunning
	return p, attempt
}

// sinks reports, per node ID, whether the node is a sink: it has an input
// and no other node reads from it. This is the operator's rule (isSink).
func sinks(nodes []Node) map[string]bool {
	read := map[string]bool{}
	for _, n := range nodes {
		if n.Input != nil {
			read[n.Input.Node] = true
		}
	}
	out := map[string]bool{}
	for _, n := range nodes {
		out[n.ID] = n.Input != nil && !read[n.ID]
	}
	return out
}

// progress returns n's progress after its attempt failed, as the
// coordinator reports it: its input position for a sink, else the sum of
// Released over its output ports. The tracker measures it against the
// highest value seen before. It is read once the coordinator shows
// the attempt's session ended (only then does it hold everything the
// attempt delivered), or shows another attempt. While the coordinator is
// unreachable, or still shows the attempt connected, it retries for up to
// statusRetry and then uses what it has; when the coordinator does not hold
// the node, the last known progress is used. With several coordinators the
// ones that hold the node are asked; while none does (a hand-over), it is
// as with one that does not hold the node. ok is false once the run is
// stopped.
func (r *Run) progress(n *node, attempt int) (progress uint64, ok bool) {
	deadline := time.Now().Add(statusRetry)
	for {
		st, found, err := r.c.status(r.uid, n.spec.ID)
		settled := err == nil && (!found || st.Attempt != attempt || !st.Connected)
		if settled || time.Now().After(deadline) {
			r.mu.Lock()
			defer r.mu.Unlock()
			if found {
				n.progress = 0
				if n.sink {
					n.progress = st.InputPosition
				} else {
					for _, p := range st.Ports {
						n.progress += p.Released
					}
				}
			}
			return n.progress, !r.stopped
		}
		select {
		case <-time.After(20 * time.Millisecond):
		case <-r.stop:
			return 0, false
		}
	}
}

// countedFailure reports whether an attempt that ended with st counts
// against the restart limit. A shim that was told to stop (ExitTerminated)
// and a death by SIGKILL that Run.Kill asked for are uncounted: an attempt
// that had already failed on its own when the kill was sent still counts.
func countedFailure(killRequested bool, st *os.ProcessState) bool {
	if st.ExitCode() == shim.ExitTerminated {
		return false
	}
	ws, ok := st.Sys().(syscall.WaitStatus)
	return !(killRequested && ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL)
}

// outcome is what the operator does after an attempt exits.
type outcome int

const (
	outcomeRestart   outcome = iota // restart under the restart policy
	outcomeDone                     // the node is done
	outcomePermanent                // the run fails
	outcomeIgnore                   // nothing: a newer attempt owns the node
)

// exitOutcome classifies the exit code of attempt when newest is the
// node's newest attempt. ExitSuperseded of an older attempt is
// uninteresting; of the newest one it means another writer runs the node.
func exitOutcome(code, attempt, newest int) outcome {
	switch code {
	case 0:
		return outcomeDone
	case shim.ExitNonDeterministic, shim.ExitFatal:
		return outcomePermanent
	case shim.ExitSuperseded:
		if attempt < newest {
			return outcomeIgnore
		}
		return outcomePermanent
	}
	return outcomeRestart
}

func exitKind(code int) string {
	switch code {
	case shim.ExitNonDeterministic:
		return wire.KindNonDeterministic + " output"
	case shim.ExitFatal:
		return "fatal shim error"
	case shim.ExitSuperseded:
		return "superseded although newest"
	}
	return "exit " + strconv.Itoa(code)
}

// checkDoneLocked finishes the run once every node is done.
func (r *Run) checkDoneLocked() {
	for _, n := range r.nodes {
		if n.state != stateDone {
			return
		}
	}
	if !r.finished {
		r.finished = true
		close(r.done)
	}
}

// failLocked fails the run with err, unless it has finished already, and
// kills every process.
func (r *Run) failLocked(err error) {
	if !r.finished {
		r.finished, r.err = true, err
		close(r.done)
	}
	r.stopLocked()
}

// stopLocked kills every running process and prevents new attempts.
func (r *Run) stopLocked() {
	if r.stopped {
		return
	}
	r.stopped = true
	close(r.stop)
	for _, n := range r.nodes {
		if n.proc != nil {
			n.proc.kill()
		}
		for _, s := range n.slots {
			if s.proc != nil {
				s.proc.kill()
			}
		}
		if n.state != stateDone {
			n.state = stateStopped
		}
	}
}

// Kill SIGKILLs the process group of node's running attempt (the shim and
// its process). The failure is uncounted. It does nothing while the node
// has no running attempt, and reports whether it signalled one.
func (r *Run) Kill(node string) bool {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.nodes[node]
	if n == nil {
		r.c.t.Fatalf("harness: no node %q", node)
	}
	if n.proc == nil || n.killed {
		return false
	}
	n.killed = true
	n.proc.kill()
	return true
}

// Terminate sends SIGTERM to the shim of node's running attempt only, as
// the kubelet does when it stops a pod. The shim forwards it to its process
// and exits ExitTerminated, an uncounted failure. It does nothing while the
// node has no running attempt, and reports whether it signalled one.
func (r *Run) Terminate(node string) bool {
	r.c.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.nodes[node]
	if n == nil {
		r.c.t.Fatalf("harness: no node %q", node)
	}
	if n.proc == nil || n.killed {
		return false
	}
	return n.proc.cmd.Process.Signal(syscall.SIGTERM) == nil
}

// Stop kills every process of the run and waits for its supervisors; no
// attempt starts afterwards. It is how an endless run is ended. Wait then
// reports the run as not done.
func (r *Run) Stop() {
	r.mu.Lock()
	r.stopLocked()
	r.mu.Unlock()
	r.wg.Wait()
}

// Done is closed once the run has finished: every node is done, or the run
// failed.
func (r *Run) Done() <-chan struct{} { return r.done }

// Status returns the coordinator's status of node; found is false when no
// coordinator holds it (yet), err reports an unreachable coordinator. With
// several coordinators it asks those that run (see Cluster.status).
func (r *Run) Status(node string) (st coord.NodeStatus, found bool, err error) {
	return r.c.status(r.uid, node)
}

// StatusAt returns node's status as coordinator i alone reports it; found
// is false when it does not hold the node, err reports it unreachable. Its
// LastCheckpoint is when that process stored the node's last checkpoint.
func (r *Run) StatusAt(i int, node string) (st coord.NodeStatus, found bool, err error) {
	return r.c.statusAt(r.c.coordinator(i).debug, r.uid, node)
}

// PID returns the process ID of the shim of node's running attempt, or 0.
func (r *Run) PID(node string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := r.nodes[node]; n != nil && n.proc != nil {
		return n.proc.cmd.Process.Pid
	}
	return 0
}

// StateFile returns the path of the checkpoint state file the shims of
// node write for their process.
func (r *Run) StateFile(node string) string {
	return filepath.Join(r.c.dir, "runs", r.uid, node+".state.json")
}

// Wait returns nil once every node has exited 0. Otherwise it returns the
// run's first failure, or after timeout an error listing each node's state;
// either way every remaining process is killed.
func (r *Run) Wait(timeout time.Duration) error {
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-r.done:
	case <-t.C:
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.finished {
		var states []string
		for _, id := range r.order {
			n := r.nodes[id]
			s := fmt.Sprintf("%s: attempt %d %s", id, n.attempts, n.state)
			if n.lastExit != "" {
				s += " (previous: " + n.lastExit + ")"
			}
			if n.spec.Parallel != nil {
				s = fmt.Sprintf("%s: %s, coordinator done %v, slots %s", id, n.state, n.coordDone, slotStates(n))
			}
			states = append(states, s)
		}
		r.failLocked(fmt.Errorf("run %s not done after %v: %s", r.uid, timeout, strings.Join(states, "; ")))
	}
	if r.err != nil {
		r.stopLocked()
	}
	return r.err
}

// NodeDone reports whether node's last attempt exited 0.
func (r *Run) NodeDone(node string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.nodes[node]
	return n != nil && n.state == stateDone
}

// Attempts returns how many attempts of node were started.
func (r *Run) Attempts(node string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := r.nodes[node]; n != nil {
		return n.attempts
	}
	return 0
}

// ExitCodes returns the exit code of every attempt of node that has ended,
// in order (for a parallel node, of every replica's, in the order they
// ended); -1 stands for a death by a signal.
func (r *Run) ExitCodes(node string) []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := r.nodes[node]; n != nil {
		return slices.Clone(n.exits)
	}
	return nil
}

func (r *Run) key(node, port string) stream.Key {
	return stream.Key{Namespace: Namespace, RunUID: r.uid, Node: node, Port: port}
}

// Stream reads node's port stream straight from the object store, without
// the coordinator, from its trim point (0 untrimmed) to its end.
func (r *Run) Stream(node, port string) []byte {
	r.c.t.Helper()
	var out []byte
	r.readStream(node, port, func(start, end uint64) { out = make([]byte, 0, end-start) },
		func(b []byte) { out = append(out, b...) })
	return out
}

// StreamChunks calls each with node's port stream in order, from its trim
// point, read straight from the object store one segment at a time, so
// that large streams are never held in memory whole.
func (r *Run) StreamChunks(node, port string, each func([]byte)) {
	r.c.t.Helper()
	r.readStream(node, port, func(uint64, uint64) {}, each)
}

// Digest is the length and SHA-256 of a stream's bytes from Start, its
// trim point (0 for a stream never trimmed): of [Start, Start+Len). Two
// digests of streams trimmed at different points differ in Start.
type Digest struct {
	Start  uint64
	Len    uint64
	SHA256 [sha256.Size]byte
}

// StreamDigest is the Digest of Stream(node, port) from its trim point,
// computed one segment at a time so that large streams are never held in
// memory whole.
func (r *Run) StreamDigest(node, port string) Digest {
	r.c.t.Helper()
	h := sha256.New()
	var d Digest
	r.readStream(node, port, func(start, _ uint64) { d.Start = start }, func(b []byte) {
		h.Write(b)
		d.Len += uint64(len(b))
	})
	h.Sum(d.SHA256[:0])
	return d
}

// readStream lists node's port stream, calls begin with where its view
// begins (its trim point, Index.Start) and ends, and then each with the
// valid bytes of every segment of the view in order. Below the trim point
// nothing is read: those bytes are gone.
func (r *Run) readStream(node, port string, begin func(start, end uint64), each func([]byte)) {
	r.c.t.Helper()
	ctx := context.Background()
	if n := r.nodes[node]; n != nil && n.spec.Parallel != nil {
		r.readReleased(ctx, node, port, begin, each)
		return
	}
	objs, err := r.c.store.List(ctx, stream.PortPrefix(r.c.prefix, r.key(node, port)))
	if err != nil {
		r.c.t.Fatal(err)
	}
	ix, err := stream.BuildIndex(objs)
	if err != nil {
		r.c.t.Fatal(err)
	}
	begin(ix.Start, ix.End)
	for _, s := range ix.Segments {
		data, _, err := r.c.store.Get(ctx, s.Key)
		if err != nil {
			r.c.t.Fatal(err)
		}
		each(data[:s.ValidLen])
	}
}

// Topology is the run's topology as the harness wrote it for the
// coordinators.
func (r *Run) Topology() coord.RunTopology { return r.topo }

// StreamPrefix returns the key prefix of every object of node's port
// stream.
func (r *Run) StreamPrefix(node, port string) string {
	return stream.PortPrefix(r.c.prefix, r.key(node, port))
}

// Sealed reports whether node's port stream is sealed, by the rule every
// reader of the store applies (stream.StoredNode): the successor key of its
// newest epoch says so, or, for a stream sealed before successor keys,
// its sealed.json exists. A seal cut between the key and sealed.json is
// therefore sealed. A parallel node's port is sealed by its sealed.json
// alone: internal/batch writes no successor key.
//
// Tests poll it while the node writes. A listing taken while the node
// writes builds into a view like any other, so the one transient error is
// an object that was listed and is gone when it is read (a trim marker
// deleted between the listing and its read, objstore.ErrNotFound): Sealed
// reads again a few times then. Any other error (a failed store call, a
// successor key or sealed.json that cannot be read or parsed, a recorded
// length the segments contradict, a view that does not build) fails the
// test, as does a missing object that is still missing after the retries:
// a stream that cannot be read is never reported as "not sealed".
func (r *Run) Sealed(node, port string) bool {
	r.c.t.Helper()
	if n := r.nodes[node]; n != nil && n.spec.Parallel != nil {
		return r.HasSealedJSON(node, port)
	}
	// Whether a port is sealed depends neither on the node's other ports
	// nor on its mode, which only decide what is released; reading the one
	// port in replay mode reads no checkpoint and keeps a polling loop
	// cheap.
	var err error
	for range sealedReads {
		s := &errNoting{Store: r.c.store}
		var ports map[string]stream.StoredPort
		ports, err = stream.StoredNode(context.Background(), s, r.c.prefix, Namespace, r.uid, node, []string{port}, stream.ModeReplay)
		if s.err != nil {
			r.c.t.Fatalf("harness: reading %s/%s: %v", node, port, s.err)
		}
		if err == nil {
			return ports[port].Sealed
		}
		if !errors.Is(err, objstore.ErrNotFound) {
			break
		}
	}
	r.c.t.Fatalf("harness: reading %s/%s: %v", node, port, err)
	return false
}

// sealedReads is how many times Sealed reads a stream whose listed object
// was gone when it was read.
const sealedReads = 5

// errNoting is a Store that notes the first call that failed for another
// reason than a missing object: an error of the store itself, not of the
// state of what it holds.
type errNoting struct {
	objstore.Store
	err error
}

func (s *errNoting) note(err error) error {
	if err != nil && s.err == nil && !errors.Is(err, objstore.ErrNotFound) {
		s.err = err
	}
	return err
}

func (s *errNoting) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	objs, err := s.Store.List(ctx, prefix)
	return objs, s.note(err)
}

func (s *errNoting) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	data, crc, err := s.Store.Get(ctx, key)
	return data, crc, s.note(err)
}

func (s *errNoting) Head(ctx context.Context, key string) (int64, uint32, error) {
	size, crc, err := s.Store.Head(ctx, key)
	return size, crc, s.note(err)
}

// HasSealedJSON reports whether node's port stream has its sealed.json,
// for tests that tell a seal written whole from one cut after its
// successor key.
func (r *Run) HasSealedJSON(node, port string) bool {
	r.c.t.Helper()
	_, _, err := r.c.store.Head(context.Background(), stream.SealedKey(r.c.prefix, r.key(node, port)))
	if errors.Is(err, objstore.ErrNotFound) {
		return false
	}
	if err != nil {
		r.c.t.Fatal(err)
	}
	return true
}

// readReleased is readStream for a parallel node's port: its release
// records, read through internal/batch up to the released end.
func (r *Run) readReleased(ctx context.Context, node, port string, begin func(start, end uint64), each func([]byte)) {
	r.c.t.Helper()
	o, err := batch.OpenOutput(ctx, r.c.store, r.BatchKey(node), port, nil)
	if err != nil {
		r.c.t.Fatal(err)
	}
	start, end := o.TrimPoint(), o.End() // a trimmed node's ports begin at its trim marker
	begin(start, end)
	for off := start; off < end; {
		b, err := o.ReadAt(ctx, off, 8<<20)
		if err != nil {
			r.c.t.Fatalf("harness: reading %s/%s at %d: %v", node, port, off, err)
		}
		each(b)
		off += uint64(len(b))
	}
}

// Release plays the operator's wind-down for run: it marks the run ended in
// its topology file (the operator stores the terminal phase first) and then
// releases it at the coordinator with the due time deleteAfter, as the
// operator does, asking each running coordinator in turn until the owner
// answers (a plaintext client refuses another's redirect) for up to
// reportTimeout. The phase recorded is Failed when the run failed,
// Succeeded when it finished, Cancelled otherwise. A failure fails the
// test.
func (c *Cluster) Release(run *Run, deleteAfter time.Time) {
	c.t.Helper()
	run.mu.Lock()
	phase := "Cancelled"
	switch {
	case run.err != nil:
		phase = "Failed"
	case run.finished:
		phase = "Succeeded"
	}
	run.topo.Ended = true
	topo := run.topo
	run.mu.Unlock()
	if err := c.writeTopology(topo); err != nil {
		c.t.Fatalf("harness: marking run %s ended: %v", run.uid, err)
	}
	e := &coord.Ended{Run: topo.Run, Phase: phase, EndedAt: time.Now().UTC(), DeleteAfter: deleteAfter.UTC(), Explicit: true}
	if e.Run == "" {
		e.Run = run.uid
	}
	deadline := time.Now().Add(reportTimeout)
	var last error
	for {
		for i, api := range c.runningAPI() {
			if api == "" {
				continue
			}
			err := c.apiClient(api).Evict(context.Background(), Namespace, run.uid, e)
			if err == nil {
				c.t.Logf("harness: released run %s at coordinator %d, due %s", run.uid, i, e.DeleteAfter.Format(time.RFC3339))
				return
			}
			last = err
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("harness: run %s not released within %v: %v", run.uid, reportTimeout, last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
