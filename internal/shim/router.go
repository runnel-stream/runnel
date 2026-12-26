package shim

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
)

// Router bounds.
const (
	// MaxUnclaimed bounds the stdout held while waiting for route claims.
	MaxUnclaimed = 16 << 20
	// MaxPendingClaims bounds the route claims queued waiting for stdout.
	MaxPendingClaims = 1 << 16
	// MaxClaimHistory bounds the claimed runs kept to answer OffsetsAt.
	MaxClaimHistory = 1 << 20
)

var (
	// ErrUnclaimedOverflow reports stdout nobody claimed: more than
	// MaxUnclaimed bytes waiting, or bytes left over when stdout closes.
	ErrUnclaimedOverflow = errors.New("shim: unclaimed stdout")
	// ErrUnknownPort reports a route claim for a port the node does not have.
	ErrUnknownPort = errors.New("shim: unknown output port")
	// ErrClaimOverflow reports more than MaxPendingClaims queued claims.
	ErrClaimOverflow = errors.New("shim: too many pending route claims")
	// ErrClaimUnsatisfied reports route claims that stdout, now closed, can
	// never satisfy.
	ErrClaimUnsatisfied = errors.New("shim: route claim exceeds stdout")

	errStdoutClosed = errors.New("shim: stdout already closed")
)

// Router turns stdout plus route claims into per-port byte runs.
// With a single output port every byte is claimed for it automatically.
//
// All offsets are relative to this process instance: stdout offset 0 is the
// first byte it wrote, and PortOffset counts bytes emitted on a port since.
//
// With several ports, stdout is held until claimed. Claims resolve strictly in
// arrival order and queue while their stdout has not arrived. A bytes claim
// emits progressively (whatever is available, the rest stays pending); a
// lines claim emits nothing until its N-th LF has arrived (or stdout closes).
// Either way the bytes of each port are emitted in stdout order.
//
// The slice passed to emit may alias internal buffers or the caller's slice
// and is valid only until emit returns. An emit error is returned unchanged.
// After any error the Router is unusable: every later Stdout, Claim and
// CloseStdout returns that same error.
//
// A Router is not safe for concurrent use.
type Router struct {
	ports []string
	index map[string]int
	emit  func(port string, p []byte) error

	emitted  []uint64 // per port
	buf      []byte   // unclaimed stdout (multi-port only)
	bufStart uint64   // stdout offset of buf[0]: everything below is claimed

	pending  []claim // pending[pendHead:] are queued, oldest first
	pendHead int
	scanPos  int    // lines claim at the head: buf[:scanPos] scanned ...
	scanLF   uint64 // ... and holds this many LFs

	hist  history
	err   error
	close bool

	maxUnclaimed     int
	maxPendingClaims int
}

type claim struct {
	port  int
	lines bool
	n     uint64 // bytes or lines still to claim
}

// NewRouter returns a Router for the node's output ports, in any order.
// Port names must be distinct and there must be at least one.
func NewRouter(ports []string, emit func(port string, p []byte) error) *Router {
	if len(ports) == 0 {
		panic("shim: NewRouter needs at least one port")
	}
	index := make(map[string]int, len(ports))
	for i, p := range ports {
		if _, dup := index[p]; dup {
			panic(fmt.Sprintf("shim: NewRouter: duplicate port %q", p))
		}
		index[p] = i
	}
	return &Router{
		ports:            ports,
		index:            index,
		emit:             emit,
		emitted:          make([]uint64, len(ports)),
		hist:             newHistory(len(ports)),
		maxUnclaimed:     MaxUnclaimed,
		maxPendingClaims: MaxPendingClaims,
	}
}

func (r *Router) single() bool { return len(r.ports) == 1 }

func (r *Router) usable() error {
	if r.err != nil {
		return r.err
	}
	if r.close {
		return errStdoutClosed
	}
	return nil
}

func (r *Router) fail(err error) error {
	r.err = err
	return err
}

// Stdout accepts the next bytes the process wrote to stdout.
func (r *Router) Stdout(p []byte) error {
	if err := r.usable(); err != nil {
		return err
	}
	if len(p) == 0 {
		return nil
	}
	if r.single() {
		if err := r.emitRun(0, p); err != nil {
			return r.fail(err)
		}
		return nil
	}
	r.buf = append(r.buf, p...)
	if err := r.resolve(false); err != nil {
		return r.fail(err)
	}
	if len(r.buf) > r.maxUnclaimed {
		return r.fail(fmt.Errorf("%w: more than %d bytes waiting for a route claim", ErrUnclaimedOverflow, r.maxUnclaimed))
	}
	return nil
}

// Claim routes the next unclaimed bytes or lines of stdout to port, waiting
// for stdout that has not arrived yet. With a single port, a claim for it is
// accepted and ignored.
func (r *Router) Claim(port string, c Count) error {
	if err := r.usable(); err != nil {
		return err
	}
	pi, ok := r.index[port]
	if !ok {
		return r.fail(fmt.Errorf("%w: %q", ErrUnknownPort, port))
	}
	if (c.Bytes == nil) == (c.Lines == nil) {
		return r.fail(fmt.Errorf("%w: route claim needs exactly one of bytes or lines", ErrBadControl))
	}
	cl := claim{port: pi}
	if c.Lines != nil {
		cl.lines, cl.n = true, *c.Lines
	} else {
		cl.n = *c.Bytes
	}
	if cl.n == 0 {
		return r.fail(fmt.Errorf("%w: route claim count must be positive", ErrBadControl))
	}
	if r.single() {
		return nil
	}
	if len(r.pending)-r.pendHead >= r.maxPendingClaims {
		return r.fail(fmt.Errorf("%w: more than %d", ErrClaimOverflow, r.maxPendingClaims))
	}
	if r.pendHead > 0 && len(r.pending) == cap(r.pending) {
		n := copy(r.pending, r.pending[r.pendHead:])
		r.pending, r.pendHead = r.pending[:n], 0
	}
	r.pending = append(r.pending, cl)
	if err := r.resolve(false); err != nil {
		return r.fail(err)
	}
	return nil
}

// CloseStdout records that the process ended: no more stdout will arrive. An
// unterminated tail counts as one final line for pending lines claims. Claims
// that can still not be met yield ErrClaimUnsatisfied, and stdout left
// unclaimed yields ErrUnclaimedOverflow. Calling it again is a no-op.
func (r *Router) CloseStdout() error {
	if r.err != nil {
		return r.err
	}
	if r.close {
		return nil
	}
	r.close = true
	if r.single() {
		return nil
	}
	if err := r.resolve(true); err != nil {
		return r.fail(err)
	}
	if n := len(r.pending) - r.pendHead; n > 0 {
		cl := r.pending[r.pendHead]
		unit := "bytes"
		if cl.lines {
			unit = "lines"
		}
		return r.fail(fmt.Errorf("%w: %d pending claims; port %q still needs %d %s",
			ErrClaimUnsatisfied, n, r.ports[cl.port], cl.n, unit))
	}
	if len(r.buf) > 0 {
		return r.fail(fmt.Errorf("%w: %d bytes at stdout end", ErrUnclaimedOverflow, len(r.buf)))
	}
	return nil
}

// resolve applies queued claims, oldest first, to the unclaimed stdout.
func (r *Router) resolve(closing bool) error {
	for r.pendHead < len(r.pending) {
		cl := &r.pending[r.pendHead]
		var take int
		done := false
		if cl.lines {
			for r.scanLF < cl.n {
				i := bytes.IndexByte(r.buf[r.scanPos:], '\n')
				if i < 0 {
					break
				}
				r.scanPos += i + 1
				r.scanLF++
			}
			switch {
			case r.scanLF == cl.n:
				take, done = r.scanPos, true
			case closing && r.scanLF == cl.n-1 && r.scanPos < len(r.buf):
				take, done = len(r.buf), true // unterminated tail is the last line
			default:
				return nil
			}
		} else {
			take = int(min(cl.n, uint64(len(r.buf))))
			cl.n -= uint64(take)
			done = cl.n == 0
		}
		if take > 0 {
			if err := r.emitRun(cl.port, r.buf[:take]); err != nil {
				return err
			}
			r.buf = r.buf[take:]
		}
		if !done {
			return nil
		}
		r.pendHead++
		r.scanPos, r.scanLF = 0, 0
	}
	if len(r.buf) == 0 {
		r.buf = nil // release the consumed backing array
	}
	return nil
}

// emitRun emits p, the next claimed stdout, on port pi and records it.
func (r *Router) emitRun(pi int, p []byte) error {
	if err := r.emit(r.ports[pi], p); err != nil {
		return err
	}
	n := uint64(len(p))
	r.hist.add(pi, r.bufStart, n, r.emitted[pi])
	r.emitted[pi] += n
	r.bufStart += n
	return nil
}

// PortOffset returns the bytes emitted so far on port (0 for unknown ports).
func (r *Router) PortOffset(port string) uint64 {
	if pi, ok := r.index[port]; ok {
		return r.emitted[pi]
	}
	return 0
}

// OffsetsAt returns, for every port, the bytes emitted from stdout below
// stdoutOff. ok is false unless all stdout below stdoutOff has been claimed
// and the history covering it is still retained. The latest boundary (all
// stdout claimed so far) is always answerable.
func (r *Router) OffsetsAt(stdoutOff uint64) (map[string]uint64, bool) {
	if stdoutOff > r.bufStart {
		return nil, false
	}
	out := make(map[string]uint64, len(r.ports))
	if stdoutOff == r.bufStart {
		for i, p := range r.ports {
			out[p] = r.emitted[i]
		}
		return out, true
	}
	if stdoutOff < r.hist.floor {
		return nil, false
	}
	for i, p := range r.ports {
		out[p] = r.hist.portOffsetAt(i, stdoutOff)
	}
	return out, true
}

// ForgetBelow drops the claim history below stdoutOff; OffsetsAt below it
// then reports false.
func (r *Router) ForgetBelow(stdoutOff uint64) {
	r.hist.forgetBelow(min(stdoutOff, r.bufStart))
}

// run is one contiguous stretch of stdout claimed for a single port.
type run struct {
	start, end uint64 // stdout offsets [start, end)
	portOff    uint64 // bytes emitted on the port before this run
}

type portRuns struct {
	runs []run // runs[head:] are retained, in stdout order
	head int
	base uint64 // bytes of this port's dropped runs
}

// history records claimed runs per port, bounded by max runs in total
// (oldest dropped first). Queries below floor are unanswerable.
type history struct {
	ports    []portRuns
	live     int
	lastPort int // port of the most recent run, -1 if none
	floor    uint64
	max      int
}

func newHistory(ports int) history {
	return history{ports: make([]portRuns, ports), lastPort: -1, max: MaxClaimHistory}
}

func (h *history) add(pi int, start, n, portOff uint64) {
	pr := &h.ports[pi]
	if h.lastPort == pi && pr.head < len(pr.runs) && pr.runs[len(pr.runs)-1].end == start {
		pr.runs[len(pr.runs)-1].end += n
		return
	}
	if pr.head > 0 && len(pr.runs) == cap(pr.runs) && pr.head >= len(pr.runs)/2 {
		k := copy(pr.runs, pr.runs[pr.head:])
		pr.runs, pr.head = pr.runs[:k], 0
	}
	pr.runs = append(pr.runs, run{start: start, end: start + n, portOff: portOff})
	h.lastPort = pi
	h.live++
	for h.live > max(h.max, 1) {
		h.dropOldest()
	}
}

func (h *history) dropOldest() {
	best := -1
	for i := range h.ports {
		pr := &h.ports[i]
		if pr.head < len(pr.runs) && (best < 0 || pr.runs[pr.head].start < h.ports[best].runs[h.ports[best].head].start) {
			best = i
		}
	}
	h.dropFirst(best)
}

func (h *history) dropFirst(pi int) {
	pr := &h.ports[pi]
	r := pr.runs[pr.head]
	pr.base = r.portOff + (r.end - r.start)
	pr.head++
	h.live--
	h.floor = max(h.floor, r.end)
}

func (h *history) forgetBelow(off uint64) {
	for i := range h.ports {
		pr := &h.ports[i]
		for pr.head < len(pr.runs) && pr.runs[pr.head].end <= off {
			h.dropFirst(i)
		}
	}
	h.floor = max(h.floor, off)
}

// portOffsetAt returns the bytes emitted on port pi from stdout below off,
// for floor <= off.
func (h *history) portOffsetAt(pi int, off uint64) uint64 {
	live := h.ports[pi].runs[h.ports[pi].head:]
	i := sort.Search(len(live), func(i int) bool { return live[i].start >= off }) - 1
	if i < 0 {
		return h.ports[pi].base
	}
	r := live[i]
	return r.portOff + min(off, r.end) - r.start
}
