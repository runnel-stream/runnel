package shim

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/wire"
)

// Every process the shim starts leads a process group of its own
// (Setpgid), and every signal the shim sends it (a stop, a kill, a drop, a
// batch's end) goes to that group, so that children the program started do
// not outlive it. The group outlives its leader while any member is left:
// a group signalled after the program exited reaches the children it left
// behind. Children that outlive the program are reparented to the shim
// (PID 1 in the pod's container), and a replica outlives thousands of
// batches: the members of a group it killed are reaped (reaper), so that
// zombies do not pile up until no process can be started. A process that
// left the group (its own setsid or setpgid) can be neither killed nor
// reaped this way; if it is reparented to the shim and ends, it stays a
// zombie.
//
// Setpgid and a signal to a negative pid are POSIX: the same code runs on
// Linux (the pod) and macOS (the tests). The shim does not build for
// Windows.

// defaultPipeGrace is the default Options.PipeGrace.
const defaultPipeGrace = 5 * time.Second

// groupAttr makes a started process the leader of a new process group.
func groupAttr() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }

// signalGroup sends sig to the process group p leads; to p alone when the
// group cannot be signalled for another reason than that it is gone.
func signalGroup(p *os.Process, sig os.Signal) {
	if p == nil {
		return
	}
	n, ok := sig.(syscall.Signal)
	if !ok || p.Pid <= 1 {
		_ = p.Signal(sig)
		return
	}
	if err := syscall.Kill(-p.Pid, n); err != nil && !errors.Is(err, syscall.ESRCH) {
		_ = p.Signal(sig)
	}
}

// killGroup SIGKILLs the process group p leads.
func killGroup(p *os.Process) { signalGroup(p, syscall.SIGKILL) }

// outputLeftOpen is the failure of a process that exited 0 (as status
// says) while something, a child it left, held its stdout or stderr open
// for longer than grace.
func outputLeftOpen(status string, grace time.Duration) *exitErr {
	text := fmt.Sprintf("the process exited (%s) but left its output open for more than %v", status, grace)
	return &exitErr{code: 1, msg: &wire.ErrorMsg{Kind: wire.KindExit, ExitCode: 1, Message: text}, err: errors.New(text)}
}

// leftOpenAlso adds to x, the failure of a process that exited non-zero,
// that its output was left open for longer than grace.
func leftOpenAlso(x *exitErr, grace time.Duration) {
	suffix := fmt.Sprintf("; it left its output open for more than %v", grace)
	if x.msg != nil {
		x.msg.Message += suffix
	}
	x.err = fmt.Errorf("%w%s", x.err, suffix)
}

// pipeClock counts the pipe grace of a process that exited 0 while its
// output is not at EOF. It counts only while the output could be read and
// is not: stderr not at EOF (stderr is read without credit), or a stdout
// read outstanding and not answered with EOF. A program that exited with
// stdout still unread because the shim has no credit to read it (a slow
// store, a lost session) has not left its output open; the clock pauses
// meanwhile, as stdoutStall does.
type pipeClock struct {
	used  time.Duration // counted before the current run
	since time.Time     // start of the current run
	timer *time.Timer   // the current run's end; nil while paused
}

// set starts or pauses the clock at now; the current run ends when grace
// has been counted in all.
func (c *pipeClock) set(counting bool, grace time.Duration, now time.Time) {
	switch {
	case counting && c.timer == nil:
		c.since = now
		c.timer = time.NewTimer(max(grace-c.used, 0))
	case !counting && c.timer != nil:
		c.stop()
		c.used += now.Sub(c.since)
	}
}

// stop pauses the clock without counting the current run.
func (c *pipeClock) stop() {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

// due fires when grace has been counted; nil while paused.
func (c *pipeClock) due() <-chan time.Time {
	if c.timer == nil {
		return nil
	}
	return c.timer.C
}

// fired records that due fired at now.
func (c *pipeClock) fired(now time.Time) {
	c.timer = nil
	c.used += now.Sub(c.since)
}

// pipeCounting reports whether the pipe grace of an ordinary node's
// process counts now.
func (s *shim) pipeCounting() bool {
	return s.exited && s.exitCode == 0 && s.failed == nil && s.stopSig == nil &&
		(!s.stderrEOF || (s.reading && !s.stdoutEOF))
}

// pipeExpired acts on the end of the pipe grace: the process's group is
// killed and the attempt fails.
func (s *shim) pipeExpired() *exitErr {
	killGroup(s.child)
	return outputLeftOpen(s.exitStatus, s.o.PipeGrace)
}

// A reaper collects the members of process groups the shim killed once
// they have ended: they are its children when it is PID 1 (or a child
// subreaper), and nothing else would wait for them. It waits with
// wait4(-pgid, WNOHANG), only for groups whose leader has been waited for
// already (Go's Wait would otherwise lose its status), and never with -1,
// which would take the status of a direct child that Go waits for. A group
// is forgotten once it is empty (kill(-pgid, 0) gives ESRCH), when a new
// process of the shim gets its id as pid (which proves it empty), or
// reapFor after it was added, and at most maxReapGroups are kept. Owned by
// the event loop.
type reaper struct {
	logf    func(string, ...any)
	pending map[int]*reapGroup // by process group id
	full    bool               // the bound was hit; logged once
}

// reapGroup is a killed group still to be reaped.
type reapGroup struct {
	waited <-chan struct{} // closed once the leader has been waited for
	until  time.Time
}

const (
	// reapFor bounds how long a killed group is kept for reaping: its
	// members die at once from SIGKILL; one that is not the shim's child
	// is reaped by its own parent.
	reapFor = 30 * time.Second
	// maxReapGroups bounds the groups kept for reaping.
	maxReapGroups = 1024
)

func newReaper(logf func(string, ...any)) *reaper {
	return &reaper{logf: logf, pending: map[int]*reapGroup{}}
}

// add keeps group pgid, just killed, for reaping; waited is closed once
// its leader has been waited for.
func (r *reaper) add(pgid int, waited <-chan struct{}, now time.Time) {
	if r == nil || pgid <= 1 {
		return
	}
	if _, ok := r.pending[pgid]; !ok && len(r.pending) >= maxReapGroups {
		if !r.full {
			r.full = true
			r.logf("more than %d killed process groups still have members; not keeping more for reaping", maxReapGroups)
		}
		return
	}
	r.pending[pgid] = &reapGroup{waited: waited, until: now.Add(reapFor)}
	r.reap(now)
}

// forget drops the group whose id is pid, the pid of a process just
// started: no group with that id can have been left.
func (r *reaper) forget(pid int) {
	if r != nil {
		delete(r.pending, pid)
	}
}

// reap collects what has ended of every group kept, and forgets the
// groups that are empty or kept for reapFor.
func (r *reaper) reap(now time.Time) {
	if r == nil {
		return
	}
	for pgid, g := range r.pending {
		select {
		case <-g.waited:
			for {
				var ws syscall.WaitStatus
				pid, err := syscall.Wait4(-pgid, &ws, syscall.WNOHANG, nil)
				if pid <= 0 || err != nil {
					break
				}
			}
			if errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
				delete(r.pending, pgid)
				continue
			}
		default:
		}
		if now.After(g.until) {
			r.logf("process group %d still has members %v after it was killed; no longer reaping it", pgid, reapFor)
			delete(r.pending, pgid)
		}
	}
	if len(r.pending) < maxReapGroups {
		r.full = false
	}
}

// len is the number of groups kept for reaping.
func (r *reaper) len() int { return len(r.pending) }
