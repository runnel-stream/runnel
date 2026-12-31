package shim

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// startChild starts the node's process in a process group of its own, with
// pipes for its stdout, its stderr and, when the node has an input, its
// stdin (otherwise, and with Options.StartAfterInput, /dev/null), and the
// goroutines that serve them. A process
// that cannot be started (not found, not executable) is a permanent
// failure: the coordinator is told it exited with 127 and the shim exits
// ExitFatal, so the operator does not restart it.
func (s *shim) startChild() *exitErr {
	in := s.in
	if s.o.StartAfterInput {
		in = nil // the input was taken while the process was held (hold.go)
	}
	p, x := s.spawn(withWorkID(s.childEnv(s.o.StateFile), s.nodeWorkID()), in, s.events, s.done)
	if x != nil {
		return x
	}
	s.child, s.stdout, s.stderr, s.grant = p.child, p.stdout, p.stderr, p.grant
	return nil
}

// proc is one started process and the shim's ends of its stdout and
// stderr; one stdout chunk is read per send on grant.
type proc struct {
	child          *os.Process
	stdout, stderr *os.File
	grant          chan struct{}
	waited         chan struct{} // closed once the process has been waited for
}

// spawn starts o.Command with env, as the leader of a new process group
// (procgroup.go), with pipes for its stdout, its stderr
// and, when in is set, its stdin (served by in; otherwise /dev/null), and
// the goroutines that serve them and wait for it, which send their events
// to events until done is closed.
func (s *shim) spawn(env []string, in *inputSide, events chan<- any, done <-chan struct{}) (*proc, *exitErr) {
	var childEnds, ours []*os.File
	closeAll := func(fs []*os.File) {
		for _, f := range fs {
			_ = f.Close()
		}
	}
	pipe := func() (r, w *os.File, err error) {
		if r, w, err = os.Pipe(); err == nil {
			childEnds, ours = append(childEnds, w), append(ours, r)
		}
		return r, w, err
	}
	stdoutR, stdoutW, err := pipe()
	var stderrR, stderrW, stdin, stdinW *os.File
	if err == nil {
		stderrR, stderrW, err = pipe()
	}
	if err == nil && in != nil {
		if stdin, stdinW, err = os.Pipe(); err == nil {
			childEnds, ours = append(childEnds, stdin), append(ours, stdinW)
		}
	} else if err == nil {
		if stdin, err = os.Open(os.DevNull); err == nil {
			childEnds = append(childEnds, stdin)
		}
	}
	if err != nil {
		closeAll(childEnds)
		closeAll(ours)
		return nil, &exitErr{code: ExitFatal, err: fmt.Errorf("creating pipes: %w", err)}
	}
	var child *os.Process
	path, err := exec.LookPath(s.o.Command[0])
	if err == nil {
		child, err = os.StartProcess(path, s.o.Command,
			&os.ProcAttr{Env: env, Files: []*os.File{stdin, stdoutW, stderrW}, Sys: groupAttr()})
	}
	closeAll(childEnds)
	if err != nil {
		closeAll(ours)
		const code = 127
		return nil, &exitErr{code: ExitFatal, msg: &wire.ErrorMsg{Kind: wire.KindExit, ExitCode: code, Message: err.Error()},
			err: fmt.Errorf("starting %s: %w", s.o.Command[0], err)}
	}
	s.reap.forget(child.Pid) // its pid is a new group's id: no old group has it
	p := &proc{child: child, stdout: stdoutR, stderr: stderrR, grant: make(chan struct{}, 1), waited: make(chan struct{})}
	go readStdout(stdoutR, p.grant, events, done)
	go readStderr(stderrR, events, done)
	if in != nil {
		ch := make(chan []byte, 1)
		in.f, in.ch = stdinW, ch
		go stdinWriter(stdinW, ch, events, done)
	}
	go func(c *os.Process, waited chan<- struct{}) {
		st, err := c.Wait()
		close(waited)
		send(events, done, childExit{state: st, err: err})
	}(child, p.waited)
	return p, nil
}

// childEnv is the shim's environment without its token, state file variable
// and work ID (withWorkID adds the process's own), plus the credential
// server's variables, which replace any inherited, and the state file's
// path when stateFile is set.
func (s *shim) childEnv(stateFile string) []string {
	var env []string
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if k == EnvToken || k == EnvTokenFile || k == EnvStateFile || k == names.EnvWorkID || s.creds.dropEnv(k) {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, s.creds.env()...)
	if stateFile == "" {
		return env
	}
	return append(env, EnvStateFile+"="+stateFile)
}

// closePipes closes the shim's ends of the process's pipes, ending their
// goroutines.
func (s *shim) closePipes() {
	for _, f := range []*os.File{s.stdout, s.stderr} {
		if f != nil {
			_ = f.Close()
		}
	}
	if s.in != nil && s.in.f != nil {
		_ = s.in.f.Close()
	}
}

// Events of the child process and its pipes.
type (
	childExit struct {
		state *os.ProcessState
		err   error
	}
	stdoutData struct{ p []byte }
	stdoutEnd  struct{ err error }
	stderrLine struct {
		raw   []byte
		ctl   Control
		isCtl bool
		err   error
	}
	// stderrLines is consecutive stderr lines, to be acted on in order.
	stderrLines []stderrLine
	stderrEnd   struct{}
	// dialed and dialFailed end a reconnect.
	dialed struct {
		nc        net.Conn
		ack       *wire.HelloAck
		redirects int // REDIRECTs in a row that led to it
	}
	dialFailed struct{ x *exitErr }
)

func send(events chan<- any, done <-chan struct{}, ev any) bool {
	select {
	case events <- ev:
		return true
	case <-done:
		return false
	}
}

// readStdout reads one chunk of stdout per grant. The chunk's buffer is
// reused once the next grant shows the loop is done with it.
func readStdout(f *os.File, grant <-chan struct{}, events chan<- any, done <-chan struct{}) {
	buf := make([]byte, stdoutChunk)
	for {
		select {
		case <-grant:
		case <-done:
			return
		}
		n, err := f.Read(buf)
		if n > 0 && !send(events, done, stdoutData{buf[:n]}) {
			return
		}
		if err != nil {
			send(events, done, stdoutEnd{err})
			return
		}
	}
}

// maxStderrBatch bounds the lines of one stderrLines event.
const maxStderrBatch = 256

// readStderr sends stderr line by line, in events of the lines that are
// already read: a line is not held back waiting for the next one. Only
// lines the loop passes on (plain text, log and metric messages) share an
// event; any other control message ends its event, so the loop moves
// forward between two of them as it did with an event per line. Lines
// longer than maxStderrLine are split and sent as plain log text.
func readStderr(f *os.File, events chan<- any, done <-chan struct{}) {
	r := bufio.NewReaderSize(f, 64<<10)
	var (
		line  []byte
		batch stderrLines
	)
	long := false
	add := func(raw []byte, plain bool) {
		ev := stderrLine{raw: raw}
		if !plain {
			ev.ctl, ev.isCtl, ev.err = ParseLine(raw)
		}
		batch = append(batch, ev)
	}
	// flush sends the batch unless a whole further line is buffered and
	// the batch has room for it.
	flush := func(force bool) bool {
		if len(batch) == 0 {
			return true
		}
		if !force && len(batch) < maxStderrBatch {
			if peek, _ := r.Peek(r.Buffered()); bytes.IndexByte(peek, '\n') >= 0 {
				return true
			}
		}
		ok := send(events, done, batch)
		batch = nil
		return ok
	}
	for {
		frag, err := r.ReadSlice('\n')
		line = append(line, frag...)
		switch {
		case err == nil:
			add(line[:len(line)-1], long)
			line, long = nil, false
			if !flush(!passedOn(batch[len(batch)-1])) {
				return
			}
		case errors.Is(err, bufio.ErrBufferFull):
			if len(line) >= maxStderrLine {
				add(line[:maxStderrLine:maxStderrLine], true)
				if !flush(true) {
					return
				}
				line, long = append([]byte(nil), line[maxStderrLine:]...), true
			}
		default:
			if len(line) > 0 {
				add(line, long)
			}
			if !flush(true) {
				return
			}
			send(events, done, stderrEnd{})
			return
		}
	}
}

// passedOn reports whether l is a line the loop only passes on to stderr.
func passedOn(l stderrLine) bool {
	return l.err == nil && (!l.isCtl || l.ctl.Kind == KindLog || l.ctl.Kind == KindMetric)
}

func exitCode(st *os.ProcessState) int {
	if ws, ok := st.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return st.ExitCode()
}
