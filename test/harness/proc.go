package harness

import (
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// process is a started OS process in its own process group.
type process struct {
	cmd  *exec.Cmd
	log  *lineLogger
	done chan struct{} // closed once Wait has returned
}

// startProcess starts cmd in its own process group with its stdout and
// stderr logged to the test log line by line under name.
func startProcess(t testing.TB, cmd *exec.Cmd, name string) (*process, error) {
	log := &lineLogger{t: t, name: name}
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &process{cmd: cmd, log: log, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		log.flush()
		close(p.done)
	}()
	return p, nil
}

// kill SIGKILLs the process's group.
func (p *process) kill() { _ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL) }

// lineLogger writes each complete line to the test log.
type lineLogger struct {
	t    testing.TB
	name string
	mu   sync.Mutex
	buf  []byte
}

func (l *lineLogger) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf = append(l.buf, p...)
	for {
		i := slices.Index(l.buf, '\n')
		if i < 0 {
			break
		}
		l.t.Logf("%s: %s", l.name, l.buf[:i])
		l.buf = l.buf[i+1:]
	}
	return len(p), nil
}

func (l *lineLogger) flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.buf) > 0 {
		l.t.Logf("%s: %s", l.name, l.buf)
		l.buf = nil
	}
}

// RSS returns the resident set size of process pid in bytes, as ps reports
// it.
func RSS(pid int) (uint64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, fmt.Errorf("ps %d: %w", pid, err)
	}
	kib, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("ps %d: %q: %w", pid, out, err)
	}
	return kib << 10, nil
}
