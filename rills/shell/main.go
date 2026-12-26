// Command shell is the shell rill's runner, the entry point of its image. It
// runs the config's script with bash or sh on the node's stdin, stdout and
// stderr and exits with the script's exit code.
package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
)

// stopGrace is how long the script may take to end after a stop or a
// timeout. Of the 30 s Kubernetes gives a pod, the kill takes up to killWait
// and the shim needs 10 (as for the pytorch rill's plainWait).
const stopGrace = 18 * time.Second

// killWait is how long a killed script may take to go.
const killWait = time.Second

// maxTimeoutMs, 365 days, keeps the timeout within a time.Duration.
const maxTimeoutMs = 365 * 24 * 60 * 60 * 1000

// started runs right after the script's start (tests stop the node there).
var started = func() {}

type config struct {
	Script    string            `json:"script"`
	Shell     string            `json:"shell"` // bash or sh
	Args      []string          `json:"args"`
	Env       map[string]string `json:"env"`
	Strict    *bool             `json:"strict"`    // nil: true
	TimeoutMs int64             `json:"timeoutMs"` // 0: none
}

var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// readConfig reads and checks the config and fills in its defaults. Its
// errors never show the script, an argument or a variable's value.
func readConfig(path string) (config, error) {
	var c config
	if err := rill.ReadConfig(path, &c); err != nil {
		return config{}, err
	}
	if err := c.check(); err != nil {
		return config{}, fmt.Errorf("config: %w", err)
	}
	return c, nil
}

func (c *config) check() error {
	if strings.TrimSpace(c.Script) == "" {
		return errors.New("script is required")
	}
	switch c.Shell {
	case "":
		c.Shell = "bash"
	case "bash", "sh":
	default:
		return errors.New("shell must be bash or sh")
	}
	for i, a := range c.Args {
		if strings.Contains(a, "\x00") {
			return fmt.Errorf("args[%d] holds a zero byte", i)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(c.Env)) {
		if !envName.MatchString(k) {
			return fmt.Errorf("env: %q is not a variable name", k)
		}
		if strings.Contains(c.Env[k], "\x00") {
			return fmt.Errorf("env: the value of %s holds a zero byte", k)
		}
	}
	if c.TimeoutMs < 0 || c.TimeoutMs > maxTimeoutMs {
		return fmt.Errorf("timeoutMs must be from 0 (no timeout) to %d", int64(maxTimeoutMs))
	}
	return nil
}

// command is the shell's arguments for the script in file.
func (c config) command(file string) []string {
	var args []string
	if c.Strict == nil || *c.Strict {
		args = append(args, "-eu")
		if c.Shell == "bash" {
			args = append(args, "-o", "pipefail")
		}
	}
	return append(append(args, file), c.Args...)
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	r := runner{config: rill.ConfigPath, tmp: os.TempDir(),
		stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr, grace: stopGrace}
	if len(os.Args) > 1 {
		r.config = os.Args[1]
	}
	os.Exit(r.run(ctx))
}

// runner is one run of the rill; tests replace every field.
type runner struct {
	config         string // path
	tmp            string
	stdin          *os.File
	stdout, stderr *os.File
	grace          time.Duration
}

// logf writes one line. All of the runner's own lines go to stderr.
func (r runner) logf(format string, args ...any) {
	fmt.Fprintf(r.stderr, "shell: "+format+"\n", args...)
}

// run runs the script until it ends, its timeout passes or ctx ends, which is
// a stop. It returns the script's exit code, or 1 when something else failed.
// A code the shim reserves is passed on too: the shim makes it 1 and reports
// the real one.
func (r runner) run(ctx context.Context) int {
	cfg, err := readConfig(r.config)
	if err != nil {
		r.logf("%v", err)
		return 1
	}
	shell, err := exec.LookPath(cfg.Shell)
	if err != nil {
		r.logf("%v", err)
		return 1
	}
	// The script is a file, as Linux takes no argument over 128 KiB. It is
	// beside the working directory, which starts empty.
	dir, err := os.MkdirTemp(r.tmp, "runnel-shell-")
	if err != nil {
		r.logf("%v", err)
		return 1
	}
	defer func() {
		// After a stop there is no time for it, and the pod goes anyway.
		if ctx.Err() == nil {
			os.RemoveAll(dir)
		}
	}()
	work, file := filepath.Join(dir, "work"), filepath.Join(dir, "script")
	if err := errors.Join(os.Mkdir(work, 0o755), os.WriteFile(file, []byte(cfg.Script), 0o600)); err != nil {
		r.logf("%v", err)
		return 1
	}

	cmd := exec.Command(shell, cfg.command(file)...)
	cmd.Dir = work
	cmd.Env = os.Environ()
	for k, v := range cfg.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Env = append(cmd.Env, "PWD="+work)
	// The files themselves: nothing of the script's data passes through here.
	// It stays in the runner's process group, which the shim signals.
	cmd.Stdin, cmd.Stdout, cmd.Stderr = r.stdin, r.stdout, r.stderr
	if ctx.Err() != nil {
		r.logf("stopped before the script started")
		return 1
	}
	if err := cmd.Start(); err != nil {
		r.logf("starting the script: %v", err)
		return 1
	}
	started()
	// While these were open here too, the shim would not learn that the script
	// closed them, and what comes before the node would wait.
	r.stdin.Close()
	r.stdout.Close()
	return r.wait(ctx, cmd, time.Duration(cfg.TimeoutMs)*time.Millisecond)
}

// wait waits for the script and returns the runner's exit code.
func (r runner) wait(ctx context.Context, cmd *exec.Cmd, timeout time.Duration) int {
	done := make(chan int, 1)
	go func() {
		if err := cmd.Wait(); cmd.ProcessState == nil {
			r.logf("waiting for the script: %v", err)
			done <- 1
			return
		}
		done <- exitCode(cmd.ProcessState)
	}()
	if ctx.Err() != nil {
		// The stop may have come before the script was there to get the signal.
		r.logf("stopped while the script started: killing it")
		return r.kill(cmd, done)
	}
	var late <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		late = t.C
	}
	select {
	case code := <-done:
		return code
	case <-ctx.Done():
		// The shim has sent the signal to the script and its children too.
		return r.end(cmd, done, "the stop")
	case <-late:
		r.logf("the script ran longer than %v (timeoutMs): stopping it", timeout)
		terminate(cmd.Process)
		r.end(cmd, done, "the timeout")
		return 1
	}
}

// end gives the script, which was told to stop, the grace to end and kills it
// then. Children it leaves behind are the shim's to kill, with the group.
func (r runner) end(cmd *exec.Cmd, done <-chan int, after string) int {
	select {
	case code := <-done:
		return code
	case <-time.After(r.grace):
	}
	r.logf("the script still runs %v after %s: killing it", r.grace, after)
	return r.kill(cmd, done)
}

func (r runner) kill(cmd *exec.Cmd, done <-chan int) int {
	_ = cmd.Process.Kill()
	select {
	case code := <-done:
		return code
	case <-time.After(killWait):
		r.logf("the script does not go")
		return 128 + int(syscall.SIGKILL)
	}
}

// terminate sends SIGTERM as the shim's stop does: to the whole group, which
// the runner leads under the shim. It gets the signal too, and catches it. In
// a group that is not the runner's own only the script gets it.
func terminate(script *os.Process) {
	if pid := os.Getpid(); pid > 1 && syscall.Getpgrp() == pid {
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		return
	}
	_ = script.Signal(syscall.SIGTERM)
}

// exitCode is the exit code of a process, or 128 and the signal that killed
// it, as shells have it.
func exitCode(s *os.ProcessState) int {
	if w, ok := s.Sys().(syscall.WaitStatus); ok && w.Signaled() {
		return 128 + int(w.Signal())
	}
	return s.ExitCode()
}
