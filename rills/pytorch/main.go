// Command pytorch is the pytorch rill's runner, the entry point of its
// image. It fetches the node's program, fills the checkpoint folder from a
// bucket, installs packages, runs the program with Python on the node's
// stdin, stdout and stderr, and brings the checkpoint folder to the bucket
// while the program runs and once after it.
package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"runnel.stream/runnel/rills/internal/bucket"
	"runnel.stream/runnel/rills/internal/fetch"
	"runnel.stream/runnel/rills/internal/mirror"
	"runnel.stream/runnel/rills/internal/rill"
)

// agent names the rill in the User-Agent of its requests.
const agent = "runnel-pytorch"

// constraintsFile is where the image keeps the versions pip may not change.
const constraintsFile = "/usr/local/lib/runnel/constraints.txt"

// Kubernetes gives a pod 30 s to stop. At worst they go to
//
//	8 s  the program, which is killed then
//	7 s  a running pass and the last one, which share one deadline (15 s)
//	6 s  an S3 upload cut off by it: 3 s for its id, 3 s to abort it (21 s)
//	5 s  the shim's PipeGrace, when a worker left behind holds stdout (26 s)
//	5 s  the shim's drain, until what the node wrote is durable (31 s)
//
// That is 1 s too much, but only when all of it comes together. By then the
// runner itself has ended: what is lost is the shim's report, no checkpoint.
//
// What the program saves after the stop goes up only if it then exits 0, and
// only if that takes no longer than what is left of the 15 s. A file of many
// gigabytes will not make it: the passes while the program runs are for that.
// The last pass after a kill or a failure changes nothing in the bucket. So a
// program that is killed loses what it wrote since the last pass but one, as
// it does with a lost machine.
//
// Without a checkpoint there is nothing to mirror, and the program has more:
//
//	18 s  the program
//	 1 s  killWait (19 s)
//	 5 s  the shim's PipeGrace (24 s)
//	 5 s  the shim's drain (29 s)
const (
	childWait  = 8 * time.Second
	mirrorWait = 7 * time.Second
	plainWait  = 18 * time.Second
)

// killWait is how long a killed program may take to go. One that hangs in a
// driver may never go, and its checkpoints are worth more than its end.
const killWait = time.Second

// maxSyncSeconds keeps the interval within a time.Duration.
const maxSyncSeconds = 365 * 24 * 60 * 60

// started runs right after the program's start (tests stop the node there).
var started = func() {}

// passed runs after each pass made while the program runs (for tests too).
var passed = func() {}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	r := runner{
		config: rill.ConfigPath, constraints: constraintsFile, tmp: os.TempDir(),
		stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr,
		second: time.Second, childWait: childWait, mirrorWait: mirrorWait, plainWait: plainWait,
	}
	if len(os.Args) > 1 {
		r.config = os.Args[1]
	}
	var err error
	if r.python, err = exec.LookPath("python3"); err != nil {
		r.logf("%v", err)
		os.Exit(1)
	}
	os.Exit(r.run(ctx))
}

// runner is one run of the rill; tests replace every field.
type runner struct {
	config         string // path
	python         string // the image's interpreter
	constraints    string // pip's constraints file
	tmp            string
	stdin          *os.File
	stdout, stderr *os.File
	second         time.Duration // of syncSeconds
	childWait      time.Duration // for the child to end after a stop
	mirrorWait     time.Duration // for the last mirror after that
	plainWait      time.Duration // instead of both, without a checkpoint

	ticks <-chan time.Time // tests: a pass for each, and none by the clock
	now   func() time.Time // tests: the mirror's clock; nil: the real one
}

// logf writes one line. All of the runner's own lines go to stderr.
func (r runner) logf(format string, args ...any) {
	fmt.Fprintf(r.stderr, "pytorch: "+format+"\n", args...)
}

// run runs the rill until ctx ends, which is a stop, and returns its exit
// code: the program's, or 1 when something else failed. The shim reports a
// stopped attempt as stopped whatever the code.
func (r runner) run(ctx context.Context) int {
	cfg, err := readConfig(r.config)
	if err != nil {
		r.logf("%v", err)
		return 1
	}
	// New for each start, also of a container that starts again in its pod:
	// nothing an earlier one left is in it.
	dir, err := os.MkdirTemp(r.tmp, "runnel-pytorch-")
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
	return r.runIn(ctx, cfg, dir)
}

// runIn is run in dir, which is empty.
func (r runner) runIn(ctx context.Context, cfg config, dir string) int {
	p, err := r.prepare(ctx, cfg, dir)
	if p != nil && p.store != nil {
		defer p.store.Close()
	}
	switch {
	case ctx.Err() != nil:
		return r.notStarted()
	case err != nil:
		r.logf("%v", err)
		return 1
	}
	return r.runProgram(ctx, cfg, p)
}

func (r runner) notStarted() int {
	r.logf("stopped before the program started")
	return 1
}

// program is what prepare has made ready.
type program struct {
	python, work, entry string // entry is a path
	checkpointDir       string // "" without a checkpoint
	store               bucket.Store
	mirror              *mirror.Mirror
	said                *said
}

// prepare does everything that comes before the program. The restore comes
// before pip, so that a bucket that refuses is known within seconds. What it
// returns beside an error only needs its store closed.
func (r runner) prepare(ctx context.Context, cfg config, dir string) (*program, error) {
	p := &program{python: r.python, work: filepath.Join(dir, "work")}
	if err := r.fetchProgram(ctx, cfg, dir, p.work); err != nil {
		return p, err
	}
	p.entry = filepath.Join(p.work, cfg.Entry)
	if fi, err := os.Stat(p.entry); err != nil || !fi.Mode().IsRegular() {
		return p, fmt.Errorf("entry %s is not in the package", cfg.Entry)
	}
	if c := cfg.Checkpoint; c != nil {
		p.checkpointDir = filepath.Join(dir, "checkpoint")
		u, err := bucket.Parse(c.URL)
		if err != nil {
			return p, fmt.Errorf("checkpoint: %w", err)
		}
		if p.store, err = bucket.Open(ctx, u, cfg.Region, agent); err != nil {
			return p, fmt.Errorf("checkpoint: %w", err)
		}
		p.said = &said{logf: r.logf}
		var opts []mirror.Option
		if r.now != nil {
			opts = append(opts, mirror.WithClock(r.now))
		}
		p.mirror = mirror.New(p.checkpointDir, p.store, u, p.said.log, opts...)
		if err := p.mirror.Restore(ctx); err != nil {
			return p, fmt.Errorf("checkpoint: %w", err)
		}
	}
	if len(cfg.Packages) > 0 {
		python, err := r.install(ctx, cfg.Packages, filepath.Join(dir, "venv"))
		if err != nil {
			return p, err
		}
		p.python = python
	}
	return p, nil
}

// fetchProgram makes the work folder with the config's code or package.
func (r runner) fetchProgram(ctx context.Context, cfg config, tmp, work string) error {
	if cfg.Package == "" {
		if err := os.Mkdir(work, 0o755); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(work, cfg.Entry), []byte(cfg.Code), 0o644)
	}
	u, err := bucket.Parse(cfg.Package)
	if err == nil {
		err = fetch.Package(ctx, u, cfg.Region, agent, tmp, work)
	}
	if err != nil {
		return fmt.Errorf("package: %w", err)
	}
	return nil
}

// runProgram runs the program and mirrors its checkpoint folder.
func (r runner) runProgram(ctx context.Context, cfg config, p *program) int {
	cmd := exec.Command(p.python, append([]string{"-u", p.entry}, cfg.Args...)...)
	cmd.Dir = p.work
	cmd.Env = append(childEnv(os.Environ(), cfg.Region, p.checkpointDir), "PWD="+p.work)
	// The files themselves: nothing of the program's data passes through
	// here. It stays in the runner's process group, which the shim signals.
	cmd.Stdin, cmd.Stdout, cmd.Stderr = r.stdin, r.stdout, r.stderr
	if ctx.Err() != nil {
		return r.notStarted()
	}
	if err := cmd.Start(); err != nil {
		r.logf("starting the program: %v", err)
		return 1
	}
	started()
	// While these were open here too, the shim would not learn that the
	// program closed them, and what comes before the node would wait.
	r.stdin.Close()
	r.stdout.Close()
	done := r.ended(cmd)
	if ctx.Err() != nil {
		// The stop may have come before the program was there to get the
		// signal. It has done nothing worth waiting for, or mirroring.
		r.logf("stopped while the program started: killing it")
		return r.kill(cmd, done)
	}
	if p.mirror == nil {
		return r.wait(ctx, cmd, done, r.plainWait)
	}

	// After a stop no new pass starts but the last one. It and the one in
	// flight have until this ends.
	passes, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(r.childWait+r.mirrorWait, cancel) })()

	every := time.Duration(min(*cfg.Checkpoint.SyncSeconds, maxSyncSeconds)) * r.second
	ended, idle := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(idle)
		t := time.NewTicker(every)
		defer t.Stop()
		ticks := t.C
		if r.ticks != nil {
			ticks = r.ticks
		}
		p.tick(ctx, passes, ended, ticks)
	}()
	code := r.wait(ctx, cmd, done, r.childWait)
	// With exit 0 a program says that its files are whole, also after a stop:
	// one that saves on SIGTERM and exits 0 gets that save mirrored. After any
	// other end the file it was at may be cut short, and nothing is mirrored.
	succeeded := code == 0
	close(ended)
	<-idle
	if err := p.lastPass(passes, succeeded); err != nil {
		r.logf("the last mirror of the checkpoint folder failed")
		if code == 0 {
			return 1
		}
	}
	return code
}

// tick mirrors at every tick until a stop or the program's end. A
// failure is logged, and the next pass tries again.
func (p *program) tick(stop, passes context.Context, ended <-chan struct{}, ticks <-chan time.Time) {
	for {
		select {
		case <-stop.Done():
			return
		case <-ended:
			return
		case <-ticks:
		}
		// select picks any that is ready.
		select {
		case <-stop.Done():
			return
		case <-ended:
			return
		default:
			p.pass(passes)
			passed()
		}
	}
}

// pass makes a pass while the program runs. A file goes up at the pass after
// the one that first saw it, if it is the same then. When it was cut off
// because the time after a stop ran out, lastPass says so.
func (p *program) pass(ctx context.Context) {
	p.said.lines = nil
	if err := p.mirror.Pass(ctx, false); err != nil && ctx.Err() == nil {
		p.said.failure(err)
	}
}

// lastPass makes the pass after the program's end. When it succeeded, that is
// exited 0, every file goes up. Otherwise the bucket stays as it is, and the
// log names the files left behind.
func (p *program) lastPass(ctx context.Context, succeeded bool) error {
	p.said.lines = nil
	err := p.mirror.FinalPass(ctx, succeeded)
	switch {
	case err == nil:
	case ctx.Err() != nil:
		p.said.logf("checkpoint: no time left before the stop deadline: the folder is not mirrored in full")
	default:
		p.said.failure(err)
	}
	return err
}

// said logs for the mirror and keeps the lines of a pass. The mirror logs
// the failure of each file itself, but not that of a whole pass.
type said struct {
	logf  func(string, ...any)
	lines []string
}

func (s *said) log(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	s.lines = append(s.lines, line)
	s.logf("checkpoint: %s", line)
}

// failure logs the error of a pass, which begins with its first failure,
// unless the mirror did.
func (s *said) failure(err error) {
	for _, line := range s.lines {
		if strings.HasPrefix(err.Error(), line) {
			return
		}
	}
	s.logf("checkpoint: %v", err)
}

// ended returns a channel that gets the program's exit code.
func (r runner) ended(cmd *exec.Cmd) <-chan int {
	done := make(chan int, 1)
	go func() {
		if err := cmd.Wait(); cmd.ProcessState == nil {
			r.logf("waiting for the program: %v", err)
			done <- 1
			return
		}
		done <- exitCode(cmd.ProcessState)
	}()
	return done
}

// wait waits for the program and returns its exit code. After a stop, whose
// signal the shim has sent to the program too, it has grace to end and is
// killed then.
func (r runner) wait(ctx context.Context, cmd *exec.Cmd, done <-chan int, grace time.Duration) int {
	select {
	case code := <-done:
		return code
	case <-ctx.Done():
	}
	select {
	case code := <-done:
		return code
	case <-time.After(grace):
	}
	r.logf("the program still runs %v after the stop: killing it", grace)
	return r.kill(cmd, done)
}

func (r runner) kill(cmd *exec.Cmd, done <-chan int) int {
	_ = cmd.Process.Kill()
	select {
	case code := <-done:
		return code
	case <-time.After(killWait):
		r.logf("the program does not go")
		return 128 + int(syscall.SIGKILL)
	}
}

// exitCode is the exit code of a process, or 128 and the signal that killed
// it, as shells have it.
func exitCode(s *os.ProcessState) int {
	if w, ok := s.Sys().(syscall.WaitStatus); ok && w.Signaled() {
		return 128 + int(w.Signal())
	}
	return s.ExitCode()
}
