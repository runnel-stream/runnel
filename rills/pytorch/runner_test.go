package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/bucket"
	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/mirror"
	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rilltest"
	"runnel.stream/runnel/rills/internal/s3fake"
)

// standIn plays python3: -m venv makes DIR/bin/python, -m pip writes down its
// arguments and environment, -u runs the program with sh.
const standIn = `#!/bin/sh
case "$2" in
venv) for d; do :; done; mkdir -p "$d/bin"; cp "$0" "$d/bin/python"; echo "$*" >> "$STAND_IN_LOG";;
pip) echo "$*" >> "$STAND_IN_LOG"; env > "$STAND_IN_LOG.env"; echo pip says hello; [ -z "$PIP_HANG" ] || exec sleep 30; exit ${PIP_EXIT:-0};;
*) [ "$1" = -u ] || exit 99; shift; echo "$0" >> "$STAND_IN_LOG"; exec /bin/sh "$@";;
esac
`

var ctx = context.Background()

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const testConstraints = "/test/constraints.txt"

// TestMain is the runner itself in the processes startProcess starts.
func TestMain(m *testing.M) {
	if os.Getenv("RUNNEL_TEST_PYTORCH") != "" {
		ctx, stop := rill.SignalContext()
		defer stop()
		os.Exit(testRunner(os.Getenv).run(ctx))
	}
	os.Exit(shielded(m))
}

// shielded runs the tests where they cannot find this machine's credentials.
func shielded(m *testing.M) int {
	home, err := os.MkdirTemp("", "pytorch-test-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(home)
	empty := filepath.Join(home, "empty")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		panic(err)
	}
	for _, k := range []string{"AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"} {
		os.Setenv(k, empty)
	}
	os.Setenv("HOME", home)
	return m.Run()
}

const (
	// Long enough for a script that saves and exits on a loaded machine.
	testChildWait  = 3 * time.Second
	testMirrorWait = 3 * time.Second
	testPlainWait  = 15 * time.Second
	stopBound      = testChildWait + testMirrorWait + 5*time.Second
)

func testRunner(getenv func(string) string) runner {
	return runner{
		config: getenv("RUNNEL_TEST_CONFIG"), python: getenv("RUNNEL_TEST_PYTHON"), tmp: getenv("RUNNEL_TEST_TMP"),
		constraints: testConstraints,
		stdin:       os.Stdin, stdout: os.Stdout, stderr: os.Stderr,
		second: 5 * time.Millisecond, childWait: testChildWait, plainWait: testPlainWait, mirrorWait: testMirrorWait,
		now: minutes(),
	}
}

// minutes is a clock for the mirror that goes on by a minute whenever it is
// read. So two passes are always far enough apart to show a file at rest.
func minutes() func() time.Time {
	at := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	return func() time.Time { at = at.Add(time.Minute); return at }
}

// prepare writes the config and the stand-in, whose log is at STAND_IN_LOG,
// and returns the RUNNEL_TEST_* variables.
func prepare(t *testing.T, cfg map[string]any) map[string]string {
	t.Helper()
	dir := t.TempDir()
	python := filepath.Join(dir, "python3")
	must(t, os.WriteFile(python, []byte(standIn), 0o755))
	t.Setenv("STAND_IN_LOG", filepath.Join(dir, "log"))
	b, err := json.Marshal(cfg)
	must(t, err)
	return map[string]string{"RUNNEL_TEST_CONFIG": rilltest.Config(t, string(b)), "RUNNEL_TEST_PYTHON": python, "RUNNEL_TEST_TMP": t.TempDir()}
}

func tempFile(t *testing.T, content string) *os.File {
	t.Helper()
	p := filepath.Join(t.TempDir(), "f")
	must(t, os.WriteFile(p, []byte(content), 0o600))
	f, err := os.OpenFile(p, os.O_RDWR|os.O_APPEND, 0)
	must(t, err)
	t.Cleanup(func() { f.Close() })
	return f
}

func read(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	must(t, err)
	return string(b)
}

// start runs the runner in this process. A run that hangs is stopped.
func start(t *testing.T, ctx context.Context, cfg map[string]any, stdin string, change func(*runner)) (code int, stdout, stderr string) {
	t.Helper()
	env := prepare(t, cfg)
	r := testRunner(func(k string) string { return env[k] })
	r.stdin, r.stdout, r.stderr = tempFile(t, stdin), tempFile(t, ""), tempFile(t, "")
	r.second = time.Millisecond
	if change != nil {
		change(&r)
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	code = r.run(ctx)
	left, err := os.ReadDir(r.tmp)
	must(t, err)
	if ctx.Err() == nil && len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
	return code, read(t, r.stdout.Name()), read(t, r.stderr.Name())
}

// process is a runner in a process group of its own.
type process struct {
	cmd    *exec.Cmd
	done   chan struct{}
	stdout string // files
	stderr string
}

func startProcess(t *testing.T, cfg map[string]any) *process {
	t.Helper()
	env := prepare(t, cfg)
	exe, err := os.Executable()
	must(t, err)
	stdout, stderr := tempFile(t, ""), tempFile(t, "")
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), "RUNNEL_TEST_PYTORCH=1")
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	must(t, cmd.Start())
	p := &process{cmd, make(chan struct{}), stdout.Name(), stderr.Name()}
	go func() { cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-p.done
	})
	return p
}

// stop signals the group, as the shim does, and returns the exit code.
func (p *process) stop(t *testing.T) int {
	t.Helper()
	return p.signal(t, -p.cmd.Process.Pid)
}

func (p *process) signal(t *testing.T, pid int) int {
	t.Helper()
	must(t, syscall.Kill(pid, syscall.SIGTERM))
	begun := time.Now()
	select {
	case <-p.done:
	case <-time.After(stopBound):
		t.Fatalf("still running %v after the stop: %s", time.Since(begun), read(t, p.stderr))
	}
	return p.cmd.ProcessState.ExitCode()
}

// until waits for ok.
func until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no %s", what)
		}
	}
}

func object(g *gcsfake.Server, name string) string {
	if o := g.Get("b", name); o != nil {
		return string(o.Data)
	}
	return ""
}

func gsCheckpoint() map[string]any { return map[string]any{"url": "gs://b/ckpt/", "syncSeconds": 10} }

func TestCode(t *testing.T) {
	code, out, errb := start(t, ctx, map[string]any{
		"code": `cat; echo "$#:$1:$2"; echo oops >&2; exit 7`, "args": []string{"a b", "$HOME"}}, "in\n", nil)
	if code != 7 || out != "in\n2:a b:$HOME\n" || errb != "oops\n" {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

// Messages about the config do not show the program.
func TestConfigErrorHidesCode(t *testing.T) {
	code, _, errb := start(t, ctx, map[string]any{"code": "hush", "entry": "x.py"}, "", nil)
	if code != 1 || errb != "pytorch: config: entry needs package\n" {
		t.Errorf("exit %d: %q", code, errb)
	}
}

// A program must never start from an empty folder by accident.
func TestRestoreFailureStopsStart(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "started")
	for name, break_ := range map[string]func(g *gcsfake.Server) string{
		"refused": func(g *gcsfake.Server) string { g.Fail("read", 403, "no"); return "gs://b/ckpt/" },
		"bucket":  func(*gcsfake.Server) string { return "gs://nope/ckpt/" },
		"escape":  func(g *gcsfake.Server) string { g.Put("b", "ckpt/../x", nil, ""); return "gs://b/ckpt/" },
	} {
		g := gcsfake.New(t, map[string]string{"b/ckpt/a.pt": "A"})
		url := break_(g)
		code, _, errb := start(t, ctx, map[string]any{"code": "touch " + marker, "checkpoint": map[string]any{"url": url}}, "", nil)
		if _, err := os.Stat(marker); err == nil || code != 1 || !strings.Contains(errb, "pytorch: checkpoint: ") {
			t.Errorf("%s: exit %d, started %v: %s", name, code, err == nil, errb)
		}
		if g.Requests("write")+g.Requests("delete") != 0 || string(g.Get("b", "ckpt/a.pt").Data) != "A" {
			t.Errorf("%s: the bucket was changed", name)
		}
	}
}

// steps makes the runner mirror, while the program runs, only when next is
// called, which returns after the pass.
type steps struct {
	t       *testing.T
	c       chan time.Time
	stepped chan struct{}
}

func newSteps(t *testing.T) steps {
	s := steps{t, make(chan time.Time), make(chan struct{}, 1)}
	passed = func() {
		select {
		case s.stepped <- struct{}{}:
		default: // a runner that ticks by itself
		}
	}
	t.Cleanup(func() { passed = func() {} })
	return s
}

func (s steps) use(r *runner) { r.ticks = s.c }

func (s steps) next() {
	late := time.After(15 * time.Second)
	select {
	case s.c <- time.Time{}:
	case <-late:
		s.t.Error("no pass was made")
		return
	}
	select {
	case <-s.stepped:
	case <-late:
		s.t.Error("the pass did not end")
	}
}

// A tick that is ready when the program has ended, or was stopped, starts no
// pass. select picks either, so one try would prove little.
func TestTickAtTheEnd(t *testing.T) {
	over, cancel := context.WithCancel(ctx)
	cancel()
	ended := make(chan struct{})
	close(ended)
	for name, c := range map[string]struct {
		stop  context.Context
		ended chan struct{}
	}{
		"ended":   {ctx, ended},
		"stopped": {over, make(chan struct{})},
	} {
		t.Run(name, func(t *testing.T) {
			n := 0
			passed = func() { n++ }
			t.Cleanup(func() { passed = func() {} })
			quiet := &said{logf: func(string, ...any) {}}
			// Never restored, so that a pass would only fail.
			p := &program{said: quiet, mirror: mirror.New(t.TempDir(), nil, bucket.URL{}, quiet.log)}
			for range 100 {
				ticks := make(chan time.Time, 1)
				ticks <- time.Time{}
				p.tick(c.stop, ctx, c.ended, ticks)
			}
			if n != 0 {
				t.Errorf("%d passes", n)
			}
		})
	}
}

func appears(t *testing.T, name string) {
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if _, err := os.Stat(name); err == nil {
			return
		}
	}
	t.Errorf("no %s", name)
}

// beside runs f beside the test, which waits for its end.
func beside(t *testing.T, f func()) {
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	t.Cleanup(func() { <-done })
}

const enter = `cd "${RUNNEL_CHECKPOINT_DIR:?}" || exit 9; `

func waitFor(name string) string { return "while [ ! -e " + name + " ]; do sleep 0.02; done; " }

func TestCheckpoint(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/ckpt/1.pt": "one"})
	dir := t.TempDir()
	wrote, seen, removed, passed := filepath.Join(dir, "wrote"), filepath.Join(dir, "seen"), filepath.Join(dir, "removed"), filepath.Join(dir, "passed")
	program := enter + "cat 1.pt; echo two > 2.pt.tmp; mv 2.pt.tmp 2.pt; touch " + wrote + "; " + waitFor(seen) +
		"rm 1.pt; touch " + removed + "; " + waitFor(passed) + "echo three > 3.pt"
	s := newSteps(t)
	beside(t, func() {
		appears(t, wrote)
		s.next()
		if g.Get("b", "ckpt/2.pt") != nil {
			t.Error("2.pt was uploaded by the pass that first saw it")
		}
		s.next()
		if object(g, "ckpt/2.pt") != "two\n" {
			t.Errorf("after the second pass 2.pt is %q", object(g, "ckpt/2.pt"))
		}
		must(t, os.WriteFile(seen, nil, 0o600))
		appears(t, removed)
		s.next()
		if object(g, "ckpt/1.pt") != "one" {
			t.Error("1.pt was deleted by the pass that first missed it")
		}
		s.next()
		if g.Get("b", "ckpt/1.pt") != nil {
			t.Error("1.pt is still there after two passes without it")
		}
		must(t, os.WriteFile(passed, nil, 0o600))
	})
	code, out, errb := start(t, ctx, map[string]any{"code": program, "checkpoint": gsCheckpoint()}, "", s.use)
	if code != 0 || out != "one" {
		t.Errorf("exit %d, stdout %q: %s", code, out, errb)
	}
	if object(g, "ckpt/2.pt") != "two\n" || object(g, "ckpt/3.pt") != "three\n" {
		t.Errorf("2.pt %q, 3.pt %q", object(g, "ckpt/2.pt"), object(g, "ckpt/3.pt"))
	}
}

// No pass before the last one missed the file, so its object stays.
func TestRemovedBeforeExit(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/ckpt/1.pt": "one"})
	code, _, errb := start(t, ctx, map[string]any{"code": enter + "echo two > 2.pt; rm 1.pt", "checkpoint": gsCheckpoint()}, "",
		newSteps(t).use)
	if code != 0 || object(g, "ckpt/1.pt") != "one" || object(g, "ckpt/2.pt") != "two\n" || g.Requests("delete") != 0 {
		t.Errorf("exit %d, 1.pt %q, 2.pt %q: %s", code, object(g, "ckpt/1.pt"), object(g, "ckpt/2.pt"), errb)
	}
}

// What a program wrote just before its end is whole if it exited 0, also
// after a stop: to save on SIGTERM is what a program on a spot node does.
// Otherwise it may be cut short, and what is in the bucket is the better.
func TestSaveBeforeEnd(t *testing.T) {
	const save = enter + "echo new > a.pt; echo B > b.pt; "
	for name, c := range map[string]struct {
		program string
		stop    bool
		code    int
		saved   bool
	}{
		"success":        {save + "exit 0", false, 0, true},
		"failure":        {save + "exit 1", false, 1, false},
		"killed":         {save + "kill -9 $$", false, 137, false},
		"saved at stop":  {"STOPPED " + save + "exit 0", true, 0, true},
		"failed at stop": {"STOPPED " + save + "exit 3", true, 3, false},
		"killed at stop": {"STOPPED " + save + "while :; do sleep 0.02; done", true, 137, false},
	} {
		t.Run(name, func(t *testing.T) {
			g := gcsfake.New(t, map[string]string{"b/ckpt/a.pt": "old"})
			ready, stopped := filepath.Join(t.TempDir(), "ready"), filepath.Join(t.TempDir(), "stopped")
			run, cancel := context.WithCancel(ctx)
			defer cancel()
			if c.stop {
				beside(t, func() {
					appears(t, ready)
					cancel()
					must(t, os.WriteFile(stopped, nil, 0o600))
				})
			}
			program := "touch " + ready + "; " + strings.Replace(c.program, "STOPPED ", waitFor(stopped), 1)
			code, _, errb := start(t, run, map[string]any{"code": program, "checkpoint": gsCheckpoint()}, "", newSteps(t).use)
			a, b := "old", ""
			if c.saved {
				a, b = "new\n", "B\n"
			}
			if code != c.code || object(g, "ckpt/a.pt") != a || object(g, "ckpt/b.pt") != b {
				t.Errorf("exit %d, a.pt %q, b.pt %q: %s", code, object(g, "ckpt/a.pt"), object(g, "ckpt/b.pt"), errb)
			}
			for _, file := range []string{"a.pt", "b.pt"} {
				if left := strings.Contains(errb, "pytorch: checkpoint: "+file+": not mirrored"); left == c.saved {
					t.Errorf("the log: %s", errb)
				}
			}
		})
	}
}

// The last pass after a stop. After a kill it changes nothing, also not for
// what a pass has seen already.
func TestLastPassAfterStop(t *testing.T) {
	for name, c := range map[string]struct {
		end               string
		code              int
		rest, final, gone string // gone is 1.pt, removed long before
	}{
		"saved":  {"exit 0", 0, "rest\n", "final\n", ""},
		"killed": {"while :; do sleep 0.02; done", 137, "", "", "one"},
	} {
		t.Run(name, func(t *testing.T) {
			g := gcsfake.New(t, map[string]string{"b/ckpt/1.pt": "one", "b/ckpt/2.pt": "two"})
			ready, stopped := filepath.Join(t.TempDir(), "ready"), filepath.Join(t.TempDir(), "stopped")
			run, cancel := context.WithCancel(ctx)
			defer cancel()
			s := newSteps(t)
			beside(t, func() {
				appears(t, ready)
				s.next()
				if g.Requests("write")+g.Requests("delete") != 0 {
					t.Error("the first pass changed the bucket")
				}
				cancel()
				must(t, os.WriteFile(stopped, nil, 0o600))
			})
			code, _, errb := start(t, run, map[string]any{"checkpoint": gsCheckpoint(),
				"code": enter + "rm 1.pt; echo rest > rest.pt; touch " + ready + "; " + waitFor(stopped) + "echo final > final.pt; " + c.end}, "", s.use)
			if code != c.code || object(g, "ckpt/rest.pt") != c.rest || object(g, "ckpt/final.pt") != c.final ||
				object(g, "ckpt/1.pt") != c.gone || object(g, "ckpt/2.pt") != "two" {
				t.Errorf("exit %d, rest.pt %q, final.pt %q, 1.pt %q, 2.pt %q: %s", code, object(g, "ckpt/rest.pt"),
					object(g, "ckpt/final.pt"), object(g, "ckpt/1.pt"), object(g, "ckpt/2.pt"), errb)
			}
		})
	}
}

// A pass sees a file half written, and the program is killed: however long
// ago that pass was, the whole object stays.
func TestKilledWhileSaving(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/ckpt/latest.pt": "the whole one"})
	torn, seen := filepath.Join(t.TempDir(), "torn"), filepath.Join(t.TempDir(), "seen")
	s := newSteps(t)
	beside(t, func() {
		appears(t, torn)
		s.next()
		must(t, os.WriteFile(seen, nil, 0o600))
	})
	code, _, errb := start(t, ctx, map[string]any{"checkpoint": gsCheckpoint(),
		"code": enter + "echo half > latest.pt; touch " + torn + "; " + waitFor(seen) + "kill -9 $$"}, "", s.use)
	if code != 137 || object(g, "ckpt/latest.pt") != "the whole one" || g.Requests("write") != 0 {
		t.Errorf("exit %d, latest.pt %q: %s", code, object(g, "ckpt/latest.pt"), errb)
	}
}

// A file that the program is still writing is not uploaded while it runs,
// however many passes see it, be it new or known.
func TestChangingFileDuringRun(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/ckpt/a.pt": "old"})
	where, done := filepath.Join(t.TempDir(), "where"), filepath.Join(t.TempDir(), "done")
	s := newSteps(t)
	beside(t, func() {
		defer os.WriteFile(done, nil, 0o600)
		appears(t, where)
		folder := strings.TrimSpace(read(t, where))
		for n := range 4 {
			for _, name := range []string{"a.pt", "b.pt"} {
				f, err := os.OpenFile(filepath.Join(folder, name), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
				must(t, err)
				_, err = f.WriteString("+")
				must(t, err)
				must(t, f.Close())
			}
			s.next()
			if object(g, "ckpt/a.pt") != "old" || g.Get("b", "ckpt/b.pt") != nil {
				t.Errorf("after pass %d a.pt is %q, b.pt %q", n+1, object(g, "ckpt/a.pt"), object(g, "ckpt/b.pt"))
			}
		}
		if object(g, "ckpt/still.pt") != "still\n" {
			t.Error("still.pt, which did not change, was not uploaded")
		}
	})
	code, _, errb := start(t, ctx, map[string]any{"checkpoint": gsCheckpoint(),
		"code": enter + "echo still > still.pt; pwd > " + where + ".tmp; mv " + where + ".tmp " + where + "; " + waitFor(done)}, "", s.use)
	if code != 0 || object(g, "ckpt/a.pt") != "old++++" || object(g, "ckpt/b.pt") != "++++" {
		t.Errorf("exit %d, a.pt %q, b.pt %q: %s", code, object(g, "ckpt/a.pt"), object(g, "ckpt/b.pt"), errb)
	}
}

// Without a clock from a test the runner goes by the real one: passes that
// follow at once do not show a file at rest.
func TestRunnerRealClock(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/x": ""})
	wrote, done := filepath.Join(t.TempDir(), "wrote"), filepath.Join(t.TempDir(), "done")
	s := newSteps(t)
	beside(t, func() {
		appears(t, wrote)
		s.next()
		s.next()
		s.next()
		must(t, os.WriteFile(done, nil, 0o600))
	})
	code, _, errb := start(t, ctx, map[string]any{"checkpoint": gsCheckpoint(),
		"code": enter + "echo A > a.pt; touch " + wrote + "; " + waitFor(done) + "exit 1"}, "",
		func(r *runner) { s.use(r); r.now = nil })
	if code != 1 || g.Requests("write") != 0 {
		t.Errorf("exit %d, %d uploads: %s", code, g.Requests("write"), errb)
	}
}

// The decoder refuses what is no string, and does not show it.
func TestPackageNotAString(t *testing.T) {
	for _, bad := range []any{map[string]any{"u": "https://u:TOKEN@h/x"}, []string{"TOKEN"}, 12345} {
		code, _, errb := start(t, ctx, map[string]any{"code": "echo started", "packages": []any{"einops", bad}}, "", nil)
		if code != 1 || !strings.Contains(errb, "packages of type string") || strings.Contains(errb, "TOKEN") || strings.Contains(errb, "12345") {
			t.Errorf("%v: exit %d: %s", bad, code, errb)
		}
	}
}

// The folder is made anew for each start; if it ever were not, nothing runs.
func TestCheckpointFolderNotEmpty(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/ckpt/a.pt": "A"})
	env := prepare(t, map[string]any{"code": "echo started", "checkpoint": gsCheckpoint()})
	r := testRunner(func(k string) string { return env[k] })
	r.stdin, r.stdout, r.stderr = tempFile(t, ""), tempFile(t, ""), tempFile(t, "")
	c, err := readConfig(r.config)
	must(t, err)
	dir := t.TempDir()
	must(t, os.Mkdir(filepath.Join(dir, "checkpoint"), 0o755))
	must(t, os.WriteFile(filepath.Join(dir, "checkpoint", "left.pt"), []byte("L"), 0o600))
	code := r.runIn(ctx, c, dir)
	const want = "pytorch: checkpoint: the checkpoint folder must start empty: it holds left.pt\n"
	if errb := read(t, r.stderr.Name()); code != 1 || errb != want || read(t, r.stdout.Name()) != "" {
		t.Errorf("exit %d: %q", code, errb)
	}
	if g.Requests("write")+g.Requests("delete") != 0 {
		t.Error("the bucket was changed")
	}
}

func TestMissingPackage(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	gcsfake.New(t, map[string]string{"b/x": ""})
	s3fake.New(t, map[string]string{"b/x": ""})
	for _, url := range []string{"gs://b/none.zip", "s3://b/none.zip"} {
		code, _, errb := start(t, ctx, map[string]any{"package": url, "region": "eu-west-1"}, "", nil)
		if code != 1 || !strings.HasPrefix(errb, "pytorch: package: "+url+": ") || !strings.Contains(errb, "no such object") {
			t.Errorf("%s: exit %d: %s", url, code, errb)
		}
	}
}

func TestLastMirrorFails(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/x": ""})
	g.Fail("write", 403, "no")
	code, _, errb := start(t, ctx, map[string]any{"checkpoint": gsCheckpoint(), "code": enter + "echo A > a.pt"}, "", newSteps(t).use)
	if code != 1 || !strings.Contains(errb, "a.pt") || strings.Count(errb, "HTTP 403") != 1 {
		t.Errorf("exit %d: %s", code, errb)
	}

	// The program's own failure is the one to report.
	gcsfake.New(t, map[string]string{"b/x": ""})
	code, _, errb = start(t, ctx, map[string]any{"checkpoint": gsCheckpoint(), "code": `rm -r "${RUNNEL_CHECKPOINT_DIR:?}"; exit 5`}, "", newSteps(t).use)
	if code != 5 || !strings.Contains(errb, "the last mirror of the checkpoint folder failed") {
		t.Errorf("exit %d: %s", code, errb)
	}

	// A failed tick is logged and tried again.
	g = gcsfake.New(t, map[string]string{"b/x": ""})
	g.FailTimes("write", 403, "no", 1)
	seen := filepath.Join(t.TempDir(), "seen")
	go func() {
		for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			if g.Get("b", "ckpt/a.pt") != nil {
				os.WriteFile(seen, nil, 0o600)
				return
			}
		}
	}()
	code, _, errb = start(t, ctx, map[string]any{
		"code":       `echo A > "${RUNNEL_CHECKPOINT_DIR:?}/a.pt"; while [ ! -e ` + seen + ` ]; do sleep 0.02; done`,
		"checkpoint": gsCheckpoint()}, "", nil)
	if code != 0 || strings.Count(errb, "HTTP 403") != 1 || object(g, "ckpt/a.pt") != "A\n" {
		t.Errorf("exit %d, a.pt %q: %s", code, object(g, "ckpt/a.pt"), errb)
	}
}

// A failure the mirror itself does not log is logged by the runner.
func TestFolderGone(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/ckpt/a.pt": "A"})
	code, _, errb := start(t, ctx, map[string]any{"code": `rm -r "${RUNNEL_CHECKPOINT_DIR:?}"`, "checkpoint": gsCheckpoint()}, "",
		func(r *runner) { r.second = time.Hour })
	if code != 1 || !strings.Contains(errb, "no such file or directory") || object(g, "ckpt/a.pt") != "A" {
		t.Errorf("exit %d, a.pt %q: %s", code, object(g, "ckpt/a.pt"), errb)
	}
}

func TestPip(t *testing.T) {
	kept := []string{"HTTPS_PROXY", "PIP_INDEX_URL", "AWS_DEFAULT_REGION"}
	for _, k := range slices.Concat(credentialEnv, kept) {
		t.Setenv(k, "value-of-"+k)
	}
	has := func(env, k string) bool { return slices.Contains(strings.Split(env, "\n"), k+"=value-of-"+k) }
	cfg := map[string]any{"code": "env", "packages": []string{"einops>=0.8"}}
	log := func() []string { return strings.Split(strings.TrimSpace(read(t, os.Getenv("STAND_IN_LOG"))), "\n") }

	code, out, errb := start(t, ctx, cfg, "", nil)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	lines := log()
	if len(lines) != 3 {
		t.Fatalf("log %q", lines)
	}
	venv, ok := strings.CutPrefix(lines[0], "-m venv --without-pip --system-site-packages ")
	if !ok || lines[1] != "-m pip install --no-input --disable-pip-version-check --constraint "+testConstraints+" -- einops>=0.8" ||
		lines[2] != filepath.Join(venv, "bin", "python") {
		t.Errorf("log %q", lines)
	}
	if !strings.Contains(errb, "pip says hello") || strings.Contains(out, "pip says hello") {
		t.Errorf("stdout %q, stderr %q", out, errb)
	}
	if strings.Contains(errb, "value-of-") {
		t.Errorf("the log has the environment: %s", errb)
	}
	pip := read(t, os.Getenv("STAND_IN_LOG")+".env")
	for _, k := range credentialEnv {
		if strings.Contains(pip, k+"=") || !has(out, k) {
			t.Errorf("%s: pip %v, program %v", k, has(pip, k), has(out, k))
		}
	}
	for _, k := range kept {
		if !has(pip, k) || !has(out, k) {
			t.Errorf("%s: pip %v, program %v; want both", k, has(pip, k), has(out, k))
		}
	}

	t.Setenv("PIP_EXIT", "3")
	code, out, errb = start(t, ctx, cfg, "", nil)
	if code != 1 || out != "" || !strings.Contains(errb, "pip install failed (exit 3)") || len(log()) != 2 {
		t.Errorf("exit %d, stdout %q, log %q: %s", code, out, log(), errb)
	}

	code, _, errb = start(t, ctx, map[string]any{"code": "exit 0"}, "", nil)
	if lines := log(); code != 0 || len(lines) != 1 || strings.Contains(lines[0], "venv") {
		t.Errorf("without packages: exit %d, log %q: %s", code, lines, errb)
	}
}

func TestPackageRun(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/p.zip": string(rilltest.Zip(t,
		map[string]string{"src/train.py": `[ -f "$PWD/src/train.py" ] && echo here`}))})
	cfg := map[string]any{"package": "gs://b/p.zip", "entry": "src/train.py"}
	if code, out, errb := start(t, ctx, cfg, "", nil); code != 0 || out != "here\n" {
		t.Errorf("exit %d, stdout %q: %s", code, out, errb)
	}
	for _, name := range []string{"nope.py", "src"} {
		cfg["entry"] = name
		if code, _, errb := start(t, ctx, cfg, "", nil); code != 1 || !strings.Contains(errb, "entry "+name+" is not in the package") {
			t.Errorf("exit %d: %s", code, errb)
		}
	}
}

func TestKilledChild(t *testing.T) {
	if code, _, errb := start(t, ctx, map[string]any{"code": "kill -9 $$"}, "", nil); code != 137 {
		t.Errorf("exit %d: %s", code, errb)
	}
}

func TestStopMirrorsOnce(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/x": ""})
	p := startProcess(t, map[string]any{"checkpoint": gsCheckpoint(), "code": `
trap 'echo stop >> "${RUNNEL_CHECKPOINT_DIR:?}/stops"; sleep 0.1; exit 0' TERM
echo ready
while :; do sleep 0.02; done`})
	until(t, "start", func() bool { return read(t, p.stdout) != "" })
	if code := p.stop(t); code != 0 {
		t.Errorf("exit %d: %s", code, read(t, p.stderr))
	}
	if got := object(g, "ckpt/stops"); got != "stop\n" || g.Requests("write") != 1 {
		t.Errorf("stops holds %q after %d writes: %s", got, g.Requests("write"), read(t, p.stderr))
	}
}

// The shim signals the whole group, so the runner must not forward the
// signal. Two that come at once may count as one, so here only the runner
// gets it.
func TestStopIsNotForwarded(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/x": ""})
	p := startProcess(t, map[string]any{"checkpoint": gsCheckpoint(), "code": `
trap 'echo stop >> "${RUNNEL_CHECKPOINT_DIR:?}/stops"' TERM
echo ready
while :; do sleep 0.02; done`})
	until(t, "start", func() bool { return read(t, p.stdout) != "" })
	if code := p.signal(t, p.cmd.Process.Pid); code != 137 || object(g, "ckpt/stops") != "" {
		t.Errorf("exit %d, stops holds %q: %s", code, object(g, "ckpt/stops"), read(t, p.stderr))
	}
}

func TestStopKillsHangingChild(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/x": ""})
	p := startProcess(t, map[string]any{"checkpoint": gsCheckpoint(), "code": `
trap '' TERM
echo A > "${RUNNEL_CHECKPOINT_DIR:?}/a.pt"
echo $$
while :; do sleep 0.02; done`})
	// TestLastPassAfterStop has what the last pass does after a kill.
	until(t, "upload", func() bool { return object(g, "ckpt/a.pt") != "" && strings.HasSuffix(read(t, p.stdout), "\n") })
	if code := p.stop(t); code != 137 {
		t.Errorf("exit %d: %s", code, read(t, p.stderr))
	}
	if object(g, "ckpt/a.pt") != "A\n" || g.Requests("delete") != 0 {
		t.Errorf("a.pt is %q after %d deletes: %s", object(g, "ckpt/a.pt"), g.Requests("delete"), read(t, p.stderr))
	}
	var pid int
	if _, err := fmt.Sscan(read(t, p.stdout), &pid); err != nil {
		t.Fatal(err)
	}
	until(t, "end of the program", func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) })
}

func TestStopDuringMirror(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/x": ""})
	g.Delay("write", time.Hour)
	p := startProcess(t, map[string]any{"checkpoint": gsCheckpoint(), "code": `
echo A > "${RUNNEL_CHECKPOINT_DIR:?}/a.pt"
trap 'exit 0' TERM
while :; do sleep 0.02; done`})
	until(t, "upload", func() bool { return g.Requests("write") > 0 })
	if code := p.stop(t); code != 1 {
		t.Errorf("exit %d: %s", code, read(t, p.stderr))
	}
	if n := g.Requests("write"); n != 1 {
		t.Errorf("%d uploads: %s", n, read(t, p.stderr))
	}
	if errb := read(t, p.stderr); strings.Count(errb, "no time left before the stop deadline") != 1 {
		t.Errorf("the log does not say, once, that time ran out: %s", errb)
	}
}

func TestStopBeforeStart(t *testing.T) {
	gone, cancel := context.WithCancel(ctx)
	cancel()
	marker := filepath.Join(t.TempDir(), "started")
	for _, packages := range [][]string{nil, {"einops"}} {
		code, _, errb := start(t, gone, map[string]any{"code": "touch " + marker, "packages": packages}, "", nil)
		if _, err := os.Stat(marker); err == nil || code != 1 || !strings.Contains(errb, "stopped before the program started") {
			t.Errorf("exit %d, started %v: %s", code, err == nil, errb)
		}
	}
}

// stopWhen returns a context that ends once ok, or after 15 s.
func stopWhen(t *testing.T, ok func() bool) context.Context {
	c, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		for end := time.Now().Add(15 * time.Second); c.Err() == nil && time.Now().Before(end) && !ok(); {
			time.Sleep(5 * time.Millisecond)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return c
}

func TestStopWhilePreparing(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "started")
	touch := "touch " + marker
	reading := func(g *gcsfake.Server) bool { return g.Requests("read") > 0 }
	for name, c := range map[string]struct {
		cfg   map[string]any
		ready func(g *gcsfake.Server) bool
	}{
		"fetch":   {map[string]any{"package": "gs://b/p.zip", "checkpoint": gsCheckpoint()}, reading},
		"restore": {map[string]any{"code": touch, "checkpoint": gsCheckpoint()}, reading},
		"pip": {map[string]any{"code": touch, "checkpoint": gsCheckpoint(), "packages": []string{"einops"}},
			func(*gcsfake.Server) bool { _, err := os.Stat(os.Getenv("STAND_IN_LOG") + ".env"); return err == nil }},
	} {
		t.Run(name, func(t *testing.T) {
			g := gcsfake.New(t, map[string]string{"b/ckpt/a.pt": "A",
				"b/p.zip": string(rilltest.Zip(t, map[string]string{"main.py": touch}))})
			if name != "pip" {
				g.Delay("read", time.Hour)
			}
			t.Setenv("PIP_HANG", "1")
			t.Setenv("STAND_IN_LOG", filepath.Join(t.TempDir(), "none"))
			begun := time.Now()
			code, _, errb := start(t, stopWhen(t, func() bool { return c.ready(g) }), c.cfg, "", nil)
			if _, err := os.Stat(marker); err == nil || code != 1 || !strings.Contains(errb, "stopped before the program started") {
				t.Errorf("exit %d, started %v: %s", code, err == nil, errb)
			}
			if n := g.Requests("write") + g.Requests("delete"); n != 0 {
				t.Errorf("%d changes of the bucket", n)
			}
			if d := time.Since(begun); d > 10*time.Second {
				t.Errorf("took %v", d)
			}
		})
	}
}

// A stop may come after the last look at the context, too late for the
// program to get its signal.
func TestStopAtStart(t *testing.T) {
	for _, when := range []string{"before", "after"} {
		for _, mirrored := range []bool{false, true} {
			g := gcsfake.New(t, map[string]string{"b/ckpt/a.pt": "A"})
			begun, done := filepath.Join(t.TempDir(), "begun"), filepath.Join(t.TempDir(), "done")
			cfg := map[string]any{"code": "touch " + begun + "; sleep 0.5; touch " + done}
			if mirrored {
				cfg["checkpoint"] = gsCheckpoint()
				cfg["code"] = `echo B > "${RUNNEL_CHECKPOINT_DIR:?}/b.pt"; ` + cfg["code"].(string)
			}
			env := prepare(t, cfg)
			r := testRunner(func(k string) string { return env[k] })
			r.stdin, r.stdout, r.stderr = tempFile(t, ""), tempFile(t, ""), tempFile(t, "")
			r.second, r.childWait, r.plainWait = time.Hour, time.Minute, time.Minute
			c, err := readConfig(r.config)
			must(t, err)
			stopped, cancel := context.WithCancel(ctx)
			defer cancel()
			p, err := r.prepare(stopped, c, t.TempDir())
			must(t, err)
			started = func() {
				until(t, "program", func() bool { _, err := os.Stat(begun); return err == nil })
				cancel()
			}
			if when == "before" {
				cancel()
			}
			from := time.Now()
			code := r.runProgram(stopped, c, p)
			started = func() {}
			errb := read(t, r.stderr.Name())
			if code == 0 || time.Since(from) > 10*time.Second {
				t.Errorf("%s: exit %d after %v: %s", when, code, time.Since(from), errb)
			}
			if when == "after" && code != 137 {
				t.Errorf("after: exit %d, want 137: %s", code, errb)
			}
			if when == "before" {
				if _, err := os.Stat(begun); err == nil || code != 1 || errb != "pytorch: stopped before the program started\n" {
					t.Errorf("before: exit %d, started %v: %s", code, err == nil, errb)
				}
			}
			time.Sleep(700 * time.Millisecond)
			if _, err := os.Stat(done); err == nil {
				t.Errorf("%s: the program ran to its end", when)
			}
			if g.Requests("write")+g.Requests("delete") != 0 {
				t.Errorf("%s: a pass was made", when)
			}
			if p.store != nil {
				p.store.Close()
			}
		}
	}
}

// Nothing is mirrored without a checkpoint, so the program has longer: more
// than testChildWait, and here far less than testPlainWait.
func TestPlainWait(t *testing.T) {
	p := startProcess(t, map[string]any{"code": `
trap 'sleep 3.5; echo saved; exit 0' TERM
echo ready
while :; do sleep 0.02; done`})
	until(t, "start", func() bool { return read(t, p.stdout) != "" })
	if code := p.stop(t); code != 0 || read(t, p.stdout) != "ready\nsaved\n" {
		t.Errorf("exit %d: %s", code, read(t, p.stderr))
	}
}

// A worker the program leaves behind is the shim's to kill.
func TestStopWithLeftover(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/x": ""})
	p := startProcess(t, map[string]any{"checkpoint": gsCheckpoint(), "code": `
trap 'echo A > "${RUNNEL_CHECKPOINT_DIR:?}/a.pt"; exit 0' TERM
(trap '' TERM; echo ready; while :; do sleep 0.05; done) &
while :; do sleep 0.02; done`})
	until(t, "start", func() bool { return read(t, p.stdout) != "" })
	if code := p.stop(t); code != 0 || object(g, "ckpt/a.pt") != "A\n" {
		t.Errorf("exit %d, a.pt %q: %s", code, object(g, "ckpt/a.pt"), read(t, p.stderr))
	}
	if err := syscall.Kill(-p.cmd.Process.Pid, 0); err != nil {
		t.Errorf("the worker is gone, so this showed nothing: %v", err)
	}
}

// The writer of a stdin that the program closed must learn of it while the
// program runs, and the reader of its stdout too.
func TestProgramClosesPipes(t *testing.T) {
	in, feed, err := os.Pipe()
	must(t, err)
	defer feed.Close()
	rows, out, err := os.Pipe()
	must(t, err)
	defer rows.Close()
	done := filepath.Join(t.TempDir(), "done")
	result := make(chan error, 2)
	go func() {
		defer os.WriteFile(done, nil, 0o600)
		for _, f := range []*os.File{feed, rows} {
			f.SetDeadline(time.Now().Add(10 * time.Second))
		}
		for {
			if _, err := feed.Write(make([]byte, 4096)); err != nil {
				result <- err
				break
			}
		}
		_, err := io.ReadAll(rows)
		result <- err
	}()
	env := prepare(t, map[string]any{"code": `exec <&- >&-; while [ ! -e ` + done + ` ]; do sleep 0.02; done`})
	r := testRunner(func(k string) string { return env[k] })
	r.stdin, r.stdout, r.stderr = in, out, tempFile(t, "")
	if code := r.run(ctx); code != 0 {
		t.Errorf("exit %d: %s", code, read(t, r.stderr.Name()))
	}
	if err := <-result; !errors.Is(err, syscall.EPIPE) {
		t.Errorf("writing: %v", err)
	}
	if err := <-result; err != nil {
		t.Errorf("reading: %v", err)
	}
}

func TestRegionReachesProgram(t *testing.T) {
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	code, out, errb := start(t, ctx, map[string]any{"code": `echo "$AWS_REGION $AWS_DEFAULT_REGION"`, "region": "eu-west-1"}, "", nil)
	if code != 0 || out != "eu-west-1 eu-west-1\n" {
		t.Errorf("exit %d, stdout %q: %s", code, out, errb)
	}
}
