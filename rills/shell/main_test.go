package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rilltest"
)

// testGrace is long enough for a script that cleans up and exits on a loaded
// machine.
const testGrace = 2 * time.Second

// TestMain is the runner itself in the processes startProcess starts.
func TestMain(m *testing.M) {
	if config := os.Getenv("RUNNEL_TEST_SHELL"); config != "" {
		os.Unsetenv("RUNNEL_TEST_SHELL")
		ctx, stop := rill.SignalContext()
		defer stop()
		os.Exit(runner{config: config, tmp: os.Getenv("RUNNEL_TEST_TMP"),
			stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr, grace: testGrace}.run(ctx))
	}
	os.Exit(m.Run())
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func configFile(t *testing.T, cfg map[string]any) string {
	t.Helper()
	b, err := json.Marshal(cfg)
	must(t, err)
	return rilltest.Config(t, string(b))
}

func tempFile(t *testing.T, content string) *os.File {
	t.Helper()
	name := filepath.Join(t.TempDir(), "f")
	must(t, os.WriteFile(name, []byte(content), 0o600))
	f, err := os.OpenFile(name, os.O_RDWR, 0)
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

func exists(name string) bool { _, err := os.Stat(name); return err == nil }

// newRunner has files for its streams and no config yet.
func newRunner(t *testing.T, stdin string) runner {
	return runner{tmp: t.TempDir(), stdin: tempFile(t, stdin),
		stdout: tempFile(t, ""), stderr: tempFile(t, ""), grace: testGrace}
}

// run runs the rill in this process.
func run(t *testing.T, cfg map[string]any, stdin string) (code int, stdout, stderr string) {
	t.Helper()
	r := newRunner(t, stdin)
	r.config = configFile(t, cfg)
	code = r.run(t.Context())
	left, err := os.ReadDir(r.tmp)
	must(t, err)
	if len(left) != 0 {
		t.Errorf("left in the temporary directory: %v", left)
	}
	return code, read(t, r.stdout.Name()), read(t, r.stderr.Name())
}

// eachShell runs f with bash and with sh.
func eachShell(t *testing.T, f func(t *testing.T, shell string)) {
	for _, shell := range []string{"bash", "sh"} {
		t.Run(shell, func(t *testing.T) { f(t, shell) })
	}
}

func TestPassThrough(t *testing.T) {
	eachShell(t, func(t *testing.T, shell string) {
		// Bytes, not lines: no line end at the end, and a zero byte.
		in := "a 1\nb 2\x00\xff\nc"
		code, out, errb := run(t, map[string]any{"shell": shell, "script": "echo note >&2\ncat"}, in)
		if code != 0 || out != in || errb != "note\n" {
			t.Errorf("exit %d, stdout %q, stderr %q", code, out, errb)
		}
	})
}

func TestBashIsTheDefault(t *testing.T) {
	code, out, errb := run(t, map[string]any{"script": `a=(x y); echo "${a[1]} ${BASH_VERSION:+bash}"`}, "")
	if code != 0 || out != "y bash\n" {
		t.Errorf("exit %d, stdout %q: %s", code, out, errb)
	}
}

// The runner passes on every code, as python and pytorch do. The shim's own
// (names.ExitNonDeterministic to ExitStartFailed) are the shim's to turn into
// 1: it reports the real code when it does, which it could not if the runner
// had hidden it.
func TestExitCodePassedOn(t *testing.T) {
	eachShell(t, func(t *testing.T, shell string) {
		for _, want := range []int{0, 1, 3, 85, names.ExitNonDeterministic, names.ExitStartFailed, 94, 255} {
			code, _, errb := run(t, map[string]any{"shell": shell, "script": "exit " + strconv.Itoa(want)}, "")
			if code != want || errb != "" {
				t.Errorf("exit %d, want %d: %s", code, want, errb)
			}
		}
		if code, _, _ := run(t, map[string]any{"shell": shell, "script": "kill -KILL $$"}, ""); code != 137 {
			t.Errorf("killed: exit %d, want 137", code)
		}
	})
}

func TestStrict(t *testing.T) {
	eachShell(t, func(t *testing.T, shell string) {
		for _, script := range []string{
			"echo \"$surely_not_set\"\necho after",
			"false\necho after",
			"x=$(false)\necho after",
		} {
			code, out, errb := run(t, map[string]any{"shell": shell, "script": script}, "")
			if code == 0 || out != "" {
				t.Errorf("strict %q: exit %d, stdout %q: %s", script, code, out, errb)
			}
			code, out, errb = run(t, map[string]any{"shell": shell, "script": script, "strict": false}, "")
			if code != 0 || !strings.HasSuffix(out, "after\n") {
				t.Errorf("not strict %q: exit %d, stdout %q: %s", script, code, out, errb)
			}
		}
	})
}

// sh has no pipefail everywhere, so only bash sees a failed pipe member.
func TestStrictPipe(t *testing.T) {
	for _, c := range []struct {
		shell  string
		strict bool
		code   int
		out    string
	}{{"bash", true, 7, ""}, {"bash", false, 0, "after\n"}, {"sh", true, 0, "after\n"}} {
		code, out, errb := run(t, map[string]any{"shell": c.shell, "strict": c.strict, "script": "(exit 7) | cat\necho after"}, "")
		if code != c.code || out != c.out {
			t.Errorf("%+v: exit %d, stdout %q: %s", c, code, out, errb)
		}
	}
}

func TestArgsAndEnv(t *testing.T) {
	t.Setenv("SHELL_TEST_NODE", "node")
	t.Setenv("SHELL_TEST_BOTH", "node")
	eachShell(t, func(t *testing.T, shell string) {
		code, out, errb := run(t, map[string]any{
			"shell": shell,
			"args":  []string{"-x", "two words", "", "$HOME"},
			"env":   map[string]string{"SHELL_TEST_BOTH": "config", "GREETING": "a 'b' $c\nd"},
			"script": `printf '<%s>' "$#" "$@"
printf '<%s>' "$SHELL_TEST_NODE" "$SHELL_TEST_BOTH" "$GREETING"`,
		}, "")
		if want := "<4><-x><two words><><$HOME><node><config><a 'b' $c\nd>"; code != 0 || out != want {
			t.Errorf("exit %d, stdout %q, want %q: %s", code, out, want, errb)
		}
	})
}

// The working directory is the script's own, empty and writable.
func TestWorkingDirectory(t *testing.T) {
	code, out, errb := run(t, map[string]any{"script": `ls -A; echo x > f; cat "$PWD/f"`}, "")
	if code != 0 || out != "x\n" {
		t.Errorf("exit %d, stdout %q: %s", code, out, errb)
	}
}

func TestLongScript(t *testing.T) {
	// Linux takes no single argument over 128 KiB.
	code, out, errb := run(t, map[string]any{"script": strings.Repeat("# 456789\n", 30000) + "echo end"}, "")
	if code != 0 || out != "end\n" {
		t.Errorf("exit %d, stdout %q: %s", code, out, errb)
	}
}

func TestConfigErrors(t *testing.T) {
	for cfg, want := range map[string]string{
		``:                                 "script is required",
		`{"script": " \n"}`:                "script is required",
		`{"script": "x", "shell": "zsh"}`:  "shell must be bash or sh",
		`{"script": "x", "timeoutMs": -1}`: "timeoutMs must be",
		`{"script": "x", "timeoutMs": 9223372036854775807}`: "timeoutMs must be",
		`{"script": "x", "env": {"A-B": "hidden"}}`:         `env: "A-B" is not a variable name`,
		`{"script": "x", "env": {"": "hidden"}}`:            `env: "" is not a variable name`,
		`{"script": "x", "env": {"A": "hidden\u0000"}}`:     "env: the value of A holds a zero byte",
		`{"script": "x", "args": ["a", "hidden\u0000"]}`:    "args[1] holds a zero byte",
		`{"script": "x", "code": "y"}`:                      "unknown field",
	} {
		r := newRunner(t, "")
		r.config = rilltest.Config(t, cfg)
		code, errb := r.run(t.Context()), read(t, r.stderr.Name())
		if code != 1 || !strings.HasPrefix(errb, "shell: config") || !strings.Contains(errb, want) || strings.Contains(errb, "hidden") {
			t.Errorf("%s: exit %d: %s", cfg, code, errb)
		}
	}
}

// process is the runner as its own process, the leader of its group as under
// the shim.
type process struct {
	cmd            *exec.Cmd
	done           chan struct{}
	stdout, stderr string // files
}

func startProcess(t *testing.T, cfg map[string]any) *process {
	t.Helper()
	exe, err := os.Executable()
	must(t, err)
	stdout, stderr := tempFile(t, ""), tempFile(t, "")
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), "RUNNEL_TEST_SHELL="+configFile(t, cfg), "RUNNEL_TEST_TMP="+t.TempDir())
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

// wait returns the exit code.
func (p *process) wait(t *testing.T) int {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(testGrace + 10*time.Second):
		t.Fatalf("still running: %s", read(t, p.stderr))
	}
	return p.cmd.ProcessState.ExitCode()
}

// signal waits for a line of the script and signals pid.
func (p *process) signal(t *testing.T, pid int) int {
	t.Helper()
	until(t, "line of the script", func() bool { return strings.HasSuffix(read(t, p.stdout), "\n") })
	must(t, syscall.Kill(pid, syscall.SIGTERM))
	return p.wait(t)
}

// stop signals the group, as the shim does.
func (p *process) stop(t *testing.T) int { t.Helper(); return p.signal(t, -p.cmd.Process.Pid) }

func until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no %s", what)
		}
	}
}

// withChild is a script whose child writes the file gone when it gets a
// SIGTERM, and which then cleans up itself.
func withChild(gone string) string {
	return `
trap 'wait; echo cleaned; exit 5' TERM
(trap 'echo child > "` + gone + `"; exit 0' TERM; echo ready; while :; do sleep 0.02; done) &
while :; do sleep 0.02; done`
}

func TestStopReachesChildren(t *testing.T) {
	eachShell(t, func(t *testing.T, shell string) {
		gone := filepath.Join(t.TempDir(), "gone")
		p := startProcess(t, map[string]any{"shell": shell, "script": withChild(gone)})
		if code := p.stop(t); code != 5 || read(t, p.stdout) != "ready\ncleaned\n" || !exists(gone) {
			t.Errorf("exit %d, child told %v, stdout %q: %s", code, exists(gone), read(t, p.stdout), read(t, p.stderr))
		}
	})
}

// The shim signals the whole group, so the runner must not send the signal
// again: a script's trap would run twice.
func TestStopIsNotForwarded(t *testing.T) {
	p := startProcess(t, map[string]any{"script": "trap 'echo told' TERM\necho ready\nwhile :; do sleep 0.02; done"})
	if code := p.signal(t, p.cmd.Process.Pid); code != 137 || read(t, p.stdout) != "ready\n" {
		t.Errorf("exit %d, stdout %q: %s", code, read(t, p.stdout), read(t, p.stderr))
	}
}

func TestStopKillsAfterGrace(t *testing.T) {
	p := startProcess(t, map[string]any{"script": "trap '' TERM\necho $$\nwhile :; do sleep 0.02; done"})
	from := time.Now()
	if code := p.stop(t); code != 137 || time.Since(from) < testGrace || !strings.Contains(read(t, p.stderr), "killing it") {
		t.Errorf("exit %d after %v: %s", code, time.Since(from), read(t, p.stderr))
	}
	pid, err := strconv.Atoi(strings.TrimSpace(read(t, p.stdout)))
	must(t, err)
	until(t, "end of the script", func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) })
}

func TestStopBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ran := filepath.Join(t.TempDir(), "ran")
	r := newRunner(t, "")
	r.config = configFile(t, map[string]any{"script": "echo > " + ran})
	if code := r.run(ctx); code != 1 || exists(ran) || !strings.Contains(read(t, r.stderr.Name()), "stopped before the script started") {
		t.Errorf("exit %d, ran %v: %s", code, exists(ran), read(t, r.stderr.Name()))
	}
}

// A stop just before the start does not reach the script, which is killed.
func TestStopAtStart(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started = cancel
	defer func() { started = func() {} }()
	r := newRunner(t, "")
	r.grace = time.Minute
	r.config = configFile(t, map[string]any{"script": "while :; do sleep 0.02; done"})
	from := time.Now()
	if code := r.run(ctx); code != 137 || time.Since(from) > 10*time.Second {
		t.Errorf("exit %d after %v: %s", code, time.Since(from), read(t, r.stderr.Name()))
	}
}

// Whatever the script makes of its SIGTERM, a timeout is a failure.
func TestTimeout(t *testing.T) {
	eachShell(t, func(t *testing.T, shell string) {
		gone := filepath.Join(t.TempDir(), "gone")
		script := strings.Replace(withChild(gone), "exit 5", "exit 0", 1)
		p := startProcess(t, map[string]any{"shell": shell, "timeoutMs": 1000, "script": script})
		code, out, errb := p.wait(t), read(t, p.stdout), read(t, p.stderr)
		if code != 1 || out != "ready\ncleaned\n" || !exists(gone) || !strings.Contains(errb, "shell: the script ran longer than 1s (timeoutMs)") {
			t.Errorf("exit %d, child told %v, stdout %q: %s", code, exists(gone), out, errb)
		}
	})
}

func TestTimeoutKillsAfterGrace(t *testing.T) {
	p := startProcess(t, map[string]any{"timeoutMs": 200, "script": "trap '' TERM\nwhile :; do sleep 0.02; done"})
	if code := p.wait(t); code != 1 || !strings.Contains(read(t, p.stderr), "killing it") {
		t.Errorf("exit %d: %s", code, read(t, p.stderr))
	}
}

// Without a group of its own (docker run in a terminal, this test) the runner
// signals the script alone, never the processes it shares the group with.
func TestTimeoutInAnothersGroup(t *testing.T) {
	code, _, errb := run(t, map[string]any{"timeoutMs": 200, "script": "while :; do sleep 0.02; done"}, "")
	if code != 1 || !strings.Contains(errb, "timeoutMs") {
		t.Errorf("exit %d: %s", code, errb)
	}
}

func TestInTime(t *testing.T) {
	for _, ms := range []int{0, 60000} {
		if code, out, errb := run(t, map[string]any{"timeoutMs": ms, "script": "echo ok"}, ""); code != 0 || out != "ok\n" || errb != "" {
			t.Errorf("timeoutMs %d: exit %d, stdout %q: %s", ms, code, out, errb)
		}
	}
}

// The writer of a stdin that the script closed must learn of it while the
// script runs, and the reader of its stdout too.
func TestScriptClosesPipes(t *testing.T) {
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
		feed.SetDeadline(time.Now().Add(10 * time.Second))
		rows.SetDeadline(time.Now().Add(10 * time.Second))
		for {
			if _, err := feed.Write(make([]byte, 4096)); err != nil {
				result <- err
				break
			}
		}
		_, err := io.ReadAll(rows)
		result <- err
	}()
	r := newRunner(t, "")
	r.stdin, r.stdout = in, out
	r.config = configFile(t, map[string]any{"script": "exec <&- >&-\nwhile [ ! -e " + done + " ]; do sleep 0.02; done"})
	if code := r.run(t.Context()); code != 0 {
		t.Errorf("exit %d: %s", code, read(t, r.stderr.Name()))
	}
	if err := <-result; !errors.Is(err, syscall.EPIPE) {
		t.Errorf("writing: %v", err)
	}
	if err := <-result; err != nil {
		t.Errorf("reading: %v", err)
	}
}
