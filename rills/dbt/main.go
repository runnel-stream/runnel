// Command dbt is the dbt rill's runner, the entry point of its image. It
// fetches a dbt project from a bucket or a git repository, writes the
// connection profile, runs dbt, and writes one row per result.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
)

// stopGrace is how long dbt may take to cancel its queries and end after a
// stop or a timeout. Of the 30 s Kubernetes gives a pod, the kill takes up to
// killWait and the shim needs 10 (as for the pytorch rill's plainWait).
const stopGrace = 18 * time.Second

// killWait is how long a killed dbt may take to go.
const killWait = time.Second

// started runs right after the start of a dbt command (tests stop the node
// there).
var started = func() {}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	defer stop()
	r := runner{config: rill.ConfigPath, credentials: credentialsDir, tmp: os.TempDir(),
		stdout: os.Stdout, stderr: os.Stderr, grace: stopGrace}
	if len(os.Args) > 1 {
		r.config = os.Args[1]
	}
	os.Exit(r.run(ctx))
}

// runner is one run of the rill; tests replace every field. It does not read
// the node's input.
type runner struct {
	config         string // path
	credentials    string // folder
	tmp            string
	stdout, stderr io.Writer
	grace          time.Duration

	local  string            // tests: the project's folder, instead of fetching it
	gitEnv []string          // tests: more environment for git
	http   http.RoundTripper // tests: for the question where a repository's URL leads; nil: the usual one
}

// node is a run with its config read, in its own folder.
type node struct {
	r       runner
	cfg     config
	secrets secrets
	dir     string      // private, removed at the end
	log     *lineWriter // to stderr
}

// logf writes one line. All of the runner's own lines go to stderr, scrubbed.
func (n *node) logf(format string, args ...any) {
	n.log.line(fmt.Sprintf("dbt: "+format, args...))
}

// run runs the rill until it ends, its timeout passes or ctx ends, which is
// a stop. It returns dbt's exit code, or 1 when something else failed.
func (r runner) run(ctx context.Context) int {
	n := &node{r: r, log: &lineWriter{w: r.stderr, scrub: &scrubber{}}}
	fail := func(err error) int {
		n.logf("%v", err)
		return 1
	}
	var err error
	if n.cfg, err = readConfig(r.config); err != nil {
		return fail(err)
	}
	if n.secrets, err = n.cfg.readSecrets(r.credentials); err != nil {
		return fail(err)
	}
	n.log.scrub = newScrubber(n.secrets)
	if err = n.cfg.checkServers(r.credentials, n.secrets, n.logf); err != nil {
		return fail(err)
	}
	if n.cfg.Target.Type == typeBigQuery && !googleConfigured() {
		// Without this, Google's library would act as the machine.
		return fail(errors.New("no Google credentials: a bigquery target needs a gcp credential on the node"))
	}
	if n.dir, err = os.MkdirTemp(r.tmp, "runnel-dbt-"); err != nil { // mode 0700
		return fail(err)
	}
	defer func() {
		// After a stop there is no time for it, and the pod goes anyway.
		if ctx.Err() == nil {
			os.RemoveAll(n.dir)
		}
	}()

	limited, cancel := ctx, context.CancelFunc(func() {})
	if n.cfg.TimeoutMs > 0 {
		limited, cancel = context.WithTimeout(ctx, time.Duration(n.cfg.TimeoutMs)*time.Millisecond)
	}
	defer cancel()
	code, err := n.work(limited)
	switch {
	case ctx.Err() != nil:
		n.logf("stopped")
		return max(code, 1)
	case limited.Err() != nil && code != 0:
		n.logf("the node ran longer than %d ms (timeoutMs)", n.cfg.TimeoutMs)
		return 1
	case err != nil:
		return max(code, fail(err))
	}
	return code
}

// googleConfigured says whether the environment names a source of Google
// credentials: the shim's metadata stand-in, or a key file.
func googleConfigured() bool {
	return os.Getenv("GCE_METADATA_HOST") != "" || os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") != ""
}

// work does everything within the node's folder. A code other than 0 comes
// from dbt; an error without one is the runner's.
func (n *node) work(ctx context.Context) (int, error) {
	for _, name := range []string{"home", "tmp", "cwd"} {
		if err := os.Mkdir(filepath.Join(n.dir, name), 0o700); err != nil {
			return 1, err
		}
	}
	// dbt takes variables from the first .env it finds from its working
	// directory upwards, and some of its variables name commands it runs.
	// So it starts beside the project, where this empty one ends the search.
	if err := os.WriteFile(filepath.Join(n.dir, "cwd", ".env"), nil, 0o600); err != nil {
		return 1, err
	}
	project, top, err := n.fetchProject(ctx)
	if err != nil {
		return 1, err
	}
	profiles := filepath.Join(n.dir, "profiles")
	if err := n.cfg.writeProfile(profiles, n.secrets); err != nil {
		return 1, err
	}
	if isFile(filepath.Join(project, ".env")) {
		n.logf("the project's .env is not used: pass values with vars")
	}
	if isFile(filepath.Join(project, "profiles.yml")) {
		n.logf("the project's own profiles.yml is not used: the connection is the config's target")
	}

	packages := isFile(filepath.Join(project, "packages.yml")) || isFile(filepath.Join(project, "dependencies.yml"))
	if d := n.cfg.Deps; d != nil {
		packages = *d
	}
	if packages {
		installed, err := packagesDir(project)
		if err != nil {
			return 1, err
		}
		// dbt empties it too. Gone, it shows afterwards that dbt used it.
		if err := os.RemoveAll(installed); err != nil {
			return 1, err
		}
		// It downloads what others wrote: it gets no credentials, and its git
		// writes no links.
		env := slices.Concat(n.baseEnv(), gitEnv, gitSettings("core.symlinks", "false"))
		code, err := n.dbt(ctx, env, n.cfg.args("deps", n.paths(project))...)
		if code != 0 || err != nil {
			return code, errors.Join(err, fmt.Errorf("dbt deps failed (exit %d)", code))
		}
		if err := checkPackages(installed, top); err != nil {
			return 1, err
		}
	}

	paths := n.paths(project)
	code, err := n.dbt(ctx, n.dbtEnv(), n.cfg.args(n.cfg.Command, paths)...)
	if err != nil {
		return code, err
	}
	rows, err := readResults(filepath.Join(paths.target, "run_results.json"), n.log.scrub)
	if errors.Is(err, errNoResults) && code != 0 {
		return code, fmt.Errorf("dbt %s failed (exit %d) before it had results: its log is above", n.cfg.Command, code)
	}
	if err != nil {
		return max(code, 1), err
	}
	bad := 0
	for _, r := range rows {
		if r.failed() {
			bad++
			n.logf("%v", r)
		}
	}
	if err := writeRows(n.r.stdout, rows); err != nil {
		return max(code, 1), err
	}
	if code != 0 {
		return code, fmt.Errorf("dbt %s failed (exit %d): %d of %d results failed", n.cfg.Command, code, bad, len(rows))
	}
	return 0, nil
}

// paths are the folders dbt is told to use.
type paths struct{ project, profiles, target, log string }

func (n *node) paths(project string) paths {
	return paths{project, filepath.Join(n.dir, "profiles"), filepath.Join(n.dir, "target"), filepath.Join(n.dir, "log")}
}

// args are dbt's arguments for a command. The selectors are the last: dbt
// takes every argument up to the next option as one more of them.
//
// --no-use-v2-parser: with that experimental parser on, dbt runs whatever
// command the flags in the project's dbt_project.yml name for it.
func (c *config) args(command string, p paths) []string {
	args := []string{command, "--project-dir", p.project, "--profiles-dir", p.profiles,
		"--profile", profileName, "--target", c.Target.Name, "--log-path", p.log, "--no-use-colors", "--no-use-v2-parser"}
	if c.Vars != nil {
		args = append(args, "--vars", string(c.Vars))
	}
	if command == "deps" {
		return args
	}
	args = append(args, "--target-path", p.target)
	if c.FullRefresh {
		args = append(args, "--full-refresh")
	}
	if c.FailFast {
		args = append(args, "--fail-fast")
	}
	if len(c.Select) > 0 {
		args = append(append(args, "--select"), c.Select...)
	}
	if len(c.Exclude) > 0 {
		args = append(append(args, "--exclude"), c.Exclude...)
	}
	return args
}

// credentialEnv says where the shim serves the node's cloud credentials.
var credentialEnv = []string{
	"GCE_METADATA_HOST", "GCE_METADATA_IP", "GCE_METADATA_ROOT", "GOOGLE_APPLICATION_CREDENTIALS",
	"AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN",
}

// baseEnv is the environment of every program: nothing of the node's own
// but PATH.
func (n *node) baseEnv() []string {
	return []string{"PATH=" + os.Getenv("PATH"), "HOME=" + filepath.Join(n.dir, "home"), "TMPDIR=" + filepath.Join(n.dir, "tmp"),
		"LANG=C.UTF-8", "PYTHONDONTWRITEBYTECODE=1", "DBT_SEND_ANONYMOUS_USAGE_STATS=false", "DO_NOT_TRACK=1"}
}

// dbtEnv is baseEnv with the credentials.
func (n *node) dbtEnv() []string {
	env := n.baseEnv()
	for _, k := range credentialEnv {
		if v := os.Getenv(k); v != "" {
			env = append(env, k+"="+v)
		}
	}
	if n.secrets.password != "" {
		env = append(env, passwordEnv+"="+n.secrets.password)
	}
	return env
}

// dbt runs dbt with args until it ends or ctx does, and returns its exit
// code. What it prints goes to the node's log: stdout is the node's output.
//
// On SIGTERM, which the shim's stop sends to the runner's process group, dbt
// dies at once and leaves its queries running; on an interrupt it cancels
// them. So it has a process group of its own, where the shim's signal does
// not reach it, and the runner sends it the one interrupt.
func (n *node) dbt(ctx context.Context, env []string, args ...string) (int, error) {
	if ctx.Err() != nil {
		return 1, errors.New("ended before dbt started")
	}
	cmd := exec.Command("dbt", args...)
	cmd.Dir = filepath.Join(n.dir, "cwd")
	cmd.Env = append(env, "PWD="+cmd.Dir)
	cmd.Stdout, cmd.Stderr = n.log, n.log
	cmd.WaitDelay = pipeWait
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return 1, fmt.Errorf("starting dbt: %w", err)
	}
	started()
	done := make(chan int, 1)
	go func() {
		_ = cmd.Wait() // the state says how it ended
		if cmd.ProcessState == nil {
			done <- 1
			return
		}
		done <- exitCode(cmd.ProcessState)
	}()
	defer n.log.flush()
	select {
	case code := <-done:
		return code, nil
	case <-ctx.Done():
	}
	n.logf("interrupting dbt, which cancels its queries")
	n.log.interrupted()
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGINT)
	select {
	case code := <-done:
		// Whatever dbt makes of it, it did not finish.
		return max(code, 1), nil
	case <-time.After(n.r.grace):
	}
	n.logf("dbt still runs %v after that: killing it; its queries may go on in the database", n.r.grace)
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	select {
	case code := <-done:
		return code, nil
	case <-time.After(killWait):
		n.logf("dbt does not go")
		return 128 + int(syscall.SIGKILL), nil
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
