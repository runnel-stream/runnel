package shim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// orphanCmd is test/progs/orphan with args.
func orphanCmd(args ...string) string { return strings.Join(append([]string{orphanBin}, args...), " ") }

// The cleanups of these tests SIGKILL only what is provably still the
// test's own: a pid a test proved gone (requireGone, requireGroupGone) is
// never signalled again, and any other pid only while it is still in the
// process group it was recorded with. A pid that ended may by then be
// reused by an unrelated process of the same user.
var (
	provedMu   sync.Mutex
	provedGone = map[int]bool{}
)

// markGone records that pid was proved gone.
func markGone(pid int) {
	provedMu.Lock()
	defer provedMu.Unlock()
	provedGone[pid] = true
}

func isProvedGone(pid int) bool {
	provedMu.Lock()
	defer provedMu.Unlock()
	return provedGone[pid]
}

// killOwn SIGKILLs pid at cleanup unless it was proved gone, and only while
// it is still in process group pgid.
func killOwn(t *testing.T, pid, pgid int) {
	t.Cleanup(func() {
		if isProvedGone(pid) {
			return
		}
		if g, err := syscall.Getpgid(pid); err == nil && g == pgid {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
}

// pidIn returns the pid recorded in path.
func pidIn(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	require.NoError(t, err)
	require.Greater(t, pid, 1)
	return pid
}

var orphanChildLine = regexp.MustCompile(`orphan: child (\d+)`)

// orphanChild returns the pid of the child test/progs/orphan reported on
// stderr, which r passed on. The child is in the group of orphan, whose
// pid is in pidFile; it is SIGKILLed at cleanup as killOwn says.
func orphanChild(t *testing.T, r *shimRun, pidFile string) int {
	t.Helper()
	m := orphanChildLine.FindStringSubmatch(r.stderr.String())
	require.NotNil(t, m, "orphan's child: stderr:\n%s", r.stderr)
	pid, err := strconv.Atoi(m[1])
	require.NoError(t, err)
	killOwn(t, pid, pidIn(t, pidFile))
	return pid
}

// killAt SIGKILLs, at cleanup, the group of the process whose pid is in
// path (a group leader: the shim starts every program in a group of its
// own), unless the group was proved gone. With the leader gone, a group of
// that id can only be the leader's own, since a pid is not reused while a
// group of that id exists; with the leader there, it is signalled only
// while it still leads its group.
func killAt(t *testing.T, path string) {
	t.Cleanup(func() {
		b, err := os.ReadFile(path)
		if err != nil {
			return
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err != nil || pid <= 1 || isProvedGone(pid) {
			return
		}
		g, err := syscall.Getpgid(pid)
		if (err != nil && errors.Is(err, syscall.ESRCH)) || (err == nil && g == pid) {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	})
}

// gone reports whether process pid has ended (and was reaped).
func gone(pid int) bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }

// groupGone reports whether no process of group pgid is left.
func groupGone(pgid int) bool { return errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) }

// requireGone waits up to 2 s for pid to end.
func requireGone(t *testing.T, pid int, what string) {
	t.Helper()
	require.Eventually(t, func() bool { return gone(pid) }, 2*time.Second, 10*time.Millisecond, what)
	markGone(pid)
}

// requireGroupGone requires that no process of group pgid is left.
func requireGroupGone(t *testing.T, pgid int, what string) {
	t.Helper()
	require.True(t, groupGone(pgid), what)
	markGone(pgid)
}

// exitWithin returns r's exit code, failing unless it exits within d.
func (r *shimRun) exitWithin(d time.Duration) int {
	r.t.Helper()
	select {
	case code := <-r.done:
		r.done <- code
		return code
	case <-time.After(d):
		r.t.Fatalf("shim %v still running after %v; stderr:\n%s", r.opts.Command, d, r.stderr)
		return -1
	}
}

// TestKillReachesGrandchildren: the batch's process left a child that
// holds its output and ignores SIGTERM; the batch is dropped (its time
// limit), and the kill reaches the child: no process of the group is left.
//
// The drop must come after orphan has started its child and reported it.
// The time limit (3 s) leaves start-up six times what it needs under load,
// and the pipe grace is set far beyond it, so that the output the child
// holds open cannot fail the batch before the drop does.
func TestKillReachesGrandchildren(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 300, 3*time.Second))
	e.feed("seq", "1", "300")
	dir := t.TempDir()
	marker, pidFile := filepath.Join(dir, "once"), filepath.Join(dir, "pid")
	killAt(t, pidFile)
	script := fmt.Sprintf("if [ -e %[1]s ]; then exec cat; fi; touch %[1]s; echo $$ > %[2]s; exec %[3]s",
		marker, pidFile, orphanCmd("-hold", "60s", "-child-ignores-term"))
	r := e.runWith(Options{Token: parTok(0, 1), Command: sh(script), after: fastBackoff, PipeGrace: time.Minute})
	r.requireExit(0)
	require.Equal(t, seqOutput(1, 300), e.parOutput("output"))
	child := orphanChild(t, r, pidFile)
	requireGone(t, child, "the child of the dropped batch's process is left")
	requireGroupGone(t, pidIn(t, pidFile), "a process of the group is left")
	require.Len(t, e.failures(), 1, "the time limit is charged by the coordinator, once")
}

// TestOutputLeftOpenFailsTheAttempt: an ordinary node's program exits 0
// while its child still holds stdout: after the pipe grace the group is
// killed and the attempt fails with exit 1 and a message that says so;
// nothing is sealed.
func TestOutputLeftOpenFailsTheAttempt(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	pidFile := filepath.Join(t.TempDir(), "pid")
	killAt(t, pidFile)
	r := e.runWith(Options{Token: token("src", 1), PipeGrace: 300 * time.Millisecond,
		Command: sh(fmt.Sprintf("echo $$ > %s; exec %s", pidFile, orphanCmd("-hold", "60s")))})
	require.Equal(t, 1, r.exitWithin(3*time.Second), "stderr:\n%s", r.stderr)
	const msg = "the process exited (exit status 0) but left its output open for more than 300ms"
	require.Contains(t, r.stderr.String(), msg)
	st := e.status("src")
	require.NotNil(t, st.LastError)
	require.Equal(t, wire.KindExit, st.LastError.Kind)
	require.Equal(t, 1, st.LastError.ExitCode)
	require.Contains(t, st.LastError.Message, msg)
	require.False(t, st.Done)
	require.False(t, e.sealed("src", "output"), "no EOS was sent")
	requireGone(t, orphanChild(t, r, pidFile), "the child is killed")
	requireGroupGone(t, pidIn(t, pidFile), "a process of the group is left")
}

// TestOutputLeftOpenFailsTheBatch: a batch's process exits 0 while its
// child holds stdout, with no time limit on the batch: the batch fails
// with the message, nothing of it is committed, and the shim takes the
// next batch.
func TestOutputLeftOpenFailsTheBatch(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 300, 0))
	e.feed("seq", "1", "300")
	dir := t.TempDir()
	marker, pidFile := filepath.Join(dir, "once"), filepath.Join(dir, "pid")
	killAt(t, pidFile)
	script := fmt.Sprintf("if [ -e %[1]s ]; then exec cat; fi; touch %[1]s; echo $$ > %[2]s; exec %[3]s",
		marker, pidFile, orphanCmd("-hold", "60s"))
	r := e.runWith(Options{Token: parTok(0, 1), after: fastBackoff, PipeGrace: 300 * time.Millisecond, Command: sh(script)})
	r.requireExit(0)
	require.Equal(t, seqOutput(1, 300), e.parOutput("output"))
	fs := e.failures()
	require.Len(t, fs, 1)
	require.Equal(t, 1, fs[0].ExitCode)
	require.Contains(t, fs[0].Message, "the process exited (exit status 0) but left its output open for more than 300ms")
	requireGone(t, orphanChild(t, r, pidFile), "the child is killed")
	requireGroupGone(t, pidIn(t, pidFile), "a process of the group is left")
}

// TestQuickChildIsNotAFailure: a child that closes the output within the
// pipe grace (a shell script's background job ending a moment after the
// script) is no failure.
func TestQuickChildIsNotAFailure(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	r := e.runWith(Options{Token: token("src", 1), PipeGrace: 2 * time.Second, Command: []string{orphanBin, "-hold", "200ms"}})
	r.requireExit(0)
	require.True(t, e.sealed("src", "output"))
	require.Equal(t, "orphan\n", string(e.content("src", "output")))
	// The coordinator records the session's end once its side has closed,
	// which may be a moment after the shim returned.
	e.eventually(func() bool { return e.status("src").Done }, "the node is done")
}

// TestStopWithinBudget: a worker-mode replica told to stop with a worker
// that holds its batch and ignores SIGTERM: the batch is given the whole
// drain time, then given back; the worker is killed; the session is closed
// within its bound although the coordinator never answers the close; the
// shim has exited 91 within drain + 5 s + 5 s.
func TestStopWithinBudget(t *testing.T) {
	const drain = 2 * time.Second
	addr, conns := fakeCoord(t)
	dir := t.TempDir()
	started, pidFile := filepath.Join(dir, "started"), filepath.Join(dir, "pid")
	killAt(t, pidFile)
	b := runBinaryAt(t, addr, []string{names.EnvDrainSeconds + "=2"}, "x#1",
		sh(fmt.Sprintf("trap '' TERM; echo $$ > %s; read l; touch %s; exec sleep 100", pidFile, started))...)
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(parAckGiveBack(names.ProcessWorker))
	f.leaseOne()
	waitFile(t, started)
	at := time.Now()
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, uint64(1), await[wire.GiveBack](f).Seq)
	require.GreaterOrEqual(t, time.Since(at), drain-100*time.Millisecond, "the batch was given the whole drain time")
	// The coordinator reads nothing more and never closes its side.
	require.Equal(t, ExitTerminated, b.exitWithin(t, drain+workerShutdown+sessionClose))
	requireGone(t, pidIn(t, pidFile), "the worker is killed")
}

// TestStopBudgetFitsTheMargin: what the shim allows after the drain time
// fits into the pod's termination grace beyond it.
func TestStopBudgetFitsTheMargin(t *testing.T) {
	require.Less(t, workerShutdown+sessionClose, time.Duration(names.DrainMarginSeconds)*time.Second)
	require.LessOrEqual(t, stopGrace, workerShutdown)
}

// TestDroppedWorkerOutputIsLogged: stdout a worker wrote and never
// acknowledged is logged with its size when it is dropped: at FINISH (read
// beyond the last acknowledgement) and at the worker's end (the output of
// a batch that is dropped).
func TestDroppedWorkerOutputIsLogged(t *testing.T) {
	t.Run("finish", func(t *testing.T) {
		e := newParEnv(t, workerSpecs(1, 1000, 0))
		e.feed(sh(`printf 'a\n'`)...)
		// The acknowledgement comes first: the stdout read after it holds
		// more than it covers.
		ack := control("batch", `,"in":{"lines":1},"out":{"bytes":2}`)
		r := e.runReplica(0, 1, sh(fmt.Sprintf(`read l; echo '%s' >&2; sleep 0.2; printf 'A\njunk\n'; exec cat >/dev/null`, ack))...)
		r.requireExit(0)
		require.Equal(t, "A\n", string(e.parOutput("output")))
		require.Contains(t, r.stderr.String(), "dropping 5 bytes of stdout the worker wrote and never acknowledged")
	})
	t.Run("drop", func(t *testing.T) {
		e := newParEnv(t, workerSpecs(1, 1000, 500*time.Millisecond))
		e.feed(sh(`printf 'a\n'`)...)
		r := e.runReplica(0, 1, sh(`read l; printf 'A\njunk\n'; exec sleep 30`)...)
		r.requireExit(ExitReplace)
		require.Contains(t, r.stderr.String(), "dropping 7 bytes of stdout the worker wrote and never acknowledged")
	})
}

// TestMalformedBatchMessageIgnoredInBatchMode: a batch message whose
// fields are malformed is ignored by a batch-mode process, as a well-formed
// one is.
func TestMalformedBatchMessageIgnoredInBatchMode(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 10000, 0))
	e.feed("seq", "1", "10")
	bad := control("batch", `,"in":{"lines":1}`)
	r := e.runReplica(0, 1, sh(fmt.Sprintf(`echo '%[1]s' >&2; echo '%[1]s' >&2; exec cat`, bad))...)
	r.requireExit(0)
	require.Equal(t, seqOutput(1, 10), e.parOutput("output"))
	require.Empty(t, e.failures())
	require.Equal(t, 1, strings.Count(r.stderr.String(), "ignoring batch control messages"))
}

// heldStore holds every write of stream segments and batch parts while
// held is set: no output becomes durable, so the coordinator's window does
// not move and the shim has no credit to read more stdout.
type heldStore struct {
	objstore.Store
	held *atomic.Bool
}

func (s heldStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.HasSuffix(key, ".seg") || strings.HasSuffix(key, ".part") {
		for s.held.Load() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

// TestUnreadStdoutIsNotLeftOpen (fix round 1, item 1): a program that
// exits 0 with part of its stdout still unread, because the shim has no
// credit to read it, has not left its output open: the pipe grace counts
// only while a stdout read is outstanding. The credit is held back for
// longer than the grace (a slow store), also with the session lost and
// redialled meanwhile; the attempt succeeds, and the batch commits.
func TestUnreadStdoutIsNotLeftOpen(t *testing.T) {
	const grace = 300 * time.Millisecond
	args := genArgs(32<<10, 9)
	for _, tc := range []struct {
		name          string
		batch, redial bool
	}{{"ordinary", false, false}, {"ordinary redialled", false, true}, {"batch", true, false}, {"batch redialled", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			held := &atomic.Bool{}
			tune := func(c *coord.Config) { c.Store = heldStore{c.Store, held}; c.ProducerWindow = 20 << 10 }
			exited := filepath.Join(t.TempDir(), "exited")
			script := fmt.Sprintf("%s %s; touch %s", genBin, strings.Join(args, " "), exited)
			var e *env
			o := Options{PipeGrace: grace, after: fastBackoff}
			if tc.batch {
				e = newParEnv(t, parSpecs(1, 1<<20, 0), tune)
				e.feed("seq", "1", "10")
				o.Token, o.Command = parTok(0, 1), sh("cat >/dev/null; "+script)
			} else {
				e = newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, tune)
				o.Token, o.Command = token("src", 1), sh(script)
			}
			held.Store(true)
			p := newFramedProxy(t, e.addr, nil)
			o.CoordinatorAddr = p.addr()
			r := e.runWith(o)
			waitFile(t, exited)
			time.Sleep(3 * grace) // the program has exited; its last stdout waits for credit
			if tc.redial {
				p.cut()
				time.Sleep(3 * grace)
			}
			held.Store(false)
			r.requireExit(0)
			want := genOutput(t, args...)
			if tc.batch {
				require.Equal(t, 1, e.committed())
				require.Empty(t, e.failures())
				requireSame(t, want, e.parOutput("output"), "output")
				return
			}
			require.True(t, e.sealed("src", "output"))
			requireSame(t, want, e.content("src", "output"), "output")
		})
	}
}

// TestReaperCollectsKilledGroup (fix round 1, item 2): the test process is
// the parent of a group's leader and of another member of its group, as
// the shim (PID 1) is of the children a program leaves. Once the leader is
// waited for and the group killed, the reaper collects the member, which
// stays a zombie until then. A direct child in another group is never
// touched: its status is still there for its own Wait.
func TestReaperCollectsKilledGroup(t *testing.T) {
	start := func(attr *syscall.SysProcAttr) *os.Process {
		p, err := os.StartProcess("/bin/sleep", []string{"sleep", "60"}, &os.ProcAttr{Sys: attr})
		require.NoError(t, err)
		return p
	}
	leader := start(&syscall.SysProcAttr{Setpgid: true})
	member := start(&syscall.SysProcAttr{Setpgid: true, Pgid: leader.Pid})
	other := start(&syscall.SysProcAttr{Setpgid: true})
	// The leader and other are only ever waited for by Go, which then
	// signals nothing; the member is reaped by the reaper, behind Go's
	// back, so its cleanup goes by its group.
	t.Cleanup(func() { _ = leader.Kill(); _ = other.Kill() })
	killOwn(t, member.Pid, leader.Pid)
	waited := make(chan struct{})
	go func() { _, _ = leader.Wait(); close(waited) }()

	rp := newReaper(t.Logf)
	killGroup(leader)
	rp.add(leader.Pid, waited, time.Now())
	<-waited
	require.NoError(t, other.Kill())
	// The member has died and is a zombie until it is reaped.
	require.Eventually(t, func() bool { return zombie(t, member.Pid) }, 2*time.Second, 10*time.Millisecond,
		"the member is a zombie until it is reaped")
	require.Eventually(t, func() bool { rp.reap(time.Now()); return gone(member.Pid) && rp.len() == 0 },
		2*time.Second, 10*time.Millisecond, "the member is reaped and the group forgotten")
	markGone(member.Pid)
	st, err := other.Wait()
	require.NoError(t, err, "the other child's status was left for its own Wait")
	require.False(t, st.Success())
}

// zombie reports whether pid is a zombie: it has exited and its parent has
// not collected its status. On Linux this is the state in /proc/<pid>/stat;
// elsewhere (macOS) the state ps(1) reports from the kernel's process
// table. Either way a live process, and one that is gone, are not zombies.
func zombie(t *testing.T, pid int) bool {
	t.Helper()
	if runtime.GOOS == "linux" {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return false
		}
		// pid (comm) state ...: comm may hold spaces and parentheses.
		i := bytes.LastIndexByte(b, ')')
		return i >= 0 && i+2 < len(b) && b[i+2] == 'Z'
	}
	out, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return false // ps exits 1 when there is no such process
	}
	return strings.HasPrefix(strings.TrimSpace(string(out)), "Z")
}

// TestReaperForgetsAReusedID: a new process whose pid is the id of a group
// still to be reaped proves that group gone: it is forgotten, so the
// reaper never waits on the new process's group.
func TestReaperForgetsAReusedID(t *testing.T) {
	rp := newReaper(t.Logf)
	never := make(chan struct{})
	rp.add(12345, never, time.Now())
	require.Equal(t, 1, rp.len())
	rp.forget(12345)
	require.Zero(t, rp.len())
}

// TestReplicaReapsKilledGroups (fix round 1, item 2): over 20 batches, the
// batch-mode program leaves a background child that does not hold its
// output; the group of every batch is killed when the batch ends. Where the
// test process can be a child subreaper (Linux), those children are
// reparented to it, as they are to the shim as PID 1 in a pod, and the
// shim's reaper must collect them: none is left, not even as a zombie.
// Elsewhere (macOS) the orphans go to launchd and the test shows only that
// they are killed.
func TestReplicaReapsKilledGroups(t *testing.T) {
	if becomeSubreaper(t) {
		t.Log("the test process is a child subreaper: the shim must reap the killed children")
	} else {
		t.Log("no child subreaper on this platform: only the killing of the children is shown")
	}
	e := newParEnv(t, parSpecs(1, 20, 0))
	e.run("src", 1, sh("seq 100 299; exec sleep 60")...) // the input stays open: the replica stays
	// Each line is a batch's group (its shell, the leader) and the child.
	pids := filepath.Join(t.TempDir(), "pids")
	readPids := func() (children, groups []int) {
		b, _ := os.ReadFile(pids)
		for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			var pgid, pid int
			if _, err := fmt.Sscanf(line, "%d %d", &pgid, &pid); err == nil && pid > 1 && pgid > 1 {
				children, groups = append(children, pid), append(groups, pgid)
			}
		}
		return children, groups
	}
	t.Cleanup(func() {
		children, groups := readPids()
		for i, pid := range children {
			if isProvedGone(pid) {
				continue
			}
			if g, err := syscall.Getpgid(pid); err == nil && g == groups[i] {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	e.runReplica(0, 1, sh(fmt.Sprintf("cat; sleep 60 </dev/null >/dev/null 2>&1 & echo \"$$ $!\" >> %s", pids))...)
	e.eventually(func() bool { return e.committed() >= 20 }, "20 batches committed")
	children, _ := readPids()
	require.GreaterOrEqual(t, len(children), 20)
	for _, pid := range children[:20] {
		requireGone(t, pid, fmt.Sprintf("the child %d of a committed batch is left (or not reaped)", pid))
	}
}

// TestStopWhileFailureAwaitsAck (fix round 1, item 3): a replica told to
// stop while the BATCH_FAILED it sent waits for its ack, from a
// coordinator that never answers after the report, whether the session
// stays open or is cut and never established again, has exited 91 within
// the drain time plus the margin.
func TestStopWhileFailureAwaitsAck(t *testing.T) {
	const drain = 2 * time.Second
	for _, process := range []string{names.ProcessWorker, names.ProcessBatch} {
		for _, cut := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s cut=%v", process, cut), func(t *testing.T) {
				addr, conns := fakeCoord(t)
				b := runBinaryAt(t, addr, []string{names.EnvDrainSeconds + "=2"}, "x#1", sh("read l; exit 3")...)
				f := nextConn(t, conns)
				await[wire.Hello](f)
				f.write(parAckFailed(process))
				f.leaseOne()
				require.Equal(t, uint64(1), await[wire.BatchFailed](f).Seq)
				if cut {
					_ = f.c.Close() // later connections are accepted and never answered
					nextConn(t, conns)
				}
				at := time.Now()
				require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
				require.Equal(t, ExitTerminated, b.exitWithin(t, drain+time.Duration(names.DrainMarginSeconds)*time.Second))
				t.Logf("exited %v after the stop", time.Since(at).Round(time.Millisecond))
			})
		}
	}
}
