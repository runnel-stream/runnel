package shim

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
)

const (
	workUID  = "3f2a9c1e-0000-4000-8000-000000000001"
	workNode = "my-node"
)

// noteWorkID is a shell script that appends a line to file: the process's
// work ID, or "unset" (set but empty is an empty line).
func noteWorkID(file string) string {
	return fmt.Sprintf(`echo "${%s-unset}" >> %s; `, names.EnvWorkID, file)
}

func noted(t *testing.T, files ...string) []string {
	t.Helper()
	return strings.Split(strings.TrimSuffix(string(readAll(t, files...)), "\n"), "\n")
}

// TestWorkIDByMode: a replay or atomic node's process gets <uid>_<node>,
// the same for every attempt; a checkpoint node's gets none, as its input
// may begin at a checkpoint. A value the shim inherited reaches none.
func TestWorkIDByMode(t *testing.T) {
	t.Setenv(names.EnvWorkID, "inherited")
	for mode, want := range map[stream.Mode]string{
		stream.ModeReplay:     workUID + "_" + workNode,
		stream.ModeAtomic:     workUID + "_" + workNode,
		stream.ModeCheckpoint: "unset",
	} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{extractor("src", mode, "output")})
			file := filepath.Join(t.TempDir(), "ids")
			for attempt, code := range []int{3, 0} {
				e.runWith(Options{Token: token("src", attempt+1), RunUID: workUID, NodeID: workNode,
					Command: sh(noteWorkID(file) + fmt.Sprintf("exit %d", code))}).requireExit(code)
			}
			require.Equal(t, []string{want, want}, noted(t, file))
		})
	}
}

// TestWorkIDOfBatches: every batch's process gets the batch's own work ID,
// and a batch that runs again on another replica, after the one that held
// it was lost, gets the one it had.
func TestWorkIDOfBatches(t *testing.T) {
	t.Setenv(names.EnvWorkID, "inherited")
	e := newParEnv(t, parSpecs(2, 1000, 0))
	e.feed(append([]string{genBin}, genArgs(3000, 10)...)...)
	dir := t.TempDir()
	lost, rest := filepath.Join(dir, "lost"), filepath.Join(dir, "rest")
	replica := func(slot int, script string) *shimRun {
		return e.runWith(Options{Token: parTok(slot, 1), after: fastBackoff, RunUID: workUID, NodeID: workNode, Command: sh(script)})
	}
	r := replica(0, noteWorkID(lost)+"exec sleep 30")
	e.eventually(func() bool { b, _ := os.ReadFile(lost); return len(b) > 0 }, "the first batch started")
	r.kill()
	replica(1, noteWorkID(rest)+"exec cat").requireExit(0)

	id := func(start int) string { return fmt.Sprintf("%s_%s_b%d", workUID, workNode, start) }
	require.Equal(t, []string{id(0)}, noted(t, lost))
	got := noted(t, rest)
	slices.Sort(got)
	require.Equal(t, []string{id(0), id(1000), id(2000)}, got)
}

// TestWorkerHasNoWorkID: one worker serves many batches, so no value would
// be right for all of them.
func TestWorkerHasNoWorkID(t *testing.T) {
	t.Setenv(names.EnvWorkID, "inherited")
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	e.feed(append([]string{genBin}, genArgs(3000, 10)...)...)
	dir := t.TempDir()
	file := filepath.Join(dir, "ids")
	e.runWith(Options{Token: parTok(0, 1), after: fastBackoff, RunUID: workUID, NodeID: workNode,
		Command: sh(noteWorkID(file) + "exec " + workerCmd(filepath.Join(dir, "calls")))}).requireExit(0)
	require.Equal(t, []string{"unset"}, noted(t, file))
	require.Equal(t, 3, e.committed())
}

// TestWorkIDFromTheOperator runs the binary: it takes the Run UID and the
// node ID from the variables the operator sets. Without both (an operator
// older than them) there is no work ID, whatever the shim inherited.
func TestWorkIDFromTheOperator(t *testing.T) {
	uid, node := names.EnvRunUID+"="+workUID, names.EnvNodeID+"="+workNode
	inherited := names.EnvWorkID + "=inherited"
	for name, tc := range map[string]struct {
		env  []string
		want string
	}{
		"both":         {[]string{uid, node, inherited}, workUID + "_" + workNode},
		"old operator": {[]string{inherited}, "unset"},
		"no node":      {[]string{uid, inherited}, "unset"},
		"no run":       {[]string{node, inherited}, "unset"},
		"empty":        {[]string{names.EnvRunUID + "=", names.EnvNodeID + "=", inherited}, "unset"},
		"not a UID":    {[]string{names.EnvRunUID + "=a_b", node, inherited}, "unset"},
		"not a node":   {[]string{uid, names.EnvNodeID + "=a/b", inherited}, "unset"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
			file := filepath.Join(t.TempDir(), "ids")
			b := runBinaryAt(t, e.addr, tc.env, token("src", 1), sh(noteWorkID(file))...)
			require.Equal(t, 0, b.exitCode(t))
			require.Equal(t, []string{tc.want}, noted(t, file))
		})
	}
}
