package queuecli

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

func TestUsage(t *testing.T) {
	s := testSys(newFakeClock(), "", nil)
	for _, tc := range []struct {
		args []string
		code int
	}{
		{nil, exitUsage},
		{[]string{"frobnicate"}, exitUsage},
		{[]string{"queue"}, exitUsage},
		{[]string{"queue", "frobnicate"}, exitUsage},
		{[]string{"queue", "push"}, exitUsage},
		{[]string{"queue", "push", "-f", "-"}, exitUsage},
		{[]string{"queue", "push", "q1"}, exitUsage},
		{[]string{"queue", "push", "q1", "-f", "-", "--bogus"}, exitUsage},
		{[]string{"queue", "stats"}, exitUsage},
		{[]string{"queue", "list", "q1"}, exitUsage},
		{[]string{"queue", "list", "q1", "--state", "lost"}, exitUsage},
		{[]string{"queue", "requeue", "q1"}, exitUsage},
		{[]string{"queue", "requeue", "q1", "--all-failed", "0123"}, exitUsage},
		{[]string{"queue", "drop", "q1"}, exitUsage},
		{[]string{"queue", "push", "q1", "-f", "-", "--coordinator", "ftp://x"}, exitUsage},
		{[]string{"queue", "push", "q1", "-f", "-", "--coordinator", "http://x"}, exitUsage},                     // no namespace
		{[]string{"queue", "push", "q1", "-f", "-", "--coordinator", "http://x", "--namespace", "a"}, exitUsage}, // no token
		{[]string{"queue", "push", "q1", "-f", "-", "--namespace", "a"}, exitUsage},                              // no coordinator
		{[]string{"help"}, exitOK},
		{[]string{"--help"}, exitOK},
		{[]string{"queue", "help"}, exitOK},
		{[]string{"queue", "push", "--help"}, exitOK},
	} {
		code, out, errOut := run(s, tc.args...)
		require.Equal(t, tc.code, code, "%v: %s", tc.args, errOut)
		if tc.code == exitOK {
			require.Contains(t, out, "runnel queue push <queue>", tc.args)
		} else {
			require.Contains(t, strings.ToLower(errOut), "usage", tc.args)
		}
	}
	code, _, errOut := run(s, "queue", "push", "q1", "-f", "-", "--namespace", "a")
	require.Equal(t, exitUsage, code)
	require.Contains(t, errOut, "no coordinator: give --coordinator URL")
}

// failItems pushes lines and ends every item failed but the first.
func failItems(t *testing.T, e *realEnv, lines string) {
	t.Helper()
	code, _, errOut := e.push(lines)
	require.Equal(t, exitOK, code, errOut)
	first := true
	e.dispatch(func(json.RawMessage) (queue.Outcome, string) {
		if first {
			first = false
			return queue.OutcomeSucceeded, ""
		}
		return queue.OutcomeFailed, "it broke"
	})
}

func TestStatsListRequeueDrop(t *testing.T) {
	e := newRealEnv(t)
	failItems(t, e, "{\"n\":1}\n{\"n\":2}\n")
	code, _, errOut := e.push("{\"n\":3}\n")
	require.Equal(t, exitOK, code, errOut)
	cmd := func(args ...string) (int, string, string) {
		return run(e.sys(""), append(append([]string{"queue"}, args...), e.conn()...)...)
	}

	code, out, errOut := cmd("stats", "q1")
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "waiting   1\nretrying  0\nrunning   0\ndone      1\nfailed    1\ndropped   0\noldest waiting  0s\n", out)

	failed := e.items(queue.StateFailed)
	require.Len(t, failed, 1)
	id, key := failed[0].Item.ID, failed[0].Item.Key
	code, out, errOut = cmd("list", "q1", "--state", "failed")
	require.Equal(t, exitOK, code, errOut)
	require.Regexp(t, regexp.MustCompile(`^ID\s+KEY\s+STATE\s+TRIES\s+MESSAGE\n`+id+`\s+`+key+`\s+failed\s+1\s+it broke\n$`), out)

	code, out, errOut = cmd("list", "q1", "--state", "done", "--limit", "5")
	require.Equal(t, exitOK, code, errOut)
	require.Len(t, strings.Split(strings.TrimSpace(out), "\n"), 2)

	code, out, errOut = cmd("requeue", "q1", id)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "requeued 1\n", out)
	require.Len(t, e.items(queue.StateWaiting), 2)

	// A repeat whose wish is met is no refusal; an item that never
	// failed cannot be requeued; an unknown id is no item.
	never := queue.ItemID(sha(`{"n":3}`))
	unknown := queue.ItemID("nobody")
	code, out, errOut = cmd("requeue", "q1", id, never, unknown, "nonsense")
	require.Equal(t, exitFailed, code)
	require.Equal(t, "requeued 1\n", out)
	require.Equal(t, never+": cannot requeue in its current state\n"+unknown+": no such item\n"+
		"nonsense: not an item id; ids are shown by: runnel queue list q1 --state failed (or use --all-failed)\n", errOut)

	code, out, errOut = cmd("drop", "q1", id)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "dropped 1\n", out)
	require.Len(t, e.items(queue.StateDropped), 1)

	code, out, errOut = cmd("drop", "q1", unknown)
	require.Equal(t, exitFailed, code)
	require.Equal(t, "dropped 0\n", out)
	require.Equal(t, unknown+": no such item\n", errOut)
}

func TestRequeueAllFailed(t *testing.T) {
	e := newRealEnv(t)
	failItems(t, e, "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n{\"n\":4}\n")
	require.Len(t, e.items(queue.StateFailed), 3)
	code, out, errOut := run(e.sys(""), append([]string{"queue", "requeue", "q1", "--all-failed"}, e.conn()...)...)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "requeued 3\n", out)
	require.Empty(t, e.items(queue.StateFailed))
	require.Len(t, e.items(queue.StateWaiting), 3)
}

// A conflict is repeated once; a busy answer is waited out, for up to two
// minutes.
func TestRequeueRetries(t *testing.T) {
	conflict := queue.ItemID("conflict")
	once := queue.ItemID("conflict-once")
	busy := queue.ItemID("busy")
	stuck := queue.ItemID("stuck")
	seen := map[string]int{}
	f := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path[strings.Index(r.URL.Path, "/items/"):], "/items/"), "/requeue")
		seen[id]++
		switch {
		case id == conflict || (id == once && seen[id] == 1):
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"changed","reason":"conflict"}`))
		case id == stuck || (id == busy && seen[id] <= 2):
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	clk := newFakeClock()
	s := testSys(clk, "", map[string]string{envQueueToken: testToken})
	code, out, errOut := run(s, append([]string{"queue", "requeue", "q1", conflict, once, busy, stuck}, f.conn()...)...)
	require.Equal(t, exitFailed, code)
	require.Equal(t, "requeued 2\n", out)
	require.Equal(t, conflict+": it changed meanwhile, twice; try again\n"+
		stuck+": busy for 2m0s (an item whose old record is being cleaned up answers busy for a while); try again later\n", errOut)
	require.Equal(t, map[string]int{conflict: 2, once: 2, busy: 3, stuck: 5}, seen)
	require.Equal(t, 60*time.Second+120*time.Second, clk.total())
}

func TestCallerRefused(t *testing.T) {
	e := newRealEnv(t)
	cmd := func(env map[string]string, args ...string) (int, string) {
		s := testSys(e.clk, "{}\n", env)
		code, _, errOut := run(s, append(append([]string{"queue"}, args...), e.conn()...)...)
		return code, errOut
	}
	tok := map[string]string{envQueueToken: testToken}

	code, errOut := cmd(map[string]string{envQueueToken: "wrong"}, "stats", "q1")
	require.Equal(t, exitUnreachable, code)
	require.Contains(t, errOut, "did not accept the token")

	code, errOut = cmd(tok, "push", "nope", "-f", "-")
	require.Equal(t, exitUnreachable, code)
	require.Contains(t, errOut, `there is no queue "nope" in the namespace "team-a": check the queue's name and namespace`)

	e.mu.Lock()
	e.authz = func(_, _, _, _ string) error { return queueapi.ErrForbidden }
	e.mu.Unlock()
	code, errOut = cmd(tok, "drop", "q1", queue.ItemID("x"))
	require.Equal(t, exitUnreachable, code)
	require.Contains(t, errOut, names.QueuePusherRole)
	require.Contains(t, errOut, names.QueueAdminRole)

	e.srv.Close()
	code, errOut = cmd(tok, "stats", "q1")
	require.Equal(t, exitUnreachable, code)
	require.Contains(t, errOut, "the coordinator at "+e.srv.URL)
}

// The package never loads a kubeconfig by default rules, never falls back
// to the in-cluster config, and never reads the home directory or the
// environment for a cluster: a guard against future edits.
func TestNoDefaultKubeconfig(t *testing.T) {
	forbidden := []string{
		"NewDefaultClientConfigLoadingRules", "NewDefaultPathOptions", "InClusterConfig", "KUBECONFIG",
		"RecommendedHomeFile", "RecommendedConfigPathEnvVar", "BuildConfigFromFlags", "NewDeferredLoadingClientConfig",
		"NewNonInteractiveDeferredLoadingClientConfig", "UserHomeDir", "GetConfigOrDie", "config.GetConfig",
		"ClusterDefaults", `"HOME"`, "/.kube", ".kube/", "\".kube", `\.kube`, ".kube\\",
	}
	here, err := filepath.Glob("*.go")
	require.NoError(t, err)
	cmd, err := filepath.Glob(filepath.Join("..", "..", "cmd", "runnel", "*.go"))
	require.NoError(t, err)
	require.NotEmpty(t, cmd)
	checked := 0
	for _, f := range append(here, cmd...) {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		require.NoError(t, err)
		for _, word := range forbidden {
			require.NotContains(t, string(b), word, "%s", f)
		}
		checked++
	}
	require.Positive(t, checked)
}
