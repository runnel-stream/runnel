package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/restart"
	"runnel.stream/runnel/internal/shim"
)

// TestClassifyReplicaExit: the operator's rules for a replica's end.
func TestClassifyReplicaExit(t *testing.T) {
	code := func(c int) *os.ProcessState { return exited(t, 0, "sh", "-c", "exit "+strconv.Itoa(c)) }
	sigkilled := exited(t, syscall.SIGKILL, "sleep", "60")

	require.Equal(t, replicaNext, classifyReplicaExit(true, sigkilled), "a deleted pod")
	require.Equal(t, replicaReport, classifyReplicaExit(false, sigkilled), "SIGKILL from elsewhere")
	require.Equal(t, replicaReport, classifyReplicaExit(true, code(1)), "failed before the kill landed")
	require.Equal(t, replicaFinished, classifyReplicaExit(false, code(0)))
	require.Equal(t, replicaFinished, classifyReplicaExit(true, code(0)))
	require.Equal(t, replicaEnded, classifyReplicaExit(false, code(shim.ExitTerminated)))
	require.Equal(t, replicaEnded, classifyReplicaExit(false, code(shim.ExitSuperseded)))
	require.Equal(t, replicaNext, classifyReplicaExit(false, code(shim.ExitReplace)))
	require.Equal(t, replicaStartFailed, classifyReplicaExit(false, code(shim.ExitStartFailed)))
	require.Equal(t, replicaReport, classifyReplicaExit(false, code(shim.ExitFatal)))
	require.Equal(t, replicaReport, classifyReplicaExit(false, code(3)))
}

// TestParallelFilesReadBack: the topology and auth files the harness writes
// for a parallel node read back through the coordinator's file-backed
// implementations; an ordinary node's auth entry has no slot.
func TestParallelFilesReadBack(t *testing.T) {
	dir := t.TempDir()
	c := &Cluster{t: t, dir: dir, auth: filepath.Join(dir, "auth.json"), topo: dir, tokens: map[string]identity{}}
	spec := coord.ParallelSpec{MaxReplicas: 4, BatchBytes: 256 << 10, Process: names.ProcessWorker, BatchTimeout: 2 * time.Second}
	topo := coord.RunTopology{Namespace: Namespace, RunUID: "u", Run: "nightly", Pipeline: "ingest", Nodes: []coord.NodeSpec{
		{ID: "gen", Mode: "replay", Outputs: []string{"output"}},
		{ID: "par", Outputs: []string{"output"}, Input: &coord.EdgeRef{Node: "gen", Port: "output"}, Parallel: &spec},
		{ID: "plain", Outputs: []string{"output"}, Input: &coord.EdgeRef{Node: "par", Port: "output"},
			Parallel: &coord.ParallelSpec{MaxReplicas: 1, BatchBytes: 4 << 10, Process: names.ProcessBatch}},
	}}
	require.NoError(t, c.writeTopology(topo))
	got, err := coord.NewFileTopology(dir).Get(context.Background(), Namespace, "u")
	require.NoError(t, err)
	require.Equal(t, topo, got)

	require.NoError(t, os.MkdirAll(filepath.Join(dir, "runs", "u"), 0o700))
	two := 2
	replica, err := c.issueToken(identity{Namespace: Namespace, RunUID: "u", Node: "par", Attempt: 3, Slot: &two})
	require.NoError(t, err)
	ordinary, err := c.issueToken(identity{Namespace: Namespace, RunUID: "u", Node: "gen", Attempt: 1})
	require.NoError(t, err)
	require.NotEqual(t, replica, ordinary)
	auth := coord.NewFileAuth(c.auth)
	for path, want := range map[string]coord.Identity{
		replica:  {Namespace: Namespace, RunUID: "u", Node: "par", Attempt: 3, Slot: 2},
		ordinary: {Namespace: Namespace, RunUID: "u", Node: "gen", Attempt: 1, Slot: -1},
	} {
		tok, err := os.ReadFile(path)
		require.NoError(t, err)
		id, err := auth.Authenticate(context.Background(), string(tok))
		require.NoError(t, err)
		require.Equal(t, want, id)
	}
	data, err := os.ReadFile(c.auth)
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(string(data), `"slot"`), "only the replica's entry has a slot: %s", data)
}

// TestPollerFailsOnTheWorstBatch: the run fails once the worst batch of a
// parallel node has failed more often than MaxRestarts; the message names
// the batch's input offset and quotes its last error.
func TestPollerFailsOnTheWorstBatch(t *testing.T) {
	ps := func(failures int) coord.NodeStatus {
		return coord.NodeStatus{Parallel: &coord.ParallelStatus{Committed: 7,
			Worst: &coord.BatchFailure{InputOffset: 262144, Failures: failures, Message: "exit 1: poison"}}}
	}
	c := &Cluster{t: t, maxRestarts: 3, coords: []*coordinator{{debug: statusServer(t, ps(2), ps(3), ps(3), ps(4))}},
		http: &http.Client{Timeout: time.Second}}
	r := &Run{c: c, uid: "u", done: make(chan struct{}), stop: make(chan struct{}), nodes: map[string]*node{}}
	n := &node{spec: Node{ID: "par", Parallel: &coord.ParallelSpec{MaxReplicas: 2}}, tracker: restart.NewTracker(3)}
	r.nodes["par"] = n
	r.wg.Add(1)
	go r.pollParallel(n)
	select {
	case <-r.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the run did not fail")
	}
	r.wg.Wait()
	require.EqualError(t, r.err, `node par: the batch at input offset 262144 failed 4 times, more than 3; last error: "exit 1: poison"`)
	require.EqualValues(t, 7, n.committed)
}

// TestPollerEndsTheNodeWhenDone: the node is done once the coordinator says
// so and every slot has ended, in either order.
func TestPollerEndsTheNodeWhenDone(t *testing.T) {
	done := coord.NodeStatus{Done: true, Parallel: &coord.ParallelStatus{Committed: 3}}
	c := &Cluster{t: t, maxRestarts: 3, coords: []*coordinator{{debug: statusServer(t, coord.NodeStatus{Parallel: &coord.ParallelStatus{}}, done)}},
		http: &http.Client{Timeout: time.Second}}
	r := &Run{c: c, uid: "u", done: make(chan struct{}), stop: make(chan struct{}), nodes: map[string]*node{}}
	s := &slot{active: true}
	n := &node{spec: Node{ID: "par", Parallel: &coord.ParallelSpec{MaxReplicas: 1}}, slots: []*slot{s}}
	r.nodes["par"] = n
	r.wg.Add(1)
	go r.pollParallel(n)
	require.Eventually(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return n.coordDone
	}, 10*time.Second, 10*time.Millisecond)
	r.mu.Lock()
	require.NotEqual(t, stateDone, n.state, "a slot still runs")
	s.active = false
	r.checkParallelDoneLocked(n)
	require.Equal(t, stateDone, n.state)
	require.True(t, r.finished)
	r.mu.Unlock()
	r.wg.Wait()
	require.NoError(t, r.err)
}

// TestPollerBoundsTheFinish: once the coordinator has reported the node
// done, a slot that does not end within the bound fails the run, named.
func TestPollerBoundsTheFinish(t *testing.T) {
	done := coord.NodeStatus{Done: true, Parallel: &coord.ParallelStatus{Committed: 3}}
	c := &Cluster{t: t, maxRestarts: 3, coords: []*coordinator{{debug: statusServer(t, done)}},
		http: &http.Client{Timeout: time.Second}}
	r := &Run{c: c, uid: "u", done: make(chan struct{}), stop: make(chan struct{}), nodes: map[string]*node{},
		finishWithin: 200 * time.Millisecond}
	n := &node{spec: Node{ID: "par", Parallel: &coord.ParallelSpec{MaxReplicas: 2}},
		slots: []*slot{{index: 0, attempts: 1}, {index: 1, attempts: 2, active: true}}}
	r.nodes["par"] = n
	r.wg.Add(1)
	go r.pollParallel(n)
	select {
	case <-r.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the run did not fail")
	}
	r.wg.Wait()
	require.EqualError(t, r.err, "node par: the coordinator reported it done, but slots r1 (attempt 2) did not end within 200ms")
}

// TestReportReplicaFailure: a coordinator that does not own the run
// (redirect), a 503 and a 409 are retried until the owner answers; a 400 is
// not retried.
func TestReportReplicaFailure(t *testing.T) {
	redirect := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://127.0.0.1:1"+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	}
	var (
		mu    sync.Mutex
		codes = []int{http.StatusServiceUnavailable, http.StatusConflict, http.StatusOK}
		got   []string
	)
	owner := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, "Bearer tok", r.Header.Get("Authorization"))
		got = append(got, r.URL.Path+" "+string(bytes.TrimSpace(body)))
		code := codes[0]
		codes = codes[1:]
		if code != http.StatusOK {
			http.Error(w, "not now", code)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]bool{"charged": true})
	}
	c := &Cluster{t: t, apiToken: "tok", coords: apiCoordinators(t, redirect, nil, owner)}
	r := &Run{c: c, uid: "u", stop: make(chan struct{})}
	charged, err := r.reportReplicaFailure("par", 1, 2, 3, "exit status 3", false)
	require.NoError(t, err)
	require.True(t, charged)
	require.Len(t, got, 3)
	require.Equal(t, `/v1/namespaces/e2e/runs/u/nodes/par/replica-failures {"slot":1,"attempt":2,"exitCode":3,"message":"exit status 3"}`, got[2])

	bad := func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "slot out of range", http.StatusBadRequest)
	}
	c = &Cluster{t: t, apiToken: "tok", coords: apiCoordinators(t, bad)}
	r = &Run{c: c, uid: "u", stop: make(chan struct{})}
	_, err = r.reportReplicaFailure("par", 9, 1, 3, "x", false)
	require.ErrorContains(t, err, "400")
}

// apiCoordinators returns coordinators whose API addresses serve the given
// handlers; a nil handler is a coordinator that does not run.
func apiCoordinators(t *testing.T, handlers ...http.HandlerFunc) []*coordinator {
	var out []*coordinator
	for i, h := range handlers {
		co := &coordinator{id: "c" + strconv.Itoa(i), api: freeAddr(t)}
		if h != nil {
			srv := httptest.NewServer(h)
			t.Cleanup(srv.Close)
			co.api, co.proc = strings.TrimPrefix(srv.URL, "http://"), &process{}
		}
		out = append(out, co)
	}
	return out
}

// TestParallelRun: a parallel node run by two replicas copies its input in
// order; a killed replica is replaced by its slot's next attempt; the batch
// objects hold a commit marker for every cut.
func TestParallelRun(t *testing.T) {
	c := Start(t, Options{})
	const size = 4 << 20
	r := c.Run([]Node{
		{ID: "gen", Cmd: []string{c.Prog("gen"), "-bytes", strconv.Itoa(size), "-seed", "5", "-rate", strconv.Itoa(size / 4)}},
		{ID: "par", Cmd: []string{"cat"}, Input: &coord.EdgeRef{Node: "gen", Port: "output"}, Replicas: 2,
			Parallel: &coord.ParallelSpec{MaxReplicas: 3, BatchBytes: 64 << 10, Process: names.ProcessBatch}},
		// Node.Env reaches an ordinary node's process as well.
		{ID: "env", Cmd: []string{"sh", "-c", `printf '%s\n' "$HARNESS_TEST_ENV"`}, Env: []string{"HARNESS_TEST_ENV=from-env"}},
	})
	deadline := time.Now().Add(30 * time.Second)
	for !r.KillReplica("par", 1) {
		require.True(t, time.Now().Before(deadline), "slot 1 never ran")
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, 2, r.AddReplica("par"))
	require.NoError(t, r.Wait(time.Minute))
	require.Equal(t, 4, r.ReplicaStarts("par"))

	want, err := exec.Command(c.Prog("gen"), "-bytes", strconv.Itoa(size), "-seed", "5").Output()
	require.NoError(t, err)
	require.Equal(t, want, r.Stream("par", "output"))
	require.Equal(t, "from-env\n", string(r.Stream("env", "output")))
	require.True(t, r.Sealed("par", "output"))
	for slot := range 3 {
		code, exited := r.ReplicaExit("par", slot)
		require.True(t, exited, "slot %d", slot)
		require.Zero(t, code, "slot %d", slot)
	}

	st, err := batch.Load(context.Background(), c.Store(), r.BatchKey("par"))
	require.NoError(t, err)
	require.NotEmpty(t, st.Cuts)
	for _, cut := range st.Cuts {
		require.True(t, st.Committed[cut.Start], "batch %d", cut.Start)
	}
	keys := c.BatchObjects(r, "par")
	require.NotEmpty(t, keys)
	for _, k := range keys {
		require.True(t, strings.HasPrefix(k, r.BatchesPrefix("par")), k)
	}
}
