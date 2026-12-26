package coord

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

func writeFile(t *testing.T, path, content string, mtime time.Time) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	require.NoError(t, os.Chtimes(path, mtime, mtime))
}

func TestFileAuth(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "tokens.json")
	t0 := time.Unix(1_000_000, 0)
	writeFile(t, path, `{"tok-a":{"namespace":"ns","runUID":"r1","node":"src","attempt":2}}`, t0)
	a := NewFileAuth(path)

	id, err := a.Authenticate(ctx, "tok-a")
	require.NoError(t, err)
	require.Equal(t, Identity{Namespace: "ns", RunUID: "r1", Node: "src", Attempt: 2, Slot: -1}, id)
	_, err = a.Authenticate(ctx, "tok-b")
	require.Error(t, err)
	_, err = a.Authenticate(ctx, "")
	require.Error(t, err)

	writeFile(t, path, `{"tok-b":{"namespace":"ns","runUID":"r1","node":"sink","attempt":1}}`, t0.Add(time.Second))
	id, err = a.Authenticate(ctx, "tok-b")
	require.NoError(t, err)
	require.Equal(t, "sink", id.Node)
	_, err = a.Authenticate(ctx, "tok-a")
	require.Error(t, err, "re-read drops old tokens")

	writeFile(t, path, `not json`, t0.Add(2*time.Second))
	_, err = a.Authenticate(ctx, "tok-b")
	require.Error(t, err)
}

func TestFileTopology(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "ns", "r1.json"), `{
		"namespace": "ns", "runUID": "r1",
		"nodes": [
			{"id": "src", "outputs": ["a", "b"]},
			{"id": "mid", "mode": "checkpoint", "outputs": ["output"], "input": {"node": "src", "port": "a", "lagLimit": 5}},
			{"id": "sink", "mode": "atomic", "input": {"node": "src", "port": "b"}}
		]}`, time.Now())
	topo := NewFileTopology(dir)

	rt, err := topo.Get(ctx, "ns", "r1")
	require.NoError(t, err)
	five := uint64(5)
	require.Equal(t, RunTopology{Namespace: "ns", RunUID: "r1", Run: "r1", Nodes: []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"a", "b"}},
		{ID: "mid", Mode: stream.ModeCheckpoint, Outputs: []string{"output"}, Input: &EdgeRef{Node: "src", Port: "a", LagLimit: &five}},
		{ID: "sink", Mode: stream.ModeAtomic, Input: &EdgeRef{Node: "src", Port: "b"}},
	}}, rt)

	_, err = topo.Get(ctx, "ns", "missing")
	require.Error(t, err)

	writeFile(t, filepath.Join(dir, "ns", "bad.json"), `{"namespace":"ns","runUID":"bad","nodes":[{"id":"x","mode":"eventual"}]}`, time.Now())
	_, err = topo.Get(ctx, "ns", "bad")
	require.ErrorContains(t, err, "mode")

	writeFile(t, filepath.Join(dir, "ns", "other.json"), `{"namespace":"ns","runUID":"r1","nodes":[]}`, time.Now())
	_, err = topo.Get(ctx, "ns", "other")
	require.Error(t, err, "content must name the requested run")

	writeFile(t, filepath.Join(dir, "secret.json"), `{"namespace":"..","runUID":"secret","nodes":[]}`, time.Now())
	for _, c := range []struct{ ns, run string }{
		{"..", "secret"}, {"ns/..", "secret"}, {"ns", "../secret"}, {"ns", "a/b"}, {`ns\x`, "r1"}, {"", "r1"}, {"ns", ""},
	} {
		_, err := topo.Get(ctx, c.ns, c.run)
		require.Error(t, err, "%q/%q", c.ns, c.run)
	}
}

// TestFileTopologyRunAndPipeline: the optional "run" and "pipeline"
// members name the Run and its pipeline; without them the run is named by
// its UID and the pipeline is empty.
func TestFileTopologyRunAndPipeline(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "ns", "u1.json"),
		`{"namespace":"ns","runUID":"u1","run":"nightly-7","pipeline":"ingest","nodes":[{"id":"src","outputs":["output"]}]}`, time.Now())
	writeFile(t, filepath.Join(dir, "ns", "u2.json"),
		`{"namespace":"ns","runUID":"u2","nodes":[{"id":"src","outputs":["output"]}]}`, time.Now())
	topo := NewFileTopology(dir)
	rt, err := topo.Get(context.Background(), "ns", "u1")
	require.NoError(t, err)
	require.Equal(t, "nightly-7", rt.Run)
	require.Equal(t, "ingest", rt.Pipeline)
	rt, err = topo.Get(context.Background(), "ns", "u2")
	require.NoError(t, err)
	require.Equal(t, "u2", rt.Run)
	require.Empty(t, rt.Pipeline)
}

// TestFileAuthSlot: an identity may carry a replica slot; without one the
// slot is -1.
func TestFileAuthSlot(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "tokens.json")
	writeFile(t, path, `{
		"tok-r":{"namespace":"ns","runUID":"r1","node":"embed","attempt":1,"slot":3},
		"tok-0":{"namespace":"ns","runUID":"r1","node":"embed","attempt":2,"slot":0},
		"tok-n":{"namespace":"ns","runUID":"r1","node":"src","attempt":1}
	}`, time.Unix(1_000_000, 0))
	a := NewFileAuth(path)
	for tok, want := range map[string]Identity{
		"tok-r": {Namespace: "ns", RunUID: "r1", Node: "embed", Attempt: 1, Slot: 3},
		"tok-0": {Namespace: "ns", RunUID: "r1", Node: "embed", Attempt: 2, Slot: 0},
		"tok-n": {Namespace: "ns", RunUID: "r1", Node: "src", Attempt: 1, Slot: -1},
	} {
		id, err := a.Authenticate(ctx, tok)
		require.NoError(t, err, tok)
		require.Equal(t, want, id, tok)
	}
}

// TestFileTopologyParallel: a node may carry a "parallel" object; it has no
// mode of its own.
func TestFileTopologyParallel(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "ns", "r1.json"), `{
		"namespace": "ns", "runUID": "r1",
		"nodes": [
			{"id": "src", "outputs": ["output"]},
			{"id": "embed", "outputs": ["output"], "input": {"node": "src", "port": "output"},
			 "parallel": {"maxReplicas": 4, "batchBytes": 1048576, "process": "worker", "batchTimeout": "90s", "maxFailures": 4}},
			{"id": "tag", "outputs": ["output"], "input": {"node": "embed", "port": "output"},
			 "parallel": {"maxReplicas": 1, "batchBytes": 4096, "process": "batch"}}
		]}`, time.Now())
	topo := NewFileTopology(dir)
	rt, err := topo.Get(ctx, "ns", "r1")
	require.NoError(t, err)
	require.Equal(t, RunTopology{Namespace: "ns", RunUID: "r1", Run: "r1", Nodes: []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}},
		{ID: "embed", Outputs: []string{"output"}, Input: &EdgeRef{Node: "src", Port: "output"},
			Parallel: &ParallelSpec{MaxReplicas: 4, BatchBytes: 1 << 20, Process: "worker", BatchTimeout: 90 * time.Second, MaxFailures: 4}},
		{ID: "tag", Outputs: []string{"output"}, Input: &EdgeRef{Node: "embed", Port: "output"},
			Parallel: &ParallelSpec{MaxReplicas: 1, BatchBytes: 4096, Process: "batch"}},
	}}, rt)

	for name, node := range map[string]string{
		"mode":     `{"id":"x","mode":"replay","parallel":{"maxReplicas":2,"batchBytes":4096,"process":"batch"}}`,
		"duration": `{"id":"x","parallel":{"maxReplicas":2,"batchBytes":4096,"process":"batch","batchTimeout":"soon"}}`,
	} {
		writeFile(t, filepath.Join(dir, "ns", "bad-"+name+".json"),
			`{"namespace":"ns","runUID":"bad-`+name+`","nodes":[`+node+`]}`, time.Now())
		_, err := topo.Get(ctx, "ns", "bad-"+name)
		require.ErrorContains(t, err, `"x"`, name)
	}

	// The bounds the resolver enforces; each refusal names its one field.
	for i, c := range []struct{ parallel, field string }{
		{`"maxReplicas":0,"batchBytes":4096,"process":"batch"`, "maxReplicas"},
		{`"maxReplicas":65,"batchBytes":4096,"process":"batch"`, "maxReplicas"},
		{`"maxReplicas":2,"batchBytes":4095,"process":"batch"`, "batchBytes"},
		{`"maxReplicas":2,"batchBytes":67108865,"process":"batch"`, "batchBytes"},
		{`"maxReplicas":2,"batchBytes":4096,"process":""`, "process"},
		{`"maxReplicas":2,"batchBytes":4096,"process":"stream"`, "process"},
		{`"maxReplicas":2,"batchBytes":4096,"process":"batch","batchTimeout":"-1s"`, "batchTimeout"},
		{`"maxReplicas":2,"batchBytes":4096,"process":"batch","batchTimeout":"24h0m1s"`, "batchTimeout"},
		{`"maxReplicas":2,"batchBytes":4096,"process":"batch","maxFailures":-1`, "maxFailures"},
	} {
		run := "bound-" + strconv.Itoa(i)
		writeFile(t, filepath.Join(dir, "ns", run+".json"),
			`{"namespace":"ns","runUID":"`+run+`","nodes":[{"id":"x","parallel":{`+c.parallel+`}}]}`, time.Now())
		_, err := topo.Get(ctx, "ns", run)
		require.ErrorContains(t, err, `"x"`, c.parallel)
		require.ErrorContains(t, err, c.field, c.parallel)
		for _, other := range []string{"maxReplicas", "batchBytes", "process", "batchTimeout", "maxFailures"} {
			if other != c.field {
				require.NotContains(t, err.Error(), other, c.parallel)
			}
		}
	}
	for i, parallel := range []string{
		`"maxReplicas":1,"batchBytes":4096,"process":"batch","batchTimeout":"0s","maxFailures":0`,
		`"maxReplicas":64,"batchBytes":67108864,"process":"worker","batchTimeout":"24h"`,
	} {
		run := "edge-" + strconv.Itoa(i)
		writeFile(t, filepath.Join(dir, "ns", run+".json"),
			`{"namespace":"ns","runUID":"`+run+`","nodes":[{"id":"x","parallel":{`+parallel+`}}]}`, time.Now())
		_, err := topo.Get(ctx, "ns", run)
		require.NoError(t, err, parallel)
	}
}

// TestParallelNodeIsServed replaces the interim TestParallelNodeNotServedYet:
// a run with a parallel node loads; its replica is answered as a replica and
// its upstream as an ordinary node. A parallel node without an input, or
// with a mode, does not load.
func TestParallelNodeIsServed(t *testing.T) {
	par := &ParallelSpec{MaxReplicas: 2, BatchBytes: 4096, Process: "batch"}
	e := newTestEnv(t, []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}},
		{ID: "embed", Outputs: []string{"output"}, Input: &EdgeRef{Node: "src", Port: "output"}, Parallel: par},
	})
	c := dial(t, e.addr)
	ack := c.hello(token("src", 1), false)
	require.Nil(t, ack.Parallel)
	require.Equal(t, string(stream.ModeReplay), ack.Mode)
	r := dial(t, e.addr)
	r.send(&wire.Hello{Token: token("embed", 1) + "#0"})
	ack, ok := r.recv().(*wire.HelloAck)
	require.True(t, ok)
	require.Equal(t, &wire.ParallelAck{Process: "batch"}, ack.Parallel)
	require.Equal(t, []wire.PortState{{Name: "output", ID: 1}}, ack.Outputs)

	for i, nodes := range [][]NodeSpec{
		{{ID: "embed", Outputs: []string{"output"}, Parallel: par}},
		{{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}},
			{ID: "embed", Mode: stream.ModeReplay, Outputs: []string{"output"}, Input: &EdgeRef{Node: "src", Port: "output"}, Parallel: par}},
	} {
		_, err := newRun(e.srv, RunTopology{Namespace: testNS, RunUID: testRun, Nodes: nodes})
		require.Error(t, err, i)
	}
}

// TestParallelNodeWithoutOutputsRefused: a parallel node with no output
// port does not load (its uncommitted batches would count as released
// after a load). Only the file topology can describe one.
func TestParallelNodeWithoutOutputsRefused(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	_, err := newRun(e.srv, RunTopology{Namespace: testNS, RunUID: testRun, Nodes: []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}},
		{ID: "embed", Input: &EdgeRef{Node: "src", Port: "output"},
			Parallel: &ParallelSpec{MaxReplicas: 2, BatchBytes: 4096, Process: "batch"}},
	}})
	require.ErrorContains(t, err, `node "embed": a parallel node needs at least one output`)
}

func TestValidIdentitySlot(t *testing.T) {
	id := Identity{Namespace: "ns", RunUID: "r1", Node: "n", Attempt: 1}
	for _, slot := range []int{-1, 0, 5} {
		id.Slot = slot
		require.True(t, ValidIdentity(id), "slot %d", slot)
	}
	id.Slot = -2
	require.False(t, ValidIdentity(id))
}

// The file-backed Runs: a run exists when its topology file does, is
// terminal when the file says "ended", and has the file's "deleteAfter";
// a file that cannot be parsed is an error, not an absent Run.
func TestFileRuns(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	runs := NewFileRuns(dir)
	got, err := runs.ByUID(ctx, testNS, testRun)
	require.NoError(t, err)
	require.Equal(t, RunInfo{}, got, "no file: no Run")

	path := filepath.Join(dir, testNS, testRun+".json")
	writeFile(t, path, `{"namespace": "ns", "runUID": "r1", "nodes": []}`, time.Now())
	got, err = runs.ByUID(ctx, testNS, testRun)
	require.NoError(t, err)
	require.Equal(t, RunInfo{Exists: true}, got)

	writeFile(t, path, `{"namespace": "ns", "runUID": "r1", "ended": true, "deleteAfter": "2026-11-27T09:30:00Z", "nodes": []}`, time.Now())
	got, err = runs.ByUID(ctx, testNS, testRun)
	require.NoError(t, err)
	require.True(t, got.Exists && got.Terminal)
	require.True(t, got.DeleteAfter.Equal(time.Date(2026, 11, 27, 9, 30, 0, 0, time.UTC)))

	writeFile(t, path, `{"namespace": "ns", "runUID": "r1", "ended": tru`, time.Now())
	_, err = runs.ByUID(ctx, testNS, testRun)
	require.Error(t, err)
	_, err = runs.ByUID(ctx, "..", testRun)
	require.Error(t, err)
}
