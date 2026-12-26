package progress

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
)

var sNow = time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

func nodeOf(st v1alpha1.RunStatus, id string) *v1alpha1.NodeStatus {
	for i := range st.Nodes {
		if st.Nodes[i].ID == id {
			return &st.Nodes[i]
		}
	}
	return nil
}

func ptr[T any](v T) *T { return &v }

// exampleRunStatus is the status of a Running run: fetch ->
// route (port eu) -> upper.
func exampleRunStatus() v1alpha1.RunStatus {
	st := v1alpha1.RunStatus{Phase: v1alpha1.RunRunning, Resolved: []v1alpha1.ResolvedNode{
		{ID: "fetch", Outputs: []v1alpha1.ResolvedPort{{Name: "output"}}},
		{ID: "route", Outputs: []v1alpha1.ResolvedPort{{Name: "eu"}, {Name: "us"}, {Name: "error"}},
			Input: &v1alpha1.ResolvedInput{Node: "fetch", Port: "output"}},
		{ID: "upper", Outputs: []v1alpha1.ResolvedPort{{Name: "output"}},
			Input: &v1alpha1.ResolvedInput{Node: "route", Port: "eu"}},
	}}
	for _, n := range st.Resolved {
		st.Nodes = append(st.Nodes, v1alpha1.NodeStatus{ID: n.ID, Phase: v1alpha1.NodeRunning, Attempt: 1})
	}
	return st
}

var checkpointAt = time.Date(2026, 11, 15, 11, 59, 30, 0, time.UTC)

// exampleCoord: fetch released 1000 bytes and sealed, route consumed 600
// and released 250 on eu, trimmed below 128; upper is not held.
func exampleCoord() coordapi.RunStatus {
	return coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"fetch": {Attempt: 1, Connected: true, LastCheckpoint: checkpointAt,
			Ports: []coord.PortStatus{{Name: "output", Durable: 1200, Released: 1000, Sealed: true}}},
		"route": {Attempt: 1, Connected: true, InputPosition: 600,
			Ports: []coord.PortStatus{{Name: "eu", Released: 250, Trimmed: 128}, {Name: "us"}, {Name: "error"}}},
	}}
}

func TestApply(t *testing.T) {
	st := exampleRunStatus()
	got := Apply(st, exampleCoord(), sNow)

	fetch, route, upper := nodeOf(got, "fetch"), nodeOf(got, "route"), nodeOf(got, "upper")
	require.Equal(t, []v1alpha1.PortStatus{{Name: "output", Bytes: 1000, Sealed: true}}, fetch.Ports)
	require.Nil(t, fetch.InputBytes, "an extractor has no input")
	require.Nil(t, fetch.LagBytes)
	require.Equal(t, checkpointAt, fetch.LastCheckpoint.Time)

	require.Equal(t, []v1alpha1.PortStatus{{Name: "eu", Bytes: 250, Trimmed: 128}, {Name: "us"}, {Name: "error"}}, route.Ports)
	require.EqualValues(t, 600, *route.InputBytes)
	require.EqualValues(t, 400, *route.LagBytes)
	require.Nil(t, route.LastCheckpoint, "the zero time is omitted")

	require.Equal(t, v1alpha1.NodeStatus{ID: "upper", Phase: v1alpha1.NodeRunning, Attempt: 1}, *upper,
		"a node the coordinator does not hold keeps its numbers")
	require.Equal(t, sNow, got.ProgressTime.Time)
	require.Nil(t, st.ProgressTime, "the input is not changed")
	require.Nil(t, nodeOf(st, "fetch").Ports)

	// The same numbers later: nothing changes, progressTime included.
	again := Apply(got, exampleCoord(), sNow.Add(time.Minute))
	require.Equal(t, got, again)

	// The zero checkpoint time leaves a recorded one alone; a lag below
	// zero (upstream re-read after a restart) is 0.
	cs := exampleCoord()
	f := cs.Nodes["fetch"]
	f.LastCheckpoint = time.Time{}
	f.Ports[0].Released = 500
	cs.Nodes["fetch"] = f
	later := Apply(got, cs, sNow.Add(time.Minute))
	require.Equal(t, checkpointAt, nodeOf(later, "fetch").LastCheckpoint.Time)
	require.EqualValues(t, 0, *nodeOf(later, "route").LagBytes)
	require.Equal(t, sNow.Add(time.Minute), later.ProgressTime.Time)
}

func TestApplyStoredForm(t *testing.T) {
	// Times are stored to the second; what Apply computes must equal
	// what reads back, or every read would write.
	cs := exampleCoord()
	f := cs.Nodes["fetch"]
	f.LastCheckpoint = checkpointAt.Add(300 * time.Millisecond)
	cs.Nodes["fetch"] = f
	got := Apply(exampleRunStatus(), cs, sNow.Add(700*time.Millisecond))
	require.Equal(t, checkpointAt, nodeOf(got, "fetch").LastCheckpoint.Time)
	require.Equal(t, sNow, got.ProgressTime.Time)
}

func TestApplyUpstreamUnknown(t *testing.T) {
	// The coordinator holds route but not fetch: inputBytes and lagBytes
	// stay as they were, together.
	st := exampleRunStatus()
	in, lag := int64(10), int64(5)
	route := nodeOf(st, "route")
	route.InputBytes, route.LagBytes = &in, &lag
	cs := exampleCoord()
	delete(cs.Nodes, "fetch")
	got := nodeOf(Apply(st, cs, sNow), "route")
	require.EqualValues(t, 10, *got.InputBytes)
	require.EqualValues(t, 5, *got.LagBytes)
	require.EqualValues(t, 250, got.Ports[0].Bytes, "its own ports are updated")
}

// parallelProgressStatus: fetch -> embed, embed parallel.
func parallelProgressStatus() v1alpha1.RunStatus {
	st := v1alpha1.RunStatus{Phase: v1alpha1.RunRunning, Resolved: []v1alpha1.ResolvedNode{
		{ID: "fetch", Outputs: []v1alpha1.ResolvedPort{{Name: "output"}}},
		{ID: "embed", Outputs: []v1alpha1.ResolvedPort{{Name: "output"}},
			Input:    &v1alpha1.ResolvedInput{Node: "fetch", Port: "output"},
			Parallel: &v1alpha1.ResolvedParallel{MaxReplicas: 4, BatchBytes: 1024, ScaleAtBacklog: 16384, DrainSeconds: 30}},
	}}
	st.Nodes = []v1alpha1.NodeStatus{
		{ID: "fetch", Phase: v1alpha1.NodeRunning, Attempt: 1},
		{ID: "embed", Phase: v1alpha1.NodeRunning, Replicas: ptr(int32(1)),
			Slots: []v1alpha1.SlotStatus{{Slot: 0, Attempt: 1, Phase: v1alpha1.NodeRunning}}},
	}
	return st
}

func parallelProgressCoord() coordapi.RunStatus {
	return coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"fetch": {Attempt: 1, Connected: true, Ports: []coord.PortStatus{{Name: "output", Released: 1000}}},
		"embed": {Attempt: 1, Connected: true, InputPosition: 600,
			Ports: []coord.PortStatus{{Name: "output", Released: 300}},
			Parallel: &coord.ParallelStatus{Backlog: 400, Committed: 5, Running: 2, OldestRunningSeconds: 42,
				Worst: &coord.BatchFailure{InputOffset: 512, Failures: 2, Message: "exit 1: boom"},
				Busy:  []int{0}, Connected: []int{0}}},
	}}
}

func TestApplyParallel(t *testing.T) {
	got := Apply(parallelProgressStatus(), parallelProgressCoord(), sNow)
	embed := nodeOf(got, "embed")
	require.EqualValues(t, 400, *embed.BacklogBytes)
	require.Equal(t, &v1alpha1.BatchCounts{Committed: 5, Running: 2, OldestRunningSeconds: 42}, embed.Batches)
	require.Equal(t, &v1alpha1.FailedBatch{InputOffset: 512, Failures: 2, Message: "exit 1: boom"}, embed.FailedBatch)
	require.EqualValues(t, 600, *embed.InputBytes, "the consumer position")
	require.EqualValues(t, 400, *embed.LagBytes)
	require.Equal(t, []v1alpha1.PortStatus{{Name: "output", Bytes: 300}}, embed.Ports)
	require.Equal(t, ptr(int32(1)), embed.Replicas, "the desired count is not a reading")
	require.Equal(t, sNow, got.ProgressTime.Time)
	require.Nil(t, nodeOf(got, "fetch").Batches, "a node that is not parallel has no batches")

	// The same reading: nothing changes.
	require.Equal(t, got, Apply(got, parallelProgressCoord(), sNow.Add(time.Minute)))

	// The worst batch committed after all: no failed batch while the node
	// runs.
	cs := parallelProgressCoord()
	e := cs.Nodes["embed"]
	e.Parallel = &coord.ParallelStatus{Committed: 9}
	cs.Nodes["embed"] = e
	later := Apply(got, cs, sNow.Add(time.Minute))
	require.Nil(t, nodeOf(later, "embed").FailedBatch)
	require.EqualValues(t, 0, *nodeOf(later, "embed").BacklogBytes)

	// A reading without the node changes nothing.
	delete(cs.Nodes, "embed")
	require.Equal(t, got.Nodes, Apply(got, cs, sNow.Add(time.Hour)).Nodes)
}
