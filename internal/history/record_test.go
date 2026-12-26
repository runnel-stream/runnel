package history

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/api/v1alpha1"
)

// TestRecordJSONShape holds the JSON names of a record, which the
// coordinator, the compaction and the query sidecar read.
func TestRecordJSONShape(t *testing.T) {
	at := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	i64, i32 := int64(5), int32(2)
	r := Record{
		V: 1, UID: "u", Name: "n", Namespace: "ns", Project: "p", Environment: "e", Pipeline: "pl",
		PipelineGeneration: 3, Phase: "running", Message: "m", Summary: "s",
		Params: json.RawMessage(`{"a":1}`), Labels: map[string]string{"k": "v"},
		PipelineSpec: &v1alpha1.PipelineSpec{}, Resolved: []v1alpha1.ResolvedNode{{ID: "a", Image: "i"}},
		StartedBy: StartedBy{Via: "queue", Queue: "q", Item: "it", ParentRun: "pr"},
		RerunOf:   "r0", StartNode: "a", CreatedAt: &at, StartedAt: &at, EndedAt: &at, RecordedAt: at,
		FailureClass: "oom", FailedNode: "a", Final: true, Full: true,
		Nodes: []NodeRecord{{ID: "a", Phase: "failed", Attempt: 2, Restarts: 1,
			LastFailure: &v1alpha1.NodeFailure{Attempt: 2, Reason: "OOMKilled"},
			InputBytes:  &i64, LagBytes: &i64, Ports: []PortRecord{{Name: "out", Bytes: 9, Sealed: true}},
			Batches: &v1alpha1.BatchCounts{Committed: 1}, Replicas: &i32, Metrics: map[string]float64{"rows": 3},
			StartedAt: &at, EndedAt: &at}},
	}
	b, err := json.Marshal(r)
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(b, &m))
	keys := func(m map[string]any) []string {
		var out []string
		for k := range m {
			out = append(out, k)
		}
		return out
	}
	require.ElementsMatch(t, []string{"v", "uid", "name", "namespace", "project", "environment", "pipeline",
		"pipelineGeneration", "phase", "message", "summary", "params", "labels", "pipelineSpec", "resolved",
		"startedBy", "rerunOf", "startNode", "createdAt", "startedAt", "endedAt", "recordedAt",
		"failureClass", "failedNode", "nodes", "final", "full"}, keys(m))
	require.ElementsMatch(t, []string{"via", "queue", "item", "parentRun"}, keys(m["startedBy"].(map[string]any)))
	node := m["nodes"].([]any)[0].(map[string]any)
	require.ElementsMatch(t, []string{"id", "phase", "attempt", "restarts", "lastFailure", "inputBytes", "lagBytes",
		"ports", "batches", "replicas", "metrics", "startedAt", "endedAt"}, keys(node))
	require.ElementsMatch(t, []string{"name", "bytes", "sealed"}, keys(node["ports"].([]any)[0].(map[string]any)))

	var back Record
	require.NoError(t, json.Unmarshal(b, &back))
	require.Equal(t, r, back)

	// An empty record keeps v and recordedAt only (and phase, final, full
	// written as they are).
	b, err = json.Marshal(Record{V: 1, RecordedAt: at})
	require.NoError(t, err)
	require.JSONEq(t, `{"v":1,"uid":"","name":"","namespace":"","pipeline":"","phase":"","startedBy":{"via":""},
		"recordedAt":"2026-12-10T08:00:00Z","final":false,"full":false}`, string(b))
}

func TestSideRecordsJSON(t *testing.T) {
	at := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	b, err := json.Marshal(LogLine{Seq: 1, TS: at, Node: "a", Attempt: 2, Slot: "0", Level: "info", Msg: "hi"})
	require.NoError(t, err)
	require.JSONEq(t, `{"seq":1,"ts":"2026-12-10T08:00:00Z","node":"a","attempt":2,"slot":"0","level":"info","msg":"hi"}`, string(b))
	b, err = json.Marshal(Sample{Seq: 1, TS: at, MemCurrent: 1, MemPeak: 2, MemLimit: 3, CPUSeconds: 1.5, OOM: true})
	require.NoError(t, err)
	require.JSONEq(t, `{"seq":1,"ts":"2026-12-10T08:00:00Z","memCurrent":1,"memPeak":2,"memLimit":3,"cpuSeconds":1.5,"oom":true}`, string(b))
	b, err = json.Marshal(Mint{TS: at, Namespace: "ns", Run: "r", Node: "a", Credential: "c", Kind: "gcp", Expiry: &at, Outcome: "ok"})
	require.NoError(t, err)
	require.JSONEq(t, `{"ts":"2026-12-10T08:00:00Z","namespace":"ns","run":"r","node":"a","credential":"c","kind":"gcp",
		"expiry":"2026-12-10T08:00:00Z","outcome":"ok"}`, string(b))
}
