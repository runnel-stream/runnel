package history

import (
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/cost"
	"runnel.stream/runnel/internal/objstore"
)

var errBoom = errors.New("boom")

// compactHour is a closed hour of the past, 2026-12-09 07:00 UTC.
var compactHour = time.Date(2026, 12, 9, 7, 0, 0, 0, time.UTC)

func slimRecord(uid string, at time.Time, phase string) Record {
	return Record{V: SchemaVersion, UID: uid, Name: "r-" + uid, Namespace: "ns", Pipeline: "p",
		Phase: phase, StartedBy: StartedBy{Via: "console"}, RecordedAt: at,
		Nodes: []NodeRecord{{ID: "a", Phase: "Running", Attempt: 1}}}
}

func fullRecord(uid string, at time.Time, phase string) Record {
	r := slimRecord(uid, at, phase)
	created := at.Add(-time.Minute)
	r.Project, r.Environment, r.PipelineGeneration = "proj", "dev", 3
	r.Full = true
	r.Params = json.RawMessage(`{"n":1}`)
	r.Labels = map[string]string{"team": "x"}
	r.PipelineSpec = &v1alpha1.PipelineSpec{}
	r.Resolved = []v1alpha1.ResolvedNode{{ID: "a"}}
	r.CreatedAt = &created
	return r
}

func putRecords(t *testing.T, s objstore.Store, recs ...Record) {
	t.Helper()
	w := NewWriter(s, "p", "runnel-coordinator-0")
	for _, r := range recs {
		require.NoError(t, w.PutRun(t.Context(), r))
	}
}

// keysUnder lists the keys under p/history/<sub>.
func keysUnder(t *testing.T, s objstore.Store, sub string) []string {
	t.Helper()
	objs, err := s.List(t.Context(), "p/history/"+sub)
	require.NoError(t, err)
	var out []string
	for _, o := range objs {
		out = append(out, o.Key)
	}
	return out
}

// compactedRuns reads every run row of the Parquet parts of hour, as
// records, ordered by uid then recordedAt.
func compactedRuns(t *testing.T, s objstore.Store, hour time.Time) []Record {
	t.Helper()
	var out []Record
	for _, k := range keysUnder(t, s, "runs/compact/") {
		if !strings.Contains(k, hour.UTC().Format("day=2006-01-02/hour=15-")) {
			continue
		}
		data, _, err := s.Get(t.Context(), k)
		require.NoError(t, err)
		recs, err := ReadRunsParquet(data)
		require.NoError(t, err)
		out = append(out, recs...)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UID != out[j].UID {
			return out[i].UID < out[j].UID
		}
		return out[i].RecordedAt.Before(out[j].RecordedAt)
	})
	return out
}

func TestCompactKeepsNewestAndFull(t *testing.T) {
	m := objstore.NewMem()
	h := compactHour
	putRecords(t, m,
		fullRecord("u-1", h.Add(1*time.Minute), PhasePending),
		slimRecord("u-1", h.Add(2*time.Minute), PhaseRunning),
		fullRecord("u-1", h.Add(3*time.Minute), PhaseRunning), // newest full
		slimRecord("u-1", h.Add(4*time.Minute), PhaseRunning),
		slimRecord("u-1", h.Add(5*time.Minute), PhaseRunning), // newest
		fullRecord("u-2", h.Add(10*time.Minute), PhasePending),
		fullRecord("u-2", h.Add(20*time.Minute), PhaseSucceeded), // newest and full
		slimRecord("u-3", h.Add(59*time.Minute+59*time.Second), PhaseRunning),
		// Outside the hour: kept as JSON.
		slimRecord("u-1", h.Add(-time.Nanosecond), PhaseRunning),
		slimRecord("u-1", h.Add(time.Hour), PhaseRunning),
	)
	require.NoError(t, Compact(t.Context(), m, "p", h.Add(17*time.Minute)))

	got := compactedRuns(t, m, h)
	type row struct {
		uid  string
		at   time.Duration
		full bool
	}
	var rows []row
	for _, r := range got {
		rows = append(rows, row{r.UID, r.RecordedAt.Sub(h), r.Full})
	}
	require.Equal(t, []row{
		{"u-1", 3 * time.Minute, true},
		{"u-1", 5 * time.Minute, false},
		{"u-2", 20 * time.Minute, true},
		{"u-3", 59*time.Minute + 59*time.Second, false},
	}, rows)
	require.Equal(t, []string{"p/history/runs/compact/day=2026-12-09/hour=07-part-0.parquet"}, keysUnder(t, m, "runs/compact/"))
}

func TestCompactDeletesJSONAfterParquet(t *testing.T) {
	m := objstore.NewMem()
	h := compactHour
	before := slimRecord("u-1", h.Add(-time.Minute), PhaseRunning)
	after := slimRecord("u-1", h.Add(time.Hour), PhaseRunning)
	putRecords(t, m, before, fullRecord("u-1", h, PhasePending), slimRecord("u-1", h.Add(time.Minute), PhaseRunning), after)

	// The Parquet must exist before anything is deleted: a failed write
	// leaves every JSON object.
	m.FailNext(objstore.OpPut, 1, errBoom)
	require.ErrorIs(t, Compact(t.Context(), m, "p", h), errBoom)
	require.Len(t, keysUnder(t, m, "runs/day="), 4)
	require.Equal(t, 0, m.Calls(objstore.OpDeleteMany))

	require.NoError(t, Compact(t.Context(), m, "p", h))
	require.Equal(t, []string{RunKey("p", before), RunKey("p", after)}, keysUnder(t, m, "runs/day="))
	require.Len(t, compactedRuns(t, m, h), 2)

	// An hour with no JSON left is skipped: nothing new is written.
	require.NoError(t, Compact(t.Context(), m, "p", h))
	require.Len(t, keysUnder(t, m, "runs/compact/"), 1)
}

// TestCompactCrashBetween: the Parquet was written and the JSON is still
// there (a crash between the two steps): a rerun writes nothing new and
// deletes the JSON. A record that came late to a compacted hour goes into
// the next part.
func TestCompactCrashBetween(t *testing.T) {
	m := objstore.NewMem()
	h := compactHour
	recs := []Record{fullRecord("u-1", h, PhasePending), slimRecord("u-1", h.Add(time.Minute), PhaseRunning)}
	putRecords(t, m, recs...)
	m.FailNext(objstore.OpDeleteMany, 1, errBoom)
	require.ErrorIs(t, Compact(t.Context(), m, "p", h), errBoom)
	require.Len(t, keysUnder(t, m, "runs/day="), 2)
	require.Len(t, keysUnder(t, m, "runs/compact/"), 1)

	require.NoError(t, Compact(t.Context(), m, "p", h))
	require.Empty(t, keysUnder(t, m, "runs/day="))
	require.Len(t, keysUnder(t, m, "runs/compact/"), 1, "nothing new written")

	late := slimRecord("u-1", h.Add(30*time.Minute), PhaseSucceeded)
	putRecords(t, m, late)
	require.NoError(t, Compact(t.Context(), m, "p", h))
	require.Equal(t, []string{
		"p/history/runs/compact/day=2026-12-09/hour=07-part-0.parquet",
		"p/history/runs/compact/day=2026-12-09/hour=07-part-1.parquet",
	}, keysUnder(t, m, "runs/compact/"))
	require.Empty(t, keysUnder(t, m, "runs/day="))
	require.Len(t, compactedRuns(t, m, h), 3)
}

func TestCompactSkipsOpenHour(t *testing.T) {
	m := objstore.NewMem()
	now := time.Now().UTC()
	putRecords(t, m, slimRecord("u-1", now, PhaseRunning))
	require.NoError(t, Compact(t.Context(), m, "p", now))
	require.Len(t, keysUnder(t, m, "runs/day="), 1)
	require.Empty(t, keysUnder(t, m, "runs/compact/"))

	// An hour closed less than CompactSettle ago is still open.
	closed := now.Truncate(time.Hour).Add(-time.Hour)
	require.False(t, hourClosed(closed, closed.Add(time.Hour+CompactSettle-time.Nanosecond)))
	require.True(t, hourClosed(closed, closed.Add(time.Hour+CompactSettle)))

	// CompactClosed leaves the open hour too, and compacts the closed one.
	old := slimRecord("u-2", compactHour.Add(time.Minute), PhaseRunning)
	putRecords(t, m, old)
	require.NoError(t, CompactClosed(t.Context(), m, "p"))
	require.Equal(t, []string{RunKey("p", slimRecord("u-1", now, PhaseRunning))}, keysUnder(t, m, "runs/day="))
	require.Len(t, compactedRuns(t, m, compactHour), 1)
}

// TestCompactClosedSettle: a settle of -1h (the coordinator's test-only
// --history-compact-settle) takes the current hour for closed, so that
// its records are compacted at once; the default settle leaves it.
func TestCompactClosedSettle(t *testing.T) {
	m := objstore.NewMem()
	now := time.Now().UTC()
	rec := slimRecord("u-1", now, PhaseRunning)
	putRecords(t, m, rec)
	require.NoError(t, CompactClosedSettle(t.Context(), m, "p", CompactSettle))
	require.Len(t, keysUnder(t, m, "runs/day="), 1, "the default settle leaves the open hour")

	require.NoError(t, CompactClosedSettle(t.Context(), m, "p", -time.Hour))
	require.Empty(t, keysUnder(t, m, "runs/day="))
	require.Len(t, compactedRuns(t, m, now), 1)
}

func TestCompactReadBack(t *testing.T) {
	m := objstore.NewMem()
	h := compactHour
	started := h.Add(30 * time.Second)
	ended := h.Add(40*time.Minute + 123*time.Nanosecond)
	in := fullRecord("u-1", h.Add(40*time.Minute+999*time.Nanosecond), PhaseFailed)
	in.Message, in.Summary, in.FailureClass, in.FailedNode = "boom", "1 node failed", FailureOOM, "a"
	in.StartedBy = StartedBy{Via: "queue", Queue: "q", Item: "i-1", ParentRun: "parent"}
	in.RerunOf, in.StartNode = "u-0", "a"
	in.StartedAt, in.EndedAt = &started, &ended
	in.Final = true
	in.Nodes = []NodeRecord{{ID: "a", Phase: "Failed", Attempt: 2, Restarts: 1,
		Metrics: map[string]float64{"rows": 10}, Ports: []PortRecord{{Name: "out", Bytes: 5, Sealed: true}}}}
	slim := slimRecord("u-2", h.Add(time.Minute), PhaseRunning) // empty optional fields
	putRecords(t, m, in, slim)
	require.NoError(t, Compact(t.Context(), m, "p", h))

	got := compactedRuns(t, m, h)
	require.Len(t, got, 2)
	for i, want := range []Record{in, slim} {
		w, err := json.Marshal(want)
		require.NoError(t, err)
		g, err := json.Marshal(got[i])
		require.NoError(t, err)
		require.JSONEq(t, string(w), string(g))
	}
}

func TestCompactMints(t *testing.T) {
	m := objstore.NewMem()
	h := compactHour
	exp := h.Add(time.Hour)
	w := NewWriter(m, "p", "runnel-coordinator-0")
	a := []Mint{
		{TS: h.Add(time.Minute), Namespace: "ns", Run: "u-1", Node: "a", Credential: "c", Kind: "gcp", Expiry: &exp, Outcome: "ok"},
		{TS: h.Add(2 * time.Minute), Namespace: "ns", Run: "u-1", Node: "b", Credential: "c", Kind: "gcp", Outcome: "denied"},
	}
	require.NoError(t, w.PutMints(t.Context(), a))
	// A chunk whose newest mint falls in the next hour belongs to it.
	require.NoError(t, w.PutMints(t.Context(), []Mint{
		{TS: h.Add(59 * time.Minute), Namespace: "ns", Run: "u-2", Node: "a", Credential: "c", Kind: "gcp", Outcome: "ok"},
		{TS: h.Add(61 * time.Minute), Namespace: "ns", Run: "u-2", Node: "a", Credential: "c", Kind: "gcp", Outcome: "ok"},
	}))
	m.FailNext(objstore.OpDeleteMany, 1, errBoom)
	require.ErrorIs(t, Compact(t.Context(), m, "p", h), errBoom)
	require.NoError(t, Compact(t.Context(), m, "p", h)) // the rerun writes nothing new

	require.Len(t, keysUnder(t, m, "mints/day="), 1)
	parts := keysUnder(t, m, "mints/compact/")
	require.Equal(t, []string{"p/history/mints/compact/day=2026-12-09/hour=07-part-0.parquet"}, parts)
	data, _, err := m.Get(t.Context(), parts[0])
	require.NoError(t, err)
	got, err := ReadMintsParquet(data)
	require.NoError(t, err)
	wantJSON, err := json.Marshal(a)
	require.NoError(t, err)
	gotJSON, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, string(wantJSON), string(gotJSON))
}

// compactedCost reads every point of the cost Parquet parts under
// p/history/cost/compact/.
func compactedCost(t *testing.T, s objstore.Store) []CostPoint {
	t.Helper()
	var out []CostPoint
	for _, k := range keysUnder(t, s, "cost/compact/") {
		data, _, err := s.Get(t.Context(), k)
		require.NoError(t, err)
		points, err := ReadCostParquet(data)
		require.NoError(t, err)
		out = append(out, points...)
	}
	return out
}

// TestCompactCostHour: two cost chunks of one hour become one Parquet
// part, read back equal (an unpriced point keeps no amount, a priced one
// of 0 keeps its 0, a tick only v, ts and line), and the chunks are
// deleted; a second run, and one cut short before the delete, add no
// duplicates. CompactClosed compacts cost hours too.
func TestCompactCostHour(t *testing.T) {
	m := objstore.NewMem()
	h := compactHour
	w := NewWriter(m, "p", "runnel-coordinator-0")
	amount, zero := int64(41667), int64(0)
	a := []CostPoint{
		{V: cost.SchemaVersion, TS: h.Add(time.Minute), Line: cost.LineProject, Project: "proj", Environment: "dev",
			Pipeline: "pipe", Queue: "q", Run: "u-1", Machine: "n-1", MachineGroup: "spot-e2", InstanceType: "e2-standard-4",
			Spot: true, SpotLabel: "cloud.google.com/gke-spot=true", Zone: "europe-west1-b",
			MachineSeconds: 12.345, AmountMicros: &amount, Currency: "USD"},
		{V: cost.SchemaVersion, TS: h.Add(time.Minute), Line: cost.LineIdle, Machine: "n-2", MachineSeconds: 60},
	}
	b := []CostPoint{
		{V: cost.SchemaVersion, TS: h.Add(2 * time.Minute), Line: cost.LineTick},
		{V: cost.SchemaVersion, TS: h.Add(2 * time.Minute), Line: cost.LineSystem, Machine: "n-1",
			MachineSeconds: 1.5, AmountMicros: &zero, Currency: "USD"},
	}
	require.NoError(t, w.PutCost(t.Context(), a))
	require.NoError(t, w.PutCost(t.Context(), b))
	require.Len(t, keysUnder(t, m, "cost/day="), 2)

	m.FailNext(objstore.OpDeleteMany, 1, errBoom)
	require.ErrorIs(t, Compact(t.Context(), m, "p", h), errBoom)
	require.NoError(t, Compact(t.Context(), m, "p", h))
	require.NoError(t, Compact(t.Context(), m, "p", h)) // nothing left: nothing new

	require.Empty(t, keysUnder(t, m, "cost/day="))
	require.Equal(t, []string{"p/history/cost/compact/day=2026-12-09/hour=07-part-0.parquet"}, keysUnder(t, m, "cost/compact/"))
	got := compactedCost(t, m)
	wantJSON, err := json.Marshal(append(append([]CostPoint{}, a...), b...))
	require.NoError(t, err)
	gotJSON, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, string(wantJSON), string(gotJSON))
	require.Nil(t, got[1].AmountMicros, "unpriced stays absent")
	require.NotNil(t, got[3].AmountMicros, "a priced 0 stays 0")

	// A point that arrives after its hour was compacted goes into the
	// hour's next part, through CompactClosed.
	late := []CostPoint{{V: cost.SchemaVersion, TS: h.Add(3 * time.Minute), Line: cost.LineTick}}
	require.NoError(t, w.PutCost(t.Context(), late))
	require.NoError(t, CompactClosed(t.Context(), m, "p"))
	require.NoError(t, CompactClosed(t.Context(), m, "p"))
	require.Empty(t, keysUnder(t, m, "cost/day="))
	require.Len(t, keysUnder(t, m, "cost/compact/"), 2)
	require.Len(t, compactedCost(t, m), 5)
}
