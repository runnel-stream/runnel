package api

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// costGolden holds every kind of statement the cost routes send, rendered
// by the builders of cost_sql.go with fixed arguments. The query module's
// TestConsoleCostSQL (query/console_cost_test.go) runs each on DuckDB over
// a fixture made to match those arguments, and checks the money in the
// answers. RUNNEL_UPDATE_GOLDEN=1 rewrites it; the query test must then
// still pass (make test-query).
const costGolden = "testdata/cost-sql.golden.json"

// namedStmt is a statement of costGolden.
type namedStmt struct {
	Name string `json:"name"`
	costStmt
}

// goldenT is the minute the fixture of the query test starts at.
var goldenT = time.Date(2026, 12, 9, 7, 0, 0, 0, time.UTC)

func costStatements() []namedStmt {
	t := goldenT
	end := t.Add(20 * time.Minute)
	var out []namedStmt
	add := func(name string, s costStmt) { out = append(out, namedStmt{Name: name, costStmt: s}) }
	span := func(from, to time.Time, f costFilters) costWhere {
		var w costWhere
		w.span(from, to)
		f.apply(&w)
		return w
	}
	for _, g := range sortedKeys(costGroups) {
		add("keys/"+g, keysStmt(costGroups[g], span(t, end, costFilters{})))
	}
	for _, st := range []string{"1m", "5m", "1h", "1d"} {
		for _, g := range sortedKeys(costGroups) {
			add("series/"+st+"/"+g, seriesStmt(costSteps[st], costGroups[g], nil, costFilters{}, t, end))
		}
	}
	add("series/5m/pipeline/project-p", seriesStmt(costSteps["5m"], costGroups["pipeline"], nil, costFilters{project: "p"}, t, end))
	add("series/5m/line/line-idle", seriesStmt(costSteps["5m"], costGroups["line"], nil, costFilters{line: "idle"}, t, end))
	add("series/1m/project/top-p", seriesStmt(costSteps["1m"], costGroups["project"], []string{"p"}, costFilters{}, t, end))
	add("groups/5m/line", groupsStmt(seriesStmt(costSteps["5m"], costGroups["line"], nil, costFilters{}, t, end)))
	add("groups/1m/project/top-p", groupsStmt(seriesStmt(costSteps["1m"], costGroups["project"], []string{"p"}, costFilters{}, t, end)))
	add("totals/range", totalsStmt(span(t, end, costFilters{})))
	add("totals/range/project-p", totalsStmt(span(t, end, costFilters{project: "p"})))
	add("totals/today", totalsStmt(span(end.Truncate(24*time.Hour), end, costFilters{})))
	add("totals/today/project-p2", totalsStmt(span(end.Truncate(24*time.Hour), end, costFilters{project: "p2"})))
	add("totals/burn", totalsStmt(span(t.Add(5*time.Minute), end, costFilters{})))
	var run costWhere
	run.add(costCondRun, "r1")
	add("totals/run-r1", totalsStmt(run))
	var proj costWhere
	proj.add(costCondProject, "p")
	proj.add(costCondEnv, "dev")
	add("totals/project-p-dev", totalsStmt(proj))
	var mach costWhere
	mach.span(t.Add(-time.Hour), t.Add(time.Hour))
	mach.add(costCondMetered)
	add("totals/machines", totalsStmt(mach))
	add("firstTick", firstTickStmt())
	add("tickRuns", tickRunsStmt(t, end))
	add("burnTicks", burnTicksStmt(end))
	add("machines", machinesStmt(t.Add(-time.Hour), t.Add(time.Hour), costFilters{}))
	add("machines/project-p", machinesStmt(t.Add(-time.Hour), t.Add(time.Hour), costFilters{project: "p"}))
	add("machines/project-p-dev", machinesStmt(t.Add(-time.Hour), t.Add(time.Hour), costFilters{project: "p", environment: "dev"}))
	add("uses", usesStmt(t.Add(3*time.Minute), []string{"m1", "m2", "m4", "gone"}))
	add("queues/spent", queuesStmt("p", "dev", nil))
	since := t.Add(-12 * time.Hour)
	add("queues/ended", queuesStmt("p", "", &since))
	return out
}

// TestCostSQLGolden: the statements as rendered now are costGolden's.
func TestCostSQLGolden(t *testing.T) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false) // readable comparisons: < and > as they are
	enc.SetIndent("", "  ")
	require.NoError(t, enc.Encode(costStatements()))
	got := buf.Bytes()
	if os.Getenv("RUNNEL_UPDATE_GOLDEN") == "1" {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(costGolden, got, 0o644))
	}
	want, err := os.ReadFile(costGolden)
	require.NoError(t, err, "RUNNEL_UPDATE_GOLDEN=1 writes it")
	require.Equal(t, string(want), string(got), "the cost SQL changed: RUNNEL_UPDATE_GOLDEN=1 rewrites %s; then run make test-query", costGolden)
}
