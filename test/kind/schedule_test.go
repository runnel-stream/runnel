//go:build kind

package kind

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

// Schedules end to end (make test-kind KIND_RUN='TestSchedulesOnKind'):
// two Schedules written through the console's Bundle fire on a real
// every-minute cron in their own console project.
const (
	schedProject   = "schedules-e2e"
	schedEnv       = "dev"
	schedNamespace = schedProject + "-" + schedEnv
	// schedEvery fires every minute a Pipeline that sleeps 5 s; schedSlow
	// every minute one that sleeps 150 s, with overlap Skip.
	schedEvery         = "every"
	schedSlow          = "slow"
	schedQuickPipeline = "sched-quick"
	schedSlowPipeline  = "sched-slow"
	// schedFirstRunWait bounds the first fire of a new every-minute
	// Schedule: up to a minute to the next fire time, plus the applier and
	// the operator.
	schedFirstRunWait = 130 * time.Second
	// schedRunEndWait bounds a 5 s run from its creation to its end
	// (scheduling, an image already on the node).
	schedRunEndWait = 2 * time.Minute
	// schedQuietFor is how long a suspended every-minute Schedule is
	// watched for a fire: more than one fire time.
	schedQuietFor = 70 * time.Second
	// schedSkipWait bounds slow's first fire and the PreviousRunning skip
	// of the fire after it.
	schedSkipWait = 200 * time.Second
	// schedViewWait bounds a change to show in the environment view.
	schedViewWait = time.Minute
)

// schedView is a Schedule of the environment view, the fields read here.
type schedView struct {
	Name             string `json:"name"`
	Suspend          bool   `json:"suspend"`
	Ready            bool   `json:"ready"`
	Message          string `json:"message"`
	LastScheduleTime string `json:"lastScheduleTime"`
	NextScheduleTime string `json:"nextScheduleTime"`
	LastRun          *struct {
		Name  string `json:"name"`
		Phase string `json:"phase"`
	} `json:"lastRun"`
	LastSkipped *struct {
		Time    string `json:"time"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	} `json:"lastSkipped"`
}

// TestSchedulesOnKind: in a project made through the console, a Schedule
// `every` (cron * * * * *, params {"k":"v"}) written into the Bundle
// starts, within one fire time, a Run named every-<unix minutes>, labelled
// with the Schedule and started-via=cron, carrying the params, which
// Succeeds and is listed with startedBy {via: cron, schedule: every}; the
// environment view shows it Ready with its lastRun and a next fire time
// within a minute. The cron preview gives five times a minute apart.
// Suspended, it fires nothing for 70 s and shows no next fire time. A
// Schedule `slow` of a Pipeline that sleeps 150 s, overlap Skip, skips its
// second fire as PreviousRunning with one Run not ended. Both deleted
// through the Bundle, their Runs remain, in the cluster and in the runs
// list. About 6 minutes.
func TestSchedulesOnKind(t *testing.T) {
	removeLeftoverSchedProject(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpScheduleProject(t)
		}
		deleteNamedProject(t, schedProject, schedNamespace)
	})

	c := openConsole(t)
	envPath := "api/envs/" + schedProject + "/" + schedEnv

	// 1. The project, Ready; the two Pipelines and the Schedule every in
	// its Bundle.
	code, body := c.call(http.MethodPost, "api/projects", map[string]any{
		"name":         schedProject,
		"environments": []map[string]string{{"name": schedEnv}},
	})
	require.Equal(t, http.StatusCreated, code, "POST api/projects: %s", body)
	waitFor(t, environmentReadyWait, "GET "+envPath+" to show phase Ready", func() bool {
		code, body := c.call(http.MethodGet, envPath, nil)
		if code != http.StatusOK {
			return false
		}
		var env consoleEnvView
		require.NoError(t, json.Unmarshal(body, &env), "GET %s: %s", envPath, body)
		return env.Phase == string(v1.EnvironmentReady)
	})
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, schedNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))

	paramsSchema := rawJSON(`{"type":"object","properties":{"k":{"type":"string"}}}`)
	putSchedObject(t, c, envPath, "pipeline", schedQuickPipeline, v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: schedQuickPipeline},
		Spec:       v1.PipelineSpec{Params: paramsSchema, Nodes: []v1.Node{source("nap", busybox, v1.RecoveryReplay, "sleep", "5")}},
	})
	putSchedObject(t, c, envPath, "pipeline", schedSlowPipeline, v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: schedSlowPipeline},
		Spec:       v1.PipelineSpec{Nodes: []v1.Node{source("nap", busybox, v1.RecoveryReplay, "sleep", "150")}},
	})
	everyObj := map[string]any{
		"apiVersion": v1.GroupVersion.String(), "kind": "Schedule",
		"metadata": map[string]any{"name": schedEvery},
		"spec": map[string]any{"pipelineRef": map[string]any{"name": schedQuickPipeline},
			"cron": "* * * * *", "params": map[string]any{"k": "v"}},
	}
	written := time.Now()
	putSchedObject(t, c, envPath, "schedule", schedEvery, everyObj)

	// 2. The preview: five times, a minute apart, in UTC.
	code, body = c.call(http.MethodPost, "api/schedules/preview", map[string]string{"cron": "* * * * *", "timeZone": "UTC"})
	require.Equal(t, http.StatusOK, code, "POST api/schedules/preview: %s", body)
	var preview struct {
		Times []string `json:"times"`
	}
	require.NoError(t, json.Unmarshal(body, &preview), "preview: %s", body)
	require.Len(t, preview.Times, 5, "preview: %s", body)
	var prev time.Time
	for i, s := range preview.Times {
		tm, err := time.Parse(time.RFC3339, s)
		require.NoError(t, err, "preview time %q", s)
		require.Zero(t, tm.Second(), "preview time %q", s)
		if i > 0 {
			require.Equal(t, time.Minute, tm.Sub(prev), "preview: %s", body)
		}
		prev = tm
	}

	// 3. Within one fire time, the Run of every: its name, labels,
	// annotation and params; it Succeeds and is listed as a cron run.
	var first v1.Run
	waitForState(t, schedFirstRunWait, "a Run of schedule "+schedEvery, func() (bool, string) {
		runs := schedRuns(t, schedEvery)
		if len(runs) == 0 {
			return false, "no Run; schedule view: " + schedViewText(t, c, envPath, schedEvery)
		}
		first = runs[0]
		return true, ""
	})
	t.Logf("first run of %s: %s (written %s)", schedEvery, first.Name, written.UTC().Format(time.RFC3339))
	at, err := time.Parse(time.RFC3339, first.Annotations[names.AnnotationScheduledTime])
	require.NoError(t, err, "annotation %s of run %s", names.AnnotationScheduledTime, first.Name)
	require.Zero(t, at.Second(), "scheduled time %s", at)
	require.Equal(t, schedEvery+"-"+strconv.FormatInt(at.Unix()/60, 10), first.Name)
	require.True(t, at.After(written.Add(-time.Minute)), "scheduled time %s, Schedule written %s", at, written)
	require.Equal(t, schedEvery, first.Labels[names.LabelSchedule])
	require.NotEmpty(t, first.Labels[names.LabelScheduleUID])
	require.Equal(t, names.StartedViaCron, first.Labels[names.StartedViaLabel])
	require.Empty(t, first.OwnerReferences, "run %s has owner references", first.Name)
	require.NotNil(t, first.Spec.Params)
	require.JSONEq(t, `{"k":"v"}`, string(first.Spec.Params.Raw))
	requirePhase(t, v1.RunSucceeded, waitFinished(t, &first, schedRunEndWait))

	waitForState(t, histMirrorWait, "run "+first.Name+" in GET api/runs?startedBy=cron", func() (bool, string) {
		row, ok := schedRunRow(t, c, first.Name)
		if !ok {
			return false, "not listed"
		}
		want := history.StartedBy{Via: names.StartedViaCron, Schedule: schedEvery}
		return row.StartedBy == want, fmt.Sprintf("startedBy %+v", row.StartedBy)
	})

	// 4. The environment view: Ready, lastRun a Run of every, the next
	// fire within a minute.
	waitForState(t, schedViewWait, "schedule "+schedEvery+" Ready with lastRun and nextScheduleTime", func() (bool, string) {
		sv, ok := schedViewOf(t, c, envPath, schedEvery)
		if !ok {
			return false, "not in the view"
		}
		text := fmt.Sprintf("%+v", sv)
		if !sv.Ready || sv.LastRun == nil || sv.NextScheduleTime == "" {
			return false, text
		}
		if sv.LastRun.Name != first.Name && !isLaterRun(t, sv.LastRun.Name, first.Name) {
			return false, text
		}
		next, err := time.Parse(time.RFC3339, sv.NextScheduleTime)
		require.NoError(t, err, "nextScheduleTime %q", sv.NextScheduleTime)
		now := time.Now()
		if next.Before(now.Add(-10*time.Second)) || next.After(now.Add(61*time.Second)) {
			return false, text + " (next not within 61 s of " + now.UTC().Format(time.RFC3339) + ")"
		}
		return true, ""
	})

	// 5. Suspended: no next fire time, and no new Run for 70 s.
	suspended := deepCopyMap(t, everyObj)
	suspended["spec"].(map[string]any)["suspend"] = true
	putSchedObject(t, c, envPath, "schedule", schedEvery, suspended)
	waitForState(t, schedViewWait, "schedule "+schedEvery+" shown suspended without nextScheduleTime", func() (bool, string) {
		sv, ok := schedViewOf(t, c, envPath, schedEvery)
		return ok && sv.Suspend && sv.NextScheduleTime == "", fmt.Sprintf("%+v", sv)
	})
	before := runNames(schedRuns(t, schedEvery))
	t.Logf("suspended %s; its runs: %v", schedEvery, before)
	quietUntil := time.Now().Add(schedQuietFor)
	for time.Now().Before(quietUntil) {
		now := runNames(schedRuns(t, schedEvery))
		require.Equal(t, before, now, "runs of suspended schedule %s", schedEvery)
		sv, ok := schedViewOf(t, c, envPath, schedEvery)
		require.True(t, ok, "schedule %s left the view", schedEvery)
		require.Empty(t, sv.NextScheduleTime, "nextScheduleTime of suspended schedule %s", schedEvery)
		time.Sleep(5 * time.Second)
	}

	// 6. slow, overlap Skip: its second fire is skipped while its first
	// Run sleeps; only one Run of slow has not ended.
	putSchedObject(t, c, envPath, "schedule", schedSlow, map[string]any{
		"apiVersion": v1.GroupVersion.String(), "kind": "Schedule",
		"metadata": map[string]any{"name": schedSlow},
		"spec": map[string]any{"pipelineRef": map[string]any{"name": schedSlowPipeline},
			"cron": "* * * * *", "overlap": "Skip"},
	})
	waitForState(t, schedSkipWait, "schedule "+schedSlow+" to skip a fire as PreviousRunning", func() (bool, string) {
		sv, ok := schedViewOf(t, c, envPath, schedSlow)
		text := fmt.Sprintf("%+v; runs %v", sv, runNames(schedRuns(t, schedSlow)))
		return ok && sv.LastSkipped != nil && sv.LastSkipped.Reason == v1.SkipPreviousRunning, text
	})
	var s v1.Schedule
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: schedNamespace, Name: schedSlow}, &s))
	require.NotNil(t, s.Status.LastSkipped)
	require.Equal(t, v1.SkipPreviousRunning, s.Status.LastSkipped.Reason)
	t.Logf("%s skipped %s: %s", schedSlow, s.Status.LastSkipped.Time.UTC().Format(time.RFC3339), s.Status.LastSkipped.Message)
	slowRuns := schedRuns(t, schedSlow)
	var live []string
	for _, r := range slowRuns {
		if !r.Status.Phase.Terminal() {
			live = append(live, r.Name)
		}
	}
	require.Len(t, live, 1, "runs of %s not ended: %v (all: %v)", schedSlow, live, runNames(slowRuns))
	require.Contains(t, s.Status.LastSkipped.Message, live[0])

	// 7. Both deleted through the Bundle: their Runs stay, in the cluster
	// and in the runs list.
	everyRuns := runNames(schedRuns(t, schedEvery))
	for _, name := range []string{schedEvery, schedSlow} {
		code, body := c.call(http.MethodDelete, envPath+"/bundle/schedule/"+name+"?wait=60", nil)
		require.Equal(t, http.StatusOK, code, "DELETE schedule %s: %s", name, body)
		waitForState(t, bundleAppliedWait, "schedule "+name+" gone from the cluster", func() (bool, string) {
			err := cluster.c.Get(ctx(t), types.NamespacedName{Namespace: schedNamespace, Name: name}, &v1.Schedule{})
			return apierrors.IsNotFound(err), fmt.Sprintf("get: %v", err)
		})
	}
	require.Equal(t, everyRuns, runNames(schedRuns(t, schedEvery)), "runs of %s after its deletion", schedEvery)
	require.Equal(t, runNames(slowRuns), runNames(schedRuns(t, schedSlow)), "runs of %s after its deletion", schedSlow)
	for _, name := range append(everyRuns, live[0]) {
		waitForState(t, histMirrorWait, "run "+name+" listed in GET api/runs after its Schedule was deleted", func() (bool, string) {
			_, ok := schedRunRow(t, c, name)
			return ok, "not listed"
		})
	}

	// The slow Run is stopped, so that the project's removal does not wait
	// for it.
	code, body = c.call(http.MethodPost, envPath+"/runs/"+live[0]+"/stop", struct{}{})
	require.Equal(t, http.StatusOK, code, "stop run %s: %s", live[0], body)
}

// putSchedObject writes obj as the Bundle object kind/name through the
// console and waits for the applier to apply it; a 409 (the Bundle not
// made yet) is retried.
func putSchedObject(t *testing.T, c *consoleClient, envPath, kind, name string, obj any) {
	t.Helper()
	path := envPath + "/bundle/" + kind + "/" + name + "?wait=60"
	waitForState(t, bundleAppliedWait+time.Minute, "PUT "+path+" to be applied", func() (bool, string) {
		code, body := c.call(http.MethodPut, path, obj)
		if code == http.StatusConflict {
			return false, fmt.Sprintf("%d %s", code, body)
		}
		require.Equal(t, http.StatusOK, code, "PUT %s: %s", path, body)
		var res struct {
			Applied bool   `json:"applied"`
			Message string `json:"message"`
		}
		require.NoError(t, json.Unmarshal(body, &res), "PUT %s: %s", path, body)
		require.True(t, res.Applied, "PUT %s: %s", path, body)
		return true, ""
	})
}

// waitForState polls cond until it holds, every 2 s, and fails the test
// after timeout with the last state cond described.
func waitForState(t *testing.T, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, state := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s; last state: %s", timeout, what, state)
		}
		time.Sleep(2 * time.Second)
	}
}

// schedRuns are the Runs labelled for Schedule name in schedNamespace,
// sorted by name (fire time).
func schedRuns(t *testing.T, name string) []v1.Run {
	t.Helper()
	var list v1.RunList
	require.NoError(t, cluster.c.List(ctx(t), &list, client.InNamespace(schedNamespace),
		client.MatchingLabels{names.LabelSchedule: name}))
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	return list.Items
}

func runNames(runs []v1.Run) []string {
	out := make([]string, 0, len(runs))
	for _, r := range runs {
		out = append(out, r.Name)
	}
	return out
}

// isLaterRun says whether name is a Run of every for a fire time after
// that of the Run named than.
func isLaterRun(t *testing.T, name, than string) bool {
	t.Helper()
	minute := func(n string) int64 {
		v, err := strconv.ParseInt(strings.TrimPrefix(n, schedEvery+"-"), 10, 64)
		require.NoError(t, err, "run name %q", n)
		return v
	}
	return strings.HasPrefix(name, schedEvery+"-") && minute(name) > minute(than)
}

// schedViewOf is Schedule name in the environment view.
func schedViewOf(t *testing.T, c *consoleClient, envPath, name string) (schedView, bool) {
	t.Helper()
	code, body := c.call(http.MethodGet, envPath, nil)
	require.Equal(t, http.StatusOK, code, "GET %s: %s", envPath, body)
	var v struct {
		Schedules []schedView `json:"schedules"`
	}
	require.NoError(t, json.Unmarshal(body, &v), "GET %s: %s", envPath, body)
	for _, s := range v.Schedules {
		if s.Name == name {
			return s, true
		}
	}
	return schedView{}, false
}

func schedViewText(t *testing.T, c *consoleClient, envPath, name string) string {
	sv, ok := schedViewOf(t, c, envPath, name)
	if !ok {
		return "(not in the view)"
	}
	return fmt.Sprintf("%+v", sv)
}

// schedRunRow is the row of run name in GET api/runs?startedBy=cron of
// schedProject.
func schedRunRow(t *testing.T, c *consoleClient, name string) (hardRow, bool) {
	t.Helper()
	code, body := c.call(http.MethodGet, "api/runs?project="+schedProject+"&startedBy=cron&limit=500", nil)
	require.Equal(t, http.StatusOK, code, "GET api/runs: %s", body)
	var list struct {
		Runs []hardRow `json:"runs"`
	}
	require.NoError(t, json.Unmarshal(body, &list), "GET api/runs: %s", body)
	for _, r := range list.Runs {
		if r.Name == name {
			return r, true
		}
	}
	return hardRow{}, false
}

// deepCopyMap is a deep copy of m, through JSON.
func deepCopyMap(t *testing.T, m map[string]any) map[string]any {
	t.Helper()
	b, err := json.Marshal(m)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(b, &out))
	return out
}

// removeLeftoverSchedProject deletes the Project a killed earlier run
// left behind and waits until it and its namespace are gone.
func removeLeftoverSchedProject(t *testing.T) {
	t.Helper()
	err := cluster.c.Get(ctx(t), types.NamespacedName{Name: schedProject}, &v1.Project{})
	if apierrors.IsNotFound(err) && namespaceGone(t, schedNamespace) {
		return
	}
	t.Logf("removing project %s left by an earlier run", schedProject)
	deleteNamedProject(t, schedProject, schedNamespace)
	require.False(t, t.Failed(), "the leftover project %s could not be removed", schedProject)
}

// dumpScheduleProject prints the Project, the Bundle, the Schedules, the
// Runs, pods and events of the environment and the operator's and the
// console's last log lines.
func dumpScheduleProject(t *testing.T) {
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	section("project "+schedProject, "get", "projects."+names.APIGroup, schedProject, "-o", "yaml")
	section("bundle", "-n", schedNamespace, "get", "bundles."+names.APIGroup, names.BundleName, "-o", "yaml")
	section("schedules in "+schedNamespace, "-n", schedNamespace, "get", "schedules."+names.APIGroup, "-o", "yaml")
	section("runs in "+schedNamespace, "-n", schedNamespace, "get", "runs."+names.APIGroup, "-o", "wide", "--show-labels")
	section("pods in "+schedNamespace, "-n", schedNamespace, "get", "pods", "-o", "wide")
	section("events in "+schedNamespace, "-n", schedNamespace, "get", "events", "--sort-by=.lastTimestamp")
	for _, app := range []string{names.OperatorName, names.ConsoleName} {
		section("logs of "+app, "-n", names.SystemNamespace, "logs", "-l", names.LabelAppName+"="+app,
			"--all-containers", "--prefix", "--tail", projectLogTail)
	}
}
