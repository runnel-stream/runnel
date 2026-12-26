//go:build kind

package kind

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/credential"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/pipeline"
)

// The run history end to end (make test-kind-history): a run seen live in
// the console, its records, logs and stream data outliving its Run and its
// environment, and its records compacted to Parquet with the same view.

// The Project of TestHistoryEndToEnd: two environments, so that one can be
// removed while the Project stays; the run runs in histEnv.
const (
	histProject    = "history-e2e"
	histEnv        = "dev"
	histOtherEnv   = "keep"
	histNamespace  = histProject + "-" + histEnv
	histOtherNS    = histProject + "-" + histOtherEnv
	histPipeline   = "history-gen"
	histCredential = "history-e2e-token"
	// histLines is how many lines gen writes, one every 100 ms (with the
	// shell's own time, a little over 3 minutes); each also a line of its
	// stream and a rows counter of 1.
	histLines = 1800
	// histLogMarker begins every log line of gen.
	histLogMarker = "history-e2e line"
)

const (
	// keepEndedRuns is the operator's --keep-ended-runs while the test
	// runs (keepEndedArg; the overlay keeps the default, 24h).
	keepEndedRuns = 2 * time.Minute
	keepEndedArg  = "--keep-ended-runs=2m"
	// histLiveWait bounds the run appearing live in GET api/runs.
	histLiveWait = 10 * time.Second
	// histHeartbeatAt is when, after the Run's creation, its newest
	// record must be a heartbeat (the operator writes one every 60 s
	// while the run has not ended).
	histHeartbeatAt = 90 * time.Second
	// histMirrorWait bounds a record, log chunk or mint reaching the
	// console's SQL sidecar or the coordinator's read API (the sidecar
	// lists every 5 s; the shim flushes logs every 5 s).
	histMirrorWait = time.Minute
	// histRunWait bounds the run's end after gen's restart: a second
	// attempt writes histLines again.
	histRunWait = 10 * time.Minute
	// histCompactWait bounds the forced compaction: the coordinators'
	// rollout, then a pass every minute (the overlay's
	// --history-compact-interval).
	histCompactWait = 4 * time.Minute
	// histCompactSettleArg is the coordinator's test-only flag that takes
	// the current hour for closed.
	histCompactSettleArg = "--history-compact-settle=-1h"
)

// histGenScript writes histLines lines to stdout (its stream), a log line
// and a rows counter of 1 to stderr for each, one every 100 ms.
var histGenScript = fmt.Sprintf(`i=0
while [ $i -lt %d ]; do
  i=$((i+1))
  echo "row $i"
  echo "%s $i" >&2
  echo '{"runnel":"metric","name":"rows","value":1,"kind":"counter"}' >&2
  sleep 0.1
done`, histLines, histLogMarker)

// histQuery is the answer of POST api/history/query.
type histQuery struct {
	Columns []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"columns"`
	Rows      [][]json.RawMessage `json:"rows"`
	Truncated bool                `json:"truncated"`
}

// sql runs query through the console and returns its answer; a non-200
// answer fails the test.
func (c *consoleClient) sql(query string) histQuery {
	c.t.Helper()
	code, body := c.call(http.MethodPost, "api/history/query", map[string]string{"sql": query})
	require.Equal(c.t, http.StatusOK, code, "POST api/history/query %q: %s", query, body)
	var res histQuery
	require.NoError(c.t, json.Unmarshal(body, &res), "POST api/history/query: %s", body)
	return res
}

// row is the first row of res as column → raw JSON value; nil for none.
func (r histQuery) row() map[string]json.RawMessage {
	if len(r.Rows) == 0 {
		return nil
	}
	out := map[string]json.RawMessage{}
	for i, c := range r.Columns {
		out[c.Name] = r.Rows[0][i]
	}
	return out
}

// str is v as a string: a JSON string's value, else its JSON text.
func str(v json.RawMessage) string {
	var s string
	if json.Unmarshal(v, &s) == nil {
		return s
	}
	return string(v)
}

// num is v as a number, whether DuckDB's value came as a number or a
// string (BIGINT, HUGEINT).
func num(t *testing.T, v json.RawMessage) int64 {
	t.Helper()
	n, err := strconv.ParseInt(strings.Trim(str(v), `"`), 10, 64)
	require.NoError(t, err, "value %s", v)
	return n
}

// histRunRow is the run of uid in GET api/runs?project=histProject; nil
// when it is not listed.
func histRunRow(c *consoleClient, uid string) *runRowView {
	c.t.Helper()
	code, body := c.call(http.MethodGet, "api/runs?project="+histProject, nil)
	require.Equal(c.t, http.StatusOK, code, "GET api/runs: %s", body)
	var list struct {
		Runs     []runRowView `json:"runs"`
		Degraded bool         `json:"degraded"`
	}
	require.NoError(c.t, json.Unmarshal(body, &list), "GET api/runs: %s", body)
	for i := range list.Runs {
		if list.Runs[i].UID == uid {
			return &list.Runs[i]
		}
	}
	return nil
}

// runRowView is what the test reads of a row of GET api/runs.
type runRowView struct {
	UID         string `json:"uid"`
	Name        string `json:"name"`
	Project     string `json:"project"`
	Environment string `json:"environment"`
	Phase       string `json:"phase"`
	Summary     string `json:"summary"`
	Live        bool   `json:"live"`
}

// histLogs reads a page of node's attempt's log from the history through
// the console (after=0 asks for the history, never the pod); it returns
// the status and the lines.
func histLogs(c *consoleClient, env, run, node string, attempt int) (int, string, []history.LogLine) {
	c.t.Helper()
	path := fmt.Sprintf("api/envs/%s/%s/runs/%s/logs?node=%s&attempt=%d&after=0&limit=500", histProject, env, run, node, attempt)
	code, body := c.call(http.MethodGet, path, nil)
	if code != http.StatusOK {
		return code, string(body), nil
	}
	var page struct {
		Source string            `json:"source"`
		Lines  []history.LogLine `json:"lines"`
	}
	require.NoError(c.t, json.Unmarshal(body, &page), "GET %s: %s", path, body)
	require.Equal(c.t, "history", page.Source, "GET %s", path)
	return code, "", page.Lines
}

// hasMarker reports whether lines hold a log line of gen.
func hasMarker(lines []history.LogLine) bool {
	return slices.ContainsFunc(lines, func(l history.LogLine) bool { return strings.HasPrefix(l.Msg, histLogMarker) })
}

// TestHistoryEndToEnd: a run of gen → sink, gen writing a log line and a
// rows counter every 100 ms for about 3 minutes, in an environment of a
// Project, with a static credential minted for gen. Through the console:
// the run is listed live within 10 s; after 90 s its newest record is a
// running heartbeat; gen's pod killed once, the log of its first attempt
// is read from the history once the pod is gone; at the end its final
// record carries a summary with the rows; its mint is in mints; once the
// operator has deleted the Run (--keep-ended-runs) the run, its logs and
// its stream data still answer; with its environment removed it is still
// listed; and once the coordinators compact the current hour (the
// test-only --history-compact-settle=-1h) its records are in Parquet, its
// JSON gone, and its row in runs unchanged.
func TestHistoryEndToEnd(t *testing.T) {
	removeHistoryLeftovers(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpNodeClassProject(t, histProject, histNamespace, histOtherNS)
		}
		deleteNamedProject(t, histProject, histNamespace, histOtherNS)
		err := cluster.c.Delete(context.Background(), &v1.Credential{ObjectMeta: metav1.ObjectMeta{Name: histCredential}})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting credential %s: %v", histCredential, err)
		}
	})

	// The operator deletes an ended plain Run 2 minutes after its end
	// while this test runs (the overlay keeps the default, 24h, which
	// later tests rely on). Registered after the Project's cleanup, so
	// it is undone before that cleanup runs.
	withSystemArg(t, operatorApp, keepEndedArg)

	// 1. The Project, both environments Ready, and the static credential
	// granted to it, its material written as the console writes it.
	p := &v1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: histProject},
		Spec: v1.ProjectSpec{Environments: []v1.Environment{
			{Name: histEnv, Mode: v1.EnvironmentAuto}, {Name: histOtherEnv, Mode: v1.EnvironmentAuto},
		}},
	}
	require.NoError(t, cluster.c.Create(ctx(t), p))
	waitFor(t, environmentReadyWait, "the environments of "+histProject+" to be Ready", func() bool {
		var cur v1.Project
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Name: histProject}, &cur))
		ready := 0
		for _, s := range cur.Status.Environments {
			if s.Phase == v1.EnvironmentReady {
				ready++
			}
		}
		return ready == 2
	})
	cred := &v1.Credential{
		ObjectMeta: metav1.ObjectMeta{Name: histCredential},
		Spec: v1.CredentialSpec{Kind: pipeline.NeedStatic, Source: v1.CredentialSource{Type: credential.SourceStatic},
			Projects: []string{histProject}, SecretName: credential.SecretName(histCredential),
			Description: "run history end to end"},
	}
	require.NoError(t, cluster.c.Create(ctx(t), cred))
	material := map[string][]byte{"token": []byte(randHex(16))} // never logged
	require.NoError(t, credential.CheckMaterial(credential.SourceStatic, material))
	require.NoError(t, credential.WriteSecret(ctx(t), cluster.c, credential.NewSecret(cred, material)))

	c := openConsole(t)

	// 2. The run, listed live within 10 s of its creation.
	gen := source("gen", busybox, v1.RecoveryReplay, "sh", "-c", histGenScript)
	gen.Needs = []v1.NodeNeed{{Kind: pipeline.NeedStatic, Name: "token"}}
	gen.Credentials = map[string]v1.CredentialName{pipeline.NeedStatic: histCredential}
	spec := chain(nil, gen, sink("sink", busybox, v1.RecoveryReplay, "sh", "-c", "exec cat >/dev/null"))
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, histNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))
	run := startRun(t, histNamespace, histPipeline, spec, "", nil)
	created := time.Now()
	uid := string(run.UID)
	runPath := "api/envs/" + histProject + "/" + histEnv + "/runs/" + uid
	waitFor(t, histLiveWait, "run "+uid+" listed live in GET api/runs", func() bool {
		row := histRunRow(c, uid)
		return row != nil && row.Live
	})
	t.Logf("run %s listed live %v after its creation", uid, time.Since(created).Round(time.Millisecond))

	// 3. 90 s on, its newest record is running and a heartbeat: written
	// well after the run started, with no phase change since.
	time.Sleep(time.Until(created.Add(histHeartbeatAt)))
	qRun := fmt.Sprintf(`SELECT phase, date_diff('second', CAST(startedAt AS TIMESTAMP), CAST(recordedAt AS TIMESTAMP)) AS since FROM runs WHERE uid = '%s'`, uid)
	var last map[string]json.RawMessage
	seen := ""
	waitFor(t, histMirrorWait, "a heartbeat record of run "+uid, func() bool {
		last = c.sql(qRun).row()
		if b, _ := json.Marshal(last); string(b) != seen {
			seen = string(b)
			t.Logf("newest record of run %s: %s", uid, seen)
		}
		return last != nil && str(last["phase"]) == history.PhaseRunning && num(t, last["since"]) >= 50
	})
	t.Logf("newest record of run %s: phase %s, written %ss after its start", uid, str(last["phase"]), str(last["since"]))

	// 4. gen's pod killed once: the log of its first attempt is read from
	// the history once that pod is gone.
	r := getRun(t, run)
	require.False(t, terminal(r), "the run ended before gen was killed: %s", summary(r))
	first := attempt(r, "gen")
	pod := livePod(t, r, "gen")
	require.NotNil(t, pod, "gen has no live pod: %s", summary(r))
	deletePod(t, histNamespace, pod.Name, false)
	waitLivePod(t, run, "gen", first+1, 3*time.Minute)
	waitFor(t, time.Minute, "gen's first pod "+pod.Name+" to be gone", func() bool {
		var gone = cluster.c.Get(ctx(t), types.NamespacedName{Namespace: histNamespace, Name: pod.Name}, pod.DeepCopy())
		return apierrors.IsNotFound(gone)
	})
	var lines []history.LogLine
	waitFor(t, histMirrorWait, fmt.Sprintf("the log of gen's attempt %d in the history", first), func() bool {
		code, body, l := histLogs(c, histEnv, uid, "gen", first)
		if code != http.StatusOK {
			t.Logf("logs of gen attempt %d: %d %s", first, code, body)
			return false
		}
		lines = l
		return hasMarker(lines)
	})
	t.Logf("gen's attempt %d: %d log lines read from the history after its pod went", first, len(lines))

	// 5. The end: its final record, succeeded, with the rows in its
	// summary; and gen's mints audited.
	r = waitFinished(t, run, histRunWait)
	requirePhase(t, v1.RunSucceeded, r)
	qFinal := fmt.Sprintf(`SELECT phase, "final", summary FROM runs WHERE uid = '%s'`, uid)
	waitFor(t, histMirrorWait, "the final record of run "+uid, func() bool {
		last = c.sql(qFinal).row()
		return last != nil && str(last["final"]) == "true"
	})
	require.Equal(t, history.PhaseSucceeded, str(last["phase"]))
	require.Contains(t, str(last["summary"]), "rows", "summary of run %s", uid)
	t.Logf("final record of run %s: %s", uid, str(last["summary"]))
	qMints := fmt.Sprintf(`SELECT count(*) AS n FROM mints WHERE namespace = '%s' AND "run" = '%s' AND node = 'gen' AND credential = '%s' AND outcome = 'ok'`,
		histNamespace, histPipeline, histCredential)
	var mints int64
	waitFor(t, histMirrorWait, "gen's mints in mints", func() bool {
		mints = num(t, c.sql(qMints).row()["n"])
		return mints >= 1
	})
	t.Logf("run %s: %d mints of %s audited", uid, mints, histCredential)

	// 6. The operator deletes the Run --keep-ended-runs after its end;
	// the run, its logs and its stream data still answer.
	waitFor(t, keepEndedRuns+2*time.Minute, "run "+uid+" to be deleted from Kubernetes", func() bool {
		return apierrors.IsNotFound(cluster.c.Get(ctx(t), types.NamespacedName{Namespace: histNamespace, Name: histPipeline}, &v1.Run{}))
	})
	requireRecordedRun := func(env string) {
		t.Helper()
		code, body := c.call(http.MethodGet, "api/envs/"+histProject+"/"+env+"/runs/"+uid, nil)
		require.Equal(t, http.StatusOK, code, "GET run %s: %s", uid, body)
		var d struct {
			UID   string `json:"uid"`
			Phase string `json:"phase"`
			Live  bool   `json:"live"`
		}
		require.NoError(t, json.Unmarshal(body, &d))
		require.Equal(t, uid, d.UID)
		require.Equal(t, history.PhaseSucceeded, d.Phase)
		require.False(t, d.Live)
	}
	requireRecordedRun(histEnv)
	code, body, lines := histLogs(c, histEnv, uid, "gen", first+1)
	require.Equal(t, http.StatusOK, code, "logs of gen attempt %d: %s", first+1, body)
	require.True(t, hasMarker(lines), "logs of gen attempt %d after the Run's deletion", first+1)
	code, raw := c.call(http.MethodGet, runPath+"/streams/gen/"+pipeline.DefaultPort+"?mode=head&records=3", nil)
	require.Equal(t, http.StatusOK, code, "gen's stream after the Run's deletion: %s", raw)
	var sample struct {
		Records []string `json:"records"`
	}
	require.NoError(t, json.Unmarshal(raw, &sample))
	require.NotEmpty(t, sample.Records, "gen's stream after the Run's deletion")
	require.Equal(t, "row 1", strings.TrimSpace(sample.Records[0]))

	// 7. The environment removed: the run is still listed, and still
	// answers.
	code, raw = c.call(http.MethodDelete, "api/projects/"+histProject+"/environments/"+histEnv, nil)
	require.True(t, code >= 200 && code < 300, "DELETE environment %s: %d %s", histEnv, code, raw)
	waitFor(t, environmentGoneWait, "namespace "+histNamespace+" to be gone", func() bool {
		return namespaceGone(t, histNamespace)
	})
	row := histRunRow(c, uid)
	require.NotNil(t, row, "run %s listed after its environment was removed", uid)
	require.Equal(t, histEnv, row.Environment)
	require.Equal(t, history.PhaseSucceeded, row.Phase)
	require.False(t, row.Live)
	requireRecordedRun(histEnv)

	// 8. Compaction of the current hour: Parquet present, the run's JSON
	// gone, its row in runs (and the mints) unchanged.
	qAll := fmt.Sprintf(`SELECT * FROM runs WHERE uid = '%s'`, uid)
	before := c.sql(qAll)
	require.Len(t, before.Rows, 1)
	beforeJSON := runJSONKeys(t, uid)
	t.Logf("run %s has %d JSON records before the forced compaction", uid, len(beforeJSON))
	forceCompaction(t)
	waitFor(t, histCompactWait, "the JSON records of run "+uid+" to be compacted", func() bool {
		return len(runJSONKeys(t, uid)) == 0
	})
	var parts []string
	withStore(t, func(s *objstore.S3) error {
		parts = parts[:0]
		objs, err := s.List(context.Background(), keyPrefix+"/history/runs/compact/")
		for _, o := range objs {
			if strings.HasSuffix(o.Key, ".parquet") {
				parts = append(parts, o.Key)
			}
		}
		return err
	})
	require.NotEmpty(t, parts, "Parquet parts after the compaction")
	t.Logf("%d Parquet parts of run records", len(parts))
	beforeJSONBytes, err := json.Marshal(before)
	require.NoError(t, err)
	var after histQuery
	waitFor(t, histMirrorWait, "runs to show run "+uid+" as before the compaction", func() bool {
		after = c.sql(qAll)
		b, err := json.Marshal(after)
		require.NoError(t, err)
		return bytes.Equal(b, beforeJSONBytes)
	})
	require.Equal(t, mints, num(t, c.sql(qMints).row()["n"]), "gen's mints after the compaction")
}

// runJSONKeys are the run record JSON objects of uid not compacted yet.
func runJSONKeys(t *testing.T, uid string) []string {
	t.Helper()
	var keys []string
	withStore(t, func(s *objstore.S3) error {
		keys = keys[:0]
		days, err := s.ListDirs(context.Background(), keyPrefix+"/history/runs/")
		if err != nil {
			return err
		}
		for _, d := range days {
			if !strings.HasPrefix(d, "day=") {
				continue
			}
			objs, err := s.List(context.Background(), keyPrefix+"/history/runs/"+d+"/"+uid+"/")
			if err != nil {
				return err
			}
			for _, o := range objs {
				keys = append(keys, o.Key)
			}
		}
		return nil
	})
	return keys
}

// setSystemArg adds arg to the first container of system Deployment app
// (on) or removes it (off), unless it already is so; it reports whether
// it changed the Deployment.
func setSystemArg(ctx context.Context, app, arg string, on bool) (bool, error) {
	changed := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		changed = false
		var d appsv1.Deployment
		if err := cluster.c.Get(ctx, types.NamespacedName{Namespace: names.SystemNamespace, Name: app}, &d); err != nil {
			return err
		}
		c := &d.Spec.Template.Spec.Containers[0]
		args := slices.DeleteFunc(slices.Clone(c.Args), func(a string) bool { return a == arg })
		if on {
			args = append(args, arg)
		}
		if slices.Equal(args, c.Args) {
			return nil
		}
		c.Args = args
		changed = true
		return cluster.c.Update(ctx, &d)
	})
	return changed, err
}

// withSystemArg adds arg to system Deployment app for the rest of the
// test and waits for the rollout; at cleanup it removes it again and
// waits for that rollout.
func withSystemArg(t *testing.T, app, arg string) {
	t.Helper()
	t.Cleanup(func() {
		if _, err := setSystemArg(context.Background(), app, arg, false); err != nil {
			t.Errorf("removing %s from %s: %v", arg, app, err)
			return
		}
		if out, err := cluster.rollout(app); err != nil {
			t.Errorf("rollout of %s without %s: %v: %s", app, arg, err, out)
		}
	})
	_, err := setSystemArg(ctx(t), app, arg, true)
	require.NoError(t, err)
	rolloutStatus(t, app)
	t.Logf("%s runs with %s", app, arg)
}

// forceCompaction adds the test-only --history-compact-settle=-1h to the
// coordinators, so that their next compaction (every minute, the overlay's
// --history-compact-interval) takes the current hour.
func forceCompaction(t *testing.T) {
	t.Helper()
	withSystemArg(t, coordinatorApp, histCompactSettleArg)
}

// removeHistoryLeftovers deletes the Project and the Credential a killed
// earlier run left behind, and takes the test's flags off the
// coordinators and the operator.
func removeHistoryLeftovers(t *testing.T) {
	t.Helper()
	err := cluster.c.Delete(ctx(t), &v1.Credential{ObjectMeta: metav1.ObjectMeta{Name: histCredential}})
	require.True(t, err == nil || apierrors.IsNotFound(err), "deleting credential %s: %v", histCredential, err)
	for _, a := range []struct{ app, arg string }{{coordinatorApp, histCompactSettleArg}, {operatorApp, keepEndedArg}} {
		changed, err := setSystemArg(ctx(t), a.app, a.arg, false)
		require.NoError(t, err)
		if changed {
			t.Logf("removed %s left on %s by an earlier run", a.arg, a.app)
			rolloutStatus(t, a.app)
		}
	}
	perr := cluster.c.Get(ctx(t), types.NamespacedName{Name: histProject}, &v1.Project{})
	if apierrors.IsNotFound(perr) && namespaceGone(t, histNamespace) && namespaceGone(t, histOtherNS) {
		return
	}
	t.Logf("removing project %s left by an earlier run", histProject)
	deleteNamedProject(t, histProject, histNamespace, histOtherNS)
}
