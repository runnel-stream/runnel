//go:build kind

package kind

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// Alerts end to end (make test-kind KIND_RUN='TestAlertsOnKind'): Notifiers
// written through the console's Bundle post to a receiver inside the
// cluster (test/progs/hooksink), which the operator may reach only because
// the test adds the test-only --notify-allow-any-address-for-tests to it
// for its own run.
const (
	alertsProject   = "alerts-e2e"
	alertsEnv       = "dev"
	alertsNamespace = alertsProject + "-" + alertsEnv
	// alertsSinkNamespace holds the receiver: a plain namespace, not an
	// environment.
	alertsSinkNamespace = "alerts-e2e-sink"
	alertsSinkName      = "hooksink"
	alertsSinkPort      = 8080
	// alertsFlakyPath is the receiver path that answers 503 to its first
	// two requests.
	alertsFlakyPath  = "flaky"
	alertsFlakyFails = 2
	alertsSigningKey = "s3cret"

	alertsFailsPipeline = "fails"
	alertsWorksPipeline = "works"
	alertsQueue         = "fails-q"
	alertsFailNode      = "boom"

	// The Notifiers: ops (json, signed, every Pipeline, failed), chat
	// (slack, failed and succeeded of works), retry (json to the flaky
	// path, succeeded of works), foreign (a Secret the test strips of the
	// console's label, never Ready; it names a Pipeline that does not
	// exist, so it serves nothing).
	alertsOps     = "ops"
	alertsChat    = "chat"
	alertsRetry   = "retry"
	alertsForeign = "foreign"

	// alertsReadyWait bounds a new Notifier's Ready condition in the view.
	alertsReadyWait = time.Minute
	// alertsRunWait bounds a short Run from its creation to its end.
	alertsRunWait = 2 * time.Minute
	// alertsDeliverWait bounds a delivery after its Run ended.
	alertsDeliverWait = time.Minute
	// alertsRetryWait bounds the flaky delivery's third try after its Run
	// ended: waits of about 10 s and 30 s, and the first try.
	alertsRetryWait = 2 * time.Minute
	// alertsQueueWait bounds a queue item's two failed attempts.
	alertsQueueWait = 3 * time.Minute
	// alertsQuietFor is how long a suspended Notifier is watched for a
	// delivery after its Run ended.
	alertsQuietFor = 30 * time.Second

	alertsTestOnlySuffix = "(any address allowed: test-only flag)"
)

// hookRecord is a request hooksink received (test/progs/hooksink).
type hookRecord struct {
	Seq     int         `json:"seq"`
	Time    time.Time   `json:"time"`
	Method  string      `json:"method"`
	Path    string      `json:"path"`
	Headers http.Header `json:"headers"`
	Body    string      `json:"body"`
	Status  int         `json:"status"`
}

// alertsView is a Notifier of the environment view, the fields read here.
type alertsView struct {
	Name         string `json:"name"`
	Suspend      bool   `json:"suspend"`
	Ready        bool   `json:"ready"`
	Message      string `json:"message"`
	Delivered    int64  `json:"delivered"`
	Failed       int64  `json:"failed"`
	LastDelivery *struct {
		Run       string `json:"run"`
		Event     string `json:"event"`
		Delivered bool   `json:"delivered"`
	} `json:"lastDelivery"`
}

// alertsPayload is the json body of a delivery, the fields read here.
type alertsPayload struct {
	Version     int    `json:"version"`
	Event       string `json:"event"`
	Project     string `json:"project"`
	Environment string `json:"environment"`
	Run         *struct {
		Name     string `json:"name"`
		UID      string `json:"uid"`
		Pipeline string `json:"pipeline"`
		Phase    string `json:"phase"`
		Queue    string `json:"queue"`
	} `json:"run"`
	FailedNodes []struct {
		ID      string `json:"id"`
		Message string `json:"message"`
	} `json:"failedNodes"`
}

// TestAlertsOnKind: in a project made through the console, with the
// operator running the test-only flag, Notifiers written into the Bundle
// become Ready (the message saying the flag is on), and one naming a
// Secret that no longer carries the console's label is not Ready
// (SecretNotFromConsole). The console's test route gets a signed test
// delivery through. A failed Run is posted once to ops, signed, with its
// failed node, and to no one else; a succeeded Run of works is posted to
// chat as a Slack line, and to retry on its third try after two 503s,
// about 10 s and 30 s apart. A queue item that fails both its attempts is
// posted once, for its last attempt's Run. A suspended ops posts nothing
// for a failed Run, whose entry is Skipped. The webhook path is in no
// operator or console log, event, status, view or Bundle. The Notifiers
// are deleted through the Bundle. About 6 minutes.
func TestAlertsOnKind(t *testing.T) {
	removeAlertsLeftovers(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpAlerts(t)
		}
		deleteNamedProject(t, alertsProject, alertsNamespace)
		deleteSinkNamespace(t)
	})
	withSystemArg(t, operatorApp, "--"+names.NotifyAnyAddressFlag)

	marker := randHex(8)
	hookPath := "e2e-" + marker
	sinkBase := fmt.Sprintf("http://%s.%s.svc:%d/hook/", alertsSinkName, alertsSinkNamespace, alertsSinkPort)
	sink := startHookSink(t)

	c := openConsole(t)
	envPath := "api/envs/" + alertsProject + "/" + alertsEnv

	// 1. The project, Ready; the Secrets set in the console; foreign
	// stripped of the console's label by hand.
	code, body := c.call(http.MethodPost, "api/projects", map[string]any{
		"name":         alertsProject,
		"environments": []map[string]string{{"name": alertsEnv}},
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
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, alertsNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))

	putAlertsSecret(t, c, envPath, "hook", map[string]string{"url": sinkBase + hookPath, "key": alertsSigningKey})
	putAlertsSecret(t, c, envPath, "flaky", map[string]string{"url": sinkBase + alertsFlakyPath})
	putAlertsSecret(t, c, envPath, alertsForeign, map[string]string{"url": sinkBase + "foreign-" + marker})
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: alertsNamespace, Name: alertsForeign}}
	require.NoError(t, cluster.c.Patch(ctx(t), foreign, client.RawPatch(types.MergePatchType,
		[]byte(`{"metadata":{"labels":{"`+names.LabelManagedBy+`":null}}}`))))

	// 2. The Pipelines and the Notifiers, through the Bundle.
	putSchedObject(t, c, envPath, "pipeline", alertsFailsPipeline, alertsPipeline(alertsFailsPipeline, alertsFailNode, "echo boom from the e2e test >&2; exit 1"))
	putSchedObject(t, c, envPath, "pipeline", alertsWorksPipeline, alertsPipeline(alertsWorksPipeline, "ok", "echo ok"))
	opsObj := notifierObject(alertsOps, map[string]any{"format": "json",
		"secretRef": map[string]any{"name": "hook", "signingKey": "key"}})
	putSchedObject(t, c, envPath, "notifier", alertsOps, opsObj)
	putSchedObject(t, c, envPath, "notifier", alertsChat, notifierObject(alertsChat, map[string]any{"format": "slack",
		"events": []string{"failed", "succeeded"}, "pipelines": []string{alertsWorksPipeline},
		"secretRef": map[string]any{"name": "hook"}}))
	putSchedObject(t, c, envPath, "notifier", alertsRetry, notifierObject(alertsRetry, map[string]any{"format": "json",
		"events": []string{"succeeded"}, "pipelines": []string{alertsWorksPipeline},
		"secretRef": map[string]any{"name": "flaky"}}))
	putSchedObject(t, c, envPath, "notifier", alertsForeign, notifierObject(alertsForeign, map[string]any{"format": "json",
		"pipelines": []string{"absent"}, "secretRef": map[string]any{"name": alertsForeign}}))

	// 3. Ready within a minute, each message saying the test-only flag is
	// on; foreign not Ready, reason SecretNotFromConsole.
	waitForState(t, alertsReadyWait, "notifiers ops, chat and retry Ready and foreign not", func() (bool, string) {
		views := alertsViews(t, c, envPath)
		text := fmt.Sprintf("%+v", views)
		for _, name := range []string{alertsOps, alertsChat, alertsRetry} {
			v, ok := views[name]
			if !ok || !v.Ready || !strings.HasSuffix(v.Message, alertsTestOnlySuffix) {
				return false, text
			}
		}
		f, ok := views[alertsForeign]
		return ok && !f.Ready && strings.HasSuffix(f.Message, alertsTestOnlySuffix) &&
			strings.Contains(f.Message, "was not set in the console"), text
	})
	var fn v1.Notifier
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: alertsNamespace, Name: alertsForeign}, &fn))
	cond := meta.FindStatusCondition(fn.Status.Conditions, v1.ConditionReady)
	require.NotNil(t, cond, "notifier %s has no Ready condition", alertsForeign)
	require.Equal(t, metav1.ConditionFalse, cond.Status)
	require.Equal(t, "SecretNotFromConsole", cond.Reason, "Ready of %s: %s", alertsForeign, cond.Message)
	uids := map[string]types.UID{}
	for _, name := range []string{alertsOps, alertsChat, alertsRetry} {
		var n v1.Notifier
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: alertsNamespace, Name: name}, &n))
		uids[name] = n.UID
	}

	// 4. A test delivery through the console: 200, delivered; one signed
	// test record.
	code, body = c.call(http.MethodPost, envPath+"/notifiers/"+alertsOps+"/test", struct{}{})
	require.Equal(t, http.StatusOK, code, "POST notifiers/%s/test: %s", alertsOps, body)
	var answer struct {
		Delivered  bool   `json:"delivered"`
		HTTPStatus int    `json:"httpStatus"`
		Message    string `json:"message"`
	}
	require.NoError(t, json.Unmarshal(body, &answer), "test answer: %s", body)
	require.True(t, answer.Delivered, "test answer: %s", body)
	require.Equal(t, http.StatusNoContent, answer.HTTPStatus, "test answer: %s", body)
	tests := filterRecords(sink.records(t), func(r hookRecord) bool { return r.Headers.Get("X-Runnel-Event") == "test" })
	require.Len(t, tests, 1, "test records: %+v", tests)
	requireSignedJSON(t, tests[0], hookPath)
	require.True(t, strings.HasPrefix(tests[0].Headers.Get("X-Runnel-Delivery"), "test-"), "delivery id %q", tests[0].Headers.Get("X-Runnel-Delivery"))
	tp := payloadOf(t, tests[0])
	require.Equal(t, "test", tp.Event)
	require.Nil(t, tp.Run, "test payload: %s", tests[0].Body)
	require.Equal(t, alertsProject, tp.Project)
	require.Equal(t, alertsEnv, tp.Environment)

	// 5. A failed Run: one record from ops, signed, with its failed node;
	// none from chat or retry; its entry Delivered.
	fails1 := startAlertsRun(t, alertsFailsPipeline, "fails-1")
	requirePhase(t, v1.RunFailed, waitFinished(t, fails1, alertsRunWait))
	opsFails1 := deliveryID(fails1.UID, uids[alertsOps])
	rec := sink.waitOne(t, alertsDeliverWait, "the ops delivery of "+fails1.Name, opsFails1)
	requireSignedJSON(t, rec, hookPath)
	require.Equal(t, "failed", rec.Headers.Get("X-Runnel-Event"))
	require.Equal(t, http.StatusNoContent, rec.Status)
	p := payloadOf(t, rec)
	require.Equal(t, 1, p.Version)
	require.Equal(t, "failed", p.Event)
	require.Equal(t, alertsProject, p.Project)
	require.Equal(t, alertsEnv, p.Environment)
	require.NotNil(t, p.Run, "payload: %s", rec.Body)
	require.Equal(t, fails1.Name, p.Run.Name)
	require.Equal(t, string(fails1.UID), p.Run.UID)
	require.Equal(t, alertsFailsPipeline, p.Run.Pipeline)
	require.Equal(t, string(v1.RunFailed), p.Run.Phase)
	require.NotEmpty(t, p.FailedNodes, "payload: %s", rec.Body)
	require.Equal(t, alertsFailNode, p.FailedNodes[0].ID)
	waitEntry(t, fails1, alertsOps, v1.NotificationDelivered)
	r := getRun(t, fails1)
	require.Len(t, r.Status.Notifications, 1, "notifications of %s: %+v", r.Name, r.Status.Notifications)
	require.Equal(t, int32(1), r.Status.Notifications[0].Tries)
	require.Empty(t, sink.byID(t, deliveryID(fails1.UID, uids[alertsChat])), "chat posted for %s", fails1.Name)

	// 6. A succeeded Run of works: one Slack line from chat; retry starts
	// its tries (checked after the queue).
	works1 := startAlertsRun(t, alertsWorksPipeline, "works-1")
	requirePhase(t, v1.RunSucceeded, waitFinished(t, works1, alertsRunWait))
	worksEnded := time.Now()
	rec = sink.waitOne(t, alertsDeliverWait, "the chat delivery of "+works1.Name, deliveryID(works1.UID, uids[alertsChat]))
	require.Equal(t, hookPath, rec.Path)
	require.Equal(t, "succeeded", rec.Headers.Get("X-Runnel-Event"))
	require.Empty(t, rec.Headers.Get("X-Runnel-Signature"), "a slack delivery is not signed")
	var slack map[string]string
	require.NoError(t, json.Unmarshal([]byte(rec.Body), &slack), "slack body: %s", rec.Body)
	require.Len(t, slack, 1, "slack body: %s", rec.Body)
	require.Equal(t, fmt.Sprintf("Run %s of %s in %s/%s succeeded", works1.Name, alertsWorksPipeline, alertsProject, alertsEnv), slack["text"])
	require.Empty(t, sink.byID(t, deliveryID(works1.UID, uids[alertsOps])), "ops (events [failed]) posted for %s", works1.Name)

	// 7. A queue item that fails both attempts: one ops record, for the
	// second attempt's Run; none for the first.
	putSchedObject(t, c, envPath, "queue", alertsQueue, map[string]any{
		"apiVersion": v1.GroupVersion.String(), "kind": "Queue",
		"metadata": map[string]any{"name": alertsQueue},
		"spec": map[string]any{"pipelineRef": map[string]any{"name": alertsFailsPipeline},
			"maxAttempts": 2, "maxRestarts": 0, "retryBackoff": map[string]any{"min": "1s", "max": "1s"},
			"keepRuns": "10m"},
	})
	itemsPath := envPath + "/queues/" + alertsQueue + "/items"
	waitForState(t, time.Minute, "POST "+itemsPath+" to take the item", func() (bool, string) {
		code, body := c.call(http.MethodPost, itemsPath, map[string]any{"items": []map[string]any{{"key": "one", "data": map[string]any{}}}})
		return code == http.StatusOK, fmt.Sprintf("%d %s", code, body)
	})
	var last v1.Run
	waitForState(t, alertsQueueWait, "a Run of queue "+alertsQueue+" marked failed for good", func() (bool, string) {
		runs := queueRuns(t)
		for _, r := range runs {
			if r.Annotations[names.AnnotationQueueItemState] == "failed" {
				last = r
				return true, ""
			}
		}
		return false, fmt.Sprintf("runs %v", runNames(runs))
	})
	rec = sink.waitOne(t, alertsDeliverWait, "the ops delivery of queue run "+last.Name, deliveryID(last.UID, uids[alertsOps]))
	requireSignedJSON(t, rec, hookPath)
	qp := payloadOf(t, rec)
	require.Equal(t, last.Name, qp.Run.Name)
	require.Equal(t, alertsQueue, qp.Run.Queue)
	runs := queueRuns(t)
	require.Len(t, runs, 2, "runs of queue %s: %v", alertsQueue, runNames(runs))
	for _, r := range runs {
		if r.UID == last.UID {
			continue
		}
		require.Empty(t, r.Annotations[names.AnnotationQueueItemState], "first attempt %s", r.Name)
		require.Empty(t, r.Status.Notifications, "first attempt %s", r.Name)
		require.Empty(t, sink.byID(t, deliveryID(r.UID, uids[alertsOps])), "ops posted for the first attempt %s", r.Name)
	}

	// 8. retry: two 503s, then 204, about 10 s and 30 s apart; its entry
	// Delivered after 3 tries.
	retryID := deliveryID(works1.UID, uids[alertsRetry])
	waitForState(t, alertsRetryWait-time.Since(worksEnded), "three tries of retry for "+works1.Name, func() (bool, string) {
		got := sink.byID(t, retryID)
		return len(got) >= 3, fmt.Sprintf("%d tries", len(got))
	})
	tries := sink.byID(t, retryID)
	require.Len(t, tries, 3, "tries of retry: %+v", tries)
	for i, want := range []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusNoContent} {
		require.Equal(t, alertsFlakyPath, tries[i].Path)
		require.Equal(t, want, tries[i].Status, "try %d", i+1)
		require.Empty(t, tries[i].Headers.Get("X-Runnel-Signature"), "retry has no signing key")
		require.Equal(t, tries[0].Body, tries[i].Body, "try %d body", i+1)
	}
	gap1, gap2 := tries[1].Time.Sub(tries[0].Time), tries[2].Time.Sub(tries[1].Time)
	t.Logf("retry: waits %s and %s", gap1, gap2)
	require.True(t, gap1 >= 10*time.Second && gap1 < 20*time.Second, "first wait %s", gap1)
	require.True(t, gap2 >= 30*time.Second && gap2 < 45*time.Second, "second wait %s", gap2)
	e := waitEntry(t, works1, alertsRetry, v1.NotificationDelivered)
	require.Equal(t, int32(3), e.Tries)
	require.Equal(t, int32(http.StatusNoContent), e.HTTPStatus)

	// 9. ops suspended: a failed Run gets a Skipped entry and no record.
	suspended := deepCopyMap(t, opsObj)
	suspended["spec"].(map[string]any)["suspend"] = true
	putSchedObject(t, c, envPath, "notifier", alertsOps, suspended)
	waitForState(t, alertsReadyWait, "ops shown suspended", func() (bool, string) {
		v := alertsViews(t, c, envPath)[alertsOps]
		return v.Suspend, fmt.Sprintf("%+v", v)
	})
	fails2 := startAlertsRun(t, alertsFailsPipeline, "fails-2")
	requirePhase(t, v1.RunFailed, waitFinished(t, fails2, alertsRunWait))
	fails2Ended := time.Now()
	e = waitEntry(t, fails2, alertsOps, v1.NotificationSkipped)
	require.Equal(t, "notifier suspended", e.Message)
	time.Sleep(time.Until(fails2Ended.Add(alertsQuietFor)))
	require.Empty(t, sink.byID(t, deliveryID(fails2.UID, uids[alertsOps])), "suspended ops posted for %s", fails2.Name)
	require.Len(t, sink.byID(t, opsFails1), 1, "ops records for %s", fails1.Name)

	// 10. The webhook path is nowhere: the operator's and the console's
	// logs, the environment's events, Notifiers and Runs, the view and
	// the Bundle.
	secretPart := "/hook/" + hookPath
	for _, app := range []string{names.OperatorName, names.ConsoleName} {
		out, err := cluster.kubectlOutput("-n", names.SystemNamespace, "logs", "-l", names.LabelAppName+"="+app,
			"--all-containers", "--tail=-1")
		require.NoError(t, err, "logs of %s: %s", app, out)
		require.NotContains(t, out, secretPart, "logs of %s", app)
		require.NotContains(t, out, marker, "logs of %s", app)
	}
	for _, what := range []string{"events", "notifiers." + names.APIGroup, "runs." + names.APIGroup} {
		out, err := cluster.kubectlOutput("-n", alertsNamespace, "get", what, "-o", "yaml")
		require.NoError(t, err, "get %s: %s", what, out)
		require.NotContains(t, out, marker, "%s of %s", what, alertsNamespace)
	}
	for _, path := range []string{envPath, envPath + "/bundle"} {
		code, body := c.call(http.MethodGet, path, nil)
		require.Equal(t, http.StatusOK, code, "GET %s: %s", path, body)
		require.NotContains(t, string(body), marker, "GET %s", path)
	}

	// 11. The Notifiers deleted through the Bundle.
	for _, name := range []string{alertsOps, alertsChat, alertsRetry, alertsForeign} {
		code, body := c.call(http.MethodDelete, envPath+"/bundle/notifier/"+name+"?wait=60", nil)
		require.Equal(t, http.StatusOK, code, "DELETE notifier %s: %s", name, body)
		waitForState(t, bundleAppliedWait, "notifier "+name+" gone from the cluster", func() (bool, string) {
			err := cluster.c.Get(ctx(t), types.NamespacedName{Namespace: alertsNamespace, Name: name}, &v1.Notifier{})
			return apierrors.IsNotFound(err), fmt.Sprintf("get: %v", err)
		})
	}
}

// alertsPipeline is a Pipeline of one node of the test programs' image
// that runs script with sh.
func alertsPipeline(name, node, script string) v1.Pipeline {
	n := source(node, testprogs, v1.RecoveryReplay, "sh", "-c", script)
	n.Resources = smallResources()
	return v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1.PipelineSpec{Nodes: []v1.Node{n}},
	}
}

// notifierObject is the Bundle object of Notifier name with spec.
func notifierObject(name string, spec map[string]any) map[string]any {
	return map[string]any{
		"apiVersion": v1.GroupVersion.String(), "kind": "Notifier",
		"metadata": map[string]any{"name": name},
		"spec":     spec,
	}
}

// putAlertsSecret sets Secret name in the console; a 409 (the Bundle not
// made yet) is retried.
func putAlertsSecret(t *testing.T, c *consoleClient, envPath, name string, data map[string]string) {
	t.Helper()
	path := envPath + "/secrets/" + name
	waitForState(t, time.Minute, "PUT "+path, func() (bool, string) {
		code, body := c.call(http.MethodPut, path, map[string]any{"data": data})
		if code == http.StatusConflict {
			return false, fmt.Sprintf("%d %s", code, body)
		}
		require.Equal(t, http.StatusNoContent, code, "PUT %s: %s", path, body)
		return true, ""
	})
}

// startAlertsRun creates a top-level Run of pipeline with maxRestarts 0.
func startAlertsRun(t *testing.T, pipeline, name string) *v1.Run {
	t.Helper()
	run := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Namespace: alertsNamespace, Name: name},
		Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipeline}, MaxRestarts: restarts(0)},
	}
	require.NoError(t, cluster.c.Create(ctx(t), run))
	t.Logf("started run %s/%s (uid %s)", alertsNamespace, name, run.UID)
	return run
}

// waitEntry waits until run's status.notifications entry of notifier is
// in state, and returns it.
func waitEntry(t *testing.T, run *v1.Run, notifier string, state v1.NotificationState) v1.RunNotification {
	t.Helper()
	var got v1.RunNotification
	waitForState(t, alertsDeliverWait, "run "+run.Name+" entry "+notifier+" "+string(state), func() (bool, string) {
		r := getRun(t, run)
		for _, e := range r.Status.Notifications {
			if e.Notifier == notifier {
				got = e
				return e.State == state, fmt.Sprintf("%+v", e)
			}
		}
		return false, fmt.Sprintf("entries %+v", r.Status.Notifications)
	})
	return got
}

// queueRuns are the Runs of alertsQueue.
func queueRuns(t *testing.T) []v1.Run {
	t.Helper()
	var list v1.RunList
	require.NoError(t, cluster.c.List(ctx(t), &list, client.InNamespace(alertsNamespace),
		client.MatchingLabels{names.LabelQueue: alertsQueue}))
	return list.Items
}

// alertsViews are the Notifiers of the environment view, by name.
func alertsViews(t *testing.T, c *consoleClient, envPath string) map[string]alertsView {
	t.Helper()
	code, body := c.call(http.MethodGet, envPath, nil)
	require.Equal(t, http.StatusOK, code, "GET %s: %s", envPath, body)
	var v struct {
		Notifiers []alertsView `json:"notifiers"`
	}
	require.NoError(t, json.Unmarshal(body, &v), "GET %s: %s", envPath, body)
	out := map[string]alertsView{}
	for _, n := range v.Notifiers {
		out[n.Name] = n
	}
	return out
}

// deliveryID is X-Runnel-Delivery as the guide gives it: the first 32
// hex characters of SHA-256 of "<run uid>/<notifier uid>".
func deliveryID(run, notifier types.UID) string {
	sum := sha256.Sum256([]byte(string(run) + "/" + string(notifier)))
	return hex.EncodeToString(sum[:16])
}

// requireSignedJSON asserts rec is a json delivery to path signed with
// alertsSigningKey, checked as a receiver would: HMAC-SHA256 of the raw
// body, compared in constant time.
func requireSignedJSON(t *testing.T, rec hookRecord, path string) {
	t.Helper()
	require.Equal(t, http.MethodPost, rec.Method)
	require.Equal(t, path, rec.Path)
	require.Equal(t, "application/json", rec.Headers.Get("Content-Type"))
	require.Equal(t, "runnel-notifier/1", rec.Headers.Get("User-Agent"))
	require.NotEmpty(t, rec.Headers.Get("X-Runnel-Delivery"))
	mac := hmac.New(sha256.New, []byte(alertsSigningKey))
	mac.Write([]byte(rec.Body))
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	got := rec.Headers.Get("X-Runnel-Signature")
	require.True(t, hmac.Equal([]byte(want), []byte(got)), "signature %q, want %q, body %s", got, want, rec.Body)
}

func payloadOf(t *testing.T, rec hookRecord) alertsPayload {
	t.Helper()
	var p alertsPayload
	require.NoError(t, json.Unmarshal([]byte(rec.Body), &p), "body: %s", rec.Body)
	return p
}

func filterRecords(recs []hookRecord, keep func(hookRecord) bool) []hookRecord {
	var out []hookRecord
	for _, r := range recs {
		if keep(r) {
			out = append(out, r)
		}
	}
	return out
}

// hookSink is the receiver pod; its records are read with hooksink -get
// from inside the pod.
type hookSink struct{ pod *corev1.Pod }

// startHookSink creates alertsSinkNamespace with the hooksink Pod and its
// Service, and waits until it answers.
func startHookSink(t *testing.T) *hookSink {
	t.Helper()
	require.NoError(t, cluster.c.Create(ctx(t), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: alertsSinkNamespace}}))
	labels := map[string]string{names.LabelAppName: alertsSinkName}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: alertsSinkName, Namespace: alertsSinkNamespace, Labels: labels},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  ptr(false),
			TerminationGracePeriodSeconds: ptr(int64(5)),
			Containers: []corev1.Container{{
				Name: alertsSinkName, Image: testprogs,
				Command:   []string{"hooksink", "-listen", fmt.Sprintf(":%d", alertsSinkPort), "-fail-first", fmt.Sprintf("%s=%d", alertsFlakyPath, alertsFlakyFails)},
				Ports:     []corev1.ContainerPort{{ContainerPort: alertsSinkPort}},
				Resources: smallResources(),
			}},
		},
	}
	require.NoError(t, cluster.c.Create(ctx(t), pod))
	require.NoError(t, cluster.c.Create(ctx(t), &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: alertsSinkName, Namespace: alertsSinkNamespace},
		Spec: corev1.ServiceSpec{Selector: labels, Ports: []corev1.ServicePort{{
			Port: alertsSinkPort, TargetPort: intstr.FromInt32(alertsSinkPort)}}},
	}))
	s := &hookSink{pod: pod}
	waitForState(t, 2*time.Minute, "hooksink to answer", func() (bool, string) {
		var p corev1.Pod
		require.NoError(t, cluster.c.Get(ctx(t), client.ObjectKeyFromObject(pod), &p))
		if p.Status.Phase != corev1.PodRunning {
			return false, fmt.Sprintf("phase %s %s", p.Status.Phase, p.Status.Message)
		}
		_, err := s.fetch()
		return err == nil, fmt.Sprintf("%v", err)
	})
	return s
}

func (s *hookSink) fetch() ([]hookRecord, error) {
	args := []string{"-n", s.pod.Namespace, "exec", s.pod.Name, "-c", alertsSinkName, "--",
		"hooksink", "-get", fmt.Sprintf("http://127.0.0.1:%d/received", alertsSinkPort)}
	cmd := cluster.kubectl(args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("kubectl %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	var recs []hookRecord
	if err := json.Unmarshal(out, &recs); err != nil {
		return nil, fmt.Errorf("records: %w: %s", err, out)
	}
	return recs, nil
}

// records reads what hooksink received, retried for 30 s.
func (s *hookSink) records(t *testing.T) []hookRecord {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		recs, err := s.fetch()
		if err == nil {
			return recs
		}
		if time.Now().After(deadline) {
			t.Fatalf("reading hooksink: %v", err)
		}
		time.Sleep(time.Second)
	}
}

// byID are the records with X-Runnel-Delivery id, oldest first.
func (s *hookSink) byID(t *testing.T, id string) []hookRecord {
	t.Helper()
	return filterRecords(s.records(t), func(r hookRecord) bool { return r.Headers.Get("X-Runnel-Delivery") == id })
}

// waitOne waits for a record with X-Runnel-Delivery id and requires that
// there is exactly one.
func (s *hookSink) waitOne(t *testing.T, timeout time.Duration, what, id string) hookRecord {
	t.Helper()
	var got []hookRecord
	waitForState(t, timeout, what, func() (bool, string) {
		got = s.byID(t, id)
		return len(got) > 0, "no record"
	})
	require.Len(t, got, 1, "%s: %+v", what, got)
	return got[0]
}

// deleteSinkNamespace deletes alertsSinkNamespace and waits until it is
// gone. It runs at cleanup, when t's context has ended, so it uses its
// own.
func deleteSinkNamespace(t *testing.T) {
	t.Helper()
	bg := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: alertsSinkNamespace}}
	if err := cluster.c.Delete(bg, ns); err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting namespace %s: %v", alertsSinkNamespace, err)
		return
	}
	deadline := time.Now().Add(2 * time.Minute)
	for !apierrors.IsNotFound(cluster.c.Get(bg, client.ObjectKeyFromObject(ns), &corev1.Namespace{})) {
		if time.Now().After(deadline) {
			t.Errorf("namespace %s still there 2m after its deletion", alertsSinkNamespace)
			return
		}
		time.Sleep(pollEvery)
	}
}

// removeAlertsLeftovers takes the test-only flag off the operator and
// deletes the project and the sink namespace a killed earlier run left
// behind.
func removeAlertsLeftovers(t *testing.T) {
	t.Helper()
	changed, err := setSystemArg(ctx(t), operatorApp, "--"+names.NotifyAnyAddressFlag, false)
	require.NoError(t, err)
	if changed {
		t.Logf("removed --%s left on %s by an earlier run", names.NotifyAnyAddressFlag, operatorApp)
		rolloutStatus(t, operatorApp)
	}
	if !namespaceGone(t, alertsSinkNamespace) {
		t.Logf("removing namespace %s left by an earlier run", alertsSinkNamespace)
		deleteSinkNamespace(t)
	}
	err = cluster.c.Get(ctx(t), types.NamespacedName{Name: alertsProject}, &v1.Project{})
	if apierrors.IsNotFound(err) && namespaceGone(t, alertsNamespace) {
		return
	}
	t.Logf("removing project %s left by an earlier run", alertsProject)
	deleteNamedProject(t, alertsProject, alertsNamespace)
	require.False(t, t.Failed(), "the leftover project %s could not be removed", alertsProject)
}

// dumpAlerts prints the Bundle, the Notifiers, Runs and events of the
// environment, what hooksink received and the operator's and the console's
// last log lines.
func dumpAlerts(t *testing.T) {
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	section("bundle", "-n", alertsNamespace, "get", "bundles."+names.APIGroup, names.BundleName, "-o", "yaml")
	section("notifiers in "+alertsNamespace, "-n", alertsNamespace, "get", "notifiers."+names.APIGroup, "-o", "yaml")
	section("runs in "+alertsNamespace, "-n", alertsNamespace, "get", "runs."+names.APIGroup, "-o", "yaml")
	section("pods in "+alertsNamespace, "-n", alertsNamespace, "get", "pods", "-o", "wide")
	section("events in "+alertsNamespace, "-n", alertsNamespace, "get", "events", "--sort-by=.lastTimestamp")
	section("pods in "+alertsSinkNamespace, "-n", alertsSinkNamespace, "get", "pods", "-o", "wide")
	section("received by hooksink", "-n", alertsSinkNamespace, "exec", alertsSinkName, "-c", alertsSinkName, "--",
		"hooksink", "-get", fmt.Sprintf("http://127.0.0.1:%d/received", alertsSinkPort))
	for _, app := range []string{names.OperatorName, names.ConsoleName} {
		section("logs of "+app, "-n", names.SystemNamespace, "logs", "-l", names.LabelAppName+"="+app,
			"--all-containers", "--prefix", "--tail", projectLogTail)
	}
}
