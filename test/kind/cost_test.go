//go:build kind

package kind

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// The cost meter end to end (make test-kind-cost): the kind worker priced
// through the console, a run alone on it and a queue's runs beside it on
// the control plane, the points the operator's meter wrote, and what the
// console's cost routes make of them, checked against SQL over the view
// cost.

const (
	costProject   = "cost-e2e"
	costEnv       = "dev"
	costNamespace = costProject + "-" + costEnv
	// costClass is the NodeClass that selects the worker by costPoolLabel.
	costClass = "cost-e2e-worker"
	// costBurnPipeline's one node sleeps costBurnSeconds on the worker:
	// at least two whole minutes of the pod's life, whatever the second
	// it starts at.
	costBurnPipeline = "burn"
	costBurnNode     = "burn"
	costBurnSeconds  = 200
	// costItemPipeline is the queue's: a node that sleeps 3 s on the
	// control plane.
	costItemPipeline = "short"
	costQueue        = "items"
	costItems        = 6
	// costGroup is the PriceList entry of the worker: costPerHour, 3.6 an
	// hour, is 60,000 micros a minute. costAbsentGroup matches no machine.
	costGroup           = "cost-test"
	costAbsentGroup     = "absent"
	costPerHour         = "3.6"
	costMicrosPerMinute = 60_000
	costMinuteMillis    = 60_000
	// The labels the test puts on the worker (kind's nodes have no
	// instance type or spot label) and takes off at the end.
	costPoolLabel    = names.APIGroup + "/cost-test"
	costPoolValue    = "priced"
	costInstanceKey  = "node.kubernetes.io/instance-type"
	costInstanceType = "kind-test"
	costSpotKey      = "cloud.google.com/gke-spot"
	costSpotLabel    = costSpotKey + "=true"
	// costStoppedFor is how long the operator is kept at 0 replicas: a
	// little over two minutes, so that at least two whole minutes have no
	// meter.
	costStoppedFor = 130 * time.Second
)

const (
	// costRunWait bounds the burn run from its creation to its end.
	costRunWait = costBurnSeconds*time.Second + 3*time.Minute
	// costMinuteWait bounds a minute reaching the view cost: metered 5 s
	// after it ends, then the sidecar's next listing (every 5 s), with
	// room for a retried post.
	costMinuteWait = 3 * time.Minute
	// costQueueWait bounds the queue's runs being counted by
	// /api/cost/queues: they ended long before, their final records and
	// points need only be mirrored.
	costQueueWait = 3 * time.Minute
	// costRestartWait bounds the first minute metered after the operator
	// came back: its rollout, the leader's lease, and the first whole
	// minute it leads for.
	costRestartWait = 5 * time.Minute
)

// minuteNanos is a minute in nanoseconds, as SQL's epoch_ns counts.
const minuteNanos = int64(time.Minute)

// costAPIView is the body of GET /api/cost, the fields read here.
type costAPIView struct {
	Currency string `json:"currency"`
	Series   []struct {
		Key     string `json:"key"`
		Buckets []struct {
			TS              time.Time `json:"ts"`
			Amount          float64   `json:"amount"`
			MachineSeconds  float64   `json:"machineSeconds"`
			UnpricedSeconds float64   `json:"unpricedSeconds"`
		} `json:"buckets"`
	} `json:"series"`
	Gaps []struct {
		From time.Time `json:"from"`
		To   time.Time `json:"to"`
	} `json:"gaps"`
	Summary struct {
		Amount          float64    `json:"amount"`
		MachineSeconds  float64    `json:"machineSeconds"`
		UnpricedSeconds float64    `json:"unpricedSeconds"`
		AtLeast         bool       `json:"atLeast"`
		Today           float64    `json:"today"`
		BurnPerHour     *float64   `json:"burnPerHour"`
		BurnFrom        *time.Time `json:"burnFrom"`
		BurnTo          *time.Time `json:"burnTo"`
	} `json:"summary"`
}

// costQueueView is a queue of GET /api/cost/queues.
type costQueueView struct {
	Environment string   `json:"environment"`
	Queue       string   `json:"queue"`
	Spent       float64  `json:"spent"`
	EndedRuns   int64    `json:"endedRuns"`
	MeanPerRun  *float64 `json:"meanPerRun"`
	Waiting     *int64   `json:"waiting"`
	Projected   *float64 `json:"projected"`
}

// costMachineView is a group of GET /api/cost/machines.
type costMachineView struct {
	InstanceType    string  `json:"instanceType"`
	Spot            bool    `json:"spot"`
	SpotLabel       string  `json:"spotLabel"`
	Zone            string  `json:"zone"`
	MachineGroup    string  `json:"machineGroup"`
	Machines        int64   `json:"machines"`
	MachineSeconds  float64 `json:"machineSeconds"`
	UnpricedSeconds float64 `json:"unpricedSeconds"`
	Amount          float64 `json:"amount"`
}

// workerMinute is what the view cost holds of the worker in one minute.
type workerMinute struct {
	millis, micros, priced, points int64
}

// TestCostOnKind: the kind worker, labelled with an instance type and
// GKE's spot label, selected by a NodeClass and priced at 3.6 an hour
// through PUT /api/pricelist (created, then updated with If-Match; 428
// without it, 412 with a stale revision; the console's ServiceAccount may
// not delete it). A Pipeline whose one node sleeps 200 s on the worker,
// and a Queue of 6 short items on the control plane (unpriced) beside it.
// Then, from the view cost: every minute of the worker sums to 60
// machine-seconds and, once priced, to 60,000 micros; the run has at
// least two whole minutes there, its points carrying its project,
// environment, pipeline and UID, each with a tick. GET /api/cost over the
// priced stretch, for each grouping at 1m and 5m: the summary's amount
// is the sum of the series' buckets and of amountMicros through SQL,
// money fields are JSON numbers, 5m buckets fall on multiples of 5
// minutes, there is no gap, the burn rate is positive. The run route's
// cost is the SQL sum over its UID; /api/cost/machines lists the worker
// as one spot machine of its instance type and the control plane as
// unpriced; /api/cost/queues counts the queue's ended runs, with a mean,
// and its waiting items as the Queue's status. Last, the operator is
// stopped for a little over two minutes, and the PriceList deleted
// meanwhile: the stopped minutes are one gap, there is no gap before the
// first tick, and the first minute after the restart has the worker's
// machine-seconds without an amount, its summary "at least". About 10
// minutes.
func TestCostOnKind(t *testing.T) {
	testStart := time.Now()
	removeCostLeftovers(t)
	restoreSystemScale(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpCost(t)
		}
		deleteNamedProject(t, costProject, costNamespace)
		bg := context.Background()
		for _, o := range []client.Object{
			&v1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: costClass}},
			&v1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: names.PriceListName}},
		} {
			if err := cluster.c.Delete(bg, o); err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("deleting %T %s: %v", o, o.GetName(), err)
			}
		}
		if err := labelWorker(bg, false); err != nil {
			t.Errorf("taking the test's labels off %s: %v", WorkerNode, err)
		}
	})

	// 1. The worker labelled, and a NodeClass selecting it.
	require.NoError(t, labelWorker(ctx(t), true))
	require.NoError(t, cluster.c.Create(ctx(t), &v1.NodeClass{
		ObjectMeta: metav1.ObjectMeta{Name: costClass},
		Spec: v1.NodeClassSpec{
			Description:  "the kind worker, priced (end-to-end test " + t.Name() + ")",
			NodeSelector: map[string]string{costPoolLabel: costPoolValue},
			Tolerations: []corev1.Toleration{{
				Key: SpotTaintKey, Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}))

	// 2. The price list through the console, under its ServiceAccount:
	// created, refused without If-Match and with a stale revision,
	// updated with the right one. That ServiceAccount may not delete it.
	c := openConsole(t)
	consoleSA := "system:serviceaccount:" + names.SystemNamespace + ":" + names.ConsoleName
	for verb, want := range map[string]string{"update": "yes", "delete": "no"} {
		// The answer is the last line; kubectl may warn before it.
		out, _ := cluster.kubectlOutput("auth", "can-i", verb, "pricelists."+names.APIGroup, "--as", consoleSA)
		lines := strings.Split(strings.TrimSpace(out), "\n")
		require.Equal(t, want, strings.TrimSpace(lines[len(lines)-1]), "can %s %s pricelists: %s", consoleSA, verb, out)
	}
	worker := v1.MachinePrice{Name: costGroup, NodeSelector: map[string]string{costPoolLabel: costPoolValue}, PerHour: costPerHour}
	absent := v1.MachinePrice{Name: costAbsentGroup, NodeSelector: map[string]string{costPoolLabel: "nowhere"}, PerHour: "1"}
	code, body, _ := costCall(c, http.MethodPut, "api/pricelist", map[string]any{"currency": "USD", "machines": []v1.MachinePrice{worker}}, "")
	require.Equal(t, http.StatusCreated, code, "PUT api/pricelist (create): %s", body)
	var pl struct {
		Currency string            `json:"currency"`
		Machines []v1.MachinePrice `json:"machines"`
		Revision string            `json:"revision"`
	}
	require.NoError(t, json.Unmarshal(body, &pl))
	require.NotEmpty(t, pl.Revision, "PUT api/pricelist: %s", body)
	both := map[string]any{"currency": "USD", "machines": []v1.MachinePrice{worker, absent}}
	code, body, _ = costCall(c, http.MethodPut, "api/pricelist", both, "")
	require.Equal(t, http.StatusPreconditionRequired, code, "PUT api/pricelist without If-Match: %s", body)
	require.Contains(t, string(body), `"revision":"`+pl.Revision+`"`)
	stale := "1"
	if pl.Revision == stale {
		stale = "2"
	}
	code, body, _ = costCall(c, http.MethodPut, "api/pricelist", both, `"`+stale+`"`)
	require.Equal(t, http.StatusPreconditionFailed, code, "PUT api/pricelist with a stale revision: %s", body)
	code, body, hdr := costCall(c, http.MethodPut, "api/pricelist", both, `"`+pl.Revision+`"`)
	require.Equal(t, http.StatusOK, code, "PUT api/pricelist with If-Match: %s", body)
	require.NoError(t, json.Unmarshal(body, &pl))
	require.Len(t, pl.Machines, 2)
	require.Equal(t, `"`+pl.Revision+`"`, hdr.Get("ETag"))
	t.Logf("price list made through the console, revision %s", pl.Revision)

	// 3. The project, its Pipelines and its Queue, through the console.
	envPath := "api/envs/" + costProject + "/" + costEnv
	code, body = c.call(http.MethodPost, "api/projects", map[string]any{
		"name": costProject, "environments": []map[string]string{{"name": costEnv}},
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
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, costNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))
	burn := source(costBurnNode, busybox, v1.RecoveryReplay, "sh", "-c", fmt.Sprintf("sleep %d", costBurnSeconds))
	burn.NodeClass = costClass
	putSchedObject(t, c, envPath, "pipeline", costBurnPipeline, costPipelineObject(costBurnPipeline, burn))
	item := source("item", busybox, v1.RecoveryReplay, "sh", "-c", "sleep 3")
	item.Resources = smallResources()
	putSchedObject(t, c, envPath, "pipeline", costItemPipeline, costPipelineObject(costItemPipeline, item))
	putSchedObject(t, c, envPath, "queue", costQueue, map[string]any{
		"apiVersion": v1.GroupVersion.String(), "kind": "Queue",
		"metadata": map[string]any{"name": costQueue},
		"spec": map[string]any{"pipelineRef": map[string]any{"name": costItemPipeline},
			"maxConcurrent": 3, "maxAttempts": 1, "keepRuns": "15m"},
	})

	// 4. The burn run on the worker, and the queue's items beside it. The
	// meter starts with the first whole minute its operator leads for, and
	// an earlier test may just have restarted the operator
	// (TestInstallOnKind does): an item that began and ended before that
	// minute has no points, so the queue's ended runs would not count it.
	waitFor(t, costMinuteWait, "the meter to record its first minute", func() bool {
		return len(costTicks(c, testStart)) > 0
	})
	run := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Namespace: costNamespace, Name: costBurnPipeline + "-" + randHex(3)},
		Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: costBurnPipeline}, MaxRestarts: restarts(0)},
	}
	require.NoError(t, cluster.c.Create(ctx(t), run))
	uid := string(run.UID)
	t.Logf("started run %s/%s (uid %s)", costNamespace, run.Name, uid)
	items := make([]map[string]any, costItems)
	for i := range items {
		items[i] = map[string]any{"key": fmt.Sprintf("item-%d", i), "data": map[string]any{}}
	}
	itemsPath := envPath + "/queues/" + costQueue + "/items"
	waitForState(t, time.Minute, "POST "+itemsPath+" to take the items", func() (bool, string) {
		code, body := c.call(http.MethodPost, itemsPath, map[string]any{"items": items})
		return code == http.StatusOK, fmt.Sprintf("%d %s", code, body)
	})
	t.Logf("pushed %d items to queue %s", costItems, costQueue)

	r := waitFinished(t, run, costRunWait)
	requirePhase(t, v1.RunSucceeded, r)
	for _, p := range runPods(t, r) {
		require.Equal(t, WorkerNode, p.Spec.NodeName, "pod %s", p.Name)
	}
	ended := time.Now().UTC()
	// The minute the run ended in, metered: every point of it is in.
	endMinute := ended.Truncate(time.Minute)
	waitFor(t, costMinuteWait, "the minute "+endMinute.Format(time.RFC3339)+" to be metered", func() bool {
		ticks := costTicks(c, testStart)
		return len(ticks) > 0 && !ticks[len(ticks)-1].Before(endMinute)
	})

	// 5. The points. Every minute of the worker is its whole minute:
	// 60 machine-seconds, and once priced 60,000 micros, all of its
	// points priced.
	workerMins := costWorkerMinutes(c, testStart)
	var firstPriced time.Time
	for m, w := range workerMins {
		require.Equal(t, int64(costMinuteMillis), w.millis, "machine-milliseconds of %s in minute %s", WorkerNode, m.Format(time.RFC3339))
		if w.priced == 0 {
			continue
		}
		require.Equal(t, w.points, w.priced, "points of %s in minute %s: all priced or none", WorkerNode, m.Format(time.RFC3339))
		require.Equal(t, int64(costMicrosPerMinute), w.micros, "micros of %s in minute %s", WorkerNode, m.Format(time.RFC3339))
		if firstPriced.IsZero() || m.Before(firstPriced) {
			firstPriced = m
		}
	}
	require.False(t, firstPriced.IsZero(), "no priced minute of %s: %+v", WorkerNode, workerMins)

	// The run's points: on the worker, on its line, named by it, each
	// minute with a tick. Its whole minutes, where it took the worker's
	// 60 s and 60,000 micros, at least two. The worker is not shared and
	// nothing else of Runnel's runs there, so the run takes the whole
	// minute also in the minutes it ran only part of (the idle part is
	// spread over it).
	ticks := costTicks(c, testStart)
	tickSet := map[time.Time]bool{}
	for _, m := range ticks {
		tickSet[m] = true
	}
	res := c.sql(fmt.Sprintf(`SELECT epoch_ns(ts) // %d AS m, line, project, environment, pipeline, queue, machine, `+
		`CAST(round(machineSeconds * 1000) AS BIGINT) AS ms, amountMicros FROM cost WHERE "run" = '%s' ORDER BY m`, minuteNanos, uid))
	require.NotEmpty(t, res.Rows, "points of run %s", uid)
	var whole []time.Time
	for _, row := range costRows(res) {
		m := time.Unix(0, num(t, row["m"])*minuteNanos).UTC()
		require.Equal(t, "project", str(row["line"]), "line of run %s at %s", uid, m)
		require.Equal(t, costProject, str(row["project"]), "project of run %s at %s", uid, m)
		require.Equal(t, costEnv, str(row["environment"]), "environment of run %s at %s", uid, m)
		require.Equal(t, costBurnPipeline, str(row["pipeline"]), "pipeline of run %s at %s", uid, m)
		require.Equal(t, "null", string(row["queue"]), "queue of run %s at %s", uid, m)
		require.Equal(t, WorkerNode, str(row["machine"]), "machine of run %s at %s", uid, m)
		require.True(t, tickSet[m], "minute %s of run %s has no tick", m, uid)
		if num(t, row["ms"]) == costMinuteMillis {
			whole = append(whole, m)
			w := workerMins[m]
			require.Equal(t, int64(costMicrosPerMinute), w.micros, "micros of %s in the run's whole minute %s", WorkerNode, m)
			require.Equal(t, int64(costMicrosPerMinute), num(t, row["amountMicros"]), "the run's micros in its whole minute %s", m)
		}
	}
	require.GreaterOrEqual(t, len(whole), 2, "whole minutes of run %s on %s", uid, WorkerNode)
	t.Logf("run %s: %d points, whole minutes %v", uid, len(res.Rows), whole)

	// The priced stretch [from, to): from the first priced minute of the
	// worker to the last metered one. Every minute of it has a tick and
	// the worker's priced points.
	from := firstPriced
	to := ticks[len(ticks)-1].Add(time.Minute)
	for m := from; m.Before(to); m = m.Add(time.Minute) {
		require.True(t, tickSet[m], "minute %s of the priced stretch has no tick", m)
		require.Positive(t, workerMins[m].priced, "minute %s of the priced stretch: %s has no priced point", m, WorkerNode)
	}
	t.Logf("priced stretch %s to %s (%v)", from.Format(time.RFC3339), to.Format(time.RFC3339), to.Sub(from))

	// 6. GET /api/cost over the stretch: each grouping at 1m and 5m.
	sqlMicros := num(t, c.sql(fmt.Sprintf(`SELECT CAST(coalesce(sum(amountMicros), 0) AS BIGINT) AS micros FROM cost `+
		`WHERE epoch_ns(ts) >= %d AND epoch_ns(ts) < %d AND line <> 'tick'`, from.UnixNano(), to.UnixNano())).row()["micros"])
	require.GreaterOrEqual(t, sqlMicros, int64(2*costMicrosPerMinute), "micros of the priced stretch")
	var burnTicks int
	for _, m := range ticks {
		if !m.Before(to.Add(-30*time.Minute)) && !m.After(to) {
			burnTicks++
		}
	}
	for _, step := range []string{"1m", "5m"} {
		for _, group := range []string{"line", "project", "environment", "pipeline", "queue", "machine", "machineGroup", "instanceType"} {
			what := fmt.Sprintf("GET api/cost step %s groupBy %s", step, group)
			v, raw := costGet(t, c, url.Values{"from": {from.Format(time.RFC3339)}, "to": {to.Format(time.RFC3339)},
				"step": {step}, "groupBy": {group}})
			requireMoneyNumbers(t, raw, what)
			var buckets int64
			stepD, _ := time.ParseDuration(step)
			for _, s := range v.Series {
				for _, b := range s.Buckets {
					buckets += micros(b.Amount)
					require.Zero(t, b.TS.UnixNano()%int64(stepD), "%s: bucket %s of %s", what, b.TS, s.Key)
				}
			}
			require.Equal(t, sqlMicros, micros(v.Summary.Amount), "%s: summary amount and SQL", what)
			require.Equal(t, sqlMicros, buckets, "%s: the buckets' amounts and SQL", what)
			require.Empty(t, v.Gaps, "%s: gaps", what)
			require.Equal(t, "USD", v.Currency, what)
			require.True(t, v.Summary.AtLeast, "%s: the control plane is unpriced", what)
			if burnTicks >= 5 {
				require.NotNil(t, v.Summary.BurnPerHour, "%s: burn rate with %d ticks", what, burnTicks)
			}
			if b := v.Summary.BurnPerHour; b != nil {
				require.Positive(t, *b, "%s: burn rate", what)
				require.NotNil(t, v.Summary.BurnFrom, what)
				require.NotNil(t, v.Summary.BurnTo, what)
				span := v.Summary.BurnTo.Sub(*v.Summary.BurnFrom)
				require.Zero(t, span%time.Minute, "%s: burn from %s to %s", what, v.Summary.BurnFrom, v.Summary.BurnTo)
				require.True(t, span >= 5*time.Minute && span <= 31*time.Minute, "%s: burn over %v", what, span)
				require.False(t, v.Summary.BurnTo.After(to.Add(time.Minute)), "%s: burn to %s", what, v.Summary.BurnTo)
			}
			if group == "line" && step == "1m" {
				t.Logf("%s: amount %v, machine-seconds %v, unpriced %v, burn %v/h, %d series",
					what, v.Summary.Amount, v.Summary.MachineSeconds, v.Summary.UnpricedSeconds, deref(v.Summary.BurnPerHour), len(v.Series))
			}
		}
	}

	// 7. The run's cost in its route: the SQL sum over its UID.
	runMicros := num(t, c.sql(fmt.Sprintf(`SELECT CAST(coalesce(sum(amountMicros), 0) AS BIGINT) AS micros FROM cost WHERE "run" = '%s'`, uid)).row()["micros"])
	code, body = c.call(http.MethodGet, envPath+"/runs/"+uid, nil)
	require.Equal(t, http.StatusOK, code, "GET run %s: %s", uid, body)
	var rv struct {
		Cost *struct {
			Amount          float64 `json:"amount"`
			MachineSeconds  float64 `json:"machineSeconds"`
			UnpricedSeconds float64 `json:"unpricedSeconds"`
			AtLeast         bool    `json:"atLeast"`
			Currency        string  `json:"currency"`
		} `json:"cost"`
	}
	require.NoError(t, json.Unmarshal(body, &rv))
	require.NotNil(t, rv.Cost, "GET run %s: %s", uid, body)
	require.Equal(t, runMicros, micros(rv.Cost.Amount), "the cost of run %s and SQL", uid)
	require.GreaterOrEqual(t, runMicros, int64(2*costMicrosPerMinute), "the cost of run %s", uid)
	require.False(t, rv.Cost.AtLeast, "run %s ran on a priced machine only", uid)
	require.Equal(t, "USD", rv.Cost.Currency)
	t.Logf("run %s cost %v USD over %v machine-seconds", uid, rv.Cost.Amount, rv.Cost.MachineSeconds)

	// 8. The machine groups of the stretch: the worker as one spot machine
	// of its instance type, priced; the control plane unpriced.
	code, body = c.call(http.MethodGet, "api/cost/machines?"+url.Values{"from": {from.Format(time.RFC3339)},
		"to": {to.Format(time.RFC3339)}}.Encode(), nil)
	require.Equal(t, http.StatusOK, code, "GET api/cost/machines: %s", body)
	var mv struct {
		Groups []costMachineView `json:"groups"`
	}
	require.NoError(t, json.Unmarshal(body, &mv))
	var pricedGroup, unpricedGroup *costMachineView
	for i := range mv.Groups {
		g := &mv.Groups[i]
		switch {
		case g.MachineGroup == costGroup:
			pricedGroup = g
		case g.MachineGroup == "" && g.UnpricedSeconds > 0:
			unpricedGroup = g
		}
	}
	require.NotNil(t, pricedGroup, "GET api/cost/machines: %s", body)
	require.Equal(t, costInstanceType, pricedGroup.InstanceType)
	require.True(t, pricedGroup.Spot)
	require.Equal(t, costSpotLabel, pricedGroup.SpotLabel)
	require.Equal(t, int64(1), pricedGroup.Machines)
	require.Zero(t, pricedGroup.UnpricedSeconds)
	require.InDelta(t, to.Sub(from).Seconds(), pricedGroup.MachineSeconds, 0.01)
	require.Equal(t, int64(to.Sub(from)/time.Minute)*costMicrosPerMinute, micros(pricedGroup.Amount))
	require.NotNil(t, unpricedGroup, "GET api/cost/machines: %s", body)
	require.Equal(t, int64(1), unpricedGroup.Machines)
	require.False(t, unpricedGroup.Spot)
	t.Logf("machine groups: %s", body)

	// 9. The queue: its ended runs counted with a mean, and its waiting
	// items as its status says.
	queuesPath := "api/cost/queues?" + url.Values{"project": {costProject}}.Encode()
	var qv costQueueView
	waitForState(t, costQueueWait, "GET "+queuesPath+" to count the queue's runs", func() (bool, string) {
		code, body := c.call(http.MethodGet, queuesPath, nil)
		require.Equal(t, http.StatusOK, code, "GET %s: %s", queuesPath, body)
		found, ok := costQueueOf(t, body)
		qv = found
		return ok && qv.EndedRuns >= 5 && qv.MeanPerRun != nil, string(body)
	})
	require.GreaterOrEqual(t, *qv.MeanPerRun, 0.0)
	waitForState(t, time.Minute, "the queue's waiting items to match its status", func() (bool, string) {
		before := costQueueWaiting(t)
		code, body := c.call(http.MethodGet, queuesPath, nil)
		require.Equal(t, http.StatusOK, code, "GET %s: %s", queuesPath, body)
		after := costQueueWaiting(t)
		found, ok := costQueueOf(t, body)
		require.True(t, ok, "GET %s: %s", queuesPath, body)
		require.NotNil(t, found.Waiting, "GET %s: %s", queuesPath, body)
		if before != after {
			return false, "the Queue's status changed meanwhile"
		}
		require.Equal(t, before, *found.Waiting, "GET %s: %s", queuesPath, body)
		require.NotNil(t, found.Projected, "GET %s: %s", queuesPath, body)
		return true, ""
	})
	t.Logf("queue %s: %d ended runs, mean %v, waiting %d", costQueue, qv.EndedRuns, *qv.MeanPerRun, deref64(qv.Waiting))

	// 10. The operator stopped for a little over two minutes, the price
	// list deleted meanwhile.
	var dep appsv1.Deployment
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: names.SystemNamespace, Name: operatorApp}, &dep))
	replicas := int32(1)
	if dep.Spec.Replicas != nil {
		replicas = *dep.Spec.Replicas
	}
	scaleSystem(t, operatorApp, 0)
	waitSystemGone(t, operatorApp, 2*time.Minute)
	gone := time.Now().UTC()
	require.NoError(t, cluster.c.Delete(ctx(t), &v1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: names.PriceListName}}))
	time.Sleep(time.Until(gone.Add(costStoppedFor)))
	back := time.Now().UTC()
	require.NoError(t, cluster.setReplicas(operatorApp, replicas))
	waitSystemRollout(t, operatorApp)
	t.Logf("operator stopped from %s to %s", gone.Format(time.RFC3339), back.Format(time.RFC3339))
	last := costTicks(c, testStart)
	lastBefore := last[len(last)-1]
	require.True(t, lastBefore.Before(gone), "a tick at %s, after the operator stopped at %s", lastBefore, gone)
	var restarted time.Time
	waitFor(t, costRestartWait, "a minute metered after the operator came back", func() bool {
		after := costTicks(c, lastBefore.Add(time.Minute))
		if len(after) == 0 {
			return false
		}
		restarted = after[0]
		return true
	})
	t.Logf("last minute metered before the stop %s, first after %s", lastBefore.Format(time.RFC3339), restarted.Format(time.RFC3339))

	// One gap, covering the stopped minutes.
	v, _ := costGet(t, c, url.Values{"from": {lastBefore.Add(-time.Minute).Format(time.RFC3339)},
		"to": {restarted.Add(time.Minute).Format(time.RFC3339)}, "step": {"1m"}, "groupBy": {"machine"}})
	require.Len(t, v.Gaps, 1, "gaps around the stop: %+v", v.Gaps)
	g := v.Gaps[0]
	require.Equal(t, lastBefore.Add(time.Minute), g.From.UTC(), "the gap's start")
	require.Equal(t, restarted, g.To.UTC(), "the gap's end")
	require.False(t, g.From.After(gone), "the gap starts at %s, after the operator stopped at %s", g.From, gone)
	require.False(t, g.To.Before(back.Truncate(time.Minute)), "the gap ends at %s, before the operator came back at %s", g.To, back)
	require.GreaterOrEqual(t, g.To.Sub(g.From), 2*time.Minute, "the gap")
	t.Logf("gap %s to %s", g.From.Format(time.RFC3339), g.To.Format(time.RFC3339))

	// No gap before the first tick ever.
	first := num(t, c.sql(fmt.Sprintf(`SELECT min(epoch_ns(ts)) // %d AS m FROM cost WHERE line = 'tick'`, minuteNanos)).row()["m"])
	firstTick := time.Unix(0, first*minuteNanos).UTC()
	v, _ = costGet(t, c, url.Values{"from": {firstTick.Add(-2 * time.Hour).Format(time.RFC3339)},
		"to": {firstTick.Add(time.Minute).Format(time.RFC3339)}, "step": {"1h"}, "groupBy": {"line"}})
	require.Empty(t, v.Gaps, "gaps before the first tick %s", firstTick)

	// The first minute after the restart: the worker's minute, kept by
	// its NodeClass, without a price; its summary "at least".
	w := costWorkerMinutes(c, restarted)[restarted]
	require.Equal(t, int64(costMinuteMillis), w.millis, "machine-milliseconds of %s in minute %s", WorkerNode, restarted)
	require.Zero(t, w.priced, "priced points of %s in minute %s, after the price list went", WorkerNode, restarted)
	v, raw := costGet(t, c, url.Values{"from": {restarted.Format(time.RFC3339)}, "to": {restarted.Add(time.Minute).Format(time.RFC3339)},
		"step": {"1m"}, "groupBy": {"machine"}})
	requireMoneyNumbers(t, raw, "GET api/cost after the price list went")
	require.True(t, v.Summary.AtLeast, "summary of minute %s", restarted)
	require.Zero(t, micros(v.Summary.Amount), "amount of minute %s", restarted)
	var seen bool
	for _, s := range v.Series {
		if s.Key != WorkerNode {
			continue
		}
		require.Len(t, s.Buckets, 1)
		require.Zero(t, micros(s.Buckets[0].Amount))
		require.InDelta(t, 60, s.Buckets[0].UnpricedSeconds, 0.001)
		seen = true
	}
	require.True(t, seen, "no series of %s in minute %s", WorkerNode, restarted)
}

// costPipelineObject is the Bundle object of Pipeline name with one node.
func costPipelineObject(name string, n v1.Node) v1.Pipeline {
	return v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1.PipelineSpec{Nodes: []v1.Node{n}},
	}
}

// costCall sends method path through the console as consoleClient.call
// does, with If-Match set when ifMatch is not empty; it returns the
// status, the body and the headers.
func costCall(c *consoleClient, method, path string, body any, ifMatch string) (int, []byte, http.Header) {
	c.t.Helper()
	b, err := json.Marshal(body)
	require.NoError(c.t, err)
	cctx, cancel := context.WithTimeout(ctx(c.t), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, method, c.base.ResolveReference(&url.URL{Path: path}).String(), bytes.NewReader(b))
	require.NoError(c.t, err)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Origin", c.origin)
	req.Header.Set("Content-Type", "application/json")
	if ifMatch != "" {
		req.Header.Set("If-Match", ifMatch)
	}
	resp, err := c.hc.Do(req)
	require.NoError(c.t, err, "%s %s", method, path)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(c.t, err)
	return resp.StatusCode, out, resp.Header
}

// costGet reads GET api/cost with q; a non-200 answer fails the test. It
// returns the view and the body.
func costGet(t *testing.T, c *consoleClient, q url.Values) (costAPIView, []byte) {
	t.Helper()
	code, body := c.call(http.MethodGet, "api/cost?"+q.Encode(), nil)
	require.Equal(t, http.StatusOK, code, "GET api/cost?%s: %s", q.Encode(), body)
	var v costAPIView
	require.NoError(t, json.Unmarshal(body, &v), "GET api/cost: %s", body)
	return v, body
}

// requireMoneyNumbers asserts that the money fields of a GET api/cost
// body are JSON numbers (or null where they may be), never strings.
func requireMoneyNumbers(t *testing.T, body []byte, what string) {
	t.Helper()
	var raw struct {
		Series []struct {
			Buckets []map[string]json.RawMessage `json:"buckets"`
		} `json:"series"`
		Summary map[string]json.RawMessage `json:"summary"`
	}
	require.NoError(t, json.Unmarshal(body, &raw), "%s: %s", what, body)
	isNumber := func(v json.RawMessage, null bool) bool {
		s := strings.TrimSpace(string(v))
		if s == "null" {
			return null
		}
		_, err := strconv.ParseFloat(s, 64)
		return err == nil
	}
	for _, k := range []string{"amount", "today", "machineSeconds", "unpricedSeconds"} {
		require.True(t, isNumber(raw.Summary[k], false), "%s: summary.%s is %s", what, k, raw.Summary[k])
	}
	require.True(t, isNumber(raw.Summary["burnPerHour"], true), "%s: summary.burnPerHour is %s", what, raw.Summary["burnPerHour"])
	for _, s := range raw.Series {
		for _, b := range s.Buckets {
			for _, k := range []string{"amount", "machineSeconds", "unpricedSeconds"} {
				require.True(t, isNumber(b[k], false), "%s: a bucket's %s is %s", what, k, b[k])
			}
		}
	}
}

// micros is an amount of the API in micros: the API divides integer
// micros by a million once, so the product is whole again.
func micros(amount float64) int64 { return int64(math.Round(amount * 1e6)) }

func deref(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

func deref64(p *int64) int64 {
	if p == nil {
		return -1
	}
	return *p
}

// costRows are the rows of res, each as column → raw JSON value.
func costRows(res histQuery) []map[string]json.RawMessage {
	out := make([]map[string]json.RawMessage, 0, len(res.Rows))
	for _, r := range res.Rows {
		m := map[string]json.RawMessage{}
		for i, col := range res.Columns {
			m[col.Name] = r[i]
		}
		out = append(out, m)
	}
	return out
}

// costTicks are the minutes since since (truncated) that have a tick,
// oldest first.
func costTicks(c *consoleClient, since time.Time) []time.Time {
	c.t.Helper()
	res := c.sql(fmt.Sprintf(`SELECT DISTINCT epoch_ns(ts) // %d AS m FROM cost WHERE line = 'tick' AND epoch_ns(ts) >= %d ORDER BY m`,
		minuteNanos, since.Truncate(time.Minute).UnixNano()))
	out := make([]time.Time, 0, len(res.Rows))
	for _, row := range costRows(res) {
		out = append(out, time.Unix(0, num(c.t, row["m"])*minuteNanos).UTC())
	}
	return out
}

// costWorkerMinutes are the sums of the worker's points per minute since
// since (truncated).
func costWorkerMinutes(c *consoleClient, since time.Time) map[time.Time]workerMinute {
	c.t.Helper()
	res := c.sql(fmt.Sprintf(`SELECT epoch_ns(ts) // %d AS m, CAST(round(sum(machineSeconds) * 1000) AS BIGINT) AS ms, `+
		`CAST(coalesce(sum(amountMicros), 0) AS BIGINT) AS micros, count(amountMicros) AS priced, count(*) AS n `+
		`FROM cost WHERE machine = '%s' AND epoch_ns(ts) >= %d GROUP BY ALL ORDER BY m`,
		minuteNanos, WorkerNode, since.Truncate(time.Minute).UnixNano()))
	out := map[time.Time]workerMinute{}
	for _, row := range costRows(res) {
		m := time.Unix(0, num(c.t, row["m"])*minuteNanos).UTC()
		out[m] = workerMinute{millis: num(c.t, row["ms"]), micros: num(c.t, row["micros"]),
			priced: num(c.t, row["priced"]), points: num(c.t, row["n"])}
	}
	return out
}

// costQueueOf is costQueue of costEnv in a GET api/cost/queues body.
func costQueueOf(t *testing.T, body []byte) (costQueueView, bool) {
	t.Helper()
	var v struct {
		Queues []costQueueView `json:"queues"`
	}
	require.NoError(t, json.Unmarshal(body, &v), "GET api/cost/queues: %s", body)
	for _, q := range v.Queues {
		if q.Environment == costEnv && q.Queue == costQueue {
			return q, true
		}
	}
	return costQueueView{}, false
}

// costQueueWaiting is the Queue's waiting and retrying items, as its
// status says now.
func costQueueWaiting(t *testing.T) int64 {
	t.Helper()
	var q v1.Queue
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: costNamespace, Name: costQueue}, &q))
	return q.Status.Waiting + q.Status.Retrying
}

// costWorkerLabels are the labels the test puts on the worker.
var costWorkerLabels = map[string]string{
	costPoolLabel:   costPoolValue,
	costInstanceKey: costInstanceType,
	costSpotKey:     "true",
}

// labelWorker puts the test's labels on the worker (on) or takes them off.
func labelWorker(ctx context.Context, on bool) error {
	labels := map[string]any{}
	for k, v := range costWorkerLabels {
		if on {
			labels[k] = v
		} else {
			labels[k] = nil
		}
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": labels}})
	if err != nil {
		return err
	}
	return cluster.c.Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: WorkerNode}}, client.RawPatch(types.MergePatchType, patch))
}

// removeCostLeftovers deletes what a killed earlier run left behind: the
// Project, the NodeClass, the PriceList and the worker's labels.
func removeCostLeftovers(t *testing.T) {
	t.Helper()
	require.NoError(t, labelWorker(ctx(t), false))
	for _, o := range []client.Object{
		&v1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: costClass}},
		&v1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: names.PriceListName}},
	} {
		err := cluster.c.Delete(ctx(t), o)
		require.True(t, err == nil || apierrors.IsNotFound(err), "deleting %T %s: %v", o, o.GetName(), err)
		if err == nil {
			t.Logf("removed %T %s left by an earlier run", o, o.GetName())
		}
	}
	err := cluster.c.Get(ctx(t), types.NamespacedName{Name: costProject}, &v1.Project{})
	if apierrors.IsNotFound(err) && namespaceGone(t, costNamespace) {
		return
	}
	t.Logf("removing project %s left by an earlier run", costProject)
	deleteNamedProject(t, costProject, costNamespace)
	require.False(t, t.Failed(), "the leftover project %s could not be removed", costProject)
}

// dumpCost prints the project's Runs, pods and events, the worker's
// labels, and the operator's and the console's last log lines.
func dumpCost(t *testing.T) {
	dumpNodeClassProject(t, costProject, costEnv)
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	section("nodes", "get", "nodes", "--show-labels")
	section("price list", "get", "pricelists."+names.APIGroup, "-o", "yaml")
	section("logs of "+operatorApp, "-n", names.SystemNamespace, "logs", "-l", appLabel+"="+operatorApp,
		"--all-containers", "--prefix", "--tail", systemLogTail)
}
