package history

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
)

var t0 = time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)

func mt(d time.Duration) *metav1.Time { v := metav1.NewTime(t0.Add(d)); return &v }

func i64(v int64) *int64 { return &v }

// testRun is a two-node run fetch -> load, running.
func testRun() *v1alpha1.Run {
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "etl-1", Namespace: "cinelabs-dev", UID: "uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{names.LabelManagedBy: names.ConsoleName, "team": "data"}},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"},
			Params: &apiextensionsv1.JSON{Raw: []byte(`{"token":"abc","n":1}`)}},
		Status: v1alpha1.RunStatus{
			Phase:        v1alpha1.RunRunning,
			Message:      "",
			PipelineSpec: &v1alpha1.PipelineSpec{},
			Params:       &apiextensionsv1.JSON{Raw: []byte(`{"token":"abc","n":1}`)},
			Resolved: []v1alpha1.ResolvedNode{
				{ID: "fetch", Image: "img@sha256:1", Outputs: []v1alpha1.ResolvedPort{{Name: "out"}}},
				{ID: "load", Image: "img@sha256:2", Input: &v1alpha1.ResolvedInput{Node: "fetch", Port: "out"},
					Outputs: []v1alpha1.ResolvedPort{{Name: "done"}}},
			},
			Nodes: []v1alpha1.NodeStatus{
				{ID: "fetch", Phase: v1alpha1.NodeRunning, Attempt: 3,
					Ports: []v1alpha1.PortStatus{{Name: "out", Bytes: 5000, Sealed: true}}},
				{ID: "load", Phase: v1alpha1.NodeRunning, Attempt: 1, InputBytes: i64(4000), LagBytes: i64(1000),
					Ports: []v1alpha1.PortStatus{{Name: "done", Bytes: 953 << 10}}},
			},
			StartTime: mt(time.Second),
		},
	}
}

const tokenSchema = `{"type":"object","properties":{"token":{"type":"string","x-sensitive":true},"n":{"type":"integer"}}}`

var nsLabels = map[string]string{names.LabelOwnerProject: "cinelabs", names.LabelOwnerEnvironment: "dev"}

func TestFromRunFullAndSlim(t *testing.T) {
	run := testRun()
	now := t0.Add(time.Minute)
	metrics := map[string]map[string]float64{"fetch": {"rows": 10}}

	full := FromRun(run, nsLabels, json.RawMessage(tokenSchema), metrics, true, now)
	require.Equal(t, 1, full.V)
	require.Equal(t, "uid-1", full.UID)
	require.Equal(t, "etl-1", full.Name)
	require.Equal(t, "cinelabs-dev", full.Namespace)
	require.Equal(t, "cinelabs", full.Project)
	require.Equal(t, "dev", full.Environment)
	require.Equal(t, "etl", full.Pipeline)
	require.Equal(t, "running", full.Phase)
	require.Equal(t, StartedBy{Via: names.StartedViaConsole}, full.StartedBy)
	require.Equal(t, now, full.RecordedAt)
	require.Equal(t, t0, *full.CreatedAt)
	require.Equal(t, t0.Add(time.Second), *full.StartedAt)
	require.Nil(t, full.EndedAt)
	require.True(t, full.Full)
	require.False(t, full.Final)
	require.Empty(t, full.Summary)
	require.Empty(t, full.FailureClass)
	require.NotNil(t, full.PipelineSpec)
	require.Len(t, full.Resolved, 2)
	require.NotEmpty(t, full.Params)
	require.Equal(t, map[string]string{names.LabelManagedBy: names.ConsoleName, "team": "data"}, full.Labels)
	require.Equal(t, []NodeRecord{
		{ID: "fetch", Phase: "running", Attempt: 3, Restarts: 2,
			Ports: []PortRecord{{Name: "out", Bytes: 5000, Sealed: true}}, Metrics: map[string]float64{"rows": 10}},
		{ID: "load", Phase: "running", Attempt: 1, InputBytes: i64(4000), LagBytes: i64(1000),
			Ports: []PortRecord{{Name: "done", Bytes: 953 << 10}}},
	}, full.Nodes)

	slim := FromRun(run, nsLabels, json.RawMessage(tokenSchema), metrics, false, now)
	require.False(t, slim.Full)
	require.Nil(t, slim.PipelineSpec)
	require.Nil(t, slim.Resolved)
	require.Nil(t, slim.Params)
	require.Equal(t, full.Nodes, slim.Nodes)
	require.Equal(t, "uid-1", slim.UID)
	b, err := json.Marshal(slim)
	require.NoError(t, err)
	for _, k := range []string{`"pipelineSpec"`, `"resolved"`, `"params"`} {
		require.NotContains(t, string(b), k)
	}

	// The builder does not change the run.
	require.Equal(t, testRun(), run)

	// A Run not yet seen by the operator is pending.
	run.Status = v1alpha1.RunStatus{}
	require.Equal(t, "pending", FromRun(run, nil, nil, nil, true, now).Phase)
}

func TestFromRunNodeTimes(t *testing.T) {
	run := testRun()
	run.Status.Nodes[0].StartTime = mt(2 * time.Second)
	run.Status.Nodes[0].CompletionTime = mt(30 * time.Second)
	run.Status.Nodes[1].StartTime = mt(3 * time.Second)
	r := FromRun(run, nsLabels, nil, nil, false, t0.Add(time.Minute))
	require.Equal(t, t0.Add(2*time.Second), *r.Nodes[0].StartedAt)
	require.Equal(t, t0.Add(30*time.Second), *r.Nodes[0].EndedAt)
	require.Equal(t, t0.Add(3*time.Second), *r.Nodes[1].StartedAt)
	require.Nil(t, r.Nodes[1].EndedAt, "a node not ended has no end")
}

func TestFromRunMasksSensitive(t *testing.T) {
	run := testRun()
	run.Labels["leak"] = "abc" // as if someone copied the param into a label
	r := FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.JSONEq(t, `{"token":"***","n":1}`, string(r.Params))
	for k, v := range r.Labels {
		require.NotContains(t, v, "abc", k)
	}
	b, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(b), "abc")

	// A pattern failure quotes the value in the run's message; a node's
	// failure message may print it too. Both are masked, the rest kept.
	secret := testRun()
	secret.Spec.Params.Raw = []byte(`{"token":"s3cr3tvalue","n":1,"flag":"1"}`)
	secret.Status.Params.Raw = secret.Spec.Params.Raw
	secret.Status.Phase = v1alpha1.RunFailed
	secret.Status.FailedAtStart = true
	secret.Status.Message = "params do not match the pipeline's params schema: at '/token': 's3cr3tvalue' does not match pattern '^x'"
	secret.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Reason: "Error",
		Message: "exit 1: login with s3cr3tvalue refused", Time: *mt(time.Second)}
	secret.Labels["copy"] = "id-s3cr3tvalue"
	r = FromRun(secret, nsLabels, json.RawMessage(tokenSchema), nil, false, t0)
	require.Equal(t, "params do not match the pipeline's params schema: at '/token': '***' does not match pattern '^x'", r.Message)
	require.Equal(t, "exit 1: login with *** refused", r.Nodes[0].LastFailure.Message)
	require.Equal(t, "***", r.Labels["copy"])
	require.Equal(t, "exit 1: login with s3cr3tvalue refused", secret.Status.Nodes[0].LastFailure.Message, "run unchanged")
	b, err = json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(b), "s3cr3tvalue")

	// A short sensitive value is masked in a message only where it is the
	// whole message.
	short := testRun()
	short.Status.Params.Raw = []byte(`{"token":"1","n":1}`)
	short.Status.Message = "node \"fetch\" failed at attempt 1: exit 1"
	short.Labels["one"] = "1"
	short.Labels["count"] = "10"
	short.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Message: "1", Time: *mt(time.Second)}
	r = FromRun(short, nsLabels, json.RawMessage(tokenSchema), nil, false, t0)
	require.Equal(t, "node \"fetch\" failed at attempt 1: exit 1", r.Message)
	require.Equal(t, "***", r.Labels["one"])
	require.Equal(t, "***", r.Labels["count"], "labels are masked by substring at every length")
	require.Equal(t, "***", r.Nodes[0].LastFailure.Message)

	// Without status.params (not started), the spec's params, masked too.
	run.Status.Params = nil
	r = FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.JSONEq(t, `{"token":"***","n":1}`, string(r.Params))

	// Params that are not an object are left out rather than risked.
	run.Status.Params = &apiextensionsv1.JSON{Raw: []byte(`["abc"]`)}
	r = FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.Nil(t, r.Params)

	// A pipeline without a schema: nothing to mask.
	run.Status.Params = &apiextensionsv1.JSON{Raw: []byte(`{"token":"abc"}`)}
	r = FromRun(run, nsLabels, json.RawMessage(`{}`), nil, true, t0)
	require.JSONEq(t, `{"token":"abc"}`, string(r.Params))
}

// TestFromRunSchemaUnknown: without a params schema (nil: not known) the
// record fails closed: no params, and every param value is masked in the
// message, the labels and the failures.
func TestFromRunSchemaUnknown(t *testing.T) {
	run := testRun()
	run.Status.Params = nil
	run.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(`{"token":"hunter22","region":"eu-west"}`)}
	run.Status.Message = "login with hunter22 failed in eu-west"
	run.Labels = map[string]string{"tok": "hunter22", "plain": "kept"}
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Message: "bad hunter22"}
	r := FromRun(run, nsLabels, nil, nil, true, t0)
	require.True(t, r.Full)
	require.Nil(t, r.Params, "params left out when the schema is not known")
	require.Equal(t, "login with *** failed in ***", r.Message)
	require.Equal(t, "***", r.Labels["tok"])
	require.Equal(t, "kept", r.Labels["plain"])
	require.Equal(t, "bad ***", r.Nodes[0].LastFailure.Message)

	run.Spec.Params = nil
	require.Nil(t, FromRun(run, nsLabels, nil, nil, true, t0).Params)
}

func TestFromRunFinal(t *testing.T) {
	run := testRun()
	run.Status.Phase = v1alpha1.RunSucceeded
	run.Status.CompletionTime = mt(2*time.Minute + 15*time.Second)
	for i := range run.Status.Nodes {
		run.Status.Nodes[i].Phase = v1alpha1.NodeSucceeded
	}
	r := FromRun(run, nsLabels, nil, map[string]map[string]float64{"fetch": {"rows": 20000}, "load": {"rows": 812}}, true, t0)
	require.True(t, r.Final)
	require.Equal(t, "succeeded", r.Phase)
	require.Equal(t, "Imported 20,812 rows · 953 KB · in 2m 14s", r.Summary)
	require.Empty(t, r.FailureClass)
	require.Empty(t, r.FailedNode)
	require.Equal(t, "succeeded", r.Nodes[0].Phase)

	run.Status.Phase = v1alpha1.RunFailed
	run.Status.Nodes[1].Phase = v1alpha1.NodeFailed
	run.Status.Nodes[1].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Reason: "OOMKilled", Time: *mt(time.Minute)}
	r = FromRun(run, nsLabels, nil, nil, false, t0)
	require.True(t, r.Final)
	require.Equal(t, "oom", r.FailureClass)
	require.Equal(t, "load", r.FailedNode)
	require.Equal(t, "953 KB · in 2m 14s", r.Summary)
}

func TestSummary(t *testing.T) {
	start := t0
	end := t0.Add(2*time.Minute + 14*time.Second)
	r := Record{StartedAt: &start, EndedAt: &end,
		Resolved: testRun().Status.Resolved,
		Nodes: []NodeRecord{
			{ID: "fetch", Ports: []PortRecord{{Name: "out", Bytes: 5000}}, Metrics: map[string]float64{"rows": 20000}},
			{ID: "load", Ports: []PortRecord{{Name: "done", Bytes: 953 << 10}}, Metrics: map[string]float64{"rows": 812, "x": 1}},
		}}
	require.Equal(t, "Imported 20,812 rows · 953 KB · in 2m 14s", Summary(r))

	// No rows metric: the rows part is left out.
	r.Nodes[0].Metrics, r.Nodes[1].Metrics = nil, nil
	require.Equal(t, "953 KB · in 2m 14s", Summary(r))

	// The sink has no output port: every output port counts.
	r.Nodes[1].Ports = nil
	require.Equal(t, "4.9 KB · in 2m 14s", Summary(r))

	// One row; no times; bytes of each size.
	r.Nodes[0].Metrics = map[string]float64{"rows": 1}
	r.StartedAt, r.EndedAt = nil, nil
	require.Equal(t, "Imported 1 row · 4.9 KB", Summary(r))
	for _, c := range []struct {
		bytes int64
		want  string
	}{{0, "0 B"}, {512, "512 B"}, {1536, "1.5 KB"}, {10 << 20, "10 MB"}, {3 << 30, "3.0 GB"}, {2 << 40, "2.0 TB"}} {
		r.Nodes = []NodeRecord{{ID: "fetch", Ports: []PortRecord{{Name: "out", Bytes: c.bytes}}}}
		require.Equal(t, c.want, Summary(r), c.bytes)
	}
	for _, c := range []struct {
		d    time.Duration
		want string
	}{{300 * time.Millisecond, "300ms"}, {42 * time.Second, "42s"}, {2*time.Hour + 14*time.Minute + 9*time.Second, "2h 14m"},
		{50 * time.Hour, "2d 2h"}} {
		end := start.Add(c.d)
		r := Record{StartedAt: &start, EndedAt: &end}
		require.Equal(t, "in "+c.want, Summary(r), c.d)
	}
	require.Empty(t, Summary(Record{}))
}

func TestFailureClass(t *testing.T) {
	failed := func(nodes ...v1alpha1.NodeStatus) *v1alpha1.Run {
		run := testRun()
		run.Status.Phase = v1alpha1.RunFailed
		run.Status.Nodes = nodes
		return run
	}
	fail := func(id, reason string, at time.Duration) v1alpha1.NodeStatus {
		return v1alpha1.NodeStatus{ID: id, Phase: v1alpha1.NodeFailed,
			LastFailure: &v1alpha1.NodeFailure{Attempt: 1, Reason: reason, ExitCode: 1, Time: *mt(at)}}
	}
	running := func(id string) v1alpha1.NodeStatus { return v1alpha1.NodeStatus{ID: id, Phase: v1alpha1.NodeRunning} }

	c, n := FailureClass(failed(fail("fetch", "OOMKilled", time.Minute), running("load")))
	require.Equal(t, [2]string{"oom", "fetch"}, [2]string{c, n})

	c, n = FailureClass(failed(running("fetch"), fail("load", "Error", time.Minute)))
	require.Equal(t, [2]string{"error", "load"}, [2]string{c, n})

	start := testRun()
	start.Status = v1alpha1.RunStatus{Phase: v1alpha1.RunFailed, FailedAtStart: true, Message: "pipeline etl not found"}
	c, n = FailureClass(start)
	require.Equal(t, [2]string{"start", ""}, [2]string{c, n})

	timeout := testRun()
	timeout.Annotations = map[string]string{names.AnnotationQueueTimeout: "2026-12-10T08:00:00Z"}
	timeout.Status.Phase = v1alpha1.RunCancelled
	c, n = FailureClass(timeout)
	require.Equal(t, [2]string{"timeout", ""}, [2]string{c, n})

	cancelled := testRun()
	cancelled.Status.Phase = v1alpha1.RunCancelled
	c, n = FailureClass(cancelled)
	require.Equal(t, [2]string{"", ""}, [2]string{c, n})
	c, n = FailureClass(testRun())
	require.Equal(t, [2]string{"", ""}, [2]string{c, n}, "not ended")

	// load failed because fetch, upstream of it, failed: fetch is the
	// failed node and its class the run's, even when load's failure was
	// recorded first; load's own class is cascade.
	both := failed(fail("fetch", "OOMKilled", 2*time.Minute), fail("load", "Error", time.Minute))
	c, n = FailureClass(both)
	require.Equal(t, [2]string{"oom", "fetch"}, [2]string{c, n})
	require.Equal(t, map[string]string{"fetch": "oom", "load": "cascade"}, NodeFailureClasses(both))

	// Without the topology (not frozen yet): the first failure by time is
	// the failed node; later failures are cascade.
	both.Status.Resolved = nil
	c, n = FailureClass(both)
	require.Equal(t, [2]string{"error", "load"}, [2]string{c, n})
	require.Equal(t, map[string]string{"fetch": "cascade", "load": "error"}, NodeFailureClasses(both))

	// A parallel node: the OOM shows in the newest failure of a slot.
	par := failed(v1alpha1.NodeStatus{ID: "fetch", Phase: v1alpha1.NodeFailed, Slots: []v1alpha1.SlotStatus{
		{Slot: 0, LastFailure: &v1alpha1.NodeFailure{Reason: "Error", Time: *mt(time.Second)}},
		{Slot: 1, LastFailure: &v1alpha1.NodeFailure{Reason: "OOMKilled", Time: *mt(time.Minute)}},
	}}, running("load"))
	c, n = FailureClass(par)
	require.Equal(t, [2]string{"oom", "fetch"}, [2]string{c, n})

	// A run failed with no node failed (its ConfigMap went missing): error.
	c, n = FailureClass(failed(running("fetch"), running("load")))
	require.Equal(t, [2]string{"error", ""}, [2]string{c, n})
}

func TestStartedBy(t *testing.T) {
	run := testRun()
	require.Equal(t, StartedBy{Via: "console"}, StartedByOf(run), "console-made Run from before the label")

	run.Labels[names.StartedViaLabel] = names.StartedViaMCP
	require.Equal(t, StartedBy{Via: "mcp"}, StartedByOf(run))

	run.Labels[names.StartedViaLabel] = "something-else"
	require.Equal(t, StartedBy{Via: "console"}, StartedByOf(run), "an unknown value is ignored")

	q := testRun()
	q.Labels = map[string]string{names.StartedViaLabel: names.StartedViaQueue,
		names.LabelQueue: "jobs", names.LabelQueueItem: "item-7"}
	require.Equal(t, StartedBy{Via: "queue", Queue: "jobs", Item: "item-7"}, StartedByOf(q))
	delete(q.Labels, names.StartedViaLabel)
	require.Equal(t, StartedBy{Via: "queue", Queue: "jobs", Item: "item-7"}, StartedByOf(q), "queue Run from before the label")

	child := testRun()
	child.Labels = nil
	child.Spec.ParentRun = "parent-1"
	require.Equal(t, StartedBy{Via: "run", ParentRun: "parent-1"}, StartedByOf(child))

	plain := testRun()
	plain.Labels = nil
	require.Equal(t, StartedBy{Via: "kubectl"}, StartedByOf(plain))
	plain.Labels = map[string]string{names.StartedViaLabel: names.StartedViaCLI}
	require.Equal(t, StartedBy{Via: "cli"}, StartedByOf(plain))
	require.True(t, strings.HasPrefix(names.StartedViaLabel, names.APIGroup+"/"))
}

func TestStartedByCron(t *testing.T) {
	run := testRun()
	run.Labels = map[string]string{names.StartedViaLabel: names.StartedViaCron, names.LabelSchedule: "nightly"}
	sb := StartedByOf(run)
	require.Equal(t, StartedBy{Via: "cron", Schedule: "nightly"}, sb)
	b, err := json.Marshal(sb)
	require.NoError(t, err)
	require.JSONEq(t, `{"via":"cron","schedule":"nightly"}`, string(b))

	console := testRun()
	console.Labels = map[string]string{names.StartedViaLabel: names.StartedViaConsole, names.LabelSchedule: "nightly"}
	sb = StartedByOf(console)
	require.Equal(t, StartedBy{Via: "console"}, sb, "only a cron run names a schedule")
	b, err = json.Marshal(sb)
	require.NoError(t, err)
	require.NotContains(t, string(b), "schedule")
}

// sensitiveValues is the text of the values of the top-level keys in raw
// (a string's content; anything else its JSON text and every string and
// number inside it), each with the escaped forms it may appear in
// (secretForms), longest first, then in byte order, as runMask gathers
// them.
func sensitiveValues(raw json.RawMessage, keys map[string]bool) []string {
	if len(raw) == 0 || len(keys) == 0 {
		return nil
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil {
		return nil
	}
	s := secretSet{}
	for k := range keys {
		if v, ok := m[k]; ok {
			s.addValue(v)
		}
	}
	return s.sorted()
}

func TestMaskTextForms(t *testing.T) {
	raw := json.RawMessage(`{"a":"pass1234","b":"pass1234word","n":1}`)
	keys := map[string]bool{"a": true, "b": true}
	secrets := sensitiveValues(raw, keys)
	require.Equal(t, secrets, sensitiveValues(raw, keys), "deterministic")
	require.Equal(t, "***", maskText("pass1234word", secrets), "the longer secret first: no tail left")
	require.Equal(t, "got *** and ***", maskText("got pass1234word and pass1234", secrets))

	// A secret with a quote and a backslash, as a message quotes it.
	raw = json.RawMessage(`{"tok":"ab\"c\\d<e>"}`)
	secrets = sensitiveValues(raw, map[string]bool{"tok": true})
	for _, msg := range []string{
		`at '/tok': "ab\"c\\d<e>" is wrong`,           // Go/JSON-escaped
		`at '/tok': "ab\"c\\d\u003ce\u003e" is wrong`, // JSON with HTML escaping
		`at '/tok': ab"c\d<e> is wrong`,               // raw
		`url ?tok=ab%22c%5Cd%3Ce%3E is wrong`,         // query-escaped
	} {
		got := maskText(msg, secrets)
		require.NotContains(t, got, `ab`, msg)
		require.Contains(t, got, "***", msg)
		require.Contains(t, got, "is wrong", msg)
	}
	run := testRun()
	run.Status.Params.Raw = raw
	run.Status.Message = `params: at '/tok': "ab\"c\\d<e>" bad`
	r := FromRun(run, nsLabels, json.RawMessage(`{"properties":{"tok":{"x-sensitive":true}}}`), nil, false, t0)
	require.Equal(t, `params: at '/tok': "***" bad`, r.Message)
}

// plainSchema marks nothing sensitive in the params.
const plainSchema = `{"type":"object","properties":{"token":{"type":"string"},"n":{"type":"integer"}}}`

// configRun is testRun with fetch's config as written and its frozen
// sensitive locations, params as given.
func configRun(config string, sensitive []string, params string) *v1alpha1.Run {
	run := testRun()
	run.Spec.Params.Raw = []byte(params)
	run.Status.Params.Raw = []byte(params)
	run.Status.PipelineSpec = &v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{
		{ID: "fetch", Image: "img", Config: &apiextensionsv1.JSON{Raw: []byte(config)}},
		{ID: "load", Image: "img", Config: &apiextensionsv1.JSON{Raw: []byte(`{"auth":"kept"}`)}},
	}}
	run.Status.Resolved[0].SensitiveConfig = sensitive
	return run
}

// configOf is the config of node id in the record's frozen spec.
func configOf(t *testing.T, r Record, id string) string {
	t.Helper()
	require.NotNil(t, r.PipelineSpec)
	for _, n := range r.PipelineSpec.Nodes {
		if n.ID == id {
			require.NotNil(t, n.Config, id)
			return string(n.Config.Raw)
		}
	}
	t.Fatalf("no node %s in the record", id)
	return ""
}

// TestFromRunSensitiveConfig: Review Focus 2 end to end. A sensitive
// config value with a placeholder in a longer string is masked at its
// location, the param it names reads *** in params, and its rendered text
// (and the param's value) is masked out of the message, the labels and a
// node failure. Another node's config, without locations, is kept.
func TestFromRunSensitiveConfig(t *testing.T) {
	run := configRun(`{"auth":"prefix-{{$.token}}","region":"eu"}`, []string{"/auth"}, `{"token":"s3cr3t-value","n":1}`)
	run.Status.Phase = v1alpha1.RunFailed
	run.Status.Message = "node fetch: s3cr3t-value refused"
	run.Labels["copy"] = "x-prefix-s3cr3t-value"
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Reason: "prefix-s3cr3t-value",
		Message: "login failed for prefix-s3cr3t-value", Time: *mt(time.Second)}
	before := run.DeepCopy()

	r := FromRun(run, nsLabels, json.RawMessage(plainSchema), nil, true, t0)
	require.JSONEq(t, `{"auth":"***","region":"eu"}`, configOf(t, r, "fetch"))
	require.JSONEq(t, `{"auth":"kept"}`, configOf(t, r, "load"))
	require.JSONEq(t, `{"token":"***","n":1}`, string(r.Params))
	require.Equal(t, "login failed for ***", r.Nodes[0].LastFailure.Message)
	require.Equal(t, "***", r.Nodes[0].LastFailure.Reason)
	require.Equal(t, "node fetch: *** refused", r.Message)
	require.Equal(t, "***", r.Labels["copy"])
	require.Equal(t, []string{"/auth"}, r.Resolved[0].SensitiveConfig, "the record keeps the locations")
	b, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(b), "s3cr3t-value")
	require.Equal(t, before, run, "the run is not changed")

	// A slim record masks the texts the same way.
	r = FromRun(run, nsLabels, json.RawMessage(plainSchema), nil, false, t0)
	require.Equal(t, "login failed for ***", r.Nodes[0].LastFailure.Message)
	require.Equal(t, "node fetch: *** refused", r.Message)
	require.Equal(t, before, run)
}

// TestFromRunExactPlaceholderKept: a sensitive config value that is
// exactly one placeholder names a param, it is no secret: it is kept, and
// the param is masked in params and in the texts.
func TestFromRunExactPlaceholderKept(t *testing.T) {
	run := configRun(`{"auth":"{{$.token}}","other":"{{ $.n }}x"}`, []string{"/auth"}, `{"token":"s3cr3t-value","n":1}`)
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Message: "bad s3cr3t-value", Time: *mt(time.Second)}
	r := FromRun(run, nsLabels, json.RawMessage(plainSchema), nil, true, t0)
	require.JSONEq(t, `{"auth":"{{$.token}}","other":"{{ $.n }}x"}`, configOf(t, r, "fetch"))
	require.JSONEq(t, `{"token":"***","n":1}`, string(r.Params))
	require.Equal(t, "bad ***", r.Nodes[0].LastFailure.Message)
}

// TestFromRunNestedParamPath: a param marked below the top level is masked
// at its location only, in params and in the texts.
func TestFromRunNestedParamPath(t *testing.T) {
	schema := `{"type":"object","properties":{"db":{"type":"object","properties":{` +
		`"password":{"type":"string","x-sensitive":true},"host":{"type":"string"}}}}}`
	run := testRun()
	run.Status.Params.Raw = []byte(`{"db":{"password":"hunter22x","host":"db-host-1"}}`)
	run.Status.Message = "login to db-host-1 with hunter22x failed"
	r := FromRun(run, nsLabels, json.RawMessage(schema), nil, true, t0)
	require.JSONEq(t, `{"db":{"password":"***","host":"db-host-1"}}`, string(r.Params))
	require.Equal(t, "login to db-host-1 with *** failed", r.Message)
}

// TestFromRunWholeConfig: the location "" masks the whole config, and a
// sensitive value that is an object is masked in the texts by its JSON
// text and by each string and number inside it.
func TestFromRunWholeConfig(t *testing.T) {
	run := configRun(`{"user":"alice-admin","port":54321,"on":true}`, []string{""}, `{"token":"abc","n":1}`)
	run.Status.Message = `config {"on":true,"port":54321,"user":"alice-admin"} refused`
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Message: "alice-admin at 54321", Time: *mt(time.Second)}
	r := FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.Equal(t, `"***"`, configOf(t, r, "fetch"))
	require.Equal(t, "*** at ***", r.Nodes[0].LastFailure.Message)
	require.Equal(t, "config *** refused", r.Message)
	require.JSONEq(t, `{"token":"***","n":1}`, string(r.Params))

	// A config value that is an array, at a location below the root.
	run = configRun(`{"keys":["key-one-1",{"k":"key-two-2"}],"x":1}`, []string{"/keys"}, `{"token":"abc","n":1}`)
	run.Status.Message = "rejected key-one-1 and key-two-2"
	r = FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.JSONEq(t, `{"keys":"***","x":1}`, configOf(t, r, "fetch"))
	require.Equal(t, "rejected *** and ***", r.Message)
}

// TestFromRunConfigParamsUnknownSchema: rule 1 with sensitive config: the
// params schema not known, params are left out, and every param value and
// the rendered config value are masked in the texts.
func TestFromRunConfigParamsUnknownSchema(t *testing.T) {
	run := configRun(`{"auth":"pre-{{$.token}}"}`, []string{"/auth"}, `{"token":"s3cr3t-value","n":1}`)
	run.Status.Message = "pre-s3cr3t-value and s3cr3t-value"
	r := FromRun(run, nsLabels, nil, nil, true, t0)
	require.Nil(t, r.Params)
	require.JSONEq(t, `{"auth":"***"}`, configOf(t, r, "fetch"))
	require.Equal(t, "*** and ***", r.Message)
}

// TestFromRunMaskErrorsFailClosed: where masking fails, the value is left
// out of the record, never stored as written: params that are not one
// JSON value are left out; a config that is not one JSON value is replaced
// by "***", and as its secrets cannot be known, the message, the labels
// (but the system's own) and the failures are written as ***.
func TestFromRunMaskErrorsFailClosed(t *testing.T) {
	run := testRun()
	run.Status.Params.Raw = []byte(`{"token":"abc"`)
	r := FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.Nil(t, r.Params, "params that cannot be masked are left out")

	run = configRun(`{"auth":"s3cr3t-value"`, []string{"/auth"}, `{"token":"abc","n":1}`)
	run.Status.Message = "login with s3cr3t-value failed"
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Reason: "Error", Message: "s3cr3t-value", Time: *mt(time.Second)}
	r = FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.Equal(t, `"***"`, configOf(t, r, "fetch"))
	require.JSONEq(t, `{"auth":"kept"}`, configOf(t, r, "load"))
	require.Equal(t, "***", r.Message)
	require.Equal(t, "***", r.Nodes[0].LastFailure.Message)
	require.Equal(t, "***", r.Nodes[0].LastFailure.Reason)
	require.Equal(t, map[string]string{names.LabelManagedBy: names.ConsoleName, "team": "***"}, r.Labels,
		"every label written ***, but the system's own")
	require.Nil(t, r.Params, "the params a config names cannot be known: left out")
}

// TestFromRunNoSensitiveConfig: Review Focus 5: a Run resolved before
// sensitiveConfig existed reads as it did: the record's frozen spec is the
// run's, params and texts masked by the params schema alone.
func TestFromRunNoSensitiveConfig(t *testing.T) {
	run := configRun(`{"auth":"prefix-{{$.token}}"}`, nil, `{"token":"abcd1234","n":1}`)
	run.Status.Message = "prefix-abcd1234 failed"
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Message: "abcd1234 refused", Time: *mt(time.Second)}
	r := FromRun(run, nsLabels, json.RawMessage(plainSchema), nil, true, t0)
	require.Equal(t, run.Status.PipelineSpec, r.PipelineSpec)
	require.Equal(t, run.Status.Resolved, r.Resolved)
	require.JSONEq(t, `{"token":"abcd1234","n":1}`, string(r.Params))
	require.Equal(t, "prefix-abcd1234 failed", r.Message)
	require.Equal(t, "abcd1234 refused", r.Nodes[0].LastFailure.Message)

	// With the params schema marking token, as TestFromRunMasksSensitive.
	r = FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.Equal(t, run.Status.PipelineSpec, r.PipelineSpec)
	require.JSONEq(t, `{"token":"***","n":1}`, string(r.Params))
	require.Equal(t, "prefix-*** failed", r.Message)
}

// TestMaskLive: MaskLive masks, in place, the message, the labels and the
// node failures of a full Run by its sensitive config values; the rest of
// the Run is not touched. A Run without frozen locations is left as it is.
func TestMaskLive(t *testing.T) {
	run := configRun(`{"auth":"prefix-{{$.token}}"}`, []string{"/auth"}, `{"token":"s3cr3t-value","n":1}`)
	run.Status.Message = "node fetch: s3cr3t-value refused"
	run.Labels["copy"] = "prefix-s3cr3t-value"
	run.Status.Nodes[0].Message = "prefix-s3cr3t-value"
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Reason: "prefix-s3cr3t-value",
		Message: "login failed for prefix-s3cr3t-value", Time: *mt(time.Second)}
	run.Status.Nodes[1].Slots = []v1alpha1.SlotStatus{{Slot: 0, Message: "slot s3cr3t-value",
		LastFailure: &v1alpha1.NodeFailure{Attempt: 1, Message: "slot s3cr3t-value"}}}
	run.Status.Nodes[1].FailedBatch = &v1alpha1.FailedBatch{Failures: 1, Message: "batch s3cr3t-value"}
	want := run.DeepCopy()
	MaskLive(run)
	require.Equal(t, "node fetch: *** refused", run.Status.Message)
	require.Equal(t, "***", run.Labels["copy"])
	require.Equal(t, "data", run.Labels["team"])
	require.Equal(t, "***", run.Status.Nodes[0].Message)
	require.Equal(t, "login failed for ***", run.Status.Nodes[0].LastFailure.Message)
	require.Equal(t, "***", run.Status.Nodes[0].LastFailure.Reason)
	require.Equal(t, "slot ***", run.Status.Nodes[1].Slots[0].Message)
	require.Equal(t, "slot ***", run.Status.Nodes[1].Slots[0].LastFailure.Message)
	require.Equal(t, "batch ***", run.Status.Nodes[1].FailedBatch.Message)
	// What MaskLive does not mask is as it was.
	want.Status.Message = run.Status.Message
	want.Labels = run.Labels
	want.Status.Nodes = run.Status.Nodes
	require.Equal(t, want, run)

	// Without frozen locations: left as it is.
	plain := configRun(`{"auth":"prefix-{{$.token}}"}`, nil, `{"token":"s3cr3t-value","n":1}`)
	plain.Status.Message = "s3cr3t-value"
	want = plain.DeepCopy()
	MaskLive(plain)
	require.Equal(t, want, plain)

	// A config that cannot be read: the texts are blanked, not left.
	bad := configRun(`{"auth":`, []string{"/auth"}, `{"token":"s3cr3t-value","n":1}`)
	bad.Status.Message = "s3cr3t-value"
	bad.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Message: "x s3cr3t-value"}
	MaskLive(bad)
	require.Equal(t, "***", bad.Status.Message)
	require.Equal(t, "***", bad.Status.Nodes[0].LastFailure.Message)
	require.Equal(t, "***", bad.Labels["team"])
}

// TestMaskConfigAndParams: the helpers remask uses on a stored record.
func TestMaskConfigAndParams(t *testing.T) {
	run := configRun(`{"auth":"prefix-{{$.token}}","keep":"{{$.n}}"}`, []string{"/auth", "/keep"}, `{"token":"abc","n":1}`)
	spec := run.Status.PipelineSpec.DeepCopy()
	named, ok := MaskConfig(spec, run.Status.Resolved)
	require.True(t, ok)
	require.Equal(t, map[string]bool{"token": true, "n": true}, named)
	require.JSONEq(t, `{"auth":"***","keep":"{{$.n}}"}`, string(spec.Nodes[0].Config.Raw))
	require.JSONEq(t, `{"token":"***","n":"***"}`,
		string(MaskParams(json.RawMessage(`{"token":"abc","n":1}`), ParamPaths(json.RawMessage(plainSchema), named))))
	require.Nil(t, MaskParams(json.RawMessage(`["abc"]`), ParamPaths(json.RawMessage(tokenSchema), nil)))
	require.Nil(t, MaskParams(json.RawMessage(`{"token":"abc"}`), params.Paths{{}}), "whole: left out")
}

// TestSensitiveParamLeaves: a sensitive param whose value is an object or
// an array is masked in the texts by every string and number inside it,
// not only by its JSON text, in a record and in MaskLive.
func TestSensitiveParamLeaves(t *testing.T) {
	run := configRun(`{"auth":"pre-{{$.db.password}}"}`, []string{"/auth"}, `{"db":{"password":"pw-secret-1","host":"h"}}`)
	run.Status.Message = "auth with pw-secret-1 failed"
	run.Labels["copy"] = "pw-secret-1"
	r := FromRun(run, nsLabels, json.RawMessage(`{"type":"object"}`), nil, true, t0)
	require.JSONEq(t, `{"db":"***"}`, string(r.Params))
	require.JSONEq(t, `{"auth":"***"}`, configOf(t, r, "fetch"))
	require.Equal(t, "auth with *** failed", r.Message)
	require.Equal(t, "***", r.Labels["copy"])
	live := run.DeepCopy()
	MaskLive(live)
	require.Equal(t, "auth with *** failed", live.Status.Message)
	require.Equal(t, "***", live.Labels["copy"])

	// An array-valued param marked sensitive by the params schema.
	schema := `{"type":"object","properties":{"keys":{"type":"array","x-sensitive":true,"items":{"type":"string"}}}}`
	arr := testRun()
	arr.Status.Params.Raw = []byte(`{"keys":["key-one-1",{"k":"key-two-2"},12345]}`)
	arr.Status.Message = "rejected key-one-1, key-two-2 and 12345"
	r = FromRun(arr, nsLabels, json.RawMessage(schema), nil, true, t0)
	require.JSONEq(t, `{"keys":"***"}`, string(r.Params))
	require.Equal(t, "rejected ***, *** and ***", r.Message)
}

// TestMaskLiveKeepsSystemLabels: MaskLive never rewrites a label in the
// system's own namespace (runnel.stream/...), on the normal path and when
// blanking; other labels are masked as before.
func TestMaskLiveKeepsSystemLabels(t *testing.T) {
	pend := &v1alpha1.Run{}
	pend.Labels = map[string]string{names.LabelQueue: "nightly-1", names.LabelQueueItem: "item-17",
		names.StartedViaLabel: "queue", "team": "eu-team", "plain": "kept"}
	pend.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(`{"n":1,"region":"eu"}`)}
	MaskLive(pend)
	require.Equal(t, map[string]string{names.LabelQueue: "nightly-1", names.LabelQueueItem: "item-17",
		names.StartedViaLabel: "queue", "team": "***", "plain": "kept"}, pend.Labels)
	require.Equal(t, StartedBy{Via: names.StartedViaQueue, Queue: "nightly-1", Item: "item-17"}, StartedByOf(pend))

	con := &v1alpha1.Run{}
	con.Labels = map[string]string{names.LabelManagedBy: names.ConsoleName, names.StartedViaLabel: "console"}
	con.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(`{"mode":"on"}`)}
	MaskLive(con)
	require.Equal(t, names.StartedViaConsole, StartedByOf(con).Via)

	bad := configRun(`{"auth":`, []string{"/auth"}, `{"token":"s3cr3t-value","n":1}`)
	bad.Labels[names.StartedViaLabel] = "console"
	MaskLive(bad)
	require.Equal(t, map[string]string{names.LabelManagedBy: names.ConsoleName, names.StartedViaLabel: "console", "team": "***"}, bad.Labels)
}

// TestFromRunKeepsSystemLabels: a stored record keeps the labels in the
// system's own namespace (runnel.stream/...) as MaskLive does, on the
// normal path, with the schema not known, and when blanking; a user label
// holding a secret is masked.
func TestFromRunKeepsSystemLabels(t *testing.T) {
	system := map[string]string{names.LabelQueue: "nightly-1", names.LabelQueueItem: "item-17",
		names.StartedViaLabel: "queue", names.LabelManagedBy: names.ConsoleName}
	withUser := func(user map[string]string) map[string]string {
		out := maps.Clone(system)
		maps.Copy(out, user)
		return out
	}

	run := testRun()
	run.Labels = withUser(map[string]string{"team": "eu-team", "plain": "kept"})
	run.Status.Params = nil
	run.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(`{"n":1,"region":"eu","mode":"on","q":"nightly"}`)}
	r := FromRun(run, nsLabels, nil, nil, true, t0)
	require.Equal(t, withUser(map[string]string{"team": "***", "plain": "kept"}), r.Labels)
	require.Equal(t, StartedBy{Via: names.StartedViaQueue, Queue: "nightly-1", Item: "item-17"}, r.StartedBy)

	run = testRun()
	run.Labels = withUser(map[string]string{"copy": "id-abc"})
	r = FromRun(run, nsLabels, json.RawMessage(tokenSchema), nil, false, t0)
	require.Equal(t, withUser(map[string]string{"copy": "***"}), r.Labels)

	bad := configRun(`{"auth":`, []string{"/auth"}, `{"token":"s3cr3t-value","n":1}`)
	bad.Labels = withUser(map[string]string{"team": "data"})
	r = FromRun(bad, nsLabels, json.RawMessage(tokenSchema), nil, true, t0)
	require.Equal(t, withUser(map[string]string{"team": "***"}), r.Labels)
}
