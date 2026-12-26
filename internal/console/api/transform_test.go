package api

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
)

var trimmedFields = []metav1.ManagedFieldsEntry{{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply}}

func TestTrimRun(t *testing.T) {
	params := &apiextensionsv1.JSON{Raw: []byte(`{"bucket":"b"}`)}
	now := metav1.Now()
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns", UID: "u", Labels: map[string]string{"a": "b"},
			CreationTimestamp: now, ManagedFields: trimmedFields},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"}, Params: params},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunRunning, StartTime: &now, Message: "m",
			Nodes:        []v1alpha1.NodeStatus{{ID: "n", Phase: v1alpha1.NodeRunning, Attempt: 2}},
			PipelineSpec: &v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "n", Image: "i"}}},
			Params:       params, Resolved: []v1alpha1.ResolvedNode{{ID: "n"},
				{ID: "m", Rill: "router@1.0.0", Image: "reg/router@sha256:x", PullSecret: "runnel-pull-r", Argv: []string{"/rill"}}},
			Notifications: []v1alpha1.RunNotification{{Notifier: "ops", NotifierUID: "nu", Event: "failed",
				State: v1alpha1.NotificationPending, Tries: 1, Message: "hooks.example.com answered 503"}}},
	}
	out, err := TrimRun(run)
	require.NoError(t, err)
	r := out.(*v1alpha1.Run)
	require.Nil(t, r.ManagedFields)
	require.Nil(t, r.Spec.Params)
	require.Nil(t, r.Status.Params)
	require.Nil(t, r.Status.PipelineSpec)
	require.Nil(t, r.Status.Notifications, "the console never reads a Run's notification entries")
	require.Equal(t, []v1alpha1.ResolvedNode{{ID: "m", Rill: "router@1.0.0", Image: "reg/router@sha256:x"}}, r.Status.Resolved,
		"of resolved only a rill node's id, rill and image")
	// What view and the hub read is kept.
	require.Equal(t, "r", r.Name)
	require.Equal(t, "ns", r.Namespace)
	require.Equal(t, map[string]string{"a": "b"}, r.Labels)
	require.Equal(t, now, r.CreationTimestamp)
	require.Equal(t, "p", r.Spec.PipelineRef.Name)
	require.Equal(t, v1alpha1.RunRunning, r.Status.Phase)
	require.Equal(t, &now, r.Status.StartTime)
	require.Equal(t, "m", r.Status.Message)
	require.Equal(t, []v1alpha1.NodeStatus{{ID: "n", Phase: v1alpha1.NodeRunning, Attempt: 2}}, r.Status.Nodes)

	// Not a Run (e.g. a tombstone): returned unchanged.
	other := "x"
	got, err := TrimRun(other)
	require.NoError(t, err)
	require.Equal(t, other, got)
}

func TestTrimManagedFields(t *testing.T) {
	ref := &corev1.LocalObjectReference{Name: "p"}
	p := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "p", ManagedFields: trimmedFields},
		Spec: v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "n", Image: "i"}}, Edges: []v1alpha1.Edge{{From: "n", To: "m"}}}}
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "q", ManagedFields: trimmedFields},
		Spec: v1alpha1.QueueSpec{PipelineRef: ref}, Status: v1alpha1.QueueStatus{Waiting: 3}}
	next := metav1.NewTime(time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC))
	s := &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Name: "s", ManagedFields: trimmedFields},
		Spec:   v1alpha1.ScheduleSpec{PipelineRef: *ref, Cron: "0 9 * * *"},
		Status: v1alpha1.ScheduleStatus{NextScheduleTime: &next}}
	nt := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Name: "n", ManagedFields: trimmedFields},
		Spec:   v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatSlack, SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}},
		Status: v1alpha1.NotifierStatus{Delivered: 4}}
	t1 := CacheTransforms()
	for obj, tr := range t1 {
		switch obj.(type) {
		case *v1alpha1.Pipeline:
			_, err := tr(p)
			require.NoError(t, err)
		case *v1alpha1.Queue:
			_, err := tr(q)
			require.NoError(t, err)
		case *v1alpha1.Schedule:
			_, err := tr(s)
			require.NoError(t, err)
		case *v1alpha1.Notifier:
			_, err := tr(nt)
			require.NoError(t, err)
		}
	}
	require.Nil(t, p.ManagedFields)
	require.Equal(t, []v1alpha1.Node{{ID: "n", Image: "i"}}, p.Spec.Nodes, "the graph and view read the spec")
	require.Equal(t, []v1alpha1.Edge{{From: "n", To: "m"}}, p.Spec.Edges)
	require.Nil(t, q.ManagedFields)
	require.Equal(t, ref, q.Spec.PipelineRef)
	require.Equal(t, int64(3), q.Status.Waiting)
	require.Nil(t, s.ManagedFields)
	require.Equal(t, "0 9 * * *", s.Spec.Cron, "the view reads the spec")
	require.Equal(t, &next, s.Status.NextScheduleTime, "and the status")
	require.Nil(t, nt.ManagedFields)
	require.Equal(t, "hook", nt.Spec.SecretRef.Name, "the view reads the spec")
	require.Equal(t, int64(4), nt.Status.Delivered, "and the status")
}

func TestAddCacheTransformsKeepsOptions(t *testing.T) {
	sel := labels.SelectorFromSet(labels.Set{"a": "b"})
	o := cache.Options{ByObject: map[client.Object]cache.ByObject{
		&appsv1.Deployment{}: {Label: sel},
		&v1alpha1.Run{}:      {Label: sel},
	}}
	AddCacheTransforms(&o)
	require.Len(t, o.ByObject, 6)
	kinds := map[string]cache.ByObject{}
	for k, v := range o.ByObject {
		switch k.(type) {
		case *appsv1.Deployment:
			kinds["deployment"] = v
		case *v1alpha1.Run:
			kinds["run"] = v
		case *v1alpha1.Pipeline:
			kinds["pipeline"] = v
		case *v1alpha1.Queue:
			kinds["queue"] = v
		case *v1alpha1.Schedule:
			kinds["schedule"] = v
		case *v1alpha1.Notifier:
			kinds["notifier"] = v
		}
	}
	require.Equal(t, sel, kinds["deployment"].Label)
	require.Nil(t, kinds["deployment"].Transform)
	require.Equal(t, sel, kinds["run"].Label, "a kind's other options are kept")
	for _, k := range []string{"run", "pipeline", "queue", "schedule", "notifier"} {
		require.NotNil(t, kinds[k].Transform, k)
	}
}

// TestTrimRunMasksConfigSecrets: a full Run whose node failure, message
// and labels quote a sensitive config value (rendered with its params)
// comes out of TrimRun with them masked, and trimmed as any Run is.
func TestTrimRunMasksConfigSecrets(t *testing.T) {
	params := &apiextensionsv1.JSON{Raw: []byte(`{"token":"s3cr3t-value"}`)}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns", Labels: map[string]string{"a": "b", "copy": "prefix-s3cr3t-value"},
			ManagedFields: trimmedFields},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"}, Params: params},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunFailed, Message: "node n: login failed for prefix-s3cr3t-value",
			Nodes: []v1alpha1.NodeStatus{{ID: "n", Phase: v1alpha1.NodeFailed, Attempt: 1,
				LastFailure: &v1alpha1.NodeFailure{Attempt: 1, Reason: "Error", Message: "login failed for prefix-s3cr3t-value"}}},
			PipelineSpec: &v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "n", Image: "i",
				Config: &apiextensionsv1.JSON{Raw: []byte(`{"auth":"prefix-{{$.token}}"}`)}}}},
			Params:   params,
			Resolved: []v1alpha1.ResolvedNode{{ID: "n", SensitiveConfig: []string{"/auth"}}}},
	}
	out, err := TrimRun(run)
	require.NoError(t, err)
	r := out.(*v1alpha1.Run)
	require.Equal(t, "node n: login failed for ***", r.Status.Message)
	require.Equal(t, "login failed for ***", r.Status.Nodes[0].LastFailure.Message)
	require.Equal(t, "Error", r.Status.Nodes[0].LastFailure.Reason)
	require.Equal(t, map[string]string{"a": "b", "copy": "***"}, r.Labels)
	require.Nil(t, r.ManagedFields)
	require.Nil(t, r.Spec.Params)
	require.Nil(t, r.Status.Params)
	require.Nil(t, r.Status.PipelineSpec)
	require.Nil(t, r.Status.Resolved)

	// The environment view and the runs list read it as it is now.
	rv := runViewOfRun(r)
	require.Equal(t, "node n: login failed for ***", rv.Message)
	require.Equal(t, "login failed for ***", rv.Nodes[0].LastFailure.Message)
}

// TestTrimRunNoLocations: a Run without frozen sensitive config locations
// is trimmed exactly as before: its texts are kept.
func TestTrimRunNoLocations(t *testing.T) {
	params := &apiextensionsv1.JSON{Raw: []byte(`{"token":"s3cr3t-value"}`)}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns", Labels: map[string]string{"copy": "prefix-s3cr3t-value"}},
		Spec:       v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"}, Params: params},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunFailed, Message: "prefix-s3cr3t-value",
			Nodes: []v1alpha1.NodeStatus{{ID: "n", LastFailure: &v1alpha1.NodeFailure{Message: "prefix-s3cr3t-value"}}},
			PipelineSpec: &v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "n", Image: "i",
				Config: &apiextensionsv1.JSON{Raw: []byte(`{"auth":"prefix-{{$.token}}"}`)}}}},
			Params: params, Resolved: []v1alpha1.ResolvedNode{{ID: "n"}}},
	}
	want := run.DeepCopy()
	want.Spec.Params, want.Status.Params, want.Status.PipelineSpec, want.Status.Resolved = nil, nil, nil, nil
	out, err := TrimRun(run)
	require.NoError(t, err)
	require.Equal(t, want, out)
}

// trimmedRun is a full Run, its params and frozen params schema as given
// (schema "" leaves the spec not frozen yet), its message, label "copy"
// and node failure all quoting text, run through TrimRun.
func trimmedRun(t *testing.T, schema, params, text string) *v1alpha1.Run {
	t.Helper()
	p := &apiextensionsv1.JSON{Raw: []byte(params)}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns", UID: "u", Labels: map[string]string{"a": "b", "copy": text}},
		Spec:       v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"}, Params: p},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunFailed, Message: "failed: " + text,
			Nodes: []v1alpha1.NodeStatus{{ID: "n", Phase: v1alpha1.NodeFailed,
				LastFailure: &v1alpha1.NodeFailure{Attempt: 1, Reason: text, Message: "login with " + text}}}},
	}
	if schema != "" {
		run.Status.Params = p
		run.Status.PipelineSpec = &v1alpha1.PipelineSpec{Params: &apiextensionsv1.JSON{Raw: []byte(schema)},
			Nodes: []v1alpha1.Node{{ID: "n", Image: "i"}}}
		run.Status.Resolved = []v1alpha1.ResolvedNode{{ID: "n"}}
	}
	out, err := TrimRun(run)
	require.NoError(t, err)
	return out.(*v1alpha1.Run)
}

// requireMasked: the trimmed Run's message, label and failure show *** in
// place of the secret.
func requireMasked(t *testing.T, r *v1alpha1.Run) {
	t.Helper()
	require.Equal(t, "failed: ***", r.Status.Message)
	require.Equal(t, map[string]string{"a": "b", "copy": "***"}, r.Labels)
	require.Equal(t, "login with ***", r.Status.Nodes[0].LastFailure.Message)
	require.Equal(t, "***", r.Status.Nodes[0].LastFailure.Reason)
	require.Nil(t, r.Spec.Params)
	require.Nil(t, r.Status.Params)
	require.Nil(t, r.Status.PipelineSpec)
}

// TestTrimRunMasksSensitiveParams: the cache's Run is masked by its
// sensitive params as a record is: a top-level x-sensitive param, a
// nested one, and, before the spec is frozen (schema not known), every
// param value. A param that is not sensitive is kept.
func TestTrimRunMasksSensitiveParams(t *testing.T) {
	top := `{"type":"object","properties":{"token":{"type":"string","x-sensitive":true},"day":{"type":"string"}}}`
	requireMasked(t, trimmedRun(t, top, `{"token":"s3cr3t-value","day":"monday"}`, "s3cr3t-value"))
	r := trimmedRun(t, top, `{"token":"s3cr3t-value","day":"monday"}`, "monday")
	require.Equal(t, "failed: monday", r.Status.Message, "a param that is not sensitive is kept")

	nested := `{"type":"object","properties":{"db":{"type":"object","properties":{"password":{"type":"string","x-sensitive":true}}}}}`
	requireMasked(t, trimmedRun(t, nested, `{"db":{"password":"hunter22x"}}`, "hunter22x"))

	requireMasked(t, trimmedRun(t, "", `{"day":"monday-1"}`, "monday-1"))
}

// TestTrimRunNoParams: a Run without params and without config locations
// is trimmed exactly as before.
func TestTrimRunNoParams(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns", Labels: map[string]string{"copy": "text-1"}},
		Spec:       v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"}},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunFailed, Message: "text-1",
			Nodes: []v1alpha1.NodeStatus{{ID: "n", LastFailure: &v1alpha1.NodeFailure{Message: "text-1"}}}},
	}
	want := run.DeepCopy()
	out, err := TrimRun(run)
	require.NoError(t, err)
	require.Equal(t, want, out)
}

// TestCachedViewsShowMaskedRun: the environment view and the runs list
// build what they show from the cache's trimmed Run: the masked text.
func TestCachedViewsShowMaskedRun(t *testing.T) {
	top := `{"type":"object","properties":{"token":{"type":"string","x-sensitive":true}}}`
	r := trimmedRun(t, top, `{"token":"s3cr3t-value"}`, "s3cr3t-value")

	rv := runViewOfRun(r)
	require.Equal(t, "failed: ***", rv.Message)
	require.Equal(t, "login with ***", rv.Nodes[0].LastFailure.Message)
	require.Equal(t, "***", rv.Nodes[0].LastFailure.Reason)

	scheme, err := kube.NewScheme()
	require.NoError(t, err)
	r.ResourceVersion = ""
	a := &api{Config: Config{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(r).Build(), Now: time.Now}}
	recs, err := a.liveRecords(t.Context(), runFilter{}, nil)
	require.NoError(t, err)
	require.Len(t, recs, 1)
	require.Equal(t, "failed: ***", recs[0].Message)
	require.Equal(t, "***", recs[0].Labels["copy"])
	require.Equal(t, "login with ***", recs[0].Nodes[0].LastFailure.Message)
}

// TestCachedRunsListFiltersOnSystemLabels: a Run not started yet (every
// param value a secret) keeps its system labels through TrimRun, so the
// runs list reads its StartedBy and filters on via and on its queue
// labels; a user label quoting a param value is still masked.
func TestCachedRunsListFiltersOnSystemLabels(t *testing.T) {
	scheme, err := kube.NewScheme()
	require.NoError(t, err)
	trim := func(name string, labels map[string]string, params string) *v1alpha1.Run {
		run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(name), Labels: labels},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"},
				Params: &apiextensionsv1.JSON{Raw: []byte(params)}}}
		out, err := TrimRun(run)
		require.NoError(t, err)
		return out.(*v1alpha1.Run)
	}
	queued := trim("q-1", map[string]string{names.LabelQueue: "nightly-1", names.LabelQueueItem: "item-17",
		names.StartedViaLabel: names.StartedViaQueue, "copy": "eu"}, `{"n":1,"region":"eu"}`)
	console := trim("c-1", map[string]string{names.LabelManagedBy: names.ConsoleName,
		names.StartedViaLabel: names.StartedViaConsole}, `{"mode":"on"}`)
	a := &api{Config: Config{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(queued, console).Build(), Now: time.Now}}

	recs, err := a.liveRecords(t.Context(), runFilter{via: names.StartedViaQueue,
		labels: []labelSel{{key: names.LabelQueue, value: "nightly-1", has: true}}}, nil)
	require.NoError(t, err)
	require.Len(t, recs, 1)
	require.Equal(t, "q-1", recs[0].Name)
	require.Equal(t, history.StartedBy{Via: names.StartedViaQueue, Queue: "nightly-1", Item: "item-17"}, recs[0].StartedBy)
	require.Equal(t, "***", recs[0].Labels["copy"], "a user label quoting a param value is masked")

	recs, err = a.liveRecords(t.Context(), runFilter{via: names.StartedViaConsole}, nil)
	require.NoError(t, err)
	require.Len(t, recs, 1)
	require.Equal(t, "c-1", recs[0].Name)
}
