package v1alpha1_test

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

const ns = "default"

// The example Pipeline of spec section 6, with route's config replaced.
const examplePipeline = `
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: ingest, namespace: default}
spec:
  params:                       # JSON schema of run parameters
    type: object
    required: [bucket]
    properties: {bucket: {type: string}}
  nodes:
    - id: fetch
      image: ghcr.io/acme/s3-extract:1.4.0
      config: {bucket: "{{$.bucket}}"}
    - id: route
      image: ghcr.io/acme/js-router:2.0.0
      outputs: [eu, us, error]        # explicit when ports are dynamic
      config: {a: 1}
    - id: upper
      image: busybox:1.36
      command: ["tr", "a-z", "A-Z"]   # no descriptor: declare inline
      recovery: replay
      input: {mediaType: "*/*"}
      outputs: [{name: output, mediaType: "*/*"}]
  edges:
    - {from: fetch, to: route}                # port defaults to "output"
    - {from: route, port: eu, to: upper}
`

func TestPipelineRoundTrip(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	// Create from the raw YAML, so the API server sees both output forms.
	u := &unstructured.Unstructured{}
	require.NoError(t, yaml.Unmarshal([]byte(examplePipeline), &u.Object))
	require.NoError(t, c.Create(ctx, u))

	var p v1.Pipeline
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "ingest"}, &p))

	require.JSONEq(t, `{"type":"object","required":["bucket"],"properties":{"bucket":{"type":"string"}}}`, string(p.Spec.Params.Raw))
	require.Len(t, p.Spec.Nodes, 3)
	fetch, route, upper := p.Spec.Nodes[0], p.Spec.Nodes[1], p.Spec.Nodes[2]

	require.Equal(t, "fetch", fetch.ID)
	require.Equal(t, "ghcr.io/acme/s3-extract:1.4.0", fetch.Image)
	require.JSONEq(t, `{"bucket":"{{$.bucket}}"}`, string(fetch.Config.Raw))
	require.Empty(t, fetch.Outputs)

	require.Equal(t, "route", route.ID)
	require.Equal(t, []v1.Output{{Name: "eu"}, {Name: "us"}, {Name: "error"}}, route.Outputs)
	require.JSONEq(t, `{"a":1}`, string(route.Config.Raw))

	require.Equal(t, "upper", upper.ID)
	require.Equal(t, []string{"tr", "a-z", "A-Z"}, upper.Command)
	require.Equal(t, v1.RecoveryReplay, upper.Recovery)
	require.Equal(t, &v1.PortSpec{MediaType: "*/*"}, upper.Input)
	require.Equal(t, []v1.Output{{Name: "output", MediaType: "*/*"}}, upper.Outputs)

	require.Equal(t, []v1.Edge{
		{From: "fetch", Port: "output", To: "route"},
		{From: "route", Port: "eu", To: "upper"},
	}, p.Spec.Edges)

	// The frozen copy in Run.status accepts both output forms as well.
	run := newRun("frozen")
	require.NoError(t, c.Create(ctx, run))
	run.Status.Phase = v1.RunRunning
	run.Status.PipelineSpec = p.Spec.DeepCopy()
	require.NoError(t, c.Status().Update(ctx, run))

	var got v1.Run
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), &got))
	require.Equal(t, v1.RunRunning, got.Status.Phase)
	require.Equal(t, p.Spec, *got.Status.PipelineSpec)
}

func TestRunDefaults(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	run := newRun("defaults")
	run.Spec.MaxRestarts = nil
	require.NoError(t, c.Create(ctx, run))

	var got v1.Run
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), &got))
	require.NotNil(t, got.Spec.MaxRestarts)
	require.Equal(t, int32(3), *got.Spec.MaxRestarts)
}

// TestRunMaxRestartsBounded: spec.maxRestarts is at most
// v1.MaxRestartsLimit (1000): above it a Run is refused.
func TestRunMaxRestartsBounded(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	run := newRun("restarts-over")
	run.Spec.MaxRestarts = ptr(int32(1001))
	err := c.Create(ctx, run)
	require.True(t, apierrors.IsInvalid(err), "maxRestarts 1001: want Invalid, got %v", err)
	require.ErrorContains(t, err, "spec.maxRestarts")

	run = newRun("restarts-max")
	run.Spec.MaxRestarts = ptr(int32(v1.MaxRestartsLimit))
	require.NoError(t, c.Create(ctx, run))
}

func TestRunImmutable(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	rejected := []struct {
		name, message string
		mutate        func(*v1.Run)
	}{
		{"params", "params is immutable", func(r *v1.Run) { r.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(`{"bucket":"other"}`)} }},
		{"params-removed", "params is immutable", func(r *v1.Run) { r.Spec.Params = nil }},
		{"pipelineref-name", "pipelineRef is immutable", func(r *v1.Run) { r.Spec.PipelineRef.Name = "other" }},
		{"parentrun", "parentRun is immutable", func(r *v1.Run) { r.Spec.ParentRun = "other" }},
		{"parentrun-removed", "parentRun is immutable", func(r *v1.Run) { r.Spec.ParentRun = "" }},
		{"maxrestarts", "maxRestarts is immutable", func(r *v1.Run) { r.Spec.MaxRestarts = ptr(int32(5)) }},
	}
	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			run := newRun(tc.name)
			require.NoError(t, c.Create(ctx, run))
			tc.mutate(run)
			err := c.Update(ctx, run)
			require.True(t, apierrors.IsInvalid(err), "want Invalid, got %v", err)
			require.ErrorContains(t, err, tc.message)
		})
	}

	t.Run("cancel", func(t *testing.T) {
		run := newRun("cancel")
		require.NoError(t, c.Create(ctx, run))

		run.Spec.Cancel = true
		require.NoError(t, c.Update(ctx, run), "cancel false->true")

		run.Spec.Cancel = false
		err := c.Update(ctx, run)
		require.True(t, apierrors.IsInvalid(err), "cancel true->false: want Invalid, got %v", err)
		require.ErrorContains(t, err, "cancel cannot be undone")
	})
}

func TestNodeIDRejected(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	for i, id := range []string{"A", "a_b", "-a", strings.Repeat("a", 33)} {
		p := newPipeline(i, v1.Node{ID: id, Image: "busybox:1.36"})
		err := c.Create(ctx, p)
		require.True(t, apierrors.IsInvalid(err), "id %q: want Invalid, got %v", id, err)
		require.ErrorContains(t, err, "spec.nodes[0].id")
	}

	ok := newPipeline(10, v1.Node{ID: strings.Repeat("a", 32), Image: "busybox:1.36"})
	require.NoError(t, c.Create(ctx, ok), "a 32-character id is valid")

	dup := newPipeline(11,
		v1.Node{ID: "same", Image: "busybox:1.36"},
		v1.Node{ID: "same", Image: "busybox:1.36"},
	)
	err := c.Create(ctx, dup)
	require.True(t, apierrors.IsInvalid(err), "duplicate ids: want Invalid, got %v", err)
	require.ErrorContains(t, err, "Duplicate value")
}

func newRun(name string) *v1.Run {
	return &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "run-" + name},
		Spec: v1.RunSpec{
			PipelineRef: corev1.LocalObjectReference{Name: "ingest"},
			Params:      &apiextensionsv1.JSON{Raw: []byte(`{"bucket":"uploads"}`)},
			ParentRun:   "ingest-sweep-x7k2p",
			MaxRestarts: ptr(int32(3)),
		},
	}
}

func newPipeline(i int, nodes ...v1.Node) *v1.Pipeline {
	return &v1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "p" + strings.Repeat("x", i)},
		Spec:       v1.PipelineSpec{Nodes: nodes},
	}
}

func ptr[T any](v T) *T { return &v }

func TestOutputsNotArrayRejected(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	p := &unstructured.Unstructured{}
	require.NoError(t, yaml.Unmarshal([]byte(`
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: scalar, namespace: default}
spec:
  nodes: [{id: a, image: busybox:1.36, outputs: x}]
`), &p.Object))
	err := c.Create(ctx, p)
	require.True(t, apierrors.IsInvalid(err), "Pipeline: want Invalid, got %v", err)
	require.ErrorContains(t, err, "spec.nodes[0].outputs")

	// The frozen copy in Run.status has the same schema.
	run := newRun("scalar")
	require.NoError(t, c.Create(ctx, run))
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(v1.GroupVersion.WithKind("Run"))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), u))
	require.NoError(t, unstructured.SetNestedField(u.Object, map[string]any{
		"nodes": []any{map[string]any{"id": "a", "image": "busybox:1.36", "outputs": "x"}},
	}, "status", "pipelineSpec"))
	err = c.Status().Update(ctx, u)
	require.True(t, apierrors.IsInvalid(err), "Run status: want Invalid, got %v", err)
	require.ErrorContains(t, err, "status.pipelineSpec.nodes[0].outputs")
}

func TestOutputsMalformedItemsListed(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	p := &unstructured.Unstructured{}
	require.NoError(t, yaml.Unmarshal([]byte(`
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: malformed, namespace: default}
spec:
  nodes:
    - id: a
      image: busybox:1.36
      outputs: [42, {name: 5}, null, {}, eu, {name: us, mediaType: text/plain}]
`), &p.Object))
	require.NoError(t, c.Create(ctx, p))

	var list v1.PipelineList
	require.NoError(t, c.List(ctx, &list, client.InNamespace(ns)))
	require.Len(t, list.Items, 1)
	outputs := list.Items[0].Spec.Nodes[0].Outputs
	require.Len(t, outputs, 6)
	for i, quoted := range []string{"42", `{"name":5}`, "null", "{}"} {
		require.Contains(t, outputs[i].Invalid, quoted, "output %d", i)
		require.Empty(t, outputs[i].Name, "output %d", i)
	}
	require.Equal(t, v1.Output{Name: "eu"}, outputs[4])
	require.Equal(t, v1.Output{Name: "us", MediaType: "text/plain"}, outputs[5])
}

func TestOutputJSON(t *testing.T) {
	valid := map[string]v1.Output{
		`"eu"`:                            {Name: "eu"},
		`{"name":"eu"}`:                   {Name: "eu"},
		`{"name":"eu","mediaType":"*/*"}`: {Name: "eu", MediaType: "*/*"},
	}
	for in, want := range valid {
		var got v1.Output
		require.NoError(t, json.Unmarshal([]byte(in), &got), in)
		require.Equal(t, want, got, in)
	}

	long := `["` + strings.Repeat("x", 100) + `"]`
	invalid := []string{
		`42`, `null`, `{}`, `[]`, `true`, `""`, `{"name":""}`, `{"name":5}`,
		`{"mediaType":"*/*"}`, `{"name":"eu","mediaType":3}`, `{"name":"eu","port":"x"}`,
		long,
	}
	for _, in := range invalid {
		var got v1.Output
		require.NoError(t, json.Unmarshal([]byte(in), &got), in)
		require.NotEmpty(t, got.Invalid, in)
		require.Empty(t, got.Name, in)

		// Encoding gives the item back, so it decodes as invalid again.
		out, err := json.Marshal(got)
		require.NoError(t, err)
		require.JSONEq(t, in, string(out))
	}

	var truncated v1.Output
	require.NoError(t, json.Unmarshal([]byte(long), &truncated))
	require.NotContains(t, truncated.Invalid, long[:65])
	require.Contains(t, truncated.Invalid, long[:64]+"...")

	// An invalid Output built in code encodes to null, which is invalid too.
	out, err := json.Marshal(v1.Output{Invalid: "bad"})
	require.NoError(t, err)
	require.Equal(t, "null", string(out))

	// Valid Outputs encode to their short form.
	out, err = json.Marshal([]v1.Output{{Name: "eu"}, {Name: "us", MediaType: "*/*"}})
	require.NoError(t, err)
	require.JSONEq(t, `["eu",{"name":"us","mediaType":"*/*"}]`, string(out))
}

func TestParallelBounds(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	node := func(maxReplicas int32) v1.Node {
		return v1.Node{ID: "embed", Image: "busybox:1.36", Parallel: &v1.Parallel{MaxReplicas: maxReplicas}}
	}
	for i, n := range []int32{0, 65} {
		err := c.Create(ctx, newPipeline(i, node(n)))
		require.True(t, apierrors.IsInvalid(err), "maxReplicas %d: want Invalid, got %v", n, err)
		require.ErrorContains(t, err, "spec.nodes[0].parallel.maxReplicas")
	}
	for i, n := range []int32{1, 64} {
		require.NoError(t, c.Create(ctx, newPipeline(10+i, node(n))), "maxReplicas %d", n)
	}

	for i, s := range []int32{-1, 3601} {
		n := node(2)
		n.Parallel.DrainSeconds = &s
		err := c.Create(ctx, newPipeline(40+i, n))
		require.True(t, apierrors.IsInvalid(err), "drainSeconds %d: want Invalid, got %v", s, err)
		require.ErrorContains(t, err, "spec.nodes[0].parallel.drainSeconds")
	}
}

// TestSlotStatusStored: the replica status of a parallel node, the per-slot
// count of endings included, survives the API server (the CRD carries it).
func TestSlotStatusStored(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()
	run := newRun("slots")
	require.NoError(t, c.Create(ctx, run))
	run.Status.Phase = v1.RunRunning
	replicas := int32(2)
	run.Status.Nodes = []v1.NodeStatus{{ID: "embed", Phase: v1.NodeRunning, Replicas: &replicas,
		Slots: []v1.SlotStatus{
			{Slot: 0, Attempt: 3, Phase: v1.NodeRunning, ConsecutiveEndings: 2},
			{Slot: 1, Attempt: 1, Phase: v1.NodeRunning},
		}}}
	require.NoError(t, c.Status().Update(ctx, run))
	var got v1.Run
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), &got))
	require.Equal(t, run.Status.Nodes, got.Status.Nodes)
}

// TestDurationsAreGoDurations: retention.afterEnd and a parallel node's
// batchTimeout are Go durations; the API server refuses anything else
// ("7d", a negative one), so the operator never reads a value it cannot
// parse.
func TestDurationsAreGoDurations(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()
	create := func(i int, field, value string) error {
		retention, parallel := "", "parallel: {maxReplicas: 2}"
		if field == "afterEnd" {
			retention = "retention: {afterEnd: " + strconvQuote(value) + "}"
		} else {
			parallel = "parallel: {maxReplicas: 2, batchTimeout: " + strconvQuote(value) + "}"
		}
		p := &unstructured.Unstructured{}
		require.NoError(t, yaml.Unmarshal([]byte(`
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: d`+strings.Repeat("x", i)+`, namespace: default}
spec:
  `+retention+`
  nodes:
    - {id: embed, image: "busybox:1.36", `+parallel+`}
`), &p.Object))
		return c.Create(ctx, p)
	}
	// The pattern accepts what time.ParseDuration reads, not negative.
	re := regexp.MustCompile(v1.DurationPattern)
	for _, v := range []string{"0", "0s", "168h", "1h30m", "1.5h", "250ms", "3µs", "7d", "-1h", "h", "", "1 h", ".5s"} {
		d, err := time.ParseDuration(v)
		require.Equal(t, err == nil && d >= 0 && v != ".5s", re.MatchString(v), "%q", v)
	}
	i := 0
	for _, field := range []string{"afterEnd", "batchTimeout"} {
		for _, bad := range []string{"7d", "-1h", "1h-", "h", "", "1 h", "P1D", "9999999999h", "2562048h", "2562047h48m",
			"1" + strings.Repeat("0", 70) + "s"} {
			i++
			err := create(i, field, bad)
			require.True(t, apierrors.IsInvalid(err), "%s %q: want Invalid, got %v", field, bad, err)
			require.ErrorContains(t, err, field)
		}
		for _, good := range []string{"0", "0s", "168h", "1h30m", "1.5h", "250ms", "90s", "604800s", "2562047h"} {
			i++
			require.NoError(t, create(i, field, good), "%s %q", field, good)
		}
	}
}

func strconvQuote(s string) string { b, _ := json.Marshal(s); return string(b) }
