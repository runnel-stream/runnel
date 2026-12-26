package operator

import (
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/test/envtest"
)

// startPipelineOperator runs a PipelineReconciler for a namespace of its
// own until the test ends.
func startPipelineOperator(t *testing.T) *testEnv {
	t.Helper()
	return startPipelineOperatorDenying(t, false)
}

// startPipelineOperatorDenying is startPipelineOperator, with the test's
// namespace denied when deny is set.
func startPipelineOperatorDenying(t *testing.T, deny bool) *testEnv {
	t.Helper()
	return startPipelineOperatorWith(t, func(r *PipelineReconciler, e *testEnv) {
		if deny {
			r.DeniedNamespaces = []string{"other", e.ns}
		}
	})
}

// startPipelineOperatorWith is startPipelineOperator with the reconciler
// adjusted by opt before it starts.
func startPipelineOperatorWith(t *testing.T, opt func(*PipelineReconciler, *testEnv)) *testEnv {
	t.Helper()
	e, cancel := newTestEnv(t)
	skip := true
	mgr, err := ctrl.NewManager(server.Config, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{e.ns: {}}},
		Controller:             config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	r := &PipelineReconciler{Client: mgr.GetClient()}
	if opt != nil {
		opt(r, e)
	}
	require.NoError(t, r.SetupWithManager(mgr))
	done := make(chan error, 1)
	go func() { done <- mgr.Start(e.ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
	return e
}

// waitValid waits until the Pipeline's Valid condition reports its current
// generation and returns the condition.
func (e *testEnv) waitValid() metav1.Condition {
	e.t.Helper()
	var p v1alpha1.Pipeline
	require.Eventually(e.t, func() bool {
		if err := e.c.Get(e.ctx, e.key(pipelineName), &p); err != nil {
			return false
		}
		c := meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionValid)
		return c != nil && p.Status.ObservedGeneration == p.Generation && c.ObservedGeneration == p.Generation
	}, waitTimeout, waitTick, "pipeline: waiting for the Valid condition")
	return *meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionValid)
}

func TestPipelineValid(t *testing.T) {
	t.Parallel()
	e := startPipelineOperator(t)
	e.createPipeline(exampleSpec())
	c := e.waitValid()
	require.Equal(t, metav1.ConditionTrue, c.Status)
	require.Equal(t, reasonValid, c.Reason)
	require.Empty(t, e.images.Calls(), "no registry lookups")
}

func TestPipelineInvalidEdge(t *testing.T) {
	t.Parallel()
	e := startPipelineOperator(t)
	spec := inlineSpec()
	spec.Edges = append(spec.Edges, v1alpha1.Edge{From: "src", Port: "output", To: "ghost"})
	e.createPipeline(spec)
	c := e.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, reasonInvalid, c.Reason)
	require.Contains(t, c.Message, `unknown node "ghost"`)
}

func TestPipelineSpecTooLargeInvalid(t *testing.T) {
	t.Parallel()
	e := startPipelineOperator(t)
	e.createPipeline(hugeSpec())
	c := e.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Contains(t, c.Message, "524288 bytes")
}

func TestPipelineUnknownPlaceholder(t *testing.T) {
	t.Parallel()
	e := startPipelineOperator(t)
	spec := exampleSpec()
	spec.Nodes[0].Config = jsonValue(`{"bucket":"{{$.bukket}}"}`)
	e.createPipeline(spec)
	c := e.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, reasonInvalid, c.Reason)
	require.Contains(t, c.Message, `unknown parameter "bukket"`)
}

func TestPipelineBecomesValid(t *testing.T) {
	t.Parallel()
	e := startPipelineOperator(t)
	spec := inlineSpec()
	spec.Edges[0].To = "ghost"
	p := e.createPipeline(spec)
	require.Equal(t, metav1.ConditionFalse, e.waitValid().Status)

	require.NoError(t, e.c.Get(e.ctx, e.key(pipelineName), p))
	p.Spec.Edges[0].To = "dst"
	require.NoError(t, e.c.Update(e.ctx, p))
	c := e.waitValid()
	require.Equal(t, metav1.ConditionTrue, c.Status)
	require.Empty(t, c.Message)

	// A change that is not to the spec writes no status.
	require.NoError(t, e.c.Get(e.ctx, e.key(pipelineName), p))
	p.Labels = map[string]string{"team": "data"}
	require.NoError(t, e.c.Update(e.ctx, p))
	rv := p.ResourceVersion
	require.Never(t, func() bool {
		// Runs on another goroutine: no require here.
		var now v1alpha1.Pipeline
		if err := e.c.Get(e.ctx, e.key(pipelineName), &now); err != nil {
			return false
		}
		return now.ResourceVersion != rv
	}, 500*time.Millisecond, waitTick)
	require.Equal(t, c, e.waitValid())
}

func TestConditionMessageCut(t *testing.T) {
	require.Equal(t, "short", conditionMessage("short"))
	long := conditionMessage(strings.Repeat("é", maxConditionMessage))
	require.LessOrEqual(t, len(long), maxConditionMessage)
	require.True(t, utf8.ValidString(long))
	require.True(t, strings.HasSuffix(long, "..."))
}

func TestPipelineInDeniedNamespace(t *testing.T) {
	t.Parallel()
	e := startPipelineOperatorDenying(t, true)
	e.createPipeline(exampleSpec())
	c := e.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, reasonInvalid, c.Reason)
	require.Equal(t, "runs are not allowed in namespace "+e.ns, c.Message)
}

// manyRequired is a params schema whose required list has n names.
func manyRequired(n int) string {
	list := make([]string, n)
	for i := range list {
		list[i] = `"p` + strconv.Itoa(i) + `"`
	}
	return `{"type":"object","required":[` + strings.Join(list, ",") + `]}`
}

// TestValidatePipelineParamsSchema: a params schema over a schema limit
// or outside the subset makes the Pipeline invalid, with the text run
// start gives (params.Effective); one at the limit is accepted.
func TestValidatePipelineParamsSchema(t *testing.T) {
	spec := inlineSpec()
	spec.Params = jsonValue(manyRequired(params.MaxSchemaRequired))
	require.NoError(t, validatePipeline(spec))

	spec.Params = jsonValue(manyRequired(params.MaxSchemaRequired + 1))
	require.EqualError(t, validatePipeline(spec),
		"the pipeline's params schema is over a limit: schema has a required list of more than 100 names")

	spec.Params = jsonValue(`{"type":"object","properties":{"a":{"$ref":"#/properties/b"},"b":{"type":"string"}}}`)
	require.EqualError(t, validatePipeline(spec),
		`the pipeline's params schema is invalid: schema uses the keyword "$ref", which is not allowed`)
}

func TestPipelineParamsSchemaOverLimitInvalid(t *testing.T) {
	t.Parallel()
	e := startPipelineOperator(t)
	spec := inlineSpec()
	spec.Params = jsonValue(manyRequired(params.MaxSchemaRequired + 1))
	e.createPipeline(spec)
	c := e.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, reasonInvalid, c.Reason)
	require.Equal(t, "the pipeline's params schema is over a limit: schema has a required list of more than 100 names", c.Message)
}
