package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"k8s.io/client-go/util/retry"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
)

func jsonValue(s string) *apiextensionsv1.JSON {
	return &apiextensionsv1.JSON{Raw: []byte(s)}
}

const (
	fetchImage = "ghcr.io/acme/s3-extract:1.4.0"
	routeImage = "ghcr.io/acme/js-router:2.0.0"
	upperImage = "busybox:1.36"
)

// exampleSpec is the Pipeline of design section 6.
func exampleSpec() v1alpha1.PipelineSpec {
	return v1alpha1.PipelineSpec{
		Params: jsonValue(`{"type":"object","required":["bucket"],"properties":{"bucket":{"type":"string"}}}`),
		Nodes: []v1alpha1.Node{
			{ID: "fetch", Image: fetchImage, Config: jsonValue(`{"bucket":"{{$.bucket}}"}`)},
			{ID: "route", Image: routeImage,
				Outputs: []v1alpha1.Output{{Name: "eu"}, {Name: "us"}, {Name: "error"}}},
			{ID: "upper", Image: upperImage,
				Command:  []string{"tr", "a-z", "A-Z"},
				Recovery: v1alpha1.RecoveryReplay,
				Input:    &v1alpha1.PortSpec{MediaType: "*/*"},
				Outputs:  []v1alpha1.Output{{Name: "output", MediaType: "*/*"}}},
		},
		Edges: []v1alpha1.Edge{
			{From: "fetch", Port: "output", To: "route"},
			{From: "route", Port: "eu", To: "upper"},
		},
	}
}

func fetchInfo() *pipeline.ImageInfo {
	return &pipeline.ImageInfo{
		Pinned:     "ghcr.io/acme/s3-extract@sha256:aaaa",
		Entrypoint: []string{"/extract"},
		Descriptor: &pipeline.Descriptor{
			Name: "s3-extract", Version: "1.4.0", Category: pipeline.CategoryExtractor,
			Outputs:  []v1alpha1.Output{{Name: "output", MediaType: "application/x-ndjson"}},
			Recovery: v1alpha1.RecoveryCheckpoint,
		},
	}
}

func routeInfo() *pipeline.ImageInfo {
	return &pipeline.ImageInfo{
		Pinned:     "ghcr.io/acme/js-router@sha256:bbbb",
		Entrypoint: []string{"/router"},
		Cmd:        []string{"run"},
		Descriptor: &pipeline.Descriptor{
			Name: "js-router", Version: "2.0.0", Category: pipeline.CategoryTransformer,
			Input:          &v1alpha1.PortSpec{MediaType: "application/x-ndjson"},
			DynamicOutputs: true,
		},
	}
}

// setExampleImages scripts the registry for exampleSpec; upper needs no
// lookup.
func setExampleImages(e *testEnv) {
	e.images.Set(fetchImage, fetchInfo())
	e.images.Set(routeImage, routeInfo())
}

// inlineSpec is a two-node pipeline whose nodes need no image lookup.
func inlineSpec() v1alpha1.PipelineSpec {
	node := func(id string) v1alpha1.Node {
		return v1alpha1.Node{ID: id, Image: "busybox:1.36", Command: []string{"cat"},
			Recovery: v1alpha1.RecoveryReplay, Outputs: []v1alpha1.Output{{Name: "output"}}}
	}
	src, dst := node("src"), node("dst")
	dst.Input = &v1alpha1.PortSpec{}
	return v1alpha1.PipelineSpec{
		Nodes: []v1alpha1.Node{src, dst},
		Edges: []v1alpha1.Edge{{From: "src", Port: "output", To: "dst"}},
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func TestStartHappy(t *testing.T) {
	t.Parallel()
	written := &firstRunning{}
	e := startOperatorWrapped(t, written.wrap)
	setExampleImages(e)

	creds := `{"auths":{"ghcr.io":{"auth":"dXNlcjpwYXNz"}}}`
	require.NoError(t, e.c.Create(e.ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "regcred", Namespace: e.ns},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       map[string][]byte{corev1.DockerConfigJsonKey: []byte(creds)},
	}))
	spec := exampleSpec()
	spec.Nodes[0].ImagePullSecrets = []corev1.LocalObjectReference{{Name: "regcred"}}
	// upper needs no lookup, so its pull secret is never read.
	spec.Nodes[2].ImagePullSecrets = []corev1.LocalObjectReference{{Name: "absent"}}
	p := e.createPipeline(spec)

	e.createRun("r1", `{"bucket":"uploads"}`)
	run := e.waitPhase("r1", v1alpha1.RunRunning)

	require.Empty(t, run.Status.Message)
	require.NotNil(t, run.Status.StartTime)
	require.JSONEq(t, asJSON(t, p.Spec), asJSON(t, run.Status.PipelineSpec))
	require.NotNil(t, run.Status.Params)
	require.JSONEq(t, `{"bucket":"uploads"}`, string(run.Status.Params.Raw))

	require.Equal(t, []v1alpha1.ResolvedNode{
		{ID: "fetch", Image: "ghcr.io/acme/s3-extract@sha256:aaaa", Argv: []string{"/extract"}, ImageArgc: 1,
			Mode:    v1alpha1.RecoveryCheckpoint,
			Outputs: []v1alpha1.ResolvedPort{{Name: "output", MediaType: "application/x-ndjson"}}},
		{ID: "route", Image: "ghcr.io/acme/js-router@sha256:bbbb", Argv: []string{"/router", "run"}, ImageArgc: 2,
			Mode: v1alpha1.RecoveryReplay,
			Outputs: []v1alpha1.ResolvedPort{
				{Name: "eu", MediaType: "*/*"}, {Name: "us", MediaType: "*/*"}, {Name: "error", MediaType: "*/*"}},
			Input: &v1alpha1.ResolvedInput{Node: "fetch", Port: "output"}},
		{ID: "upper", Image: "busybox:1.36", Argv: []string{"tr", "a-z", "A-Z"},
			Mode:    v1alpha1.RecoveryReplay,
			Outputs: []v1alpha1.ResolvedPort{{Name: "output", MediaType: "*/*"}},
			Input:   &v1alpha1.ResolvedInput{Node: "route", Port: "eu"}},
	}, run.Status.Resolved)

	// The node statuses as the start sequence wrote them; supervision may
	// have moved them on since.
	require.Equal(t, []v1alpha1.NodeStatus{
		{ID: "fetch", Phase: v1alpha1.NodePending},
		{ID: "route", Phase: v1alpha1.NodePending},
		{ID: "upper", Phase: v1alpha1.NodePending},
	}, written.Nodes())

	var cm corev1.ConfigMap
	require.NoError(t, e.c.Get(e.ctx, e.key(ConfigMapName(run)), &cm))
	require.Equal(t, map[string]string{"fetch.json": `{"bucket":"uploads"}`}, cm.Data)
	require.Equal(t, run.UID, metav1.GetControllerOf(&cm).UID)

	calls := e.images.Calls()
	refs := map[string][][]byte{}
	for _, c := range calls {
		refs[c.Ref] = c.PullSecrets
	}
	require.Equal(t, map[string][][]byte{fetchImage: {[]byte(creds)}, routeImage: nil}, refs)

	// Editing the Pipeline changes nothing in the run.
	require.NoError(t, e.c.Get(e.ctx, e.key(pipelineName), p))
	p.Spec.Nodes[2].Image = "busybox:9.9"
	require.NoError(t, e.c.Update(e.ctx, p))
	// Touch the run, retrying while supervision writes its status.
	require.Eventually(t, func() bool {
		fresh := e.getRun("r1")
		fresh.Annotations = map[string]string{"touch": "1"}
		return e.c.Update(e.ctx, fresh) == nil
	}, waitTimeout, waitTick)
	time.Sleep(300 * time.Millisecond)
	after := e.getRun("r1")
	require.Equal(t, run.Status.PipelineSpec, after.Status.PipelineSpec)
	require.Equal(t, run.Status.Resolved, after.Status.Resolved)
}

func TestPipelineMissing(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Equal(t, fmt.Sprintf("pipeline %s not found", pipelineName), run.Status.Message)
	require.True(t, run.Status.FailedAtStart)
	require.NotNil(t, run.Status.CompletionTime)
	require.Empty(t, e.configMaps())
}

func TestInvalidEdge(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	spec := inlineSpec()
	spec.Edges = append(spec.Edges, v1alpha1.Edge{From: "src", Port: "output", To: "ghost"})
	e.createPipeline(spec)
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `unknown node "ghost"`)
	require.True(t, run.Status.FailedAtStart)
	require.NotNil(t, run.Status.PipelineSpec, "the frozen spec is kept for inspection")
	require.Empty(t, e.images.Calls())
}

func TestRequiredParamMissing(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"other":"x"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.True(t, run.Status.FailedAtStart)
	require.Contains(t, run.Status.Message, "bucket")
	require.Empty(t, e.images.Calls())
}

func TestUnknownPlaceholder(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	spec := exampleSpec()
	spec.Nodes[0].Config = jsonValue(`{"bucket":"{{$.bukket}}"}`)
	e.createPipeline(spec)
	e.createRun("r1", `{"bucket":"uploads"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `unknown parameter "bukket"`)
}

// TestPlaceholderInsideReferenceFails: a placeholder inside an author's
// $(...) reference fails the run at start, before any pod exists.
func TestPlaceholderInsideReferenceFails(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	spec := inlineSpec()
	spec.Params = jsonValue(`{"properties":{"v":{"type":"string"}}}`)
	spec.Nodes[0].Args = []string{"$(PREFIX_{{$.v}})"}
	e.createPipeline(spec)
	run := e.createRun("r1", `{"v":"x"}`)
	got := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, got.Status.Message, `node "src": args: placeholder "{{$.v}}" is inside a $(...) reference`)
	require.Contains(t, got.Status.Message, "env var")
	require.Empty(t, e.pods(run))
}

func TestImageNotFound(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.images.Set(routeImage, routeInfo()) // fetch is unknown to the registry
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `node "fetch"`)
	require.Contains(t, run.Status.Message, fetchImage)
	require.Empty(t, e.configMaps())
	require.True(t, run.Status.FailedAtStart)
}

func TestImageUnauthorized(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.images.Fail(routeImage, fmt.Errorf("ghcr.io: %w", registry.ErrUnauthorized))
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `node "route"`)
	require.Contains(t, run.Status.Message, "denied")
}

func TestRegistryDown(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.images.Fail(fetchImage, errRegistryDown)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)

	// The first record's acknowledgement writes status.history, at its own
	// time: waited for too.
	run := e.waitRun("r1", "a waiting message", func(r *v1alpha1.Run) bool {
		return r.Status.Phase == v1alpha1.RunPending && r.Status.Message != "" && r.Status.History != nil
	})
	require.Contains(t, run.Status.Message, "waiting")
	require.Contains(t, run.Status.Message, fetchImage)
	require.NotNil(t, run.Status.StartTime)
	require.Empty(t, e.configMaps())

	// It keeps retrying without rewriting the same status. Another
	// writer's first write (the history record's acknowledgement, the
	// Run's own bookkeeping) may still land after the wait above, on a
	// slow machine: so the status must come to rest, not be at rest
	// already.
	require.Eventually(t, func() bool {
		version := e.getRun("r1").ResourceVersion
		n := len(e.images.Calls())
		for end := time.Now().Add(waitTimeout); len(e.images.Calls()) <= n+2; time.Sleep(waitTick) {
			if time.Now().After(end) {
				return false
			}
		}
		return e.getRun("r1").ResourceVersion == version
	}, 3*waitTimeout, waitTick)

	e.images.Fail(fetchImage, nil)
	run = e.waitPhase("r1", v1alpha1.RunRunning)
	require.Empty(t, run.Status.Message)
	require.Len(t, run.Status.Resolved, 3)
}

func TestConfigSchemaViolation(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	info := fetchInfo()
	info.Descriptor.ConfigSchema = json.RawMessage(`{"type":"object","properties":{"bucket":{"type":"string"}}}`)
	e.images.Set(fetchImage, info)
	e.images.Set(routeImage, routeInfo())
	spec := exampleSpec()
	spec.Params = nil
	e.createPipeline(spec)
	e.createRun("r1", `{"bucket":5}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `node "fetch"`)
	// A value that is no param's is explained as usefully: where, and what
	// the schema wants.
	require.Contains(t, run.Status.Message, "at '/bucket': must be string")
	require.True(t, run.Status.FailedAtStart)
	require.Empty(t, e.configMaps())
}

// runText is everything a Run says about itself: its whole status, as
// JSON (a Run has no conditions; its message and the rest are here).
func runText(t *testing.T, r *v1alpha1.Run) string {
	t.Helper()
	b, err := json.Marshal(r.Status)
	require.NoError(t, err)
	return string(b)
}

// TestConfigSchemaViolationHidesSensitiveParam: a rendered config that
// fails its schema where a sensitive param's value went in fails the Run
// with a message made from the schema: the value is nowhere on the Run.
func TestConfigSchemaViolationHidesSensitiveParam(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	info := fetchInfo()
	info.Descriptor.ConfigSchema = json.RawMessage(`{"type":"object","properties":{"token":{"type":"string","pattern":"^tok_"}}}`)
	e.images.Set(fetchImage, info)
	e.images.Set(routeImage, routeInfo())
	spec := exampleSpec()
	spec.Params = jsonValue(`{"type":"object","properties":{"secret":{"type":"string","x-sensitive":true}}}`)
	spec.Nodes[0].Config = jsonValue(`{"token":"{{$.secret}}"}`)
	e.createPipeline(spec)
	e.createRun("r1", `{"secret":"hunter2-SECRET"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.True(t, run.Status.FailedAtStart)
	require.NotContains(t, runText(t, run), "hunter2-SECRET")
	require.Contains(t, run.Status.Message, `node "fetch": config does not match the image's config schema: at '/token': must match the pattern ^tok_`)
	require.Empty(t, e.configMaps())
}

// TestConfigSchemaViolationHidesObjectParam: a sensitive param whose value
// is an object, rendered whole into a field, fails the config schema
// inside that value (a key it refuses, a type under a key): the Run names
// the field only, none of the param's keys or values.
func TestConfigSchemaViolationHidesObjectParam(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, schema string }{
		{"additionalProperties", `{"type":"object","properties":{"auth":{"type":"object","additionalProperties":false}}}`},
		{"nested type", `{"type":"object","properties":{"auth":{"type":"object","additionalProperties":{"type":"object","additionalProperties":{"type":"integer"}}}}}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := startOperator(t)
			info := fetchInfo()
			info.Descriptor.ConfigSchema = json.RawMessage(c.schema)
			e.images.Set(fetchImage, info)
			e.images.Set(routeImage, routeInfo())
			spec := exampleSpec()
			spec.Params = jsonValue(`{"type":"object","properties":{"secret":{"type":"object","x-sensitive":true}}}`)
			spec.Nodes[0].Config = jsonValue(`{"auth":"{{$.secret}}","mode":5}`)
			e.createPipeline(spec)
			e.createRun("r1", `{"secret":{"SECRETKEY":{"inner":"hunter2-SECRET"}}}`)
			run := e.waitPhase("r1", v1alpha1.RunFailed)
			text := runText(t, run)
			require.NotContains(t, text, "SECRETKEY")
			require.NotContains(t, text, "hunter2-SECRET")
			require.Contains(t, run.Status.Message, "at '/auth': does not match the schema")
		})
	}
}

// TestParamsViolationHidesSensitiveParam: a sensitive param that fails
// the params schema fails the Run without its value.
func TestParamsViolationHidesSensitiveParam(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	spec := exampleSpec()
	spec.Params = jsonValue(`{"type":"object","required":["bucket"],"properties":{"bucket":{"type":"string"},
		"secret":{"type":"string","pattern":"^tok_","x-sensitive":true}}}`)
	e.createPipeline(spec)
	e.createRun("r1", `{"bucket":"uploads","secret":"hunter2-SECRET"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.NotContains(t, runText(t, run), "hunter2-SECRET")
	require.Contains(t, run.Status.Message, "/secret")
}

func TestConfigSchemaSatisfied(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	info := fetchInfo()
	info.Descriptor.ConfigSchema = json.RawMessage(`{"type":"object","required":["bucket"],"properties":{"bucket":{"type":"string"}}}`)
	e.images.Set(fetchImage, info)
	e.images.Set(routeImage, routeInfo())
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	e.waitPhase("r1", v1alpha1.RunRunning)
}

// TestImageFreezesSensitiveConfig: a custom-image node's resolved entry
// holds the locations its descriptor's config schema marks sensitive; a
// node whose descriptor has no config schema, and a node without a
// lookup, hold none.
func TestImageFreezesSensitiveConfig(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	info := fetchInfo()
	info.Descriptor.ConfigSchema = json.RawMessage(`{"type":"object","properties":{"bucket":{"type":"string"},` +
		`"auth":{"type":"object","properties":{"secret":{"type":"string","x-sensitive":true}}}}}`)
	e.images.Set(fetchImage, info)
	e.images.Set(routeImage, routeInfo())
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	run := e.waitPhase("r1", v1alpha1.RunRunning)
	got := map[string][]string{}
	for _, n := range run.Status.Resolved {
		got[n.ID] = n.SensitiveConfig
	}
	require.Equal(t, map[string][]string{"fetch": {"/auth/secret"}, "route": nil, "upper": nil}, got)
}

// TestParamsOverLimitFails: a Run whose params are over a config limit
// fails at start with the limit named, before any image is looked up.
func TestParamsOverLimitFails(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createPipeline(inlineSpec())
	deep := strings.Repeat(`{"a":`, params.MaxConfigDepth) + `{}` + strings.Repeat(`}`, params.MaxConfigDepth)
	run := e.createRun("r1", deep)
	got := e.waitPhase("r1", v1alpha1.RunFailed)
	require.True(t, got.Status.FailedAtStart)
	require.Equal(t, "params nest objects and arrays more than 32 deep", got.Status.Message)
	require.Empty(t, e.pods(run))
	require.Empty(t, e.configMaps())
}

// TestParamsErrorsAtLongLocationsFail: params inside every limit whose
// errors number thousands, each at a location of kilobytes, fail the Run
// at start with a message under params.MaxMessageBytes, instead of one
// the API server refuses, which would leave the Run Pending.
func TestParamsErrorsAtLongLocationsFail(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	const depth = 30
	spec := inlineSpec()
	spec.Params = jsonValue(strings.Repeat(`{"type":"object","additionalProperties":`, depth) +
		`{"type":"object","additionalProperties":{"type":"number"}}` + strings.Repeat(`}`, depth))
	e.createPipeline(spec)
	key := strings.Repeat("k", 250)
	var b strings.Builder
	for i := range depth {
		fmt.Fprintf(&b, `{"%s%d":`, key, i)
	}
	members := make([]string, 6000)
	for i := range members {
		members[i] = fmt.Sprintf(`"%d":"x"`, i)
	}
	b.WriteString("{" + strings.Join(members, ",") + "}" + strings.Repeat("}", depth))
	run := e.createRun("r1", b.String())
	got := e.waitPhase("r1", v1alpha1.RunFailed)
	require.True(t, got.Status.FailedAtStart)
	require.LessOrEqual(t, len(got.Status.Message), params.MaxMessageBytes)
	require.True(t, strings.HasPrefix(got.Status.Message, "params do not match the pipeline's params schema: at '/"), got.Status.Message)
	require.True(t, strings.HasSuffix(got.Status.Message, "; and 5990 more"), got.Status.Message)
	require.Empty(t, e.pods(run))
}

// TestConfigSchemaOverLimitFails: an image whose config schema is over a
// schema limit, or outside the subset, fails the Run at start, naming the
// node and the limit or keyword. It covers the second line of defence
// (the operator's check): install refuses such a schema first.
func TestConfigSchemaOverLimitFails(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, schema, want string }{
		{"required list", manyRequired(params.MaxSchemaRequired + 1),
			`node "fetch": config does not match the image's config schema: the image's config schema is over a limit: schema has a required list of more than 100 names`},
		{"$ref", `{"type":"object","properties":{"bucket":{"$ref":"#/properties/b"},"b":{"type":"string"}}}`,
			`node "fetch": config does not match the image's config schema: invalid schema: schema uses the keyword "$ref", which is not allowed`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := startOperator(t)
			info := fetchInfo()
			info.Descriptor.ConfigSchema = json.RawMessage(c.schema)
			e.images.Set(fetchImage, info)
			e.images.Set(routeImage, routeInfo())
			e.createPipeline(exampleSpec())
			e.createRun("r1", `{"bucket":"uploads"}`)
			run := e.waitPhase("r1", v1alpha1.RunFailed)
			require.True(t, run.Status.FailedAtStart)
			require.Equal(t, c.want, run.Status.Message)
			require.Empty(t, e.configMaps())
		})
	}
}

// hugeSpec is a valid Pipeline spec whose JSON is over maxSpecJSON.
func hugeSpec() v1alpha1.PipelineSpec {
	spec := inlineSpec()
	spec.Nodes[0].Config = jsonValue(`{"blob":"` + strings.Repeat("x", 600<<10) + `"}`)
	return spec
}

// TestPipelineSpecTooLarge: a Pipeline spec too large to be frozen in the
// Run's status fails the run with its size and the limit, instead of
// leaving it Pending without a message.
func TestPipelineSpecTooLarge(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createPipeline(hugeSpec())
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, "524288 bytes")
	require.Regexp(t, `pipeline spec is \d+ bytes`, run.Status.Message)
	require.Nil(t, run.Status.PipelineSpec)
}

func TestConfigTooLarge(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	spec := inlineSpec()
	items := make([]string, 12)
	for i := range items {
		items[i] = `"{{$.big}}"`
	}
	spec.Nodes[0].Config = jsonValue(`{"copies":[` + strings.Join(items, ",") + `]}`)
	e.createPipeline(spec)
	e.createRun("r1", `{"big":"`+strings.Repeat("x", 100<<10)+`"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, "limit")
	require.Empty(t, e.configMaps())
}

func TestCancelledBeforeStart(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`, func(r *v1alpha1.Run) { r.Spec.Cancel = true })
	run := e.waitPhase("r1", v1alpha1.RunCancelled)
	require.NotNil(t, run.Status.CompletionTime)
	require.Nil(t, run.Status.Resolved)
	require.False(t, run.Status.FailedAtStart)
	require.Empty(t, e.images.Calls())
	require.Empty(t, e.configMaps())
}

func TestCancelledWhilePending(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.images.FailAll(errRegistryDown)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	e.waitRun("r1", "a waiting message", func(r *v1alpha1.Run) bool { return r.Status.Message != "" })

	// The operator writes the Run's status meanwhile: an update that
	// conflicts is made again on a fresh read.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		run := e.getRun("r1")
		run.Spec.Cancel = true
		return e.c.Update(e.ctx, run)
	}))
	run := e.waitPhase("r1", v1alpha1.RunCancelled)
	require.NotNil(t, run.Status.CompletionTime)
}

func TestInlineNodesNeedNoRegistry(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.images.FailAll(errRegistryDown)
	e.createPipeline(inlineSpec())
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Len(t, run.Status.Resolved, 2)
	require.Empty(t, e.images.Calls())
	require.Empty(t, e.configMaps(), "no node has a config")
}

func TestParentRunLabel(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createPipeline(inlineSpec())
	e.createRun("r1", "", func(r *v1alpha1.Run) {
		r.Spec.ParentRun = "sweep-x7k2p"
		r.Labels = map[string]string{"keep": "me"}
	})
	run := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Equal(t, map[string]string{"keep": "me", names.LabelParentRun: "sweep-x7k2p"}, run.Labels)
}

func TestPullSecretMissing(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	spec := exampleSpec()
	spec.Nodes[1].ImagePullSecrets = []corev1.LocalObjectReference{{Name: "nosuch"}}
	e.createPipeline(spec)
	e.createRun("r1", `{"bucket":"uploads"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `node "route"`)
	require.Contains(t, run.Status.Message, `"nosuch"`)
	require.Contains(t, run.Status.Message, "not found")
}

func TestPullSecretWrongType(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	require.NoError(t, e.c.Create(e.ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "opaque", Namespace: e.ns},
		Data:       map[string][]byte{"x": []byte("y")},
	}))
	spec := exampleSpec()
	spec.Nodes[0].ImagePullSecrets = []corev1.LocalObjectReference{{Name: "opaque"}}
	e.createPipeline(spec)
	e.createRun("r1", `{"bucket":"uploads"}`)
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `"opaque"`)
	require.Contains(t, run.Status.Message, string(corev1.SecretTypeDockerConfigJson))
}

func TestForeignConfigMap(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.images.Fail(fetchImage, errRegistryDown) // hold the run before step 6
	e.createPipeline(exampleSpec())
	run := e.createRun("r1", `{"bucket":"uploads"}`)

	foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName(run), Namespace: e.ns}}
	require.NoError(t, e.c.Create(e.ctx, foreign))
	e.images.Fail(fetchImage, nil)

	got := e.waitRun("r1", "a message about the ConfigMap", func(r *v1alpha1.Run) bool {
		return strings.Contains(r.Status.Message, ConfigMapName(run))
	})
	require.Equal(t, v1alpha1.RunPending, got.Status.Phase)
	require.Contains(t, got.Status.Message, "not controlled by this run")

	require.NoError(t, e.c.Delete(e.ctx, foreign))
	e.waitPhase("r1", v1alpha1.RunRunning)
	var cm corev1.ConfigMap
	require.NoError(t, e.c.Get(e.ctx, e.key(ConfigMapName(run)), &cm))
	require.Equal(t, run.UID, metav1.GetControllerOf(&cm).UID)
}

func TestTerminalRunUntouched(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.images.FailAll(errRegistryDown)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	e.waitRun("r1", "a waiting message", func(r *v1alpha1.Run) bool { return r.Status.Message != "" })

	// Mark it terminal, retrying while the operator writes too.
	require.Eventually(t, func() bool {
		run := e.getRun("r1")
		run.Status.Phase = v1alpha1.RunSucceeded
		return e.c.Status().Update(e.ctx, run) == nil
	}, waitTimeout, waitTick)
	time.Sleep(300 * time.Millisecond)
	rv, calls := e.getRun("r1").ResourceVersion, len(e.images.Calls())
	time.Sleep(500 * time.Millisecond)
	got := e.getRun("r1")
	require.Equal(t, rv, got.ResourceVersion)
	require.Equal(t, v1alpha1.RunSucceeded, got.Status.Phase)
	require.Equal(t, calls, len(e.images.Calls()))
}

// waitingStable drives the run by hand until it waits, then checks that
// further retries write nothing although the cause's text keeps changing.
func waitingStable(t *testing.T, e *testEnv, r *RunReconciler) *v1alpha1.Run {
	t.Helper()
	e.reconcileN(r, "r1", 2)
	first := e.getRun("r1")
	require.Equal(t, v1alpha1.RunPending, first.Status.Phase)
	require.NotEmpty(t, first.Status.Message)
	e.reconcileN(r, "r1", 5)
	again := e.getRun("r1")
	require.Equal(t, first.ResourceVersion, again.ResourceVersion, "a retry rewrote the status")
	require.Equal(t, first.Status.Message, again.Status.Message)
	return again
}

func TestWaitingMessageStableRegistry(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	setExampleImages(e)
	e.images.Fail(fetchImage, &changingError{})
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	run := waitingStable(t, e, e.reconciler())
	require.Contains(t, run.Status.Message, fetchImage)
	require.Contains(t, run.Status.Message, `node "fetch"`)
	require.NotContains(t, run.Status.Message, "connection refused")
}

// pipelineReadFails fails every Get of a Pipeline with err.
type pipelineReadFails struct {
	client.Reader
	err error
}

func (p pipelineReadFails) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1alpha1.Pipeline); ok {
		return p.err
	}
	return p.Reader.Get(ctx, key, obj, opts...)
}

func TestWaitingMessageStablePipelineRead(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	e.createPipeline(inlineSpec())
	e.createRun("r1", "")
	r := e.reconciler()
	r.apiReader = pipelineReadFails{Reader: e.c, err: &changingError{}}
	run := waitingStable(t, e, r)
	require.Contains(t, run.Status.Message, pipelineName)
	require.NotContains(t, run.Status.Message, "connection refused")
}

// configMapCreateFails fails every Create of a ConfigMap with err.
type configMapCreateFails struct {
	client.Client
	err error
}

func (c configMapCreateFails) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*corev1.ConfigMap); ok {
		return c.err
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestConfigMapInvalidFails(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	spec := inlineSpec()
	spec.Nodes[0].Config = jsonValue(`{"a":1}`)
	e.createPipeline(spec)
	run := e.createRun("r1", "")
	invalid := apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, ConfigMapName(run),
		field.ErrorList{field.Invalid(field.NewPath("data"), "x", "bad key")})
	r := &RunReconciler{Client: configMapCreateFails{Client: e.c, err: invalid}, Cfg: e.cfg}
	e.reconcileN(r, "r1", 3)
	got := e.getRun("r1")
	require.Equal(t, v1alpha1.RunFailed, got.Status.Phase)
	require.Contains(t, got.Status.Message, ConfigMapName(run))
}

func TestFrozenSpecWhilePending(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.images.Fail(fetchImage, errRegistryDown)
	p := e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	e.waitRun("r1", "a stored pipelineSpec while waiting", func(r *v1alpha1.Run) bool {
		return r.Status.Phase == v1alpha1.RunPending && r.Status.PipelineSpec != nil && r.Status.Message != ""
	})

	require.NoError(t, e.c.Get(e.ctx, e.key(pipelineName), p))
	p.Spec.Nodes[0].Config = jsonValue(`{"bucket":"edited"}`)
	p.Spec.Nodes[2].Image = "busybox:9.9"
	require.NoError(t, e.c.Update(e.ctx, p))
	e.images.Fail(fetchImage, nil)

	run := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Equal(t, "busybox:1.36", run.Status.Resolved[2].Image)
	require.JSONEq(t, asJSON(t, exampleSpec()), asJSON(t, run.Status.PipelineSpec))
	var cm corev1.ConfigMap
	require.NoError(t, e.c.Get(e.ctx, e.key(ConfigMapName(run)), &cm))
	require.Equal(t, `{"bucket":"uploads"}`, cm.Data["fetch.json"])
}

func TestOwnConfigMapAccepted(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.images.Fail(fetchImage, errRegistryDown) // hold the run before step 6
	e.createPipeline(exampleSpec())
	run := e.createRun("r1", `{"bucket":"uploads"}`)

	// As left by an operator that died after creating it.
	cm, err := BuildConfigMap(run, exampleSpec(), map[string]any{"bucket": "uploads"})
	require.NoError(t, err)
	require.NoError(t, e.c.Create(e.ctx, cm))
	e.images.Fail(fetchImage, nil)

	e.waitPhase("r1", v1alpha1.RunRunning)
	var got corev1.ConfigMap
	require.NoError(t, e.c.Get(e.ctx, e.key(cm.Name), &got))
	require.Equal(t, cm.UID, got.UID)
	require.Equal(t, cm.ResourceVersion, got.ResourceVersion, "never updated")
}

// TestStaleOwnConfigMapReplaced: a ConfigMap controlled by the run whose
// data differs from what the frozen plan renders (a final status write
// that conflicted, then a Pipeline edit before the retry) is deleted and
// created again; no pod exists before Running, so nothing reads it yet.
func TestStaleOwnConfigMapReplaced(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	setExampleImages(e)
	e.images.Fail(fetchImage, errRegistryDown) // hold the run before step 6
	e.createPipeline(exampleSpec())
	run := e.createRun("r1", `{"bucket":"uploads"}`)

	stale, err := BuildConfigMap(run, exampleSpec(), map[string]any{"bucket": "old"})
	require.NoError(t, err)
	require.NoError(t, e.c.Create(e.ctx, stale))
	e.images.Fail(fetchImage, nil)

	e.waitPhase("r1", v1alpha1.RunRunning)
	var got corev1.ConfigMap
	require.NoError(t, e.c.Get(e.ctx, e.key(stale.Name), &got))
	require.NotEqual(t, stale.UID, got.UID, "replaced")
	require.Equal(t, `{"bucket":"uploads"}`, got.Data["fetch.json"])
}

// TestRegistryNeverAnswers: a registry that never answers does not hold the
// reconcile worker: each lookup ends at ResolveTimeout, as a transient
// failure, and the Run stays Pending with the stable waiting message.
func TestRegistryNeverAnswers(t *testing.T) {
	t.Parallel()
	e := startOperator(t, func(c *Config) { c.ResolveTimeout = 200 * time.Millisecond })
	setExampleImages(e)
	e.images.Hang(fetchImage, true)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)

	run := e.waitRun("r1", "a waiting message", func(r *v1alpha1.Run) bool {
		return r.Status.Phase == v1alpha1.RunPending && r.Status.Message != ""
	})
	require.Equal(t, `waiting for the image registry: node "fetch": image `+fetchImage, run.Status.Message)
	n := len(e.images.Calls())
	require.Eventually(t, func() bool { return len(e.images.Calls()) > n+1 }, waitTimeout, waitTick, "retried")
	require.Equal(t, v1alpha1.RunPending, e.getRun("r1").Status.Phase)

	e.images.Hang(fetchImage, false)
	e.waitPhase("r1", v1alpha1.RunRunning)
}

func TestConfigDefaults(t *testing.T) {
	got, err := Config{}.withDefaults()
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, got.ResolveTimeout)
	require.Equal(t, time.Second, got.BackoffMin)
	require.Equal(t, 2*time.Minute, got.BackoffMax)
	require.Equal(t, 30*time.Second, got.ProgressSettle)
	require.Equal(t, 5*time.Minute, got.PullDeadline)
	require.Equal(t, 3, got.KeepFinishedPods)
	require.NotNil(t, got.Now)

	set := Config{BackoffMin: 2 * time.Second, BackoffMax: time.Minute, KeepFinishedPods: 1}
	got, err = set.withDefaults()
	require.NoError(t, err)
	require.Equal(t, 2*time.Second, got.BackoffMin)
	require.Equal(t, time.Minute, got.BackoffMax)
	require.Equal(t, 1, got.KeepFinishedPods)

	_, err = Config{BackoffMin: -time.Second}.withDefaults()
	require.Error(t, err)
}

// firstRunning wraps a client and keeps the node statuses of the first Run
// status update that sets phase Running: the start sequence's write.
type firstRunning struct {
	mu    sync.Mutex
	nodes []v1alpha1.NodeStatus
	seen  bool
}

func (f *firstRunning) wrap(c client.Client) client.Client { return firstRunningClient{c, f} }

// Nodes returns the node statuses kept.
func (f *firstRunning) Nodes() []v1alpha1.NodeStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nodes
}

type firstRunningClient struct {
	client.Client
	f *firstRunning
}

func (c firstRunningClient) Status() client.SubResourceWriter {
	return firstRunningWriter{c.Client.Status(), c.f}
}

type firstRunningWriter struct {
	client.SubResourceWriter
	f *firstRunning
}

func (w firstRunningWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	run, ok := obj.(*v1alpha1.Run)
	if ok && run.Status.Phase == v1alpha1.RunRunning {
		w.f.mu.Lock()
		if !w.f.seen {
			w.f.seen = true
			for _, n := range run.Status.Nodes {
				w.f.nodes = append(w.f.nodes, *n.DeepCopy())
			}
		}
		w.f.mu.Unlock()
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// A Run in a denied namespace fails at once, before its Pipeline is read
// or anything is created.
func TestRunInDeniedNamespaceFails(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	e.cfg.DeniedNamespaces = []string{"other", e.ns}
	r := e.reconciler()
	e.createRun("r1", "") // its Pipeline does not even exist
	e.reconcileN(r, "r1", 2)
	run := e.getRun("r1")
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Equal(t, "runs are not allowed in namespace "+e.ns, run.Status.Message)
	require.True(t, run.Status.FailedAtStart)
	require.Nil(t, run.Status.PipelineSpec)
	require.Empty(t, e.images.Calls())
	require.Empty(t, e.configMaps())
}

// stalePendingClient serves run, a stale copy, for every cached Get of that
// Run; everything else goes through.
type stalePendingClient struct {
	client.Client
	run *v1alpha1.Run
}

func (c stalePendingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if r, ok := obj.(*v1alpha1.Run); ok && key == client.ObjectKeyFromObject(c.run) {
		c.run.DeepCopyInto(r)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// TestStalePassKeepsConfigMapOfRunningRun: a pass working from a cached
// Run that still looks Pending, while the stored Run is Running, re-reads an
// edited Pipeline and renders other config data; it must not delete the
// running run's ConfigMap, whose pods need it.
func TestStalePassKeepsConfigMapOfRunningRun(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	setExampleImages(e)
	e.images.Fail(fetchImage, errRegistryDown)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	r := e.reconciler()
	e.reconcileN(r, "r1", 1)
	stale := e.getRun("r1")
	require.Equal(t, v1alpha1.RunPending, stale.Status.Phase)
	// As the cache saw it after step 1: Pending, nothing frozen yet.
	stale.Status.PipelineSpec, stale.Status.Message = nil, ""

	e.images.Fail(fetchImage, nil)
	e.reconcileN(r, "r1", 1)
	run := e.getRun("r1")
	require.Equal(t, v1alpha1.RunRunning, run.Status.Phase)
	var before corev1.ConfigMap
	require.NoError(t, e.c.Get(e.ctx, e.key(ConfigMapName(run)), &before))

	// The Pipeline is edited; a pass on the stale cached Run follows.
	var p v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, e.key(pipelineName), &p))
	p.Spec.Nodes[0].Config = jsonValue(`{"bucket":"{{$.bucket}}","edited":true}`)
	require.NoError(t, e.c.Update(e.ctx, &p))

	staleR := &RunReconciler{Client: stalePendingClient{Client: e.c, run: stale}, Cfg: e.cfg, Recorder: e.events, apiReader: e.c}
	_, err := staleR.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key("r1")})
	require.Error(t, err, "a transient error: the pass is stale")

	var after corev1.ConfigMap
	require.NoError(t, e.c.Get(e.ctx, e.key(before.Name), &after))
	require.Nil(t, after.DeletionTimestamp)
	require.Equal(t, before.UID, after.UID, "not deleted")
	require.Equal(t, before.Data, after.Data)
	require.Equal(t, v1alpha1.RunRunning, e.getRun("r1").Status.Phase)
}

// TestRunningRunWithoutConfigMapFails: a Running run whose ConfigMap is
// gone fails, naming it, when it next has a pod to create, instead of
// leaving pods that wait for the volume for ever.
func TestRunningRunWithoutConfigMapFails(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	setExampleImages(e)
	e.createPipeline(exampleSpec())
	e.createRun("r1", `{"bucket":"uploads"}`)
	r := e.reconciler()
	e.reconcileN(r, "r1", 1)
	run := e.getRun("r1")
	require.Equal(t, v1alpha1.RunRunning, run.Status.Phase)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName(run), Namespace: e.ns}}
	require.NoError(t, e.c.Delete(e.ctx, cm))

	e.reconcileN(r, "r1", 1)
	run = e.getRun("r1")
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Contains(t, run.Status.Message, ConfigMapName(run))
	require.False(t, run.Status.FailedAtStart)
	var pods corev1.PodList
	require.NoError(t, e.c.List(e.ctx, &pods, client.InNamespace(e.ns)))
	require.Empty(t, pods.Items, "no pod created")
}

// TestNodeFailureIsNotAStartFailure: a run that started and then failed
// because a node failed for good is not marked as failed at its start.
func TestNodeFailureIsNotAStartFailure(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(0)) })
	s.passOK()
	s.finish(srcNode, 1, 3)
	s.passOK()
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	require.Equal(t, v1alpha1.NodeFailed, s.node(srcNode).Phase)
	require.False(t, run.Status.FailedAtStart)
}

// classSpec is a one-node pipeline whose node "a" needs no image lookup.
func classSpec() v1alpha1.PipelineSpec {
	return v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "a", Image: "busybox:1.36", Command: []string{"cat"},
		Recovery: v1alpha1.RecoveryReplay, Outputs: []v1alpha1.Output{{Name: "output"}}}}}
}

// createNodeClass creates a cluster-scoped NodeClass, deleted when the test
// ends. The API server is shared by parallel tests: names carry e.ns.
func (e *testEnv) createNodeClass(name string, selector map[string]string) *v1alpha1.NodeClass {
	e.t.Helper()
	nc := &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.NodeClassSpec{NodeSelector: selector}}
	require.NoError(e.t, e.c.Create(e.ctx, nc))
	e.t.Cleanup(func() { _ = e.c.Delete(context.Background(), nc) })
	return nc
}

// annotateClass sets the namespace's node class annotation.
func (e *testEnv) annotateClass(class string) {
	e.t.Helper()
	var ns corev1.Namespace
	require.NoError(e.t, e.c.Get(e.ctx, client.ObjectKey{Name: e.ns}, &ns))
	orig := ns.DeepCopy()
	if ns.Annotations == nil {
		ns.Annotations = map[string]string{}
	}
	ns.Annotations[names.AnnotationNodeClass] = class
	require.NoError(e.t, e.c.Patch(e.ctx, &ns, client.MergeFrom(orig)))
}

func TestRunUsesEnvironmentClass(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	spot := e.ns + "-spot"
	e.createNodeClass(spot, map[string]string{"cloud.google.com/gke-spot": "true"})
	e.annotateClass(spot)
	e.createPipeline(classSpec())
	run := e.createRun("r1", "")
	got := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Len(t, got.Status.Resolved, 1)
	require.NotNil(t, got.Status.Resolved[0].Placement)
	require.Equal(t, spot, got.Status.Resolved[0].Placement.Class)
	require.Equal(t, map[string]string{"cloud.google.com/gke-spot": "true"}, got.Status.Resolved[0].Placement.NodeSelector)
	pod := e.waitPods(run, 1)[0]
	require.Equal(t, map[string]string{"cloud.google.com/gke-spot": "true"}, pod.Spec.NodeSelector)
	require.Equal(t, spot, pod.Labels[names.LabelNodeClass])
}

func TestNodeClassOverridesEnvironment(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	spot, gpu := e.ns+"-spot", e.ns+"-gpu"
	e.createNodeClass(spot, map[string]string{"pool": "spot"})
	e.createNodeClass(gpu, map[string]string{"pool": "gpu"})
	e.annotateClass(spot)
	spec := classSpec()
	spec.Nodes[0].NodeClass = gpu
	e.createPipeline(spec)
	run := e.createRun("r1", "")
	got := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Equal(t, gpu, got.Status.Resolved[0].Placement.Class)
	pod := e.waitPods(run, 1)[0]
	require.Equal(t, map[string]string{"pool": "gpu"}, pod.Spec.NodeSelector)
	require.Equal(t, gpu, pod.Labels[names.LabelNodeClass])
}

func TestMissingNodeClassFailsRun(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.annotateClass("nope")
	e.createPipeline(classSpec())
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Contains(t, run.Status.Message, `node "a": node class "nope" does not exist`)
	require.True(t, run.Status.FailedAtStart)
	require.Nil(t, run.Status.Resolved)
}

// TestEmptyClassAnnotationIsNoClass: an annotation with an empty value names
// no class; the pod is placed by the node alone.
func TestEmptyClassAnnotationIsNoClass(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.annotateClass("")
	e.createPipeline(classSpec())
	run := e.createRun("r1", "")
	got := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Nil(t, got.Status.Resolved[0].Placement)
	pod := e.waitPods(run, 1)[0]
	require.Empty(t, pod.Spec.NodeSelector)
	require.NotContains(t, pod.Labels, names.LabelNodeClass)
}

// TestClassFrozenAtStart: once Running, the class is the run's own: deleting
// the NodeClass and changing the namespace's annotation change neither the
// run nor a replacement pod.
func TestClassFrozenAtStart(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	spot := e.ns + "-spot"
	nc := e.createNodeClass(spot, map[string]string{"cloud.google.com/gke-spot": "true"})
	e.annotateClass(spot)
	e.createPipeline(classSpec())
	run := e.createRun("r1", "")
	started := e.waitPhase("r1", v1alpha1.RunRunning)
	first := e.waitPods(run, 1)[0]

	require.NoError(t, e.c.Delete(e.ctx, nc))
	e.annotateClass("nope")
	require.NoError(t, e.c.Delete(e.ctx, &first))

	var second corev1.Pod
	require.Eventually(t, func() bool {
		for _, p := range e.pods(run) {
			if p.Name != first.Name && p.DeletionTimestamp == nil {
				second = p
				return true
			}
		}
		return false
	}, waitTimeout, waitTick, "waiting for the replacement pod")
	require.Equal(t, map[string]string{"cloud.google.com/gke-spot": "true"}, second.Spec.NodeSelector)
	require.Equal(t, spot, second.Labels[names.LabelNodeClass])

	after := e.getRun("r1")
	require.Equal(t, v1alpha1.RunRunning, after.Status.Phase)
	require.Equal(t, started.Status.Resolved, after.Status.Resolved)
}

// TestClassRequestAboveLimitFailsRun: a merged request above its limit
// would give a pod the API server refuses; the run fails at start. A name
// the node sets (here its cpu limit) is the node's alone, so the class's
// request and limit apply only to names the node leaves alone.
func TestClassRequestAboveLimitFailsRun(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	big := e.ns + "-big"
	nc := &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: big},
		Spec: v1alpha1.NodeClassSpec{Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
			Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}}}}
	require.NoError(t, e.c.Create(e.ctx, nc))
	t.Cleanup(func() { _ = e.c.Delete(context.Background(), nc) })
	spec := classSpec()
	spec.Nodes[0].NodeClass = big
	spec.Nodes[0].Resources = corev1.ResourceRequirements{
		Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}}
	e.createPipeline(spec)
	run := e.createRun("r1", "")
	got := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Equal(t, fmt.Sprintf(`node "a": requests 2Gi of memory, above its limit 1Gi (class %q merged)`, big), got.Status.Message)
	require.True(t, got.Status.FailedAtStart)
	require.Empty(t, e.pods(run))
}

// TestClassGPUMismatchFailsRun: an extended resource needs an equal request
// and limit. A class giving both runs; a class giving only the request
// fails the run at start.
func TestClassGPUMismatchFailsRun(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	gpu := corev1.ResourceName("nvidia.com/gpu")
	mk := func(name string, res corev1.ResourceRequirements) {
		nc := &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: v1alpha1.NodeClassSpec{Resources: res}}
		require.NoError(t, e.c.Create(e.ctx, nc))
		t.Cleanup(func() { _ = e.c.Delete(context.Background(), nc) })
	}
	both, reqOnly := e.ns+"-gpu-both", e.ns+"-gpu-req"
	mk(both, corev1.ResourceRequirements{
		Requests: corev1.ResourceList{gpu: resource.MustParse("1")},
		Limits:   corev1.ResourceList{gpu: resource.MustParse("1")}})
	mk(reqOnly, corev1.ResourceRequirements{
		Requests: corev1.ResourceList{gpu: resource.MustParse("1")}})

	e.annotateClass(both)
	e.createPipeline(classSpec())
	ok := e.createRun("r1", "")
	e.waitPhase("r1", v1alpha1.RunRunning)
	pod := e.waitPods(ok, 1)[0]
	lim := pod.Spec.Containers[0].Resources.Limits[gpu]
	require.True(t, lim.Equal(resource.MustParse("1")), lim.String())

	e.annotateClass(reqOnly)
	bad := e.createRun("r2", "")
	got := e.waitPhase("r2", v1alpha1.RunFailed)
	require.Equal(t, fmt.Sprintf(`node "a": nvidia.com/gpu needs equal request and limit, has request 1 and limit none (class %q merged)`, reqOnly), got.Status.Message)
	require.True(t, got.Status.FailedAtStart)
	require.Empty(t, e.pods(bad))
}
