package operator

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
)

// Rills and RillRegistries are cluster-scoped and the tests of this package
// share one API server: each test uses names of its own.

const devnullDescriptor = `{"name":"devnull","version":"1.0.0","category":"sink","input":{"mediaType":"*/*"}}`

// pinned is repo pinned to a digest made of hex digit d.
func pinned(repo string, d byte) string {
	return repo + "@sha256:" + strings.Repeat(string(d), 64)
}

func (e *testEnv) createRillRegistry(name, url, pullSecret string) {
	e.t.Helper()
	reg := &v1alpha1.RillRegistry{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.RillRegistrySpec{URL: url, PullSecretName: pullSecret},
	}
	require.NoError(e.t, e.c.Create(e.ctx, reg))
	e.t.Cleanup(func() { _ = e.c.Delete(e.ctx, reg) })
}

// rillVersion is an installed version with entrypoint /<name>.
func rillVersion(version, image, descriptor string) v1alpha1.RillVersion {
	return v1alpha1.RillVersion{
		Version:    version,
		Image:      image,
		Entrypoint: []string{"/devnull"},
		Descriptor: apiextensionsv1.JSON{Raw: []byte(descriptor)},
		Installed:  metav1.Now(),
	}
}

func (e *testEnv) createRill(name, registry string, versions ...v1alpha1.RillVersion) *v1alpha1.Rill {
	e.t.Helper()
	r := &v1alpha1.Rill{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.RillSpec{Registry: registry, Versions: versions},
	}
	require.NoError(e.t, e.c.Create(e.ctx, r))
	e.t.Cleanup(func() { _ = e.c.Delete(e.ctx, r) })
	return r
}

// rillSpec is an inline source feeding a rill node "sink".
func rillSpec(rill string) v1alpha1.PipelineSpec {
	return v1alpha1.PipelineSpec{
		Nodes: []v1alpha1.Node{
			{ID: "src", Image: "busybox:1.36", Command: []string{"cat"}, Recovery: v1alpha1.RecoveryReplay,
				Outputs: []v1alpha1.Output{{Name: "output"}}},
			{ID: "sink", Rill: rill},
		},
		Edges: []v1alpha1.Edge{{From: "src", Port: "output", To: "sink"}},
	}
}

// registriesNamespace makes sure the namespace of registry pull secrets
// exists.
func (e *testEnv) registriesNamespace() {
	e.t.Helper()
	err := e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.RegistriesNamespace}})
	if !apierrors.IsAlreadyExists(err) {
		require.NoError(e.t, err)
	}
}

// createPullSecret writes a registry pull secret in the registries
// namespace, annotated as written for host ("" for no annotation).
func (e *testEnv) createPullSecret(name, host string) *corev1.Secret {
	e.t.Helper()
	e.registriesNamespace()
	src := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: names.RegistriesNamespace},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       dockerConfig("b25l"),
	}
	if host != "" {
		src.Annotations = map[string]string{names.AnnotationRegistryHost: host}
	}
	require.NoError(e.t, e.c.Create(e.ctx, src))
	e.t.Cleanup(func() { _ = e.c.Delete(e.ctx, src) })
	return src
}

func dockerConfig(auth string) map[string][]byte {
	return map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{"registry.test":{"auth":"` + auth + `"}}}`)}
}

func TestRillResolves(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	image := pinned("ghcr.io/runnel-stream/devnull", 'a')
	e.createRillRegistry("rt-resolves", "ghcr.io/runnel-stream", "")
	e.createRill("devnull", "rt-resolves", rillVersion("1.0.0", image, devnullDescriptor))
	e.createPipeline(rillSpec("devnull@1.0.0"))

	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Len(t, run.Status.Resolved, 2)
	sink := run.Status.Resolved[1]
	require.Equal(t, image, sink.Image)
	require.Equal(t, "devnull@1.0.0", sink.Rill)
	require.Equal(t, []string{"/devnull"}, sink.Argv)
	require.EqualValues(t, 1, sink.ImageArgc)
	require.Empty(t, sink.PullSecret, "a public registry needs no pull secret")
	require.Empty(t, e.images.Calls(), "no registry lookups")
}

// TestRillSchemaOverLimit: a Rill written around the console whose stored
// config schema is over a schema limit fails the Run at start and makes
// the Pipeline invalid, naming the node and the limit.
func TestRillSchemaOverLimit(t *testing.T) {
	t.Parallel()
	const want = `node "sink": rill heavy@1.0.0: image label ` + names.DescriptorLabel +
		`: configSchema: schema has a required list of more than 100 names`
	desc := `{"name":"heavy","version":"1.0.0","category":"sink","input":{"mediaType":"*/*"},"configSchema":` +
		manyRequired(params.MaxSchemaRequired+1) + `}`

	e := startOperator(t)
	e.createRillRegistry("rt-heavy", "ghcr.io/runnel-stream", "")
	e.createRill("heavy", "rt-heavy", rillVersion("1.0.0", pinned("ghcr.io/runnel-stream/heavy", 'a'), desc))
	e.createPipeline(rillSpec("heavy@1.0.0"))
	run := e.createRun("r1", "")
	got := e.waitPhase("r1", v1alpha1.RunFailed)
	require.True(t, got.Status.FailedAtStart)
	require.Equal(t, want, got.Status.Message)
	require.Empty(t, e.pods(run))

	pe := startPipelineOperator(t)
	pe.createPipeline(rillSpec("heavy@1.0.0"))
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, want, c.Message)
}

// TestRillFreezesSensitiveConfig: a rill node's resolved entry holds the
// locations its config schema marks sensitive, through the API server;
// a node without a config schema, or with one that marks nothing, holds
// none.
func TestRillFreezesSensitiveConfig(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, schema string
		want         []string
	}{
		{"marked", `{"type":"object","properties":{"token":{"type":"string","x-sensitive":true},` +
			`"hosts":{"type":"array","items":{"type":"object","properties":{"key":{"type":"string","x-sensitive":true},"name":{"type":"string"}}}}}}`,
			[]string{"/hosts/*/key", "/token"}},
		{"whole", `{"type":"object","additionalProperties":{"type":"string","x-sensitive":true}}`, []string{""}},
		{"unmarked", `{"type":"object","properties":{"token":{"type":"string"}}}`, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			name := "rt-sensitive-" + c.name
			desc := `{"name":"` + name + `","version":"1.0.0","category":"sink","input":{"mediaType":"*/*"},"configSchema":` + c.schema + `}`
			e := startOperator(t)
			e.createRillRegistry(name, "ghcr.io/runnel-stream", "")
			e.createRill(name, name, rillVersion("1.0.0", pinned("ghcr.io/runnel-stream/"+name, 'a'), desc))
			e.createPipeline(rillSpec(name + "@1.0.0"))
			e.createRun("r1", "")
			run := e.waitPhase("r1", v1alpha1.RunRunning)
			require.Len(t, run.Status.Resolved, 2)
			require.Nil(t, run.Status.Resolved[0].SensitiveConfig, "a node without a config schema")
			require.Equal(t, c.want, run.Status.Resolved[1].SensitiveConfig)
		})
	}
}

func TestRillNotInstalled(t *testing.T) {
	t.Parallel()
	const want = `node "sink": rill devnull@9.9.9 is not installed`

	e := startOperator(t)
	e.createPipeline(rillSpec("devnull@9.9.9"))
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Equal(t, want, run.Status.Message)
	require.True(t, run.Status.FailedAtStart)

	pe := startPipelineOperator(t)
	pe.createPipeline(rillSpec("devnull@9.9.9"))
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, want, c.Message)
}

// TestRillVerdictFollowsInstall: the verdict is checked again when the
// rill is installed or removed.
func TestRillVerdictFollowsInstall(t *testing.T) {
	t.Parallel()
	pe := startPipelineOperator(t)
	pe.createPipeline(rillSpec("rt-verdict@1.0.0"))
	require.Equal(t, metav1.ConditionFalse, pe.waitValid().Status)

	pe.createRillRegistry("rt-verdict", "ghcr.io/rt-verdict", "")
	rill := pe.createRill("rt-verdict", "rt-verdict",
		rillVersion("1.0.0", pinned("ghcr.io/rt-verdict/x", 'b'), devnullDescriptor))
	pe.waitCondition(metav1.ConditionTrue)

	require.NoError(t, pe.c.Delete(pe.ctx, rill))
	pe.waitCondition(metav1.ConditionFalse)
}

// waitCondition waits until the Pipeline's Valid condition has status.
func (e *testEnv) waitCondition(status metav1.ConditionStatus) {
	e.t.Helper()
	require.Eventually(e.t, func() bool { return e.waitValid().Status == status }, waitTimeout, waitTick)
}

// TestRillOutsideRegistry: a Rill version whose image is not under its
// registry's URL is refused, by run start and by the verdict.
func TestRillOutsideRegistry(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createRillRegistry("rt-outside", "ghcr.io/rt-outside", "")
	e.createRill("rt-outside", "rt-outside",
		rillVersion("1.0.0", pinned("evil.example/rt-outside", 'c'), devnullDescriptor),
		// A sibling path that only shares the prefix.
		rillVersion("1.0.1", pinned("ghcr.io/rt-outside-evil/x", 'c'), devnullDescriptor))

	for _, v := range []string{"1.0.0", "1.0.1"} {
		spec := rillSpec("rt-outside@" + v)
		name := "r" + strings.ReplaceAll(v, ".", "")
		p := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "p" + name, Namespace: e.ns}, Spec: spec}
		require.NoError(t, e.c.Create(e.ctx, p))
		e.createRun(name, "", func(r *v1alpha1.Run) { r.Spec.PipelineRef.Name = p.Name })
		run := e.waitPhase(name, v1alpha1.RunFailed)
		require.Contains(t, run.Status.Message, `node "sink": rill rt-outside@`+v+`: image `)
		require.Contains(t, run.Status.Message, `is not under its registry rt-outside (ghcr.io/rt-outside)`)
	}

	pe := startPipelineOperator(t)
	pe.createPipeline(rillSpec("rt-outside@1.0.0"))
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Contains(t, c.Message, "is not under its registry rt-outside")
}

// TestRillFrozen: a pod restarted after the rill version was removed still
// gets the image and the shared memory frozen at start.
func TestRillFrozen(t *testing.T) {
	t.Parallel()
	image := pinned("ghcr.io/rt-frozen/src", 'd')
	spec := inlineSpec()
	spec.Nodes[0].Image = ""
	spec.Nodes[0].Rill = "rt-frozen@1.0.0"
	var rill *v1alpha1.Rill
	s := newSupEnvOf(t, spec, "", func(e *testEnv) {
		e.createPullSecret("rt-frozen-pull", "ghcr.io")
		e.createRillRegistry("rt-frozen", "ghcr.io/rt-frozen", "rt-frozen-pull")
		rill = e.createRill("rt-frozen", "rt-frozen", rillVersion("1.0.0", image,
			`{"name":"src","version":"1.0.0","category":"source","sharedMemory":true}`))
	})
	s.passOK()
	first := s.pod(srcNode, 1)
	require.NotNil(t, first)
	require.Equal(t, image, first.Spec.Containers[0].Image)
	frozenCopy := []corev1.LocalObjectReference{{Name: names.PullSecretPrefix + "rt-frozen"}}
	require.Equal(t, frozenCopy, first.Spec.ImagePullSecrets)
	require.NotNil(t, mountAt(first.Spec.Containers[0], shmDir))

	require.NoError(t, s.c.Delete(s.ctx, rill))
	require.Equal(t, 1, s.failAndRestart(3))
	second := s.pod(srcNode, 2)
	require.NotNil(t, second)
	require.Equal(t, image, second.Spec.Containers[0].Image)
	require.Equal(t, frozenCopy, second.Spec.ImagePullSecrets, "the restarted pod keeps the frozen copy")
	require.NotNil(t, mountAt(second.Spec.Containers[0], shmDir))
	require.Equal(t, "rt-frozen@1.0.0", s.getRun(runName).Status.Resolved[0].Rill)
}

func TestRillInlineOverride(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.createRillRegistry("rt-inline", "ghcr.io/rt-inline", "")
	e.createRill("rt-inline", "rt-inline",
		rillVersion("1.0.0", pinned("ghcr.io/rt-inline/devnull", 'e'), devnullDescriptor))
	spec := rillSpec("rt-inline@1.0.0")
	spec.Nodes[1].Command = []string{"sh", "-c", "cat >/dev/null"}
	e.createPipeline(spec)

	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Equal(t, []string{"sh", "-c", "cat >/dev/null"}, run.Status.Resolved[1].Argv)
	require.Zero(t, run.Status.Resolved[1].ImageArgc)
	require.Equal(t, pinned("ghcr.io/rt-inline/devnull", 'e'), run.Status.Resolved[1].Image)
}

func TestRillPullSecretCopied(t *testing.T) {
	t.Parallel()
	const (
		registry = "rt-private"
		source   = registry + "-pull"
		copyName = names.PullSecretPrefix + registry
	)
	e := startOperator(t)
	e.registriesNamespace()
	src := e.createPullSecret(source, "registry.test")
	e.createRillRegistry(registry, "registry.test/private", source)
	e.createRill(registry, registry,
		rillVersion("1.0.0", pinned("registry.test/private/devnull", 'f'), devnullDescriptor))
	e.createPipeline(rillSpec(registry + "@1.0.0"))

	run := e.createRun("r1", "")
	got := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Equal(t, copyName, got.Status.Resolved[1].PullSecret)
	require.Empty(t, got.Status.Resolved[0].PullSecret)

	var cp corev1.Secret
	require.NoError(t, e.c.Get(e.ctx, e.key(copyName), &cp))
	require.Equal(t, corev1.SecretTypeDockerConfigJson, cp.Type)
	require.Equal(t, src.Data, cp.Data)
	require.Equal(t, registry, cp.Labels[names.LabelRillRegistry])

	pods := e.waitPods(run, 2)
	for _, p := range pods {
		if p.Labels[names.LabelNode] == "sink" {
			require.Equal(t, []corev1.LocalObjectReference{{Name: copyName}}, p.Spec.ImagePullSecrets)
		} else {
			require.Empty(t, p.Spec.ImagePullSecrets)
		}
	}

	// The source changes: the next Run start refreshes the copy.
	require.NoError(t, e.c.Get(e.ctx, types.NamespacedName{Namespace: names.RegistriesNamespace, Name: source}, src))
	src.Data = dockerConfig("dHdv")
	require.NoError(t, e.c.Update(e.ctx, src))
	e.createRun("r2", "")
	e.waitPhase("r2", v1alpha1.RunRunning)
	require.NoError(t, e.c.Get(e.ctx, e.key(copyName), &cp))
	require.Equal(t, src.Data, cp.Data)

	// A Secret of that name not made by Runnel is left alone.
	other := startOperator(t)
	theirs := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: copyName, Namespace: other.ns},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       dockerConfig("dGhlaXJz"),
	}
	require.NoError(t, other.c.Create(other.ctx, theirs))
	other.createPipeline(rillSpec(registry + "@1.0.0"))
	other.createRun("r1", "")
	failedRun := other.waitPhase("r1", v1alpha1.RunFailed)
	require.Equal(t, "secret "+copyName+" exists and was not made by Runnel", failedRun.Status.Message)
	var after corev1.Secret
	require.NoError(t, other.c.Get(other.ctx, other.key(copyName), &after))
	require.Equal(t, theirs.Data, after.Data)
	require.Empty(t, after.Labels)
}

// TestPullSecretCopyNotNameable: a plain-image node naming a pull secret
// copy is refused, by the verdict and by run start; the copy reaches only
// rill nodes, attached by the operator (TestRillPullSecretCopied).
func TestPullSecretCopyNotNameable(t *testing.T) {
	t.Parallel()
	const want = `invalid pipeline: node "src": env[0].valueFrom.secretKeyRef names Secret "runnel-pull-starter"`
	spec := inlineSpec()
	spec.Nodes[0].Env = []corev1.EnvVar{{Name: "CREDS", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: names.PullSecretPrefix + "starter"},
		Key:                  corev1.DockerConfigJsonKey}}}}

	e := startOperator(t)
	e.createPipeline(spec)
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.True(t, strings.HasPrefix(run.Status.Message, want), run.Status.Message)

	pe := startPipelineOperator(t)
	pe.createPipeline(spec)
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Contains(t, c.Message, `node "src": env[0].valueFrom.secretKeyRef names Secret "runnel-pull-starter"`)
}

// TestRillHostNotAllowed: the operator's --registry-allow-host list holds
// for rills too: a rill whose registry host is not on it fails at run
// start and in the verdict.
func TestRillHostNotAllowed(t *testing.T) {
	t.Parallel()
	const want = `node "sink": rill rt-host@1.0.0: registry host reg.example is not allowed`
	allow := []string{"ghcr.io", ".corp.example"}
	e := startOperator(t, func(c *Config) { c.RegistryAllowHosts = allow })
	e.createRillRegistry("rt-host", "reg.example/rt-host", "")
	e.createRill("rt-host", "rt-host", rillVersion("1.0.0", pinned("reg.example/rt-host/x", 'a'), devnullDescriptor))
	e.createRillRegistry("rt-host-ok", "REG.corp.example/rt", "")
	e.createRill("rt-host-ok", "rt-host-ok", rillVersion("1.0.0", pinned("reg.corp.example/rt/x", 'a'), devnullDescriptor))

	e.createPipeline(rillSpec("rt-host@1.0.0"))
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Equal(t, want, run.Status.Message)
	require.True(t, run.Status.FailedAtStart)

	p := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "p-ok", Namespace: e.ns}, Spec: rillSpec("rt-host-ok@1.0.0")}
	require.NoError(t, e.c.Create(e.ctx, p))
	e.createRun("r2", "", func(r *v1alpha1.Run) { r.Spec.PipelineRef.Name = p.Name })
	e.waitPhase("r2", v1alpha1.RunRunning)

	pe := startPipelineOperatorWith(t, func(r *PipelineReconciler, _ *testEnv) { r.AllowHosts = allow })
	pe.createPipeline(rillSpec("rt-host@1.0.0"))
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, want, c.Message)
}

// TestRillPullSecretWrongHost: a pull secret not written for the host of
// its registry's URL (annotation missing or another host) is never copied.
func TestRillPullSecretWrongHost(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, host, want string }{
		{"rt-wronghost", "other.test", "was written for other.test, not registry.test: set the registry's credentials again"},
		{"rt-nohost", "", "has no " + names.AnnotationRegistryHost + " annotation: set the registry's credentials again"},
	} {
		e := startOperator(t)
		e.createPullSecret(tc.name+"-pull", tc.host)
		e.createRillRegistry(tc.name, "registry.test/private", tc.name+"-pull")
		e.createRill(tc.name, tc.name, rillVersion("1.0.0", pinned("registry.test/private/x", 'b'), devnullDescriptor))
		e.createPipeline(rillSpec(tc.name + "@1.0.0"))
		e.createRun("r1", "")
		run := e.waitPhase("r1", v1alpha1.RunFailed)
		require.Contains(t, run.Status.Message, tc.want)
		var cp corev1.Secret
		require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, e.key(names.PullSecretPrefix+tc.name), &cp)), "no copy made")
	}
}
