package operator

import (
	"encoding/json"
	"os"
	"path"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/yaml"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// Credentials are cluster-scoped and the tests of this package share one
// API server: each test uses credential and project names of its own.

// setProject labels the test's namespace as an environment of project.
func (e *testEnv) setProject(project string) {
	e.t.Helper()
	var ns corev1.Namespace
	require.NoError(e.t, e.c.Get(e.ctx, types.NamespacedName{Name: e.ns}, &ns))
	ns.Labels[names.LabelOwnerProject] = project
	require.NoError(e.t, e.c.Update(e.ctx, &ns))
}

// createCredential writes a Credential; spec.SecretName is filled in when
// the source needs one.
func (e *testEnv) createCredential(name string, spec v1alpha1.CredentialSpec) *v1alpha1.Credential {
	e.t.Helper()
	if spec.SecretName == "" && spec.Source.Type != "gcp-impersonate" {
		spec.SecretName = name
	}
	c := &v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
	require.NoError(e.t, e.c.Create(e.ctx, c))
	e.t.Cleanup(func() { _ = e.c.Delete(e.ctx, c) })
	return c
}

func gcpKey(projects, defaultFor []string) v1alpha1.CredentialSpec {
	return v1alpha1.CredentialSpec{Kind: "gcp", Source: v1alpha1.CredentialSource{Type: "gcp-key"},
		Projects: projects, DefaultFor: defaultFor}
}

func awsRole(projects, defaultFor []string) v1alpha1.CredentialSpec {
	return v1alpha1.CredentialSpec{Kind: "aws",
		Source:   v1alpha1.CredentialSource{Type: "aws-assume-role", RoleARN: "arn:aws:iam::123456789012:role/reader"},
		Projects: projects, DefaultFor: defaultFor}
}

var bqScopes = []string{"https://www.googleapis.com/auth/bigquery"}

// credSpec is inlineSpec with node src needing a gcp credential, named
// cred unless empty.
func credSpec(cred string) v1alpha1.PipelineSpec {
	spec := inlineSpec()
	spec.Nodes[0].Needs = []v1alpha1.NodeNeed{{Kind: "gcp", Scopes: bqScopes}}
	if cred != "" {
		spec.Nodes[0].Credentials = map[string]v1alpha1.CredentialName{"gcp": v1alpha1.CredentialName(cred)}
	}
	return spec
}

// startCredOperators runs a RunReconciler and a PipelineReconciler, each
// with a namespace of its own labelled as an environment of project, after
// prepare (if given) ran against the first.
func startCredOperators(t *testing.T, project string, prepare func(*testEnv)) (*testEnv, *testEnv) {
	t.Helper()
	e := startOperator(t)
	e.setProject(project)
	if prepare != nil {
		prepare(e)
	}
	pe := startPipelineOperatorWith(t, func(_ *PipelineReconciler, pe *testEnv) { pe.setProject(project) })
	return e, pe
}

func TestCredentialNamed(t *testing.T) {
	t.Parallel()
	e, pe := startCredOperators(t, "ct-named", func(e *testEnv) {
		e.createCredential("ct-named-bq", gcpKey([]string{"ct-named"}, nil))
	})
	e.createPipeline(credSpec("ct-named-bq"))
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Equal(t, []v1alpha1.ResolvedCredential{{Kind: "gcp", Credential: "ct-named-bq", Scopes: bqScopes}},
		run.Status.Resolved[0].Credentials)
	require.Empty(t, run.Status.Resolved[1].Credentials, "a node without needs gets none")

	pe.createPipeline(credSpec("ct-named-bq"))
	require.Equal(t, metav1.ConditionTrue, pe.waitValid().Status)
}

func TestCredentialProjectDefault(t *testing.T) {
	t.Parallel()
	e, pe := startCredOperators(t, "ct-default", func(e *testEnv) {
		e.createCredential("ct-default-other", gcpKey([]string{"ct-default", "ct-default-x"}, []string{"ct-default-x"}))
		e.createCredential("ct-default-bq", gcpKey([]string{"ct-default"}, []string{"ct-default"}))
	})
	e.createPipeline(credSpec(""))
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunRunning)
	require.Equal(t, []v1alpha1.ResolvedCredential{{Kind: "gcp", Credential: "ct-default-bq", Scopes: bqScopes}},
		run.Status.Resolved[0].Credentials)

	pe.createPipeline(credSpec(""))
	require.Equal(t, metav1.ConditionTrue, pe.waitValid().Status)
}

// TestCredentialMissing: a required need with neither a named credential
// nor a project default fails the run at start and makes the Pipeline
// invalid at apply, with the same message; a Credential made the default
// later makes the Pipeline valid (the Credential watch). An optional need
// without one gets nothing.
func TestCredentialMissing(t *testing.T) {
	t.Parallel()
	const want = `node "src": needs a gcp credential: name one or set a default for project "ct-missing"`

	e, pe := startCredOperators(t, "ct-missing", nil)
	e.createPipeline(credSpec(""))
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Equal(t, want, run.Status.Message)
	require.True(t, run.Status.FailedAtStart)

	pe.createPipeline(credSpec(""))
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, want, c.Message)

	pe.createCredential("ct-missing-bq", gcpKey([]string{"ct-missing"}, []string{"ct-missing"}))
	pe.waitCondition(metav1.ConditionTrue)

	opt := credSpec("")
	opt.Nodes[0].Needs[0].Optional = true
	got, err := resolveCredentials(e.ctx, e.c, "ct-missing-none", opt.Nodes[0], nil)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestCredentialNotGranted(t *testing.T) {
	t.Parallel()
	e, pe := startCredOperators(t, "ct-grant", func(e *testEnv) {
		e.createCredential("ct-grant-bq", gcpKey([]string{"ct-grant-other"}, nil))
	})
	want := `node "src": credential "ct-grant-bq" is not granted to project "ct-grant"`
	e.createPipeline(credSpec("ct-grant-bq"))
	e.createRun("r1", "")
	require.Equal(t, want, e.waitPhase("r1", v1alpha1.RunFailed).Status.Message)

	pe.createPipeline(credSpec("ct-grant-bq"))
	require.Equal(t, want, pe.waitValid().Message)

	_, err := resolveCredentials(e.ctx, e.c, "ct-grant", credSpec("ct-grant-none").Nodes[0], nil)
	require.EqualError(t, err, `node "src": credential "ct-grant-none" does not exist`)
	aws := credSpec("ct-grant-bq").Nodes[0]
	aws.Needs = []v1alpha1.NodeNeed{{Kind: "aws", Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:GetObject"}}}}
	aws.Credentials = map[string]v1alpha1.CredentialName{"aws": "ct-grant-bq"}
	_, err = resolveCredentials(e.ctx, e.c, "ct-grant-other", aws, nil)
	require.EqualError(t, err, `node "src": credential "ct-grant-bq" is a gcp credential, not aws`)
}

// TestCredentialAssumeRoleNoPermissions: an aws need without permissions
// on an aws-assume-role credential is refused; the rill's permissions, or
// the node's own, make it acceptable.
func TestCredentialAssumeRoleNoPermissions(t *testing.T) {
	t.Parallel()
	const project = "ct-role"
	e, _ := newTestEnv(t)
	e.createCredential("ct-role-s3", awsRole([]string{project}, []string{project}))
	node := v1alpha1.Node{ID: "load", Needs: []v1alpha1.NodeNeed{{Kind: "aws"}}}
	_, err := resolveCredentials(e.ctx, e.c, project, node, nil)
	require.EqualError(t, err, `node "load": aws credential "ct-role-s3" assumes a role: list the permissions the node needs`)

	desc := &pipeline.Descriptor{Needs: []pipeline.Need{{Kind: "aws", Optional: true,
		Permissions: &pipeline.AWSPermissions{Actions: []string{"s3:GetObject"}, Resources: []string{"*"}}}}}
	got, err := resolveCredentials(e.ctx, e.c, project, v1alpha1.Node{ID: "load"}, desc)
	require.NoError(t, err)
	require.Equal(t, []v1alpha1.ResolvedCredential{{Kind: "aws", Credential: "ct-role-s3", Optional: true,
		Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:GetObject"}, Resources: []string{"*"}}}}, got)

	// The node's need of the same kind replaces the rill's permissions and
	// optional.
	node.Needs[0].Permissions = &v1alpha1.AWSPermissions{Actions: []string{"s3:ListBucket"}, Resources: []string{"arn:aws:s3:::b"}}
	got, err = resolveCredentials(e.ctx, e.c, project, node, desc)
	require.NoError(t, err)
	require.Equal(t, []v1alpha1.ResolvedCredential{{Kind: "aws", Credential: "ct-role-s3",
		Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:ListBucket"}, Resources: []string{"arn:aws:s3:::b"}}}}, got)

	// A credential named for a kind the node does not need is refused.
	node.Credentials = map[string]v1alpha1.CredentialName{"gcp": "ct-role-s3"}
	_, err = resolveCredentials(e.ctx, e.c, project, node, desc)
	require.EqualError(t, err, `node "load": names a gcp credential but does not need one`)
}

// TestCredentialOptionalAssumeRoleDefault: an optional aws need without
// actions gets nothing when the project's default assumes a role. Every
// other way to reach such a credential fails as before, and a default of
// static keys needs no actions.
func TestCredentialOptionalAssumeRoleDefault(t *testing.T) {
	t.Parallel()
	const project, keysProject = "ct-optrole", "ct-optkeys"
	const refused = `node "load": aws credential "ct-optrole-s3" assumes a role: list the permissions the node needs`
	e, _ := newTestEnv(t)
	e.createCredential("ct-optrole-s3", awsRole([]string{project}, []string{project}))
	e.createCredential("ct-optkeys-s3", v1alpha1.CredentialSpec{Kind: "aws",
		Source:   v1alpha1.CredentialSource{Type: "aws-keys"},
		Projects: []string{keysProject}, DefaultFor: []string{keysProject}})
	desc := &pipeline.Descriptor{Needs: []pipeline.Need{{Kind: "aws", Optional: true,
		Permissions: &pipeline.AWSPermissions{Actions: []string{"s3:GetObject"}, Resources: []string{"*"}}}}}

	for name, need := range map[string]v1alpha1.NodeNeed{
		"no permissions": {Kind: "aws", Optional: true},
		"no actions":     {Kind: "aws", Optional: true, Permissions: &v1alpha1.AWSPermissions{Resources: []string{"*"}}},
	} {
		// The node's need replaces the rill's, actions included.
		node := v1alpha1.Node{ID: "load", Needs: []v1alpha1.NodeNeed{need}}
		got, err := resolveCredentials(e.ctx, e.c, project, node, desc)
		require.NoError(t, err, name)
		require.Empty(t, got, name)

		node.Credentials = map[string]v1alpha1.CredentialName{"aws": "ct-optrole-s3"}
		_, err = resolveCredentials(e.ctx, e.c, project, node, desc)
		require.EqualError(t, err, refused, "%s: named", name)

		node.Credentials = nil
		node.Needs[0].Optional = false
		_, err = resolveCredentials(e.ctx, e.c, project, node, desc)
		require.EqualError(t, err, refused, "%s: required", name)
	}

	node := v1alpha1.Node{ID: "load", Needs: []v1alpha1.NodeNeed{{Kind: "aws", Optional: true}}}
	got, err := resolveCredentials(e.ctx, e.c, keysProject, node, nil)
	require.NoError(t, err)
	require.Equal(t, []v1alpha1.ResolvedCredential{{Kind: "aws", Credential: "ct-optkeys-s3", Optional: true}}, got)

	// A skipped need does not end the node's other needs.
	e.createCredential("ct-optrole-bq", gcpKey([]string{project}, []string{project}))
	node.Needs = append(node.Needs, v1alpha1.NodeNeed{Kind: "gcp", Scopes: bqScopes})
	got, err = resolveCredentials(e.ctx, e.c, project, node, nil)
	require.NoError(t, err)
	require.Equal(t, []v1alpha1.ResolvedCredential{{Kind: "gcp", Credential: "ct-optrole-bq", Scopes: bqScopes}}, got)
}

// TestCredentialRefused: an empty name refuses the project's default, which
// an optional need survives and a required one does not. It goes through
// the API server: the CRD takes the empty name.
func TestCredentialRefused(t *testing.T) {
	t.Parallel()
	const project = "ct-refuse"
	const want = `node "src": needs a gcp credential: name one or set a default for project "ct-refuse"`
	e, pe := startCredOperators(t, project, func(e *testEnv) {
		e.createCredential("ct-refuse-bq", gcpKey([]string{project}, []string{project}))
	})
	refuse := func(optional bool) v1alpha1.PipelineSpec {
		spec := credSpec("")
		spec.Nodes[0].Needs[0].Optional = optional
		spec.Nodes[0].Credentials = map[string]v1alpha1.CredentialName{"gcp": ""}
		return spec
	}

	pe.createPipeline(refuse(false))
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, want, c.Message)
	e.createPipeline(refuse(false))
	e.createRun("r1", "")
	run := e.waitPhase("r1", v1alpha1.RunFailed)
	require.Equal(t, want, run.Status.Message)
	require.True(t, run.Status.FailedAtStart)

	got, err := resolveCredentials(e.ctx, e.c, project, refuse(true).Nodes[0], nil)
	require.NoError(t, err)
	require.Empty(t, got)

	// A need only the rill or image declares is refused the same way; the
	// node's own need of the kind decides whether it is optional.
	desc := &pipeline.Descriptor{Needs: []pipeline.Need{{Kind: "gcp", Optional: true, Scopes: bqScopes}}}
	node := v1alpha1.Node{ID: "src", Credentials: map[string]v1alpha1.CredentialName{"gcp": ""}}
	got, err = resolveCredentials(e.ctx, e.c, project, node, desc)
	require.NoError(t, err)
	require.Empty(t, got)
	_, err = resolveCredentials(e.ctx, e.c, project, refuse(false).Nodes[0], desc)
	require.EqualError(t, err, want)

	// Two defaults are no matter to a node that wants none.
	e.createCredential("ct-refuse-bq2", gcpKey([]string{project}, []string{project}))
	got, err = resolveCredentials(e.ctx, e.c, project, refuse(true).Nodes[0], nil)
	require.NoError(t, err)
	require.Empty(t, got)
	_, err = resolveCredentials(e.ctx, e.c, project, refuse(false).Nodes[0], nil)
	require.EqualError(t, err, want)

	// A node without needs may refuse a kind, not name a Credential for it.
	node = v1alpha1.Node{ID: "src", Credentials: map[string]v1alpha1.CredentialName{"aws": ""}}
	got, err = resolveCredentials(e.ctx, e.c, project, node, nil)
	require.NoError(t, err)
	require.Empty(t, got)
	node.Credentials["aws"] = "some"
	_, err = resolveCredentials(e.ctx, e.c, project, node, nil)
	require.EqualError(t, err, `node "src": names a aws credential but does not need one`)
}

// TestCredentialRefusedPod: a refused kind is not among the Run's frozen
// choices, which are all the broker mints from (its
// TestMintRefusedUndeclared), and the pod gets no wiring for it, whether or
// not the node has a credential of another kind.
func TestCredentialRefusedPod(t *testing.T) {
	t.Parallel()
	const project = "ct-refpod"
	spec := credSpec("")
	spec.Nodes[0].Needs[0].Optional = true
	spec.Nodes[0].Credentials = map[string]v1alpha1.CredentialName{"gcp": ""}
	defaults := func(e *testEnv) {
		e.setProject(project)
		if err := e.c.Get(e.ctx, types.NamespacedName{Name: "ct-refpod-bq"}, &v1alpha1.Credential{}); err == nil {
			return
		}
		e.createCredential("ct-refpod-bq", gcpKey([]string{project}, []string{project}))
		e.createCredential("ct-refpod-s3", awsRole([]string{project}, []string{project}))
	}

	unwired := func(s *supEnv) {
		t.Helper()
		require.Empty(t, s.run.Status.Resolved[0].Credentials)
		s.passOK()
		pod := s.pod(srcNode, 1)
		require.NotNil(t, pod)
		c := pod.Spec.Containers[0]
		require.Nil(t, mountAt(c, path.Dir(names.BrokerTokenPath)))
		require.Nil(t, mountAt(c, names.CredentialsDir))
		require.Nil(t, volume(pod, brokerTokenVolume))
		require.Nil(t, volume(pod, credentialsVolume))
		for _, name := range []string{names.EnvCredentials, names.EnvBrokerAddr} {
			_, ok := envValue(t, c, name)
			require.False(t, ok, name)
		}
	}

	s := newSupEnvOf(t, spec, "", defaults)
	var stored v1alpha1.Pipeline
	require.NoError(t, s.c.Get(s.ctx, s.key(pipelineName), &stored))
	require.Equal(t, spec.Nodes[0].Credentials, stored.Spec.Nodes[0].Credentials, "the empty name is stored")
	unwired(s)

	spec.Nodes[0].Needs = append(spec.Nodes[0].Needs, v1alpha1.NodeNeed{Kind: "aws",
		Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:GetObject"}}})
	s = newSupEnvOf(t, spec, "", defaults)
	require.Len(t, s.run.Status.Resolved[0].Credentials, 1)
	require.Equal(t, "aws", s.run.Status.Resolved[0].Credentials[0].Kind)
	s.passOK()
	pod := s.pod(srcNode, 1)
	require.NotNil(t, pod)
	env, ok := envValue(t, pod.Spec.Containers[0], names.EnvCredentials)
	require.True(t, ok)
	require.JSONEq(t, `[{"kind":"aws","name":"ct-refpod-s3"}]`, env)

	// Both kinds refused: as a node that needs nothing.
	spec.Nodes[0].Needs[1].Optional = true
	spec.Nodes[0].Credentials["aws"] = ""
	unwired(newSupEnvOf(t, spec, "", defaults))
}

func TestCredentialTwoDefaults(t *testing.T) {
	t.Parallel()
	const project = "ct-two"
	e, _ := newTestEnv(t)
	e.createCredential("ct-two-b", gcpKey([]string{project}, []string{project}))
	e.createCredential("ct-two-a", gcpKey([]string{project}, []string{project}))
	e.createCredential("ct-two-aws", awsRole([]string{project}, []string{project}))
	node := credSpec("").Nodes[0]
	for range 3 {
		_, err := resolveCredentials(e.ctx, e.c, project, node, nil)
		require.EqualError(t, err, `node "src": credentials "ct-two-a" and "ct-two-b" are both the default gcp credential for project "ct-two": name one`)
	}
	node.Credentials = map[string]v1alpha1.CredentialName{"gcp": "ct-two-b"}
	got, err := resolveCredentials(e.ctx, e.c, project, node, nil)
	require.NoError(t, err)
	require.Equal(t, "ct-two-b", got[0].Credential, "naming one settles it")
}

// TestCredentialFrozen: the grant removed after the run started changes
// neither the frozen choice nor a restarted pod's wiring.
func TestCredentialFrozen(t *testing.T) {
	t.Parallel()
	var cred *v1alpha1.Credential
	s := newSupEnvOf(t, credSpec("ct-frozen-bq"), "", func(e *testEnv) {
		e.setProject("ct-frozen")
		cred = e.createCredential("ct-frozen-bq", gcpKey([]string{"ct-frozen"}, nil))
	})
	frozen := []v1alpha1.ResolvedCredential{{Kind: "gcp", Credential: "ct-frozen-bq", Scopes: bqScopes}}
	require.Equal(t, frozen, s.run.Status.Resolved[0].Credentials)
	s.passOK()
	first := s.pod(srcNode, 1)
	require.NotNil(t, first)
	env, ok := envValue(t, first.Spec.Containers[0], names.EnvCredentials)
	require.True(t, ok)
	require.JSONEq(t, `[{"kind":"gcp","name":"ct-frozen-bq"}]`, env)

	require.NoError(t, s.c.Get(s.ctx, types.NamespacedName{Name: cred.Name}, cred))
	cred.Spec.Projects = []string{"ct-frozen-other"}
	require.NoError(t, s.c.Update(s.ctx, cred))
	require.Equal(t, 1, s.failAndRestart(3))
	second := s.pod(srcNode, 2)
	require.NotNil(t, second)
	again, _ := envValue(t, second.Spec.Containers[0], names.EnvCredentials)
	require.Equal(t, env, again)
	require.Equal(t, frozen, s.getRun(runName).Status.Resolved[0].Credentials)
}

// credPodParams is testPodParams with TLS and two resolved credentials.
func credPodParams() PodParams {
	p := testPodParams()
	p.TLS, p.RedirectAllow = true, "10.0.0.0/8"
	p.BrokerAddr = DefaultBrokerAddr
	p.Resolved.Credentials = []v1alpha1.ResolvedCredential{
		{Kind: "gcp", Credential: "bq-reader", Scopes: bqScopes},
		{Kind: "aws", Credential: "s3-reader", Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:GetObject"}}},
	}
	return p
}

// TestCredentialPod compares a node pod with credentials with
// testdata/pod-credentials.yaml (RUNNEL_UPDATE_GOLDEN=1 rewrites it), and
// checks the wiring a node without credentials does not get.
func TestCredentialPod(t *testing.T) {
	pod := BuildPod(credPodParams())
	got, err := yaml.Marshal(pod)
	require.NoError(t, err)
	const golden = "testdata/pod-credentials.yaml"
	if os.Getenv("RUNNEL_UPDATE_GOLDEN") == "1" {
		require.NoError(t, os.WriteFile(golden, got, 0o644))
	}
	want, err := os.ReadFile(golden)
	require.NoError(t, err)
	require.Equal(t, string(want), string(got))

	checkCredentialWiring(t, pod)
	TestNonReplicaPodUnchanged(t)
	plain := BuildPod(testPodParams())
	require.Nil(t, mountAt(plain.Spec.Containers[0], path.Dir(names.BrokerTokenPath)))
	for _, name := range []string{names.EnvCredentials, names.EnvBrokerAddr} {
		_, ok := envValue(t, plain.Spec.Containers[0], name)
		require.False(t, ok, name)
	}
}

// checkCredentialWiring checks the broker token volume, the CA the shim
// verifies the broker with, and the shim's env in a pod of credPodParams.
func checkCredentialWiring(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	c := pod.Spec.Containers[0]
	m := mountAt(c, path.Dir(names.BrokerTokenPath))
	require.NotNil(t, m)
	require.True(t, m.ReadOnly)
	v := volume(pod, m.Name)
	require.NotNil(t, v)
	require.Len(t, v.Projected.Sources, 1)
	tok := v.Projected.Sources[0].ServiceAccountToken
	require.Equal(t, names.BrokerAudience, tok.Audience)
	require.Equal(t, int64(3600), *tok.ExpirationSeconds)
	require.Equal(t, path.Base(names.BrokerTokenPath), tok.Path)

	require.NotNil(t, mountAt(c, names.CADir), "the shim verifies the broker with the Runnel CA")
	ca, _ := envValue(t, c, names.EnvCAFile)
	require.Equal(t, names.CAFile, ca)
	addr, _ := envValue(t, c, names.EnvBrokerAddr)
	require.Equal(t, "https://runnel-broker.runnel-system.svc:8443", addr)
	creds, _ := envValue(t, c, names.EnvCredentials)
	var list []map[string]string
	require.NoError(t, json.Unmarshal([]byte(creds), &list))
	require.Equal(t, []map[string]string{{"kind": "gcp", "name": "bq-reader"}, {"kind": "aws", "name": "s3-reader"}}, list,
		"names and kinds only")
}

// TestCredentialParallelReplicas: every replica slot's pod gets the same
// wiring as a node pod.
func TestCredentialParallelReplicas(t *testing.T) {
	for _, slot := range []int{0, 3, 7} {
		p := credPodParams()
		p.Resolved.Parallel = replicaPodParams().Resolved.Parallel
		p.Slot = ptr(slot)
		pod := BuildPod(p)
		require.Equal(t, ReplicaPodName(p.Run, "fetch", slot, 2), pod.Name)
		checkCredentialWiring(t, pod)
	}
}

// TestCredentialVerdictImageNode: a node whose image is looked up at
// start may name a credential for a kind only its image declares; the
// verdict leaves that to the start, without a registry call. Its inline
// needs are checked.
func TestCredentialVerdictImageNode(t *testing.T) {
	t.Parallel()
	pe := startPipelineOperatorWith(t, func(_ *PipelineReconciler, pe *testEnv) { pe.setProject("ct-image") })
	spec := credSpec("ct-image-none")
	spec.Nodes[0].Command, spec.Nodes[0].Needs = nil, nil
	pe.createPipeline(spec)
	require.Equal(t, metav1.ConditionTrue, pe.waitValid().Status)
	require.Empty(t, pe.images.Calls(), "no registry lookups")

	var p v1alpha1.Pipeline
	require.NoError(t, pe.c.Get(pe.ctx, pe.key(pipelineName), &p))
	p.Spec.Nodes[0].Needs = []v1alpha1.NodeNeed{{Kind: "gcp"}}
	require.NoError(t, pe.c.Update(pe.ctx, &p))
	c := pe.waitValid()
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Equal(t, `node "src": credential "ct-image-none" does not exist`, c.Message)
}
