package kube_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/envtest"
)

const (
	ns     = "team-a"
	nodeSA = "node-runner"
)

type env struct {
	t   *testing.T
	ctx context.Context
	cfg *rest.Config
	c   client.Client
}

func start(t *testing.T) *env {
	t.Helper()
	cfg, c := envtest.Start(t)
	e := &env{t: t, ctx: t.Context(), cfg: cfg, c: c}
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	e.create(&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: nodeSA, Namespace: ns}})
	return e
}

func (e *env) create(o client.Object) {
	e.t.Helper()
	require.NoError(e.t, e.c.Create(e.ctx, o))
}

func (e *env) run(name string) *v1.Run {
	e.t.Helper()
	r := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "ingest"}},
	}
	e.create(r)
	return r
}

func ownedBy(r *v1.Run) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: v1.GroupVersion.String(), Kind: "Run",
		Name: r.Name, UID: r.UID, Controller: ptr.To(true),
	}
}

// pod creates a node pod of run r. labels and owners override the defaults
// when non-nil.
func (e *env) pod(name string, r *v1.Run, labels map[string]string, owners []metav1.OwnerReference) *corev1.Pod {
	e.t.Helper()
	if labels == nil {
		labels = map[string]string{
			names.LabelRunUID:  string(r.UID),
			names.LabelNode:    "route",
			names.LabelAttempt: "2",
		}
	}
	if owners == nil {
		owners = []metav1.OwnerReference{ownedBy(r)}
	}
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels, OwnerReferences: owners},
		Spec: corev1.PodSpec{
			ServiceAccountName:           nodeSA,
			AutomountServiceAccountToken: ptr.To(false),
			Containers:                   []corev1.Container{{Name: names.NodeContainer, Image: "busybox:1.36"}},
		},
	}
	e.create(p)
	return p
}

// token issues a token of service account sa for audience, bound to pod
// unless pod is nil.
func (e *env) token(namespace, sa, audience string, pod *corev1.Pod) string {
	e.t.Helper()
	tr := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
		Audiences:         []string{audience},
		ExpirationSeconds: ptr.To[int64](3600),
	}}
	if pod != nil {
		tr.Spec.BoundObjectRef = &authenticationv1.BoundObjectReference{
			Kind: "Pod", APIVersion: "v1", Name: pod.Name, UID: pod.UID,
		}
	}
	acct := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: sa, Namespace: namespace}}
	require.NoError(e.t, e.c.SubResource("token").Create(e.ctx, acct, tr))
	require.NotEmpty(e.t, tr.Status.Token)
	return tr.Status.Token
}

func (e *env) auth() coord.Authenticator { return kube.NewAuthenticator(e.c, names.TokenAudience) }

func TestAuthenticatePod(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	p := e.pod("r1-route-2", r, nil, nil)
	id, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	require.NoError(t, err)
	require.Equal(t, coord.Identity{Namespace: ns, RunUID: string(r.UID), Node: "route", Attempt: 2, Slot: -1}, id)
}

func requireRefused(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.False(t, errors.Is(err, coord.ErrUnavailable), "refusal must not be temporary: %v", err)
}

// TestWrongAudience: the review does not authenticate a token for another
// audience. Like every token-level refusal it is temporary (R30): a pod
// that never authenticates is ended by the shim's connect deadline.
func TestWrongAudience(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	p := e.pod("r1-route-2", r, nil, nil)
	_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, "something-else", p))
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

func TestServiceAccountTokenWithoutPod(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	e.pod("r1-route-2", r, nil, nil)
	_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, nil))
	requireRefused(t, err)
}

func TestPodWithoutOwner(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	p := e.pod("r1-route-2", r, nil, []metav1.OwnerReference{})
	_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	requireRefused(t, err)

	// An owner reference of kind Run that is not the controller is not
	// enough either.
	notController := ownedBy(r)
	notController.Controller = nil
	p2 := e.pod("r1-route-3", r, nil, []metav1.OwnerReference{notController})
	_, err = e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p2))
	requireRefused(t, err)
}

func TestPodOwnedByOtherRun(t *testing.T) {
	e := start(t)
	a, b := e.run("run-a"), e.run("run-b")
	labels := map[string]string{
		names.LabelRunUID: string(a.UID), names.LabelNode: "route", names.LabelAttempt: "1",
	}
	p := e.pod("p", a, labels, []metav1.OwnerReference{ownedBy(b)})
	_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	requireRefused(t, err)
}

func TestBadAttemptLabel(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	for i, attempt := range []string{"0", "x", "1.5", "", "99999999999999999999"} {
		labels := map[string]string{
			names.LabelRunUID: string(r.UID), names.LabelNode: "route", names.LabelAttempt: attempt,
		}
		p := e.pod(fmt.Sprintf("p%d", i), r, labels, nil)
		_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
		require.Error(t, err, "attempt %q", attempt)
		require.NotErrorIs(t, err, coord.ErrUnavailable, "attempt %q", attempt)
	}
	// A pod without the label is refused as well.
	p := e.pod("no-attempt", r, map[string]string{names.LabelRunUID: string(r.UID), names.LabelNode: "route"}, nil)
	_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	requireRefused(t, err)
}

// TestGarbageToken: a token the review does not authenticate (garbage, or
// expired after an outage, which the kubelet replaces within a minute) is
// temporary, so the shim retries instead of failing the run. An empty token
// is never sent for review and stays refused.
func TestGarbageToken(t *testing.T) {
	e := start(t)
	_, err := e.auth().Authenticate(e.ctx, "not-a-token")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	_, err = e.auth().Authenticate(e.ctx, "")
	requireRefused(t, err)
}

// TestStaleTokenIsUnavailable: a token bound to a pod that no longer exists
// no longer authenticates; that is temporary too.
func TestStaleTokenIsUnavailable(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	p := e.pod("r1-route-2", r, nil, nil)
	tok := e.token(ns, nodeSA, names.TokenAudience, p)
	require.NoError(t, e.c.Delete(e.ctx, p, client.GracePeriodSeconds(0)))
	require.Eventually(t, func() bool {
		_, err := e.auth().Authenticate(e.ctx, tok)
		return errors.Is(err, coord.ErrUnavailable)
	}, 10*time.Second, 100*time.Millisecond)
}

// TestReviewErrorIsUnavailable: a review that reports an error in its status
// (an expired token, a failed lookup) is temporary.
func TestReviewErrorIsUnavailable(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(envtest.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			obj.(*authenticationv1.TokenReview).Status = authenticationv1.TokenReviewStatus{Error: "token has expired"}
			return nil
		},
	}).Build()
	_, err := kube.NewAuthenticator(c, names.TokenAudience).Authenticate(t.Context(), "expired")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.ErrorContains(t, err, "token has expired")
}

func TestNamespaceFromPodNotLabel(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	labels := map[string]string{
		names.LabelRunUID: string(r.UID), names.LabelNode: "route", names.LabelAttempt: "1",
		names.APIGroup + "/namespace": "kube-system",
		"namespace":                   "kube-system",
	}
	p := e.pod("p", r, labels, nil)
	id, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	require.NoError(t, err)
	require.Equal(t, ns, id.Namespace)
}

func TestAPIDownIsUnavailable(t *testing.T) {
	c, err := client.New(&rest.Config{Host: "http://127.0.0.1:1", Timeout: 2 * time.Second}, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	_, err = kube.NewAuthenticator(c, names.TokenAudience).Authenticate(t.Context(), "some-token")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	err = kube.NewCallerCheck(c, names.TokenAudience, "system:serviceaccount:x:y")(t.Context(), "some-token")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	_, err = kube.NewCallerIdentity(c, names.TokenAudience)(t.Context(), "some-token")
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

func TestCallerCheck(t *testing.T) {
	e := start(t)
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}})
	e.create(&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "operator", Namespace: names.SystemNamespace}})
	audience := names.TokenAudience + "-api"
	check := kube.NewCallerCheck(e.c, audience, "system:serviceaccount:"+names.SystemNamespace+":operator")

	require.NoError(t, check(e.ctx, e.token(names.SystemNamespace, "operator", audience, nil)))
	requireRefused(t, check(e.ctx, e.token(ns, nodeSA, audience, nil)))
	requireRefused(t, check(e.ctx, e.token(names.SystemNamespace, "operator", "other", nil)))
	requireRefused(t, check(e.ctx, "garbage"))
}

func TestCallerIdentity(t *testing.T) {
	e := start(t)
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}})
	e.create(&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "broker", Namespace: names.SystemNamespace}})
	audience := names.TokenAudience + "-api"
	identify := kube.NewCallerIdentity(e.c, audience)

	user, err := identify(e.ctx, e.token(names.SystemNamespace, "broker", audience, nil))
	require.NoError(t, err)
	require.Equal(t, "system:serviceaccount:"+names.SystemNamespace+":broker", user)
	_, err = identify(e.ctx, e.token(names.SystemNamespace, "broker", "other", nil))
	requireRefused(t, err)
	_, err = identify(e.ctx, "garbage")
	requireRefused(t, err)
}

// startCache starts the coordinator's Run cache.
func (e *env) startCache() cache.Cache {
	e.t.Helper()
	ca, err := kube.NewRunCache(e.ctx, e.cfg, envtest.Scheme)
	require.NoError(e.t, err)
	go func() { _ = ca.Start(e.ctx) }()
	require.True(e.t, ca.WaitForCacheSync(e.ctx))
	return ca
}

// exampleResolved is Task 2's resolved example, with a lag limit on upper.
func exampleResolved() []v1.ResolvedNode {
	return []v1.ResolvedNode{
		{ID: "fetch", Image: "ghcr.io/acme/s3-extract@sha256:aaaa", Argv: []string{"/extract"},
			Mode: v1.RecoveryCheckpoint, Outputs: []v1.ResolvedPort{{Name: "output", MediaType: "application/x-ndjson"}}},
		{ID: "route", Image: "ghcr.io/acme/js-router@sha256:bbbb", Argv: []string{"/router", "run"},
			Mode: v1.RecoveryReplay,
			Outputs: []v1.ResolvedPort{
				{Name: "eu", MediaType: "*/*"}, {Name: "us", MediaType: "*/*"}, {Name: "error", MediaType: "*/*"},
			},
			Input: &v1.ResolvedInput{Node: "fetch", Port: "output"}},
		{ID: "upper", Image: "busybox:1.36", Argv: []string{"tr", "a-z", "A-Z"},
			Mode:    v1.RecoveryAtomic,
			Outputs: []v1.ResolvedPort{{Name: "output", MediaType: "*/*"}},
			Input:   &v1.ResolvedInput{Node: "route", Port: "eu", LagLimit: ptr.To[int64](4096)}},
	}
}

func (e *env) resolve(r *v1.Run, nodes []v1.ResolvedNode) {
	e.t.Helper()
	r.Status.Resolved = nodes
	require.NoError(e.t, e.c.Status().Update(e.ctx, r))
}

func exampleTopology(uid types.UID) coord.RunTopology {
	return coord.RunTopology{Namespace: ns, RunUID: string(uid), Run: "r1", Pipeline: "ingest", Nodes: []coord.NodeSpec{
		{ID: "fetch", Mode: stream.ModeCheckpoint, Outputs: []string{"output"}},
		{ID: "route", Mode: stream.ModeReplay, Outputs: []string{"eu", "us", "error"},
			Input: &coord.EdgeRef{Node: "fetch", Port: "output"}},
		{ID: "upper", Mode: stream.ModeAtomic, Outputs: []string{"output"},
			Input: &coord.EdgeRef{Node: "route", Port: "eu", LagLimit: ptr.To[uint64](4096)}},
	}}
}

func TestTopologyFromRun(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	r := e.run("r1")
	e.resolve(r, exampleResolved())
	got, err := kube.NewTopology(ca).Get(e.ctx, ns, string(r.UID))
	require.NoError(t, err)
	require.Equal(t, exampleTopology(r.UID), got)

	// The run is only found in its own namespace.
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}})
	ctx, cancel := context.WithTimeout(e.ctx, 300*time.Millisecond)
	defer cancel()
	_, err = kube.NewTopology(ca).Get(ctx, "team-b", string(r.UID))
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

// TestRunCacheKeepsOnlyTopology: the coordinator's Run cache keeps the
// metadata it needs, spec.pipelineRef, spec.maxRestarts and
// status.resolved, nothing else of the Run.
func TestRunCacheKeepsOnlyTopology(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	r := e.run("r1")
	r.Status.PipelineSpec = &v1.PipelineSpec{Nodes: []v1.Node{{ID: "x", Image: "img"}}}
	r.Status.Params = &apiextensionsv1.JSON{Raw: []byte(`{"secret":"value"}`)}
	e.resolve(r, exampleResolved())

	got, err := kube.NewTopology(ca).Get(e.ctx, ns, string(r.UID))
	require.NoError(t, err)
	require.Equal(t, exampleTopology(r.UID), got)

	var runs v1.RunList
	require.NoError(t, ca.List(e.ctx, &runs, client.InNamespace(ns)))
	require.Len(t, runs.Items, 1)
	cached := runs.Items[0]
	require.Equal(t, r.Name, cached.Name)
	require.Equal(t, r.UID, cached.UID)
	require.NotEmpty(t, cached.ResourceVersion)
	require.Equal(t, exampleResolved(), cached.Status.Resolved)
	require.Nil(t, cached.Status.PipelineSpec)
	require.Nil(t, cached.Status.Params)
	require.Equal(t, r.Spec.PipelineRef, cached.Spec.PipelineRef, "the pipeline labels the run's metrics")
	require.Equal(t, ptr.To[int32](3), cached.Spec.MaxRestarts, "the limit of a parallel node's batch failures")
	require.Equal(t, v1.RunSpec{PipelineRef: r.Spec.PipelineRef, MaxRestarts: ptr.To[int32](3)}, cached.Spec, "nothing else of the spec")
	require.Empty(t, cached.ManagedFields)
}

func TestTopologyWaitsForCache(t *testing.T) {
	e := start(t)
	// The cache sees only labelled runs, so a run the API server already
	// holds appears in the cache when the test labels it: the informer
	// lag, made as long as the test likes.
	visible := names.APIGroup + "/test-visible"
	ca, err := cache.New(e.cfg, cache.Options{Scheme: envtest.Scheme, ByObject: map[client.Object]cache.ByObject{
		&v1.Run{}: {Label: labels.SelectorFromSet(labels.Set{visible: "true"})},
	}})
	require.NoError(t, err)
	require.NoError(t, kube.IndexRunUID(e.ctx, ca))
	go func() { _ = ca.Start(e.ctx) }()
	require.True(t, ca.WaitForCacheSync(e.ctx))

	r := e.run("r1")
	uid := string(r.UID)
	type result struct {
		rt  coord.RunTopology
		err error
	}
	done := make(chan result, 1)
	go func() {
		rt, err := kube.NewTopology(ca).Get(e.ctx, ns, uid)
		done <- result{rt, err}
	}()

	time.Sleep(time.Second) // not in the cache yet
	r.Labels = map[string]string{visible: "true"}
	require.NoError(t, e.c.Update(e.ctx, r))
	time.Sleep(500 * time.Millisecond) // in the cache, not resolved yet
	e.resolve(r, exampleResolved())

	res := <-done
	require.NoError(t, res.err)
	require.Equal(t, exampleTopology(r.UID), res.rt)
}

func TestTopologyMissing(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	topo := kube.NewTopology(ca)

	began := time.Now()
	_, err := topo.Get(e.ctx, ns, "no-such-run")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.GreaterOrEqual(t, time.Since(began), 5*time.Second)
	require.Less(t, time.Since(began), 7*time.Second)

	// A run that is never resolved is unavailable too.
	r := e.run("r1")
	ctx, cancel := context.WithTimeout(e.ctx, 500*time.Millisecond)
	defer cancel()
	began = time.Now()
	_, err = topo.Get(ctx, ns, string(r.UID))
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.Less(t, time.Since(began), 2*time.Second, "the wait must stop when the context ends")
}

func TestTopologyInvalid(t *testing.T) {
	cases := map[string]func([]v1.ResolvedNode) []v1.ResolvedNode{
		"duplicate id": func(n []v1.ResolvedNode) []v1.ResolvedNode { n[2].ID = "route"; return n },
		"unknown input node": func(n []v1.ResolvedNode) []v1.ResolvedNode {
			n[1].Input.Node = "nope"
			return n
		},
		"unknown input port": func(n []v1.ResolvedNode) []v1.ResolvedNode {
			n[2].Input.Port = "asia"
			return n
		},
		"empty mode":    func(n []v1.ResolvedNode) []v1.ResolvedNode { n[0].Mode = ""; return n },
		"negative lag":  func(n []v1.ResolvedNode) []v1.ResolvedNode { n[2].Input.LagLimit = ptr.To[int64](-1); return n },
		"empty node id": func(n []v1.ResolvedNode) []v1.ResolvedNode { n[0].ID = ""; return n },
		"bad port name": func(n []v1.ResolvedNode) []v1.ResolvedNode {
			n[0].Outputs[0].Name = "a/b"
			n[1].Input.Port = "a/b"
			return n
		},
	}
	e := start(t)
	ca := e.startCache()
	i := 0
	for name, mutate := range cases {
		i++
		r := e.run(fmt.Sprintf("bad-%d", i))
		e.resolve(r, mutate(exampleResolved()))
		_, err := kube.NewTopology(ca).Get(e.ctx, ns, string(r.UID))
		require.Error(t, err, name)
		require.NotErrorIs(t, err, coord.ErrUnavailable, name)
		require.Contains(t, err.Error(), r.Name, name)
	}
}

// notFoundPods answers every pod read with NotFound, like a cache that has
// not seen a just-created pod yet.
type notFoundPods struct{ client.Client }

func (c notFoundPods) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Pod); ok {
		return apierrors.NewNotFound(corev1.Resource("pods"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// TestPodNotFoundAfterReviewIsUnavailable: a token the API server accepts
// for a pod the reader cannot find yet is retried, not refused.
func TestPodNotFoundAfterReviewIsUnavailable(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	p := e.pod("r1-route-2", r, nil, nil)
	_, err := kube.NewAuthenticator(notFoundPods{e.c}, names.TokenAudience).
		Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

// TestForeignRunUIDStaysInPodNamespace: a pod whose labels and owner name
// a run of another namespace is refused for good (not as a temporary
// failure, which the shim would retry): its controller does not exist in
// its own namespace, where owner references point. And the topology of
// that UID is never found in the pod's namespace.
func TestForeignRunUIDStaysInPodNamespace(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	const other = "team-b"
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other}})
	b := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "victim", Namespace: other},
		Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "ingest"}},
	}
	e.create(b)
	e.resolve(b, exampleResolved())

	// The pod lives in ns; its labels and controller name b.
	p := e.pod("intruder", b, nil, nil)
	_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	requireRefused(t, err)

	// b's topology is visible in its own namespace, never in ns.
	_, err = kube.NewTopology(ca).Get(e.ctx, other, string(b.UID))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(e.ctx, 300*time.Millisecond)
	defer cancel()
	got, err := kube.NewTopology(ca).Get(ctx, ns, string(b.UID))
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.Empty(t, got.Nodes)
}

// TestControllerMustBeTheRun: the run a pod's controller reference names
// must exist in the pod's namespace with that UID; a run of the same name
// made again (another UID) does not vouch for the pod.
func TestControllerMustBeTheRun(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	p := e.pod("r1-route-2", r, nil, nil)
	tok := e.token(ns, nodeSA, names.TokenAudience, p)
	_, err := e.auth().Authenticate(e.ctx, tok)
	require.NoError(t, err)

	require.NoError(t, e.c.Delete(e.ctx, r))
	_, err = e.auth().Authenticate(e.ctx, tok)
	requireRefused(t, err)
	again := e.run("r1")
	require.NotEqual(t, r.UID, again.UID)
	_, err = e.auth().Authenticate(e.ctx, tok)
	requireRefused(t, err)
}

func TestRESTConfigNeverLoadsDefaultKubeconfig(t *testing.T) {
	// A valid kubeconfig named by KUBECONFIG is ignored: without
	// --kubeconfig only the in-cluster config counts.
	cfg, _ := envtest.Start(t)
	path := envtest.WriteKubeconfig(t, cfg)
	t.Setenv("KUBECONFIG", path)
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	_, err := kube.RESTConfig("", 100, 200)
	require.Error(t, err)

	got, err := kube.RESTConfig(path, 100, 200)
	require.NoError(t, err)
	require.Equal(t, cfg.Host, got.Host)
}

// TestRESTConfigLimits: the client-side request limit comes from the
// parameters, not client-go's default of 5/s.
func TestRESTConfigLimits(t *testing.T) {
	cfg, _ := envtest.Start(t)
	got, err := kube.RESTConfig(envtest.WriteKubeconfig(t, cfg), 42, 84)
	require.NoError(t, err)
	require.Equal(t, float32(42), got.QPS)
	require.Equal(t, 84, got.Burst)
}

// streamReader creates the ClusterRole deploy/base ships for the read API
// and binds it to service account sa in namespace.
func (e *env) streamReader(namespace, sa string) {
	e.t.Helper()
	root, err := envtest.RepoRoot()
	require.NoError(e.t, err)
	data, err := os.ReadFile(filepath.Join(root, "deploy", "base", "stream-reader.yaml"))
	require.NoError(e.t, err)
	var role rbacv1.ClusterRole
	require.NoError(e.t, yaml.Unmarshal(data, &role))
	require.Equal(e.t, names.StreamReaderRole, role.Name)
	if err := e.c.Create(e.ctx, &role); !apierrors.IsAlreadyExists(err) {
		require.NoError(e.t, err)
	}
	e.create(&rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "read-streams-" + sa, Namespace: namespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: names.StreamReaderRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: sa, Namespace: ns}},
	})
}

func TestStreamAuthorizer(t *testing.T) {
	e := start(t)
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}})
	e.streamReader(ns, nodeSA)
	tok := e.token(ns, nodeSA, names.TokenAudience, nil)

	// RBAC takes a moment to see a new binding; a fresh authorizer has no
	// cached answer.
	require.Eventually(t, func() bool {
		return kube.NewStreamAuthorizer(e.c, names.TokenAudience, 10*time.Second, time.Now)(e.ctx, tok, ns, "r1") == nil
	}, 10*time.Second, 50*time.Millisecond)
	authz := kube.NewStreamAuthorizer(e.c, names.TokenAudience, 10*time.Second, time.Now)
	require.NoError(t, authz(e.ctx, tok, ns, "r1"))
	require.ErrorIs(t, authz(e.ctx, tok, "team-b", "r1"), readapi.ErrForbidden)

	// A token of another audience, the API server's default one.
	tr := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](3600)}}
	require.NoError(t, e.c.SubResource("token").Create(e.ctx,
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: nodeSA, Namespace: ns}}, tr))
	require.ErrorIs(t, authz(e.ctx, tr.Status.Token, ns, "r1"), readapi.ErrUnauthenticated)
	require.ErrorIs(t, authz(e.ctx, e.token(ns, nodeSA, "other", nil), ns, "r1"), readapi.ErrUnauthenticated)
	require.ErrorIs(t, authz(e.ctx, "garbage", ns, "r1"), readapi.ErrUnauthenticated)
	require.ErrorIs(t, authz(e.ctx, "", ns, "r1"), readapi.ErrUnauthenticated)
}

// fakeClock is a settable clock.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func TestAuthorizerCaches(t *testing.T) {
	e := start(t)
	e.streamReader(ns, nodeSA)
	tok := e.token(ns, nodeSA, names.TokenAudience, nil)
	require.Eventually(t, func() bool {
		return kube.NewStreamAuthorizer(e.c, names.TokenAudience, time.Second, time.Now)(e.ctx, tok, ns, "r1") == nil
	}, 10*time.Second, 50*time.Millisecond)

	wc, err := client.NewWithWatch(e.cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	var reviews, sars atomic.Int32
	c := interceptor.NewClient(wc, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			switch obj.(type) {
			case *authenticationv1.TokenReview:
				reviews.Add(1)
			case *authorizationv1.SubjectAccessReview:
				sars.Add(1)
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	authz := kube.NewStreamAuthorizer(c, names.TokenAudience, 10*time.Second, clock.Now)

	require.NoError(t, authz(e.ctx, tok, ns, "r1"))
	require.NoError(t, authz(e.ctx, tok, ns, "r1"))
	require.EqualValues(t, 1, sars.Load())
	require.EqualValues(t, 1, reviews.Load())

	// Another run is another question.
	require.NoError(t, authz(e.ctx, tok, ns, "r2"))
	require.EqualValues(t, 2, sars.Load())

	// A refusal is cached as well.
	require.ErrorIs(t, authz(e.ctx, tok, "team-b", "r1"), readapi.ErrForbidden)
	require.ErrorIs(t, authz(e.ctx, tok, "team-b", "r1"), readapi.ErrForbidden)
	require.EqualValues(t, 3, sars.Load())

	clock.Advance(9 * time.Second)
	require.NoError(t, authz(e.ctx, tok, ns, "r1"))
	require.EqualValues(t, 3, sars.Load())
	clock.Advance(2 * time.Second)
	require.NoError(t, authz(e.ctx, tok, ns, "r1"))
	require.EqualValues(t, 4, sars.Load())
}

func TestAuthorizerUnavailableIsNotCached(t *testing.T) {
	var reviews atomic.Int32
	c := fake.NewClientBuilder().WithScheme(envtest.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			reviews.Add(1)
			return errors.New("connection refused")
		},
	}).Build()
	authz := kube.NewStreamAuthorizer(c, names.TokenAudience, 10*time.Second, time.Now)
	for range 2 {
		err := authz(t.Context(), "some-token", ns, "r1")
		require.ErrorIs(t, err, coord.ErrUnavailable)
		require.NotErrorIs(t, err, readapi.ErrForbidden)
	}
	require.EqualValues(t, 2, reviews.Load())

	// A failed access review is unavailable too, and not cached.
	var sars atomic.Int32
	c = fake.NewClientBuilder().WithScheme(envtest.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			switch o := obj.(type) {
			case *authenticationv1.TokenReview:
				o.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{names.TokenAudience},
					User: authenticationv1.UserInfo{Username: "alice", UID: "u-1", Groups: []string{"devs"},
						Extra: map[string]authenticationv1.ExtraValue{"k": {"v"}}}}
				return nil
			case *authorizationv1.SubjectAccessReview:
				sars.Add(1)
				require.Equal(t, authorizationv1.SubjectAccessReviewSpec{
					ResourceAttributes: &authorizationv1.ResourceAttributes{Namespace: ns, Verb: "get", Group: names.APIGroup,
						Resource: names.RunResource, Subresource: names.StreamsSubresource, Name: "r1"},
					User: "alice", UID: "u-1", Groups: []string{"devs"}, Extra: map[string]authorizationv1.ExtraValue{"k": {"v"}},
				}, o.Spec)
				return errors.New("connection refused")
			}
			return errors.New("unexpected")
		},
	}).Build()
	authz = kube.NewStreamAuthorizer(c, names.TokenAudience, 10*time.Second, time.Now)
	for range 2 {
		require.ErrorIs(t, authz(t.Context(), "some-token", ns, "r1"), coord.ErrUnavailable)
	}
	require.EqualValues(t, 2, sars.Load())
}

func TestRunLookupByName(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	r := e.run("r1")
	e.resolve(r, exampleResolved())
	lookup := kube.NewRunLookup(ca, nil, nil)
	require.Eventually(t, func() bool {
		got, err := lookup.Lookup(e.ctx, ns, "r1")
		return err == nil && len(got.Nodes) > 0
	}, 5*time.Second, 50*time.Millisecond)
	got, err := lookup.Lookup(e.ctx, ns, "r1")
	require.NoError(t, err)
	require.Equal(t, exampleTopology(r.UID), got)

	_, err = lookup.Lookup(e.ctx, ns, "nope")
	require.ErrorIs(t, err, readapi.ErrNoRun)
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}})
	_, err = lookup.Lookup(e.ctx, "team-b", "r1")
	require.ErrorIs(t, err, readapi.ErrNoRun)

	// A run not resolved yet exists and has no streams.
	r2 := e.run("r2")
	require.Eventually(t, func() bool {
		got, err := lookup.Lookup(e.ctx, ns, "r2")
		return err == nil && got.RunUID == string(r2.UID) && got.Namespace == ns && len(got.Nodes) == 0
	}, 5*time.Second, 50*time.Millisecond)

	broken := fake.NewClientBuilder().WithScheme(envtest.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("connection refused")
		},
	}).Build()
	_, err = kube.NewRunLookup(broken, nil, nil).Lookup(e.ctx, ns, "r1")
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

// TestReplicaLabel: the replica slot comes from the pod's replica label:
// -1 without one, its canonical decimal value otherwise. Anything else is
// refused for good.
func TestReplicaLabel(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	labels := func(replica *string) map[string]string {
		l := map[string]string{
			names.LabelRunUID: string(r.UID), names.LabelNode: "route", names.LabelAttempt: "2",
		}
		if replica != nil {
			l[names.LabelReplica] = *replica
		}
		return l
	}

	p := e.pod("plain", r, labels(nil), nil)
	id, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
	require.NoError(t, err)
	require.Equal(t, coord.Identity{Namespace: ns, RunUID: string(r.UID), Node: "route", Attempt: 2, Slot: -1}, id)

	for i, c := range []struct {
		label string
		slot  int
	}{{"3", 3}, {"0", 0}, {"63", 63}, {"1000000", 1_000_000}} {
		p := e.pod(fmt.Sprintf("ok-%d", i), r, labels(&c.label), nil)
		id, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
		require.NoError(t, err, "replica %q", c.label)
		require.Equal(t, coord.Identity{Namespace: ns, RunUID: string(r.UID), Node: "route", Attempt: 2, Slot: c.slot}, id)
	}

	// The API server stores only valid label values, so "-1", "+1", " 1"
	// and "1 " cannot be put on a pod; TestReplicaLabelValues covers them.
	for i, bad := range []string{"x", "03x", "", "01", "1000001", "99999999999999999999"} {
		p := e.pod(fmt.Sprintf("bad-%d", i), r, labels(&bad), nil)
		_, err := e.auth().Authenticate(e.ctx, e.token(ns, nodeSA, names.TokenAudience, p))
		requireRefused(t, err)
		require.ErrorContains(t, err, names.LabelReplica, "replica %q", bad)
	}
}

// TestTopologyParallel: a parallel node of status.resolved gives its
// ParallelSpec and no mode; other nodes have none. A parallel node that also
// has a mode is invalid.
func TestTopologyParallel(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	resolved := exampleResolved()
	resolved[1].Mode = ""
	resolved[1].Parallel = &v1.ResolvedParallel{MaxReplicas: 8, BatchBytes: 2 << 20, ScaleAtBacklog: 32 << 20,
		Process: v1.ProcessWorker, BatchTimeoutSeconds: 120, DrainSeconds: 30}
	resolved[2].Mode = ""
	resolved[2].Parallel = &v1.ResolvedParallel{MaxReplicas: 1, BatchBytes: 4096, ScaleAtBacklog: 65536,
		Process: v1.ProcessBatch, DrainSeconds: 0}
	r := e.run("r1")
	e.resolve(r, resolved)

	got, err := kube.NewTopology(ca).Get(e.ctx, ns, string(r.UID))
	require.NoError(t, err)
	want := exampleTopology(r.UID)
	want.Nodes[1].Mode = ""
	// MaxFailures: the CRD defaults spec.maxRestarts to 3.
	want.Nodes[1].Parallel = &coord.ParallelSpec{MaxReplicas: 8, BatchBytes: 2 << 20, Process: "worker", BatchTimeout: 2 * time.Minute, MaxFailures: 4}
	want.Nodes[2].Mode = ""
	want.Nodes[2].Parallel = &coord.ParallelSpec{MaxReplicas: 1, BatchBytes: 4096, Process: "batch", MaxFailures: 4}
	require.Equal(t, want, got)
	require.Nil(t, got.Nodes[0].Parallel)
	// The read API's lookup by name tells which nodes are parallel too.
	byName, err := kube.NewRunLookup(ca, nil, nil).Lookup(e.ctx, ns, "r1")
	require.NoError(t, err)
	require.Equal(t, want, byName)

	bad := exampleResolved()
	bad[1].Parallel = &v1.ResolvedParallel{MaxReplicas: 2, BatchBytes: 4096, Process: v1.ProcessBatch}
	rb := e.run("bad")
	e.resolve(rb, bad)
	_, err = kube.NewTopology(ca).Get(e.ctx, ns, string(rb.UID))
	require.Error(t, err)
	require.NotErrorIs(t, err, coord.ErrUnavailable)
	require.ErrorContains(t, err, rb.Name)
	require.ErrorContains(t, err, `"route"`)
}

// TestAuthenticateEndedRun: the Run read at the HELLO tells whether the run
// has ended; the identity says so, and the coordinator refuses it. A run
// that has not ended (no phase, Pending, Running) is not marked.
func TestAuthenticateEndedRun(t *testing.T) {
	e := start(t)
	r := e.run("r1")
	p := e.pod("r1-route-2", r, nil, nil)
	tok := e.token(ns, nodeSA, names.TokenAudience, p)
	for _, phase := range []v1.RunPhase{"", v1.RunPending, v1.RunRunning, v1.RunSucceeded, v1.RunFailed, v1.RunCancelled} {
		r.Status.Phase = phase
		require.NoError(t, e.c.Status().Update(e.ctx, r))
		id, err := e.auth().Authenticate(e.ctx, tok)
		require.NoError(t, err)
		require.Equal(t, coord.Identity{Namespace: ns, RunUID: string(r.UID), Node: "route", Attempt: 2, Slot: -1,
			RunEnded: phase.Terminal()}, id, "phase %q", phase)
	}
}

// TestRetentionRuns: the sweeps' Runs reads the Run cache by UID, phase
// and status.retention included; it fails until the cache has synced, and
// a UID the synced cache does not hold has no Run.
func TestRetentionRuns(t *testing.T) {
	e := start(t)
	ca := e.startCache()
	var synced atomic.Bool
	runs := kube.NewRetentionRuns(ca, e.c, synced.Load)

	r := e.run("r1")
	_, err := runs.ByUID(e.ctx, ns, string(r.UID))
	require.ErrorIs(t, err, coord.ErrUnavailable, "not synced: decides nothing")
	synced.Store(true)

	info := func(uid types.UID) coord.RunInfo {
		t.Helper()
		var got coord.RunInfo
		require.Eventually(t, func() bool {
			got, err = runs.ByUID(e.ctx, ns, string(uid))
			require.NoError(t, err)
			return got.Exists
		}, 5*time.Second, 20*time.Millisecond)
		return got
	}
	require.Equal(t, coord.RunInfo{Exists: true}, info(r.UID))

	due := metav1.NewTime(time.Date(2026, 11, 27, 9, 30, 0, 0, time.UTC))
	r.Status.Phase = v1.RunSucceeded
	r.Status.Retention = &v1.RetentionStatus{DeleteAfter: &due}
	require.NoError(t, e.c.Status().Update(e.ctx, r))
	require.Eventually(t, func() bool {
		got, err := runs.ByUID(e.ctx, ns, string(r.UID))
		require.NoError(t, err)
		return got.Exists && got.Terminal && got.DeleteAfter.Equal(due.Time) && !got.AfterEndSet
	}, 5*time.Second, 20*time.Millisecond)
	// The frozen spec's afterEnd: AfterEndSet.
	r.Status.PipelineSpec = &v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "registry.example/a:1"}},
		Retention: &v1.Retention{AfterEnd: &metav1.Duration{Duration: time.Hour}}}
	require.NoError(t, e.c.Status().Update(e.ctx, r))
	require.Eventually(t, func() bool {
		got, err := runs.ByUID(e.ctx, ns, string(r.UID))
		require.NoError(t, err)
		return got.AfterEndSet && got.DeleteAfter.Equal(due.Time)
	}, 5*time.Second, 20*time.Millisecond)

	got, err := runs.ByUID(e.ctx, ns, "no-such-uid")
	require.NoError(t, err)
	require.Equal(t, coord.RunInfo{}, got)
	got, err = runs.ByUID(e.ctx, "team-b", string(r.UID))
	require.NoError(t, err)
	require.False(t, got.Exists, "a UID is looked up in its namespace")

	require.NoError(t, e.c.Delete(e.ctx, r))
	require.Eventually(t, func() bool {
		got, err := runs.ByUID(e.ctx, ns, string(r.UID))
		require.NoError(t, err)
		return !got.Exists
	}, 5*time.Second, 20*time.Millisecond, "a deleted Run does not exist")
}

// TestRetentionRunsConfirmAbsent: the uncached read asks the API server: a
// Run present there and missing from a stale cache is reported present; a
// UID no Run has is absent; an API server that does not answer is an
// error, never "absent".
func TestRetentionRunsConfirmAbsent(t *testing.T) {
	e := start(t)
	// The cache sees only labelled Runs: one it lags behind.
	visible := names.APIGroup + "/test-visible"
	ca, err := cache.New(e.cfg, cache.Options{Scheme: envtest.Scheme, ByObject: map[client.Object]cache.ByObject{
		&v1.Run{}: {Label: labels.SelectorFromSet(labels.Set{visible: "true"})},
	}})
	require.NoError(t, err)
	require.NoError(t, kube.IndexRunUID(e.ctx, ca))
	go func() { _ = ca.Start(e.ctx) }()
	require.True(t, ca.WaitForCacheSync(e.ctx))
	runs := kube.NewRetentionRuns(ca, e.c, func() bool { return true })

	for i := range 3 {
		e.run(fmt.Sprintf("other-%d", i))
	}
	r := e.run("x")
	info, err := runs.ByUID(e.ctx, ns, string(r.UID))
	require.NoError(t, err)
	require.False(t, info.Exists, "the stale cache does not show it")
	absent, err := runs.ConfirmAbsent(e.ctx, ns, string(r.UID))
	require.NoError(t, err)
	require.False(t, absent, "the API server does")
	absent, err = runs.ConfirmAbsent(e.ctx, ns, "no-such-uid")
	require.NoError(t, err)
	require.True(t, absent)
	absent, err = runs.ConfirmAbsent(e.ctx, "team-b", string(r.UID))
	require.NoError(t, err)
	require.True(t, absent, "looked up in its namespace")

	down, err := client.New(&rest.Config{Host: "http://127.0.0.1:1", Timeout: 2 * time.Second}, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	absent, err = kube.NewRetentionRuns(ca, down, func() bool { return true }).ConfirmAbsent(e.ctx, ns, "no-such-uid")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.False(t, absent)
}

// pagedRuns is a client.Reader whose namespace holds two pages of Runs:
// the first page without uid "page-2-run", the second with it. It records
// the continue token and limit of each List.
type pagedRuns struct {
	conts  []string
	limits []int64
}

func (p *pagedRuns) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("pagedRuns: no Get")
}

func (p *pagedRuns) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := &client.ListOptions{}
	o.ApplyOptions(opts)
	p.conts, p.limits = append(p.conts, o.Continue), append(p.limits, o.Limit)
	runs := list.(*v1.RunList)
	switch o.Continue {
	case "":
		for i := range 3 {
			runs.Items = append(runs.Items, v1.Run{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("r%d", i), UID: types.UID(fmt.Sprintf("page-1-%d", i))}})
		}
		runs.Continue = "page-2"
	case "page-2":
		runs.Items = append(runs.Items, v1.Run{ObjectMeta: metav1.ObjectMeta{Name: "late", UID: "page-2-run"}})
	default:
		return fmt.Errorf("pagedRuns: unexpected continue token %q", o.Continue)
	}
	return nil
}

// TestConfirmAbsentContinuesPastTheFirstPage (final review C, deferred Task
// 7): a Run absent from every page is confirmed absent only after the last
// page; a Run on the second page is found.
func TestConfirmAbsentContinuesPastTheFirstPage(t *testing.T) {
	ca := fake.NewClientBuilder().WithScheme(envtest.Scheme).Build()
	for name, c := range map[string]struct {
		uid    string
		absent bool
	}{
		"absent from both pages": {"no-such-uid", true},
		"on the second page":     {"page-2-run", false},
	} {
		t.Run(name, func(t *testing.T) {
			direct := &pagedRuns{}
			absent, err := kube.NewRetentionRuns(ca, direct, func() bool { return true }).ConfirmAbsent(t.Context(), ns, c.uid)
			require.NoError(t, err)
			require.Equal(t, c.absent, absent)
			require.Equal(t, []string{"", "page-2"}, direct.conts, "both pages are read")
			require.Equal(t, []int64{500, 500}, direct.limits)
		})
	}
}
