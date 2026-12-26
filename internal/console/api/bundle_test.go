package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/applier"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/schedule"
	"runnel.stream/runnel/test/envtest"
)

func init() { log.SetLogger(logr.Discard()) }

// invalidImage as a node's image makes fakeOperator mark the Pipeline
// invalid (a spec change, so a new generation, as the operator needs).
const invalidImage = "invalid"

// runApplier runs the applier of namespace ns until the test ends.
func (e *env) runApplier(ns string) {
	e.t.Helper()
	skip := true // parallel tests, each with its own manager
	mgr, err := ctrl.NewManager(e.cfg, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Controller:             config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(e.t, err)
	require.NoError(e.t, applier.Setup(mgr, ns))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	e.t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			e.t.Errorf("manager: %v", err)
		}
	})
}

// fakeOperator sets the Valid condition and observedGeneration of every
// Pipeline of ns, as the operator does: False when a node's image is
// invalidImage, else True. While the returned flag is set it reports
// nothing.
func (e *env) fakeOperator(ns string) *atomic.Bool {
	var hold atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			if hold.Load() {
				continue
			}
			var list v1alpha1.PipelineList
			if e.c.List(ctx, &list, client.InNamespace(ns)) != nil {
				continue
			}
			for i := range list.Items {
				p := &list.Items[i]
				if p.Status.ObservedGeneration >= p.Generation {
					continue
				}
				cond := metav1.Condition{Type: v1alpha1.ConditionValid, Status: metav1.ConditionTrue,
					Reason: "Valid", ObservedGeneration: p.Generation}
				for _, n := range p.Spec.Nodes {
					if n.Image == invalidImage {
						cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "Invalid", "node "+n.ID+": image is not a reference"
					}
				}
				meta.SetStatusCondition(&p.Status.Conditions, cond)
				p.Status.ObservedGeneration = p.Generation
				_ = e.c.Status().Update(ctx, p)
			}
		}
	}()
	e.t.Cleanup(func() { cancel(); <-done })
	return &hold
}

func pipelineJSON(name, image string) string {
	return fmt.Sprintf(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":%q},`+
		`"spec":{"nodes":[{"id":"fetch","image":%q}]}}`, name, image)
}

func queueJSON(name string) string {
	return fmt.Sprintf(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Queue","metadata":{"name":%q},"spec":{"maxConcurrent":2}}`, name)
}

type putResult struct {
	Revision     int64  `json:"revision"`
	Applied      bool   `json:"applied"`
	Message      string `json:"message"`
	Valid        *bool  `json:"valid"`
	ValidMessage string `json:"validMessage"`
}

type bundleJSON struct {
	Revision        int64            `json:"revision"`
	AppliedRevision int64            `json:"appliedRevision"`
	Objects         []map[string]any `json:"objects"`
}

func (e *env) getBundle(ns string) *v1alpha1.Bundle {
	e.t.Helper()
	var b v1alpha1.Bundle
	require.NoError(e.t, e.c.Get(e.t.Context(), client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b))
	return &b
}

// specNames is the kind/name of each object of the Bundle's spec, in order.
func specNames(t *testing.T, b *v1alpha1.Bundle) []string {
	t.Helper()
	var out []string
	for _, o := range b.Spec.Objects {
		var m struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		}
		require.NoError(t, json.Unmarshal(o.Raw, &m))
		out = append(out, m.Kind+"/"+m.Metadata.Name)
	}
	return out
}

func TestPutPipelineAppliesAndWaits(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.runApplier(ns)
	e.fakeOperator(ns)

	// Server-set fields and the environment's namespace are dropped.
	body := `{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"etl","namespace":"cinelabs-dev",` +
		`"resourceVersion":"42","uid":"u","generation":3,"creationTimestamp":"2026-01-01T00:00:00Z","managedFields":[],` +
		`"selfLink":"/x","generateName":"e-","finalizers":["example.com/hold"],"deletionGracePeriodSeconds":30,` +
		`"ownerReferences":[{"apiVersion":"v1","kind":"ConfigMap","name":"owner","uid":"0000"}]},` +
		`"spec":{"nodes":[{"id":"fetch","image":"example.com/fetch:1"}]},"status":{"observedGeneration":9}}`
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", body)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.Equal(t, int64(1), res.Revision)
	require.True(t, res.Applied, res.Message)
	require.NotNil(t, res.Valid)
	require.True(t, *res.Valid)

	var p v1alpha1.Pipeline
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "etl"}, &p))
	require.Equal(t, names.BundleName, p.Labels[names.LabelBundle])
	require.Equal(t, "example.com/fetch:1", p.Spec.Nodes[0].Image)

	// A queue appended, then the pipeline replaced in place.
	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/queue/inbox", queueJSON("inbox"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res = decodeBody[putResult](t, w)
	require.Equal(t, int64(2), res.Revision)
	require.True(t, res.Applied)
	require.Nil(t, res.Valid, "a Queue has no validity")

	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=30", pipelineJSON("etl", "example.com/fetch:2"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res = decodeBody[putResult](t, w)
	require.Equal(t, int64(3), res.Revision)
	require.True(t, res.Applied)
	require.True(t, *res.Valid)
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "etl"}, &p))
	require.Equal(t, "example.com/fetch:2", p.Spec.Nodes[0].Image)
	require.Equal(t, []string{"Pipeline/etl", "Queue/inbox"}, specNames(t, e.getBundle(ns)))

	w = e.do("GET", "/api/envs/cinelabs/dev/bundle", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got := decodeBody[bundleJSON](t, w)
	require.Equal(t, int64(3), got.Revision)
	require.Equal(t, int64(3), got.AppliedRevision)
	require.Len(t, got.Objects, 2)
	md := got.Objects[0]["metadata"].(map[string]any)
	require.Equal(t, "etl", md["name"])
	require.Equal(t, "Queue", got.Objects[1]["kind"])

	// The first body's server-set fields were not stored.
	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", body)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got = decodeBody[bundleJSON](t, e.do("GET", "/api/envs/cinelabs/dev/bundle", ""))
	require.NotContains(t, got.Objects[0], "status")
	md = got.Objects[0]["metadata"].(map[string]any)
	require.Equal(t, map[string]any{"name": "etl"}, md)
}

// TestPipelineMissingClassWarns: a valid Pipeline whose node names a class
// that does not exist, own or the environment's default, comes back valid
// with a warning that its runs will fail at their start.
func TestPipelineMissingClassWarns(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.runApplier(ns)
	e.fakeOperator(ns)
	require.NoError(t, e.c.Create(t.Context(), &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: "spot"}}))

	body := `{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"etl"},"spec":{"nodes":[` +
		`{"id":"a","image":"example.com/a:1","nodeClass":"spot"},` +
		`{"id":"b","image":"example.com/b:1","nodeClass":"nope"},` +
		`{"id":"c","image":"example.com/c:1"}]}}`
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", body)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.True(t, *res.Valid)
	require.Equal(t, `warning: node "b": node class "nope" does not exist; its runs will fail at their start`, res.ValidMessage)

	// The environment's default names a missing class: node c uses it.
	var n corev1.Namespace
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: ns}, &n))
	n.Annotations = map[string]string{names.AnnotationNodeClass: "gone"}
	require.NoError(t, e.c.Update(t.Context(), &n))
	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", strings.Replace(body, "example.com/c:1", "example.com/c:2", 1))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res = decodeBody[putResult](t, w)
	require.True(t, *res.Valid)
	require.Equal(t, `warning: node "b": node class "nope" does not exist; its runs will fail at their start; `+
		`warning: node "c": node class "gone" does not exist; its runs will fail at their start`, res.ValidMessage)
}

// Review Focus 3: applied, but the operator says Valid=False: both come
// back, with the operator's message.
func TestPipelineInvalidReported(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.runApplier(ns)
	hold := e.fakeOperator(ns)

	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", pipelineJSON("etl", invalidImage))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.True(t, res.Applied, res.Message)
	require.NotNil(t, res.Valid)
	require.False(t, *res.Valid)
	require.Equal(t, "node fetch: image is not a reference", res.ValidMessage)

	// Fixed, while the operator holds back: the PUT does not answer with
	// the old generation's verdict, but waits for the new one.
	hold.Store(true)
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		answered <- e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=60", pipelineJSON("etl", "example.com/fetch:1"))
	}()
	require.Eventually(t, func() bool {
		var p v1alpha1.Pipeline
		return e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "etl"}, &p) == nil &&
			p.Generation == 2 && e.getBundle(ns).Status.AppliedRevision == 2
	}, 20*time.Second, 50*time.Millisecond, "the applier applies generation 2")
	select {
	case w := <-answered:
		t.Fatalf("answered before the operator judged generation 2: %d %s", w.Code, w.Body.String())
	case <-time.After(1500 * time.Millisecond):
	}
	hold.Store(false)
	w = <-answered
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res = decodeBody[putResult](t, w)
	require.True(t, *res.Valid, res.ValidMessage)
}

func TestDeleteFromBundle(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.runApplier(ns)
	e.fakeOperator(ns)

	require.Equal(t, http.StatusOK, e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", pipelineJSON("etl", "example.com/fetch:1")).Code)
	require.Equal(t, http.StatusOK, e.do("PUT", "/api/envs/cinelabs/dev/bundle/queue/inbox", queueJSON("inbox")).Code)

	w := e.do("DELETE", "/api/envs/cinelabs/dev/bundle/pipeline/etl", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.Equal(t, int64(3), res.Revision)
	require.True(t, res.Applied, res.Message)
	require.True(t, apierrors.IsNotFound(e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "etl"}, &v1alpha1.Pipeline{})),
		"pruned by the applier")
	require.Equal(t, []string{"Queue/inbox"}, specNames(t, e.getBundle(ns)))

	w = e.do("DELETE", "/api/envs/cinelabs/dev/bundle/pipeline/etl", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "etl")
	require.Equal(t, http.StatusNotFound, e.do("DELETE", "/api/envs/cinelabs/dev/bundle/queue/etl", "").Code, "kind counts")
	require.Equal(t, int64(3), e.getBundle(ns).Spec.Revision)
}

// Review Focus 1: an environment being removed, or not Ready: a clear
// error, nothing written.
func TestBundleWriteRefusedWhileRemoving(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	require.Equal(t, http.StatusAccepted, e.do("PUT", "/api/envs/cinelabs/dev/bundle/queue/inbox?wait=0", queueJSON("inbox")).Code)

	b := e.getBundle(ns)
	metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationRemoving, "true")
	require.NoError(t, e.c.Update(t.Context(), b))

	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", pipelineJSON("etl", "example.com/fetch:1"))
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "being removed")
	w = e.do("DELETE", "/api/envs/cinelabs/dev/bundle/queue/inbox", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "being removed")
	b = e.getBundle(ns)
	require.Equal(t, int64(1), b.Spec.Revision)
	require.Equal(t, []string{"Queue/inbox"}, specNames(t, b))

	// Not Ready: 409 to a write, 404 to the read.
	p := e.project("cinelabs")
	p.Status.Environments[0].Phase = v1alpha1.EnvironmentRemoving
	require.NoError(t, e.c.Status().Update(t.Context(), p))
	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", pipelineJSON("etl", "example.com/fetch:1"))
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "not ready")
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/bundle", "").Code)
	require.Equal(t, int64(1), e.getBundle(ns).Spec.Revision)
}

// Review Focus 2: two writers at once; neither loses the other's object.
func TestConcurrentBundleWrites(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	const rounds = 3
	var wg sync.WaitGroup
	codes := make(chan int, 2*rounds)
	for _, who := range []string{"a", "b"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range rounds {
				name := fmt.Sprintf("etl-%s-%d", who, i)
				codes <- e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/"+name+"?wait=0", pipelineJSON(name, "example.com/fetch:1")).Code
			}
		}()
	}
	wg.Wait()
	close(codes)
	for c := range codes {
		require.Equal(t, http.StatusAccepted, c)
	}
	b := e.getBundle(ns)
	require.Equal(t, int64(2*rounds), b.Spec.Revision)
	require.ElementsMatch(t, []string{"Pipeline/etl-a-0", "Pipeline/etl-a-1", "Pipeline/etl-a-2",
		"Pipeline/etl-b-0", "Pipeline/etl-b-1", "Pipeline/etl-b-2"}, specNames(t, b))
}

func TestKindMismatch400(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	for _, c := range []struct{ path, body, want string }{
		{"pipeline/etl", queueJSON("etl"), "kind"},
		{"queue/inbox", pipelineJSON("inbox", "example.com/fetch:1"), "kind"},
		{"pipeline/etl", pipelineJSON("other", "example.com/fetch:1"), "metadata.name"},
		{"pipeline/etl", `{"apiVersion":"runnel.stream/v1beta1","kind":"Pipeline","metadata":{"name":"etl"}}`, "apiVersion"},
		{"pipeline/etl", `{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"etl","namespace":"kube-system"}}`, "namespace"},
		{"pipeline/etl", `{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline"}`, "metadata"},
		{"pipeline/etl", `[1,2]`, "JSON object"},
		{"pipeline/etl", `{"apiVersion":"runnel.stream/v1alpha1"} {}`, "JSON"},
		{"pipeline/etl", `null`, "JSON object"},
	} {
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/"+c.path, c.body)
		require.Equal(t, http.StatusBadRequest, w.Code, "%s %s: %s", c.path, c.body, w.Body.String())
		require.Contains(t, errorOf(t, w), c.want, c.body)
	}
	require.Equal(t, http.StatusNotFound, e.do("PUT", "/api/envs/cinelabs/dev/bundle/secret/etl", queueJSON("etl")).Code)
	require.Equal(t, http.StatusNotFound, e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/Bad_Name", pipelineJSON("Bad_Name", "x")).Code)
	require.Equal(t, http.StatusBadRequest, e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=x", pipelineJSON("etl", "x")).Code)
	b := e.getBundle(ns)
	require.Zero(t, b.Spec.Revision)
	require.Empty(t, b.Spec.Objects)
}

func TestApplierTimeout504(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=1", pipelineJSON("etl", "example.com/fetch:1"))
	require.Equal(t, http.StatusGatewayTimeout, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.Equal(t, int64(1), res.Revision)
	require.Contains(t, res.Message, "applier did not report within 1s")
	require.Equal(t, []string{"Pipeline/etl"}, specNames(t, e.getBundle(ns)), "the write stays")

	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/queue/inbox?wait=0", queueJSON("inbox"))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, int64(2), decodeBody[putResult](t, w).Revision)
}

// pipelineWith is a Pipeline whose one node has the extra fields (JSON
// members, without braces).
func pipelineWith(name, node string) string {
	return fmt.Sprintf(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":%q},`+
		`"spec":{"nodes":[{"id":"fetch","image":"example.com/fetch:1",%s}]}}`, name, node)
}

// Security: a Pipeline written through the Bundle may reach only the
// Secrets set in the console, and only the default service account.
func TestPipelineSecretRefsRefused(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	b := e.getBundle(ns)
	metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationConsoleSecrets, "db,registry")
	require.NoError(t, e.c.Update(t.Context(), b))

	for _, c := range []struct{ node, want string }{
		{`"env":[{"name":"A","value":"x"},{"name":"B","valueFrom":{"secretKeyRef":{"name":"runnel-ca","key":"k"}}}]`,
			`spec.nodes[0].env[1].valueFrom.secretKeyRef names Secret "runnel-ca"`},
		{`"envFrom":[{"secretRef":{"name":"other"}}]`, `spec.nodes[0].envFrom[0].secretRef names Secret "other"`},
		{`"imagePullSecrets":[{"name":"registry"},{"name":"gcr"}]`, `spec.nodes[0].imagePullSecrets[1] names Secret "gcr"`},
		{`"env":[{"name":"B","valueFrom":{"secretKeyRef":{"key":"k"}}}]`, `names Secret ""`},
		{`"serviceAccountName":"runnel-applier"`, `spec.nodes[0].serviceAccountName "runnel-applier"`},
	} {
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineWith("etl", c.node))
		require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", c.node, w.Body.String())
		require.Contains(t, errorOf(t, w), c.want)
	}
	b = e.getBundle(ns)
	require.Zero(t, b.Spec.Revision, "nothing written")
	require.Empty(t, b.Spec.Objects)

	ok := `"env":[{"name":"B","valueFrom":{"secretKeyRef":{"name":"db","key":"password"}}},{"name":"C","valueFrom":{"configMapKeyRef":{"name":"cm","key":"k"}}}],` +
		`"envFrom":[{"secretRef":{"name":"db"}},{"configMapRef":{"name":"cm"}}],"imagePullSecrets":[{"name":"registry"}],"serviceAccountName":"default"`
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineWith("etl", ok))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, []string{"Pipeline/etl"}, specNames(t, e.getBundle(ns)))
}

// A Pipeline written through the console places its nodes only by
// nodeClass: nodeSelector and tolerations are refused when present at all,
// even empty. (kubectl-applied Pipelines keep them.)
func TestPutPipelineRefusesRawPlacement(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	for _, c := range []struct{ node, want string }{
		{`"nodeSelector":{}`, `spec.nodes[0].nodeSelector: set through the console, a node uses nodeClass, not nodeSelector`},
		{`"nodeSelector":{"cloud.google.com/gke-spot":"true"}`, `spec.nodes[0].nodeSelector`},
		{`"tolerations":[{"key":"cloud.google.com/gke-spot","operator":"Equal","value":"true","effect":"NoSchedule"}]`,
			`spec.nodes[0].tolerations: set through the console, a node uses nodeClass, not tolerations`},
		{`"tolerations":[]`, `spec.nodes[0].tolerations`},
	} {
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineWith("etl", c.node))
		require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", c.node, w.Body.String())
		require.Contains(t, errorOf(t, w), c.want)
	}
	b := e.getBundle(ns)
	require.Zero(t, b.Spec.Revision, "nothing written")
	require.Empty(t, b.Spec.Objects)

	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineWith("etl", `"nodeClass":"spot"`))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, []string{"Pipeline/etl"}, specNames(t, e.getBundle(ns)))
}

// A Bundle the API server refuses as too large is 413, saying it is full.
func TestBundleFull413(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	big := func(name string) string {
		return fmt.Sprintf(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":%q},`+
			`"spec":{"params":{"blob":%q},"nodes":[{"id":"fetch","image":"example.com/fetch:1"}]}}`, name, strings.Repeat("a", 900<<10))
	}
	require.Equal(t, http.StatusAccepted, e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/one?wait=0", big("one")).Code)
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/two?wait=0", big("two"))
	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "Bundle is full")
	require.Equal(t, []string{"Pipeline/one"}, specNames(t, e.getBundle(ns)))
}

// failingReader fails every read.
type failingReader struct{ client.Reader }

func (failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("connection refused")
}

// A read failing during the wait is retried until the deadline, then 504
// as for a timeout.
func TestAwaitRetriesFailedReads(t *testing.T) {
	a := &api{Config: Config{Reader: failingReader{}}}
	start := time.Now()
	_, ok, msg := a.await(t.Context(), "cinelabs-dev", 4, "Pipeline", "etl", 1)
	require.False(t, ok)
	require.GreaterOrEqual(t, time.Since(start), time.Second)
	require.Contains(t, msg, "the write stays (revision 4)")
}

// pipelineAnnotated is a Pipeline whose metadata carries annotations (a
// JSON object, or "" for none).
func pipelineAnnotated(name, annotations string) string {
	md := fmt.Sprintf(`{"name":%q}`, name)
	if annotations != "" {
		md = fmt.Sprintf(`{"name":%q,"annotations":%s}`, name, annotations)
	}
	return `{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":` + md +
		`,"spec":{"nodes":[{"id":"fetch","image":"example.com/fetch:1"}]}}`
}

// layoutAnnotations is an annotations object holding layout as the value
// of names.AnnotationLayout.
func layoutAnnotations(t *testing.T, layout string) string {
	t.Helper()
	b, err := json.Marshal(map[string]string{names.AnnotationLayout: layout})
	require.NoError(t, err)
	return string(b)
}

// storedAnnotations is the metadata.annotations of the Bundle object
// kind/name of ns, as stored; nil when it has none.
func (e *env) storedAnnotations(ns, kind, name string) map[string]string {
	e.t.Helper()
	for _, o := range e.getBundle(ns).Spec.Objects {
		var m struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name        string            `json:"name"`
				Annotations map[string]string `json:"annotations"`
			} `json:"metadata"`
		}
		require.NoError(e.t, json.Unmarshal(o.Raw, &m))
		if m.Kind == kind && m.Metadata.Name == name {
			return m.Metadata.Annotations
		}
	}
	e.t.Fatalf("the Bundle holds no %s %s", kind, name)
	return nil
}

// putPipeline writes body as Pipeline etl of cinelabs/dev without waiting.
func (e *env) putPipeline(body string) {
	e.t.Helper()
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", body)
	require.Equal(e.t, http.StatusAccepted, w.Code, w.Body.String())
}

const layoutA = `{"a":{"x":1,"y":2}}`

func TestPutPipelineKeepsLayout(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.putPipeline(pipelineAnnotated("etl", layoutAnnotations(t, layoutA)))
	require.Equal(t, layoutA, e.storedAnnotations(ns, "Pipeline", "etl")[names.AnnotationLayout])

	e.putPipeline(pipelineAnnotated("etl", ""))
	require.Equal(t, map[string]string{names.AnnotationLayout: layoutA}, e.storedAnnotations(ns, "Pipeline", "etl"))
	e.putPipeline(pipelineAnnotated("etl", `{"team":"data"}`))
	require.Equal(t, map[string]string{names.AnnotationLayout: layoutA, "team": "data"}, e.storedAnnotations(ns, "Pipeline", "etl"))
}

func TestPutPipelineReplacesLayout(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.putPipeline(pipelineAnnotated("etl", layoutAnnotations(t, layoutA)))
	const layoutB = `{"a":{"x":-10.5,"y":3e2},"b":{"x":0,"y":0}}`
	e.putPipeline(pipelineAnnotated("etl", layoutAnnotations(t, layoutB)))
	require.Equal(t, layoutB, e.storedAnnotations(ns, "Pipeline", "etl")[names.AnnotationLayout])
}

func TestPutPipelineRemovesLayout(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.putPipeline(pipelineAnnotated("etl", layoutAnnotations(t, layoutA)))
	e.putPipeline(pipelineAnnotated("etl", layoutAnnotations(t, `{}`)))
	require.Nil(t, e.storedAnnotations(ns, "Pipeline", "etl"))
	var obj map[string]any
	require.NoError(t, json.Unmarshal(e.getBundle(ns).Spec.Objects[0].Raw, &obj))
	require.Equal(t, map[string]any{"name": "etl"}, obj["metadata"], "no empty annotations map")

	// Other annotations stay; only the key goes.
	e.putPipeline(pipelineAnnotated("etl", layoutAnnotations(t, layoutA)))
	e.putPipeline(pipelineAnnotated("etl", `{"team":"data","`+names.AnnotationLayout+`":"{ }"}`))
	require.Equal(t, map[string]string{"team": "data"}, e.storedAnnotations(ns, "Pipeline", "etl"))
	// And nothing comes back on the next write without one.
	e.putPipeline(pipelineAnnotated("etl", ""))
	require.Nil(t, e.storedAnnotations(ns, "Pipeline", "etl"))
}

// sizedLayout is a valid layout of exactly n bytes: one node whose id
// pads it.
func sizedLayout(n int) string {
	const frame = `{"":{"x":1,"y":2}}`
	return `{"` + strings.Repeat("a", n-len(frame)) + `":{"x":1,"y":2}}`
}

func TestPutPipelineLayoutTooLarge(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	big := sizedLayout(65537)
	require.Len(t, big, 65537)
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineAnnotated("etl", layoutAnnotations(t, big)))
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "runnel.stream/layout")
	require.Contains(t, errorOf(t, w), "64 KiB")
	require.Empty(t, e.getBundle(ns).Spec.Objects)

	most := sizedLayout(65536)
	require.Len(t, most, 65536)
	e.putPipeline(pipelineAnnotated("etl", layoutAnnotations(t, most)))
	require.Equal(t, most, e.storedAnnotations(ns, "Pipeline", "etl")[names.AnnotationLayout])
}

func TestPutPipelineLayoutNotAnObject(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	for _, v := range []string{`[]`, `"x"`, `{"a":1}`, `{"a":{"x":1}}`, `{"a":{"x":"1","y":2}}`,
		`{"a":{"x":1,"y":2,"z":3}}`, `{"a":{"x":1e999,"y":2}}`, `not json`, `{"a":{"x":1,"y":2}} {}`, ``} {
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineAnnotated("etl", layoutAnnotations(t, v)))
		require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", v, w.Body.String())
		require.Contains(t, errorOf(t, w), "runnel.stream/layout", v)
	}
	// Not a string at all.
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0",
		pipelineAnnotated("etl", `{"`+names.AnnotationLayout+`":{"a":{"x":1,"y":2}}}`))
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "runnel.stream/layout")
	require.Empty(t, e.getBundle(ns).Spec.Objects)
}

func TestPutQueueIgnoresLayout(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	queue := func(annotations string) string {
		return `{"apiVersion":"runnel.stream/v1alpha1","kind":"Queue","metadata":{"name":"inbox","annotations":` +
			annotations + `},"spec":{"maxConcurrent":2}}`
	}
	for _, ann := range []string{layoutAnnotations(t, `[]`), layoutAnnotations(t, `{}`)} {
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/queue/inbox?wait=0", queue(ann))
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		var want map[string]string
		require.NoError(t, json.Unmarshal([]byte(ann), &want))
		require.Equal(t, want, e.storedAnnotations(ns, "Queue", "inbox"))
	}
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/queue/inbox?wait=0", queueJSON("inbox"))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Nil(t, e.storedAnnotations(ns, "Queue", "inbox"), "a Queue's layout is not kept")
}

func TestPutPipelineKeepsOtherAnnotations(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.putPipeline(pipelineAnnotated("etl", `{"team":"data","owner":"ann","`+names.AnnotationLayout+`":"{}"}`))
	require.Equal(t, map[string]string{"team": "data", "owner": "ann"}, e.storedAnnotations(ns, "Pipeline", "etl"))
	e.putPipeline(pipelineAnnotated("etl", `{"team":"ops"}`))
	require.Equal(t, map[string]string{"team": "ops"}, e.storedAnnotations(ns, "Pipeline", "etl"))
	e.putPipeline(pipelineAnnotated("etl", ""))
	require.Nil(t, e.storedAnnotations(ns, "Pipeline", "etl"))
}

// doWith is do with extra request headers.
func (e *env) doWith(method, path, body string, header map[string]string) *httptest.ResponseRecorder {
	e.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8081"
	r.Header.Set("Authorization", "Bearer "+testToken)
	if method != http.MethodGet {
		r.Header.Set("Content-Type", "application/json")
	}
	for k, v := range header {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	e.h.ServeHTTP(w, r)
	return w
}

// revisionOf is the objectRevision a write answered, checked against its
// ETag.
func revisionOf(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	rev := decodeBody[map[string]any](t, w)["objectRevision"].(string)
	require.Regexp(t, `^[0-9a-f]{16}$`, rev)
	require.Equal(t, `"`+rev+`"`, w.Header().Get("ETag"))
	return rev
}

// storedRevision is the objectRevision of the first Bundle object
// kind/name of ns, as stored; "" when there is none.
func (e *env) storedRevision(ns, kind, name string) string {
	e.t.Helper()
	for _, o := range e.getBundle(ns).Spec.Objects {
		if k, n := objectID(o); k == kind && n == name {
			return objectRevision(o.Raw)
		}
	}
	return ""
}

func TestObjectRevisionCanonical(t *testing.T) {
	a := objectRevision([]byte(`{"kind":"Pipeline","metadata":{"name":"etl","annotations":{"note":"café <b>"}},"spec":{"n":1}}`))
	require.Regexp(t, `^[0-9a-f]{16}$`, a)
	b := objectRevision([]byte("{ \"spec\" : {\"n\": 1},\n \"metadata\":{\"annotations\":{\"note\":\"caf\\u00e9 \\u003cb\\u003e\"},\"name\":\"etl\"}, \"kind\":\"Pipeline\" }"))
	require.Equal(t, a, b, "key order, whitespace and escapes do not count")
	c := objectRevision([]byte(`{"kind":"Pipeline","metadata":{"name":"etl","annotations":{"note":"café <b>"}},"spec":{"n":1.0}}`))
	require.NotEqual(t, a, c, "numbers are kept as written")
	require.Empty(t, objectRevision([]byte(`{"kind":`)))
	require.Empty(t, objectRevision([]byte(`{} {}`)))
}

// The revision a PUT answers is the one the GETs compute after the API
// server stored the Bundle, though it re-encodes the object (key order,
// escapes, numbers).
func TestObjectRevisionAgrees(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	body := `{"spec":{"weight":1.0,"big":3e2,"nodes":[{"image":"example.com/fetch:1","id":"fetch"}]},` +
		`"metadata":{"annotations":{"note":"café <b> & co"},"name":"etl"},"kind":"Pipeline","apiVersion":"runnel.stream/v1alpha1"}`
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", body)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	rev := revisionOf(t, w)
	require.Equal(t, e.storedRevision(ns, "Pipeline", "etl"), rev)
	// The API server stored 1.0 as 1 and 3e2 as 300: the answer is the
	// stored object's revision, not the body's.
	require.Contains(t, string(e.getBundle(ns).Spec.Objects[0].Raw), `"weight":1}`)
	require.NotEqual(t, objectRevision([]byte(body)), rev)

	w = e.do("GET", "/api/envs/cinelabs/dev/pipelines/etl", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, rev, revisionOf(t, w))

	require.Equal(t, http.StatusAccepted, e.do("PUT", "/api/envs/cinelabs/dev/bundle/queue/inbox?wait=0", queueJSON("inbox")).Code)
	w = e.do("GET", "/api/envs/cinelabs/dev/bundle", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	list := decodeBody[struct {
		Objects         []map[string]any `json:"objects"`
		ObjectRevisions []string         `json:"objectRevisions"`
	}](t, w)
	require.Len(t, list.ObjectRevisions, 2)
	require.Equal(t, rev, list.ObjectRevisions[0])
	require.Equal(t, e.storedRevision(ns, "Queue", "inbox"), list.ObjectRevisions[1])

	// Unchanged content written again: the same revision.
	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", body)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, rev, revisionOf(t, w))
}

// A waited write answers the revision too: applied (200) and timed out
// (504; the write stays).
func TestWriteAnswersRevision(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=1", pipelineJSON("etl", "example.com/fetch:1"))
	require.Equal(t, http.StatusGatewayTimeout, w.Code, w.Body.String())
	require.Equal(t, e.storedRevision(ns, "Pipeline", "etl"), revisionOf(t, w))

	e.runApplier(ns)
	e.fakeOperator(ns)
	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", pipelineJSON("etl", "example.com/fetch:2"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.True(t, decodeBody[putResult](t, w).Applied)
	require.Equal(t, e.storedRevision(ns, "Pipeline", "etl"), revisionOf(t, w))
}

// preconditionFailed checks a 412 answer: its message and the stored
// object's revision.
func preconditionFailed(t *testing.T, w *httptest.ResponseRecorder, msg, rev string) {
	t.Helper()
	require.Equal(t, http.StatusPreconditionFailed, w.Code, w.Body.String())
	got := decodeBody[map[string]string](t, w)
	require.Equal(t, map[string]string{"error": msg, "message": msg, "objectRevision": rev}, got)
}

func TestBundleWritePreconditions(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	const path = "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0"
	put := func(image string, h map[string]string) *httptest.ResponseRecorder {
		return e.doWith("PUT", path, pipelineJSON("etl", image), h)
	}

	// Create only.
	w := put("example.com/fetch:1", map[string]string{"If-None-Match": "*"})
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	rev1 := revisionOf(t, w)
	w = put("example.com/fetch:2", map[string]string{"If-None-Match": "*"})
	preconditionFailed(t, w, "Pipeline etl already exists", rev1)
	require.Equal(t, int64(1), e.getBundle(ns).Spec.Revision, "nothing written")

	// Replace what was read.
	w = put("example.com/fetch:2", map[string]string{"If-Match": `"` + rev1 + `"`})
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	rev2 := revisionOf(t, w)
	require.NotEqual(t, rev1, rev2)
	w = put("example.com/fetch:3", map[string]string{"If-Match": `"` + rev1 + `"`})
	preconditionFailed(t, w, "Pipeline etl was changed since it was read", rev2)
	require.Equal(t, int64(2), e.getBundle(ns).Spec.Revision, "nothing written")

	// An object that is not there: If-Match fails with no revision.
	w = e.doWith("PUT", "/api/envs/cinelabs/dev/bundle/queue/etl?wait=0", queueJSON("etl"), map[string]string{"If-Match": `"` + rev2 + `"`})
	preconditionFailed(t, w, "Queue etl was changed since it was read", "")

	// Malformed preconditions: 400, nothing written.
	for _, h := range []map[string]string{
		{"If-Match": `W/"` + rev2 + `"`},
		{"If-Match": `"` + rev2 + `", "` + rev1 + `"`},
		{"If-Match": `"` + rev2[:15] + `"`},
		{"If-Match": `"` + strings.ToUpper(rev2) + `"`},
		{"If-Match": rev2},
		{"If-Match": "*"},
		{"If-Match": ""},
		{"If-None-Match": `"` + rev2 + `"`},
		{"If-None-Match": "*, *"},
		{"If-Match": `"` + rev2 + `"`, "If-None-Match": "*"},
	} {
		w = put("example.com/fetch:9", h)
		require.Equal(t, http.StatusBadRequest, w.Code, "%v: %s", h, w.Body.String())
		require.NotContains(t, errorOf(t, w), "\n")
	}
	w = e.doWith("DELETE", path, "", map[string]string{"If-None-Match": "*"})
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Equal(t, "If-None-Match is not accepted on DELETE; send If-Match", errorOf(t, w))
	require.Equal(t, int64(2), e.getBundle(ns).Spec.Revision, "nothing written")

	// Two header lines are a list too.
	r := httptest.NewRequest("PUT", path, strings.NewReader(pipelineJSON("etl", "example.com/fetch:9")))
	r.Host = "127.0.0.1:8081"
	r.Header.Set("Authorization", "Bearer "+testToken)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Add("If-Match", `"`+rev2+`"`)
	r.Header.Add("If-Match", `"`+rev2+`"`)
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, r)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())

	// Delete what was read.
	w = e.doWith("DELETE", path, "", map[string]string{"If-Match": `"` + rev1 + `"`})
	preconditionFailed(t, w, "Pipeline etl was changed since it was read", rev2)
	w = e.doWith("DELETE", path, "", map[string]string{"If-Match": `"` + rev2 + `"`})
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Empty(t, e.getBundle(ns).Spec.Objects)
	w = e.doWith("DELETE", path, "", map[string]string{"If-Match": `"` + rev2 + `"`})
	preconditionFailed(t, w, "Pipeline etl was changed since it was read", "")

	// Gone: create only succeeds again; no header is unconditional.
	w = put("example.com/fetch:1", map[string]string{"If-None-Match": "*"})
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, rev1, revisionOf(t, w), "the same content, the same revision")
	require.Equal(t, http.StatusAccepted, put("example.com/fetch:5", nil).Code)
}

// The precondition is checked against each attempt's read: a write that
// lost its first attempt to a conflict sees the other writer's object on
// the retry and fails.
func TestPreconditionCheckedOnRetry(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineJSON("etl", "example.com/fetch:1"))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	rev := revisionOf(t, w)

	var updates atomic.Int32
	ww, err := client.NewWithWatch(e.cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	c := interceptor.NewClient(ww, interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if updates.Add(1) == 1 { // another writer gets in first
				b := e.getBundle(ns)
				b.Spec.Objects[0].Raw = []byte(pipelineJSON("etl", "example.com/other:1"))
				b.Spec.Revision++
				require.NoError(t, e.c.Update(ctx, b))
			}
			return cl.Update(ctx, obj, opts...)
		},
	})
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: e.c})
	Register(s, Config{Client: c, Reader: e.c})
	e2 := &env{t: t, c: e.c, h: s.Handler()}

	w = e2.doWith("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0", pipelineJSON("etl", "example.com/fetch:2"),
		map[string]string{"If-Match": `"` + rev + `"`})
	other := e.storedRevision(ns, "Pipeline", "etl")
	preconditionFailed(t, w, "Pipeline etl was changed since it was read", other)
	require.Equal(t, int32(1), updates.Load(), "the retry wrote nothing")
	require.Contains(t, string(e.getBundle(ns).Spec.Objects[0].Raw), "example.com/other:1")
}

// A Bundle holding two objects of one kind and name: the first counts, in
// the reads and in the precondition.
func TestPreconditionDuplicateFirstCounts(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	first, second := pipelineJSON("etl", "example.com/first:1"), pipelineJSON("etl", "example.com/second:1")
	b := e.getBundle(ns)
	b.Spec.Objects = []runtime.RawExtension{{Raw: []byte(first)}, {Raw: []byte(second)}}
	require.NoError(t, e.c.Update(t.Context(), b))
	revFirst, revSecond := objectRevision([]byte(first)), objectRevision([]byte(second))
	require.NotEqual(t, revFirst, revSecond)

	w := e.do("GET", "/api/envs/cinelabs/dev/pipelines/etl", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, revFirst, revisionOf(t, w))

	const path = "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0"
	w = e.doWith("PUT", path, pipelineJSON("etl", "example.com/new:1"), map[string]string{"If-Match": `"` + revSecond + `"`})
	preconditionFailed(t, w, "Pipeline etl was changed since it was read", revFirst)
	w = e.doWith("PUT", path, pipelineJSON("etl", "example.com/new:1"), map[string]string{"If-Match": `"` + revFirst + `"`})
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, []string{"Pipeline/etl"}, specNames(t, e.getBundle(ns)))
}

// A Pipeline written under If-Match without its layout keeps the stored
// layout, and the revision answered is that of the object as stored, with
// the layout.
func TestPreconditionKeepsLayout(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	const path = "/api/envs/cinelabs/dev/bundle/pipeline/etl?wait=0"
	w := e.do("PUT", path, pipelineAnnotated("etl", layoutAnnotations(t, layoutA)))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	rev := revisionOf(t, w)

	bare := pipelineAnnotated("etl", "")
	w = e.doWith("PUT", path, bare, map[string]string{"If-Match": `"` + rev + `"`})
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	got := revisionOf(t, w)
	require.Equal(t, map[string]string{names.AnnotationLayout: layoutA}, e.storedAnnotations(ns, "Pipeline", "etl"))
	require.Equal(t, e.storedRevision(ns, "Pipeline", "etl"), got)
	require.NotEqual(t, objectRevision([]byte(bare)), got, "the answer covers the kept layout")
	require.Equal(t, rev, got, "the same content as before")
}

func scheduleJSON(name, cron, timeZone, params string) string {
	s := fmt.Sprintf(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Schedule","metadata":{"name":%q},`+
		`"spec":{"pipelineRef":{"name":"etl"},"cron":%q`, name, cron)
	if timeZone != "" {
		s += fmt.Sprintf(`,"timeZone":%q`, timeZone)
	}
	if params != "" {
		s += `,"params":` + params
	}
	return s + `}}`
}

func TestPutScheduleAppliesAndWaits(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.runApplier(ns)

	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/schedule/nightly",
		scheduleJSON("nightly", "0 9 * * 1-5", "Europe/Berlin", `{"day":"today"}`))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.Equal(t, int64(1), res.Revision)
	require.True(t, res.Applied, res.Message)
	require.Nil(t, res.Valid, "a Schedule has no validity")

	var s v1alpha1.Schedule
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "nightly"}, &s))
	require.Equal(t, names.BundleName, s.Labels[names.LabelBundle])
	require.Equal(t, "0 9 * * 1-5", s.Spec.Cron)
	require.Equal(t, "Europe/Berlin", s.Spec.TimeZone)
	require.JSONEq(t, `{"day":"today"}`, string(s.Spec.Params.Raw))
	require.Equal(t, []string{"Schedule/nightly"}, specNames(t, e.getBundle(ns)))

	w = e.do("DELETE", "/api/envs/cinelabs/dev/bundle/schedule/nightly", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.True(t, decodeBody[putResult](t, w).Applied)
	require.True(t, apierrors.IsNotFound(e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "nightly"}, &v1alpha1.Schedule{})),
		"pruned by the applier")
	require.Empty(t, specNames(t, e.getBundle(ns)))
}

// A Schedule's cron, time zone and params are checked as the operator and
// a direct start check them, before anything is written.
func TestPutScheduleRefusesBadCron(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	parseErr := func(cron, tz string) string {
		_, err := schedule.Parse(cron, tz, e.clock)
		require.Error(t, err)
		return err.Error()
	}
	deep := strings.Repeat(`{"a":`, 33) + `1` + strings.Repeat(`}`, 33)
	deepErr := params.CheckParamsShape([]byte(deep))
	require.Error(t, deepErr)
	for _, c := range []struct{ cron, tz, params, want string }{
		{"@daily", "", "", parseErr("@daily", "")},
		{"CRON_TZ=UTC 0 * * * *", "", "", parseErr("CRON_TZ=UTC 0 * * * *", "")},
		{"0 9 * * *", "Mars/Base", "", parseErr("0 9 * * *", "Mars/Base")},
		{"0 0 30 2 *", "", "", parseErr("0 0 30 2 *", "")},
		{"0 9 * * *", "", `[1]`, "params must be a JSON object"},
		{"0 9 * * *", "", `"x"`, "params must be a JSON object"},
		{"0 9 * * *", "", deep, deepErr.Error()},
	} {
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/schedule/nightly", scheduleJSON("nightly", c.cron, c.tz, c.params))
		require.Equal(t, http.StatusBadRequest, w.Code, "%+v: %s", c, w.Body.String())
		require.Equal(t, c.want, errorOf(t, w), "%+v", c)
	}
	b := e.getBundle(ns)
	require.Zero(t, b.Spec.Revision)
	require.Empty(t, b.Spec.Objects)

	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/secret/etl", queueJSON("etl"))
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Contains(t, errorOf(t, w), "(pipeline, queue, schedule or notifier)")
}

// A Schedule's and a Queue's name is a DNS label of at most 63 characters,
// as their CRDs check: a dotted or longer name is refused before the Bundle
// is written, answered as any bad name of the path. A Pipeline's CRD has no
// such rule; its name stays a DNS subdomain.
func TestScheduleAndQueueNamesAreLabels(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	long := strings.Repeat("a", 63)
	for _, c := range []struct {
		path string
		body func(string) string
	}{
		{"schedule", func(n string) string { return scheduleJSON(n, "0 9 * * *", "", "") }},
		{"queue", queueJSON},
	} {
		for _, bad := range []string{"a.b", long + "a"} {
			w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/"+c.path+"/"+bad+"?wait=0", c.body(bad))
			require.Equal(t, http.StatusNotFound, w.Code, "%s %s: %s", c.path, bad, w.Body.String())
			require.Contains(t, errorOf(t, w), bad)
		}
		require.Empty(t, specNames(t, e.getBundle(ns)), c.path)
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/"+c.path+"/"+long+"?wait=0", c.body(long))
		require.Equal(t, http.StatusAccepted, w.Code, "%s: %s", c.path, w.Body.String())
		w = e.do("DELETE", "/api/envs/cinelabs/dev/bundle/"+c.path+"/"+long+"?wait=0", "")
		require.Equal(t, http.StatusAccepted, w.Code, "%s: %s", c.path, w.Body.String())
	}
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/a.b?wait=0", pipelineJSON("a.b", "example.com/fetch:1"))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
}

// A dotted Schedule or Queue already in the Bundle (written by an older
// console or by hand; the applier can never apply it) can still be deleted.
func TestDottedNameInBundleDeletable(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	b := e.getBundle(ns)
	b.Spec.Objects = []runtime.RawExtension{
		{Raw: []byte(scheduleJSON("a.b", "0 9 * * *", "", ""))},
		{Raw: []byte(queueJSON("c.d"))},
	}
	require.NoError(t, e.c.Update(t.Context(), b))

	require.Equal(t, http.StatusAccepted, e.do("DELETE", "/api/envs/cinelabs/dev/bundle/schedule/a.b?wait=0", "").Code)
	require.Equal(t, http.StatusAccepted, e.do("DELETE", "/api/envs/cinelabs/dev/bundle/queue/c.d?wait=0", "").Code)
	require.Empty(t, specNames(t, e.getBundle(ns)))
}

// notifierJSON is a Notifier of format json with secret hook; extra is
// added to its spec, and annotations (a JSON object) to its metadata.
func notifierJSON(name, extra, annotations string) string {
	md := fmt.Sprintf(`{"name":%q`, name)
	if annotations != "" {
		md += `,"annotations":` + annotations
	}
	spec := `{"format":"json","secretRef":{"name":"hook"}`
	if extra != "" {
		spec += "," + extra
	}
	return `{"apiVersion":"runnel.stream/v1alpha1","kind":"Notifier","metadata":` + md + `},"spec":` + spec + `}}`
}

// setConsoleSecrets records secrets as set in the console on the Bundle of
// ns.
func (e *env) setConsoleSecrets(ns, secrets string) {
	e.t.Helper()
	b := e.getBundle(ns)
	metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationConsoleSecrets, secrets)
	require.NoError(e.t, e.c.Update(e.t.Context(), b))
}

func TestPutNotifierAppliesAndWaits(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.setConsoleSecrets(ns, "db,hook")
	e.runApplier(ns)

	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/notifier/ops",
		notifierJSON("ops", `"events":["failed","succeeded"],"pipelines":["etl"],"secretRef":{"name":"hook","urlKey":"u","signingKey":"k"}`, ""))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.True(t, res.Applied, res.Message)
	require.Nil(t, res.Valid, "a Notifier has no validity")

	var n v1alpha1.Notifier
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "ops"}, &n))
	require.Equal(t, names.BundleName, n.Labels[names.LabelBundle])
	require.Equal(t, v1alpha1.NotifierSecretRef{Name: "hook", URLKey: "u", SigningKey: "k"}, n.Spec.SecretRef)
	require.Equal(t, []v1alpha1.NotifierEvent{"failed", "succeeded"}, n.Spec.Events)
	require.Equal(t, []string{"Notifier/ops"}, specNames(t, e.getBundle(ns)))

	w = e.do("DELETE", "/api/envs/cinelabs/dev/bundle/notifier/ops", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.True(t, decodeBody[putResult](t, w).Applied)
	require.True(t, apierrors.IsNotFound(e.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "ops"}, &v1alpha1.Notifier{})),
		"pruned by the applier")
	require.Empty(t, specNames(t, e.getBundle(ns)))
}

// Review Focus 1: a Notifier written through the Bundle may use only a
// Secret set in the console, and never carries a webhook URL; a refusal
// never echoes the URL.
func TestPutNotifierRefusesURLAndForeignSecret(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.setConsoleSecrets(ns, "hook")
	const url = "https://hooks.slack.com/services/T/B/x"
	const inBundle = "a webhook URL goes in a Secret set in the console, never in the Bundle"
	ref := func(s string) string {
		return `"secretRef":` + s
	}
	for _, c := range []struct{ extra, annotations, want string }{
		{ref(`{"name":"other"}`), "",
			`spec.secretRef.name names Secret "other", which was not set in the console; a Notifier written through the Bundle may use only Secrets set in the console (recorded in runnel.stream/console-secrets)`},
		{ref(`{"name":"a/b"}`), "", `spec.secretRef.name is not a valid Secret name`},
		{ref(`{"urlKey":"url"}`), "", `spec.secretRef.name is required: the name of a Secret set in the console`},
		{`"url":"` + url + `"`, "", "spec.url: unknown field"},
		{ref(`{"name":"hook","url":"` + url + `"}`), "", "spec.secretRef.url: unknown field"},
		{"", `{"note":"` + url + `"}`, inBundle},
		{"", `{"note":"HTTP://hooks.slack.com/services/T/B/x"}`, inBundle},
		{`"pipelines":["` + url + `"]`, "", "spec.pipelines[0] is not a valid Pipeline name"},
		{ref(`{"name":"hook","urlKey":"` + url + `"}`), "", "spec.secretRef.urlKey is not a valid Secret key"},
		{ref(`{"name":"` + url + `"}`), "", inBundle},
		{ref(`{"name":"hook","signingKey":"k"}`) + `,"format":"slack"`, "", "secretRef.signingKey is for format json only"},
		{"", `{"runnel.stream/test-delivery":"1-abc"}`, "runnel.stream/test-delivery is set by the console's send test, not in the Bundle"},
		{`"labels":{"a":"b"}`, "", "spec.labels: unknown field"},
		{`"hooks.slack.com/services/T/B/x":1`, "", "spec: unknown field"},
		// A URL inside a string, not only at its start.
		{"", `{"description":"posts to https://hooks.slack.com/services/T/B/x"}`,
			`metadata.annotations.description: ` + inBundle},
		{"", `{"a":"\u000bhttps://hooks.slack.com/services/T/B/x"}`, inBundle},
		{"", `{"a":"\u00a0https://hooks.slack.com/services/T/B/x"}`, inBundle},
		{"", `{"a":"\ufeffhttps://hooks.slack.com/services/T/B/x"}`, inBundle},
		{`"pipelines":["etl","x ://hooks.slack.com"]`, "", "spec.pipelines[1] is not a valid Pipeline name"},
		// A scheme-less URL is not a Pipeline name.
		{`"pipelines":["hooks.slack.com/services/T/B/x"]`, "", "spec.pipelines[0] is not a valid Pipeline name"},
		{`"pipelines":[1]`, "", "spec.pipelines[0] is not a valid Pipeline name"},
		{`"pipelines":"etl"`, "", "spec.pipelines must be a list of Pipeline names"},
		{`"pipelines":[` + strings.TrimSuffix(strings.Repeat(`"p",`, 101), ",") + `]`, "", "spec.pipelines may name at most 100 Pipelines"},
		// The CRD's limits, up front.
		{`"events":[]`, "", "spec.events must name failed, succeeded or both, each once"},
		{`"events":["failed","failed"]`, "", "spec.events must name failed, succeeded or both, each once"},
		{`"events":["failed","succeeded","failed"]`, "", "spec.events must name failed, succeeded or both, each once"},
		{`"events":["cancelled"]`, "", "spec.events must name failed, succeeded or both, each once"},
		{`"events":"failed"`, "", "spec.events must name failed, succeeded or both, each once"},
		{ref(`{"name":"hook","urlKey":"` + strings.Repeat("k", 254) + `"}`), "", "spec.secretRef.urlKey is not a valid Secret key"},
		{ref(`{"name":"hook","urlKey":"a b"}`), "", "spec.secretRef.urlKey is not a valid Secret key"},
		{ref(`{"name":"hook","signingKey":"k/x"}`), "", "spec.secretRef.signingKey is not a valid Secret key"},
		{ref(`{"name":"hook","urlKey":7}`), "", "spec.secretRef.urlKey is not a valid Secret key"},
	} {
		body := notifierJSON("ops", c.extra, c.annotations)
		if strings.Contains(c.extra, `"format":"slack"`) {
			body = strings.Replace(body, `"format":"json",`, "", 1)
		}
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/notifier/ops?wait=0", body)
		require.Equal(t, http.StatusBadRequest, w.Code, "%+v: %s", c, w.Body.String())
		require.Contains(t, errorOf(t, w), c.want, "%+v", c)
		require.NotContains(t, strings.ToLower(w.Body.String()), "hooks.slack.com", "the answer never echoes the URL")
	}
	// A URL in a label value (metadata other than annotations).
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/notifier/ops?wait=0", strings.Replace(notifierJSON("ops", "", ""),
		`"name":"ops"`, `"name":"ops","labels":{"team":"https://hooks.slack.com/services/T/B/x"}`, 1))
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Equal(t, `metadata.labels.team: `+inBundle, errorOf(t, w))
	require.NotContains(t, w.Body.String(), "hooks.slack.com")

	b := e.getBundle(ns)
	require.Zero(t, b.Spec.Revision, "nothing written")
	require.Empty(t, b.Spec.Objects)

	// A Notifier's name is a DNS label on a write, as its CRD checks.
	long := strings.Repeat("a", 64)
	for _, bad := range []string{"a.b", long} {
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/notifier/"+bad+"?wait=0", notifierJSON(bad, "", ""))
		require.Equal(t, http.StatusNotFound, w.Code, "%s: %s", bad, w.Body.String())
	}
	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/notifier/ops?wait=0",
		notifierJSON("ops", `"events":["succeeded","failed"],"pipelines":["etl","a.b"],"secretRef":{"name":"hook","urlKey":"web.hook_URL-1"}`,
			`{"note":"see the wiki"}`))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, []string{"Notifier/ops"}, specNames(t, e.getBundle(ns)))

	w = e.do("PUT", "/api/envs/cinelabs/dev/bundle/secret/etl", queueJSON("etl"))
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Contains(t, errorOf(t, w), "(pipeline, queue, schedule or notifier)")
}

// A dotted Notifier already in the Bundle can still be deleted.
func TestDottedNotifierInBundleDeletable(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	b := e.getBundle(ns)
	b.Spec.Objects = []runtime.RawExtension{{Raw: []byte(notifierJSON("a.b", "", ""))}}
	require.NoError(t, e.c.Update(t.Context(), b))
	require.Equal(t, http.StatusAccepted, e.do("DELETE", "/api/envs/cinelabs/dev/bundle/notifier/a.b?wait=0", "").Code)
	require.Empty(t, specNames(t, e.getBundle(ns)))
}

// The object's apiVersion, kind and name are checked against what the
// path says without quoting what was sent: a URL pasted there is never
// echoed.
func TestObjectHeaderNeverEchoed(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	const url = "https://hooks.slack.com/services/T/B/x"
	for _, c := range []struct{ old, new, want string }{
		{`"apiVersion":"runnel.stream/v1alpha1"`, `"apiVersion":"` + url + `"`, "apiVersion must be runnel.stream/v1alpha1"},
		{`"kind":"Notifier"`, `"kind":"` + url + `"`, "kind must be Notifier, as the path says"},
		{`"metadata":{"name":"ops"`, `"metadata":{"name":"` + url + `"`, "metadata.name must be ops, as the path says"},
	} {
		body := strings.Replace(notifierJSON("ops", "", ""), c.old, c.new, 1)
		w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/notifier/ops?wait=0", body)
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		require.Equal(t, c.want, errorOf(t, w))
		require.NotContains(t, w.Body.String(), "hooks.slack.com")
	}
}
