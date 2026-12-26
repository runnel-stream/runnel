package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// notifierPatch is one patch the console sent to a Notifier.
type notifierPatch struct {
	key  client.ObjectKey
	typ  types.PatchType
	data string
}

// testRouteEnv is an env whose API client records every patch of a
// Notifier and, while answer is set, plays the operator: after a patch it
// writes status.lastTest with the patched token.
type testRouteEnv struct {
	*env
	mu      sync.Mutex
	patches []notifierPatch
}

// startTestRoute starts an env for the test route: the operator answers
// when answer is set; wait and waits stand in for notifierTestWait and
// maxTestWaits (0: the defaults).
func startTestRoute(t *testing.T, answer bool, wait time.Duration, waits ...int) *testRouteEnv {
	t.Helper()
	e := start(t)
	te := &testRouteEnv{env: e}
	ww, err := client.NewWithWatch(e.cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	c := interceptor.NewClient(ww, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*v1alpha1.Notifier); !ok {
				return cl.Patch(ctx, obj, patch, opts...)
			}
			data, err := patch.Data(obj)
			if err != nil {
				return err
			}
			te.mu.Lock()
			te.patches = append(te.patches, notifierPatch{client.ObjectKeyFromObject(obj), patch.Type(), string(data)})
			te.mu.Unlock()
			if err := cl.Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			if answer {
				key := client.ObjectKeyFromObject(obj)
				go func() { // the operator, a little later
					time.Sleep(200 * time.Millisecond)
					var n v1alpha1.Notifier
					if e.c.Get(context.Background(), key, &n) != nil {
						return
					}
					n.Status.LastTest = &v1alpha1.NotifierTest{Token: n.Annotations[names.AnnotationTestDelivery],
						Time: metav1.NewTime(time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)), Delivered: true, HTTPStatus: 204}
					_ = e.c.Status().Update(context.Background(), &n)
				}()
			}
			return nil
		},
	})
	cs, err := kubernetes.NewForConfig(e.cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: c})
	Register(s, Config{Client: c, Reader: e.c, Pods: cs.CoreV1(), Now: func() time.Time { return e.clock },
		notifierWait: wait, testWaits: append(waits, 0)[0]})
	e.h = s.Handler()
	return te
}

func (te *testRouteEnv) notifier(ns, name string) {
	te.t.Helper()
	require.NoError(te.t, te.c.Create(te.t.Context(), &v1alpha1.Notifier{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name,
			Labels: map[string]string{names.LabelBundle: names.BundleName}},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatSlack,
			SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}))
}

func TestNotifierTestRoute(t *testing.T) {
	te := startTestRoute(t, true, 5*time.Second)
	const ns = "cinelabs-dev"
	te.readyEnv("cinelabs", "dev", ns)
	te.notifier(ns, "ops")

	w := te.do("POST", "/api/envs/cinelabs/dev/notifiers/ops/test", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var got map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Equal(t, map[string]any{"delivered": true, "httpStatus": float64(204), "message": "",
		"time": "2026-12-17T09:00:00Z"}, got, "what the operator recorded, nothing else")

	te.mu.Lock()
	defer te.mu.Unlock()
	require.Len(t, te.patches, 1)
	p := te.patches[0]
	require.Equal(t, client.ObjectKey{Namespace: ns, Name: "ops"}, p.key)
	require.Equal(t, types.MergePatchType, p.typ)
	var body map[string]any
	require.NoError(t, json.Unmarshal([]byte(p.data), &body))
	ann := body["metadata"].(map[string]any)["annotations"].(map[string]any)
	token, _ := ann[names.AnnotationTestDelivery].(string)
	require.Regexp(t, regexp.MustCompile(`^1800000000000-[0-9a-f]{8}$`), token)
	require.Equal(t, map[string]any{"metadata": map[string]any{"annotations": map[string]any{
		names.AnnotationTestDelivery: token}}}, body, "only the test-delivery annotation")
	require.LessOrEqual(t, len(token), 64)
}

// No answer from the operator within the wait: 202, pending; the mark
// stays for the operator to serve.
func TestNotifierTestRoutePending(t *testing.T) {
	te := startTestRoute(t, false, 700*time.Millisecond)
	const ns = "cinelabs-dev"
	te.readyEnv("cinelabs", "dev", ns)
	te.notifier(ns, "ops")

	w := te.do("POST", "/api/envs/cinelabs/dev/notifiers/ops/test", "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.JSONEq(t, `{"pending":true}`, w.Body.String())
	var n v1alpha1.Notifier
	require.NoError(t, te.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "ops"}, &n))
	require.NotEmpty(t, n.Annotations[names.AnnotationTestDelivery])
}

// An unknown name, or a Notifier of another environment or project, is
// not found: the route reaches only the namespace of the path's
// environment.
func TestNotifierTestRouteNotFound(t *testing.T) {
	te := startTestRoute(t, true, 2*time.Second)
	te.readyEnv("cinelabs", "dev", "cinelabs-dev")
	te.readyEnv("other", "prod", "other-prod")
	te.notifier("other-prod", "ops")

	for _, path := range []string{
		"/api/envs/cinelabs/dev/notifiers/ops/test",
		"/api/envs/cinelabs/dev/notifiers/a.b/test",
	} {
		w := te.do("POST", path, "")
		require.Equal(t, http.StatusNotFound, w.Code, "%s: %s", path, w.Body.String())
	}
	w := te.do("POST", "/api/envs/cinelabs/dev/notifiers/ops/test", "")
	require.Equal(t, `no Notifier "ops"`, errorOf(t, w))
	w = te.do("POST", "/api/envs/cinelabs/nope/notifiers/ops/test", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())

	te.mu.Lock()
	require.Empty(t, te.patches, "nothing patched")
	te.mu.Unlock()
	var n v1alpha1.Notifier
	require.NoError(t, te.c.Get(t.Context(), client.ObjectKey{Namespace: "other-prod", Name: "ops"}, &n))
	require.Empty(t, n.Annotations)

	// An environment not ready takes no write: 409, as the other writes.
	var p v1alpha1.Project
	require.NoError(t, te.c.Get(t.Context(), client.ObjectKey{Name: "cinelabs"}, &p))
	p.Status.Environments[0].Phase = v1alpha1.EnvironmentCreating
	require.NoError(t, te.c.Status().Update(t.Context(), &p))
	w = te.do("POST", "/api/envs/cinelabs/dev/notifiers/ops/test", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
}

// patched waits until the console has sent n patches.
func (te *testRouteEnv) patched(n int) {
	te.t.Helper()
	require.Eventually(te.t, func() bool {
		te.mu.Lock()
		defer te.mu.Unlock()
		return len(te.patches) >= n
	}, 10*time.Second, 10*time.Millisecond)
}

// post sends POST path in the background; the answer comes on the channel.
func (te *testRouteEnv) post(path string) <-chan *httptest.ResponseRecorder {
	ch := make(chan *httptest.ResponseRecorder, 1)
	go func() { ch <- te.do("POST", path, "") }()
	return ch
}

// A Notifier the Bundle did not make (no bundle label) is not poked.
func TestNotifierTestRouteHandMade(t *testing.T) {
	te := startTestRoute(t, true, 2*time.Second)
	const ns = "cinelabs-dev"
	te.readyEnv("cinelabs", "dev", ns)
	require.NoError(t, te.c.Create(t.Context(), &v1alpha1.Notifier{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "byhand"},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatSlack,
			SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}))
	w := te.do("POST", "/api/envs/cinelabs/dev/notifiers/byhand/test", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	require.Equal(t, `no Notifier "byhand"`, errorOf(t, w))
	te.mu.Lock()
	defer te.mu.Unlock()
	require.Empty(t, te.patches)
}

// Another caller's token replaces this caller's while it waits: 409, not
// a false 202 at the end of the wait.
func TestNotifierTestRouteSuperseded(t *testing.T) {
	te := startTestRoute(t, false, 10*time.Second)
	const ns = "cinelabs-dev"
	te.readyEnv("cinelabs", "dev", ns)
	te.notifier(ns, "ops")
	ch := te.post("/api/envs/cinelabs/dev/notifiers/ops/test")
	te.patched(1)
	// The route's patch may not have reached this client's read yet: wait
	// for its token, then replace it.
	var n v1alpha1.Notifier
	require.Eventually(t, func() bool {
		require.NoError(t, te.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "ops"}, &n))
		return n.Annotations[names.AnnotationTestDelivery] != ""
	}, 5*time.Second, 10*time.Millisecond)
	n.Annotations[names.AnnotationTestDelivery] = "1-other"
	require.NoError(t, te.c.Update(t.Context(), &n))
	t0 := time.Now()
	w := <-ch
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "superseded by another test delivery")
	require.Less(t, time.Since(t0), 5*time.Second, "answered without waiting out")
}

// One test delivery per Notifier at a time: a second POST while the first
// waits is refused; and at most maxTestWaits wait at once in all.
func TestNotifierTestRouteOneAtATime(t *testing.T) {
	te := startTestRoute(t, false, 3*time.Second, 1)
	const ns = "cinelabs-dev"
	te.readyEnv("cinelabs", "dev", ns)
	te.notifier(ns, "ops")
	te.notifier(ns, "dev")
	ch := te.post("/api/envs/cinelabs/dev/notifiers/ops/test")
	te.patched(1)

	w := te.do("POST", "/api/envs/cinelabs/dev/notifiers/ops/test", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "a test delivery is already in progress")

	w = te.do("POST", "/api/envs/cinelabs/dev/notifiers/dev/test", "")
	require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "too many test deliveries at once")

	require.Equal(t, http.StatusAccepted, (<-ch).Code)
	te.mu.Lock()
	require.Len(t, te.patches, 1, "the refused calls patched nothing")
	te.mu.Unlock()
	// Once the first is done, both may go again.
	w = te.do("POST", "/api/envs/cinelabs/dev/notifiers/dev/test", "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
}

// A lastTest of an earlier token is never answered as this call's result.
func TestNotifierTestRouteStaleResult(t *testing.T) {
	te := startTestRoute(t, false, 1500*time.Millisecond)
	const ns = "cinelabs-dev"
	te.readyEnv("cinelabs", "dev", ns)
	te.notifier(ns, "ops")
	var n v1alpha1.Notifier
	require.NoError(t, te.c.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "ops"}, &n))
	n.Status.LastTest = &v1alpha1.NotifierTest{Token: "1-old", Time: metav1.Now(), Delivered: true, HTTPStatus: 200}
	require.NoError(t, te.c.Status().Update(t.Context(), &n))

	w := te.do("POST", "/api/envs/cinelabs/dev/notifiers/ops/test", "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.JSONEq(t, `{"pending":true}`, w.Body.String())
}
