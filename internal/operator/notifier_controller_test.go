package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/notify"
	"runnel.stream/runnel/test/envtest"
)

// notifierRecheckForTests is the reconciler's Recheck in tests.
const notifierRecheckForTests = 200 * time.Millisecond

// secretPath is in every test URL's path: it must never reach a status,
// an event or a message.
const secretPath = "T0SECRETPATH"

// hookRequest is one request a receiver got.
type hookRequest struct {
	header http.Header
	body   []byte
}

// receiver is a webhook receiver on loopback that records the requests it
// gets and answers status.
type receiver struct {
	srv    *httptest.Server
	status atomic.Int32
	mu     sync.Mutex
	reqs   []hookRequest
}

func newReceiver(t *testing.T) *receiver {
	t.Helper()
	r := &receiver{}
	r.status.Store(http.StatusNoContent)
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.reqs = append(r.reqs, hookRequest{header: req.Header.Clone(), body: b})
		r.mu.Unlock()
		w.WriteHeader(int(r.status.Load()))
	}))
	t.Cleanup(r.srv.Close)
	return r
}

// url is the receiver's URL with the secret path.
func (r *receiver) url() string { return r.srv.URL + "/hook/" + secretPath }

func (r *receiver) requests() []hookRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]hookRequest(nil), r.reqs...)
}

// notifierEnv is one test's Notifier controller on an enrolled namespace.
type notifierEnv struct {
	*testEnv
	recv *receiver
}

// startNotifier starts a manager with a NotifierReconciler; allowAny is
// both the reconciler's AllowAny and its client's AllowAnyAddress, true
// only where the receiver (loopback, plain http) is called.
func startNotifier(t *testing.T, allowAny bool, refuse ...netip.Prefix) *notifierEnv {
	t.Helper()
	e, _ := newTestEnvOn(t, server.Client, true)
	ne := &notifierEnv{testEnv: e, recv: newReceiver(t)}
	ctx, cancel := context.WithCancel(e.ctx)
	mgr := newTestManager(t, server.Config, e.ns)
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(t, p.SetupWithManager(mgr))
	r := &NotifierReconciler{Client: mgr.GetClient(), Projects: p, Now: time.Now, Recorder: e.events,
		StartCheck: 100 * time.Millisecond, AllowAny: allowAny, Refuse: refuse,
		Notify:       notify.NewClient(notify.Options{AllowAnyAddress: allowAny, Refuse: refuse}),
		Recheck:      notifierRecheckForTests,
		TestInterval: time.Millisecond}
	require.NoError(t, r.SetupWithManager(mgr))
	runManager(t, mgr, ctx, cancel)
	return ne
}

// putSecret creates or replaces the Secret name with data; console marks
// it as set in the console.
func (e *notifierEnv) putSecret(name string, console bool, data map[string]string) {
	e.t.Helper()
	e.putTypedSecret(name, "", console, data)
}

func (e *notifierEnv) putTypedSecret(name string, typ corev1.SecretType, console bool, data map[string]string) {
	e.t.Helper()
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns}, Type: typ, StringData: data}
	if console {
		s.Labels = map[string]string{names.LabelManagedBy: names.ConsoleName}
	}
	e.deleteSecret(name)
	require.NoError(e.t, e.c.Create(e.ctx, s))
}

func (e *notifierEnv) deleteSecret(name string) {
	e.t.Helper()
	err := e.c.Delete(e.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns}})
	require.True(e.t, err == nil || apierrors.IsNotFound(err), "%v", err)
	require.Eventually(e.t, func() bool {
		return apierrors.IsNotFound(e.c.Get(e.ctx, e.key(name), &corev1.Secret{}))
	}, waitTimeout, waitTick)
}

// createNotifier creates a json Notifier of Secret hook.
func (e *notifierEnv) createNotifier(name string, mutate ...func(*v1alpha1.NotifierSpec)) *v1alpha1.Notifier {
	e.t.Helper()
	n := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatJSON, SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}
	for _, m := range mutate {
		m(&n.Spec)
	}
	require.NoError(e.t, e.c.Create(e.ctx, n))
	return n
}

func (e *notifierEnv) getNotifier(name string) *v1alpha1.Notifier {
	e.t.Helper()
	var n v1alpha1.Notifier
	require.NoError(e.t, e.c.Get(e.ctx, e.key(name), &n))
	return &n
}

// annotate sets annotation key on the Notifier name to value.
func (e *notifierEnv) annotate(name, key, value string) {
	e.t.Helper()
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]string{key: value}}})
	require.NoError(e.t, err)
	n := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns}}
	require.NoError(e.t, e.c.Patch(e.ctx, n, client.RawPatch(types.MergePatchType, patch)))
}

// passAfter makes a change of the Notifier's spec (its pipelines) in the
// same write as annotations, and waits for the status to observe that
// generation: proof that a pass ran on an object holding annotations.
func (e *notifierEnv) passAfter(name string, annotations map[string]string) {
	e.t.Helper()
	gen := e.getNotifier(name).Generation
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": annotations},
		"spec":     map[string]any{"pipelines": []string{fmt.Sprintf("p%d", gen+1)}},
	})
	require.NoError(e.t, err)
	n := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns}}
	require.NoError(e.t, e.c.Patch(e.ctx, n, client.RawPatch(types.MergePatchType, patch)))
	require.Greater(e.t, n.Generation, gen)
	require.Eventually(e.t, func() bool {
		return e.getNotifier(name).Status.ObservedGeneration >= n.Generation
	}, waitTimeout, waitTick, "notifier %s: no pass observed generation %d", name, n.Generation)
}

// deliveryIDs are the X-Runnel-Delivery headers the receiver got.
func (r *receiver) deliveryIDs() []string {
	var out []string
	for _, q := range r.requests() {
		out = append(out, q.header.Get("X-Runnel-Delivery"))
	}
	return out
}

// waitReady waits for the Notifier's Ready condition to have status and
// reason, and returns it.
func (e *notifierEnv) waitReady(name string, status metav1.ConditionStatus, reason string) metav1.Condition {
	e.t.Helper()
	var got metav1.Condition
	require.Eventually(e.t, func() bool {
		c := meta.FindStatusCondition(e.getNotifier(name).Status.Conditions, v1alpha1.ConditionReady)
		if c == nil {
			return false
		}
		got = *c
		return c.Status == status && c.Reason == reason
	}, waitTimeout, waitTick, "notifier %s: want Ready %s %s", name, status, reason)
	return got
}

// waitTest waits for lastTest to answer token.
func (e *notifierEnv) waitTest(name, token string) *v1alpha1.Notifier {
	e.t.Helper()
	var n *v1alpha1.Notifier
	require.Eventually(e.t, func() bool {
		n = e.getNotifier(name)
		return n.Status.LastTest != nil && n.Status.LastTest.Token == token
	}, waitTimeout, waitTick, "notifier %s: want lastTest %s", name, token)
	return n
}

// noURL fails if s holds any part of the URL's path.
func noURL(t *testing.T, s string) {
	t.Helper()
	require.NotContains(t, s, secretPath)
	require.NotContains(t, s, "/hook")
	require.NotContains(t, s, "/x")
}

// TestNotifierReady: the Ready condition follows the Secret: missing, not
// set in the console, without the URL key, without the signing key, or
// holding an http URL, each with its reason and a message without the
// URL; fixed, it is Ready within the recheck interval (Secrets are not
// watched).
func TestNotifierReady(t *testing.T) {
	t.Parallel()
	e := startNotifier(t, false, netip.MustParsePrefix("34.118.224.0/20"))
	good := map[string]string{"url": "https://hooks.example.com/services/" + secretPath}
	e.putSecret("hook", true, good)
	e.createNotifier("n")
	c := e.waitReady("n", metav1.ConditionTrue, reasonNotifierReady)
	require.NotContains(t, c.Message, testOnlySuffix)

	cases := []struct {
		name   string
		apply  func()
		reason string
		msg    string
	}{
		{"missing", func() { e.deleteSecret("hook") }, reasonSecretNotFound,
			"Secret hook not found in this environment; set it in the console"},
		{"not from console", func() { e.putSecret("hook", false, good) }, reasonSecretNotFromConsole,
			"Secret hook was not set in the console"},
		{"no url key", func() { e.putSecret("hook", true, map[string]string{"other": good["url"]}) }, reasonURLKeyMissing,
			"Secret hook has no key url"},
		{"no signing key", func() {
			e.putSecret("hook", true, good)
			n := e.getNotifier("n")
			n.Spec.SecretRef.SigningKey = "key"
			require.NoError(t, e.c.Update(e.ctx, n))
		}, reasonSigningKeyMissing, "Secret hook has no key key"},
		{"http", func() {
			e.putSecret("hook", true, map[string]string{"url": "http://example.com/x", "key": "k"})
		}, reasonBadURL, "the URL in Secret hook key url: the URL is not https"},
		{"not opaque", func() {
			e.putTypedSecret("hook", corev1.SecretTypeDockerConfigJson, true,
				map[string]string{corev1.DockerConfigJsonKey: `{"auths":{}}`, "url": good["url"], "key": "k"})
		}, reasonSecretNotFromConsole, "Secret hook was not set in the console (its type is kubernetes.io/dockerconfigjson, not Opaque)"},
	}
	for _, u := range []struct{ url, why string }{
		{"https://169.254.169.254/x", "address 169.254.169.254 is not public"},
		{"https://10.0.0.1/", "address 10.0.0.1 is not public"},
		{"https://localhost/", "host localhost is not public"},
		{"https://api.localhost:8443/x", "host api.localhost is not public"},
		{"https://[fd00::1]/", "address fd00::1 is not public"},
		{"https://34.118.224.5/x", "address 34.118.224.5 is not public"}, // the test's Refuse
	} {
		cases = append(cases, struct {
			name   string
			apply  func()
			reason string
			msg    string
		}{u.url, func() { e.putSecret("hook", true, map[string]string{"url": u.url, "key": "k"}) },
			reasonBadURL, "the URL in Secret hook key url: " + u.why})
	}
	for _, name := range []string{"a/b", ".."} {
		cases = append(cases, struct {
			name   string
			apply  func()
			reason string
			msg    string
		}{name, func() {
			e.putSecret("hook", true, map[string]string{"url": good["url"], "key": "k"})
			n := e.getNotifier("n")
			n.Spec.SecretRef.Name = name
			require.NoError(t, e.c.Update(e.ctx, n))
		}, reasonSecretNotFound, ""})
	}
	for _, tc := range cases {
		tc.apply()
		c := e.waitReady("n", metav1.ConditionFalse, tc.reason)
		if tc.msg != "" {
			require.Eventually(t, func() bool {
				c = *meta.FindStatusCondition(e.getNotifier("n").Status.Conditions, v1alpha1.ConditionReady)
				return c.Message == tc.msg
			}, waitTimeout, waitTick, "%s: got %q", tc.name, c.Message)
		}
		if tc.msg == "" { // a name that is no Secret name
			want := "Secret " + strconv.Quote(tc.name) + " cannot exist: its name is not a valid Secret name ("
			require.Eventually(t, func() bool {
				c = *meta.FindStatusCondition(e.getNotifier("n").Status.Conditions, v1alpha1.ConditionReady)
				return strings.HasPrefix(c.Message, want)
			}, waitTimeout, waitTick, "%s: got %q", tc.name, c.Message)
			e.waitReady("n", metav1.ConditionFalse, tc.reason) // stays so, no error loop
		} else {
			require.Equal(t, tc.msg, c.Message, tc.name)
		}
		noURL(t, c.Message)
		require.NotContains(t, c.Message, "/x")
	}
	n := e.getNotifier("n")
	n.Spec.SecretRef.Name = "hook"
	require.NoError(t, e.c.Update(e.ctx, n))
	e.putSecret("hook", true, map[string]string{"url": good["url"], "key": "k"})
	e.waitReady("n", metav1.ConditionTrue, reasonNotifierReady)
	require.Equal(t, e.getNotifier("n").Generation, e.getNotifier("n").Status.ObservedGeneration)
}

// TestNotifierTestDelivery: the annotation makes one signed test POST,
// recorded in lastTest and lastDelivery with a Normal event; the same
// token is never sent again; a 500 is one POST (no retry), not delivered,
// with a Warning whose message has no URL.
func TestNotifierTestDelivery(t *testing.T) {
	t.Parallel()
	e := startNotifier(t, true)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url(), "key": "s3cret"})
	e.createNotifier("n", func(s *v1alpha1.NotifierSpec) { s.SecretRef.SigningKey = "key" })
	c := e.waitReady("n", metav1.ConditionTrue, reasonNotifierReady)
	require.True(t, strings.HasSuffix(c.Message, testOnlySuffix), "%q", c.Message)

	e.annotate("n", names.AnnotationTestDelivery, "1-aa")
	n := e.waitTest("n", "1-aa")
	reqs := e.recv.requests()
	require.Len(t, reqs, 1)
	h := reqs[0].header
	require.Equal(t, "test", h.Get("X-Runnel-Event"))
	require.Equal(t, "test-1-aa", h.Get("X-Runnel-Delivery"))
	require.Equal(t, notify.Sign([]byte("s3cret"), reqs[0].body), h.Get("X-Runnel-Signature"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(reqs[0].body, &body))
	require.Equal(t, "test", body["event"])
	require.NotContains(t, body, "run")

	lt := n.Status.LastTest
	require.True(t, lt.Delivered)
	require.EqualValues(t, http.StatusNoContent, lt.HTTPStatus)
	ld := n.Status.LastDelivery
	require.NotNil(t, ld)
	require.Equal(t, "test", ld.Event)
	require.True(t, ld.Delivered)
	require.Empty(t, ld.Run)
	require.Zero(t, n.Status.Delivered)
	require.Zero(t, n.Status.Failed)
	require.Eventually(t, func() bool { return e.countEvents(eventTestDelivered) == 1 }, waitTimeout, waitTick)

	// A pass on a changed Notifier still holding the token: no second POST.
	e.passAfter("n", map[string]string{"example.com/other": "1"})
	require.Equal(t, []string{"test-1-aa"}, e.recv.deliveryIDs())

	e.recv.status.Store(http.StatusInternalServerError)
	e.annotate("n", names.AnnotationTestDelivery, "2-bb")
	n = e.waitTest("n", "2-bb")
	require.False(t, n.Status.LastTest.Delivered)
	require.EqualValues(t, http.StatusInternalServerError, n.Status.LastTest.HTTPStatus)
	noURL(t, n.Status.LastTest.Message)
	require.False(t, n.Status.LastDelivery.Delivered)
	require.Eventually(t, func() bool { return e.countEvents(eventTestFailed) == 1 }, waitTimeout, waitTick)
	for _, ev := range e.events.List() {
		noURL(t, ev)
	}
	e.passAfter("n", map[string]string{"example.com/other": "2"})
	require.Equal(t, []string{"test-1-aa", "test-2-bb"}, e.recv.deliveryIDs(), "a test is tried once")
	require.Zero(t, e.getNotifier("n").Status.Failed)
}

// TestNotifierTestWhenNotReady: a Notifier that is not Ready sends
// nothing and answers its Ready message.
func TestNotifierTestWhenNotReady(t *testing.T) {
	t.Parallel()
	e := startNotifier(t, true)
	e.createNotifier("n")
	c := e.waitReady("n", metav1.ConditionFalse, reasonSecretNotFound)
	e.annotate("n", names.AnnotationTestDelivery, "3-cc")
	n := e.waitTest("n", "3-cc")
	require.False(t, n.Status.LastTest.Delivered)
	require.Equal(t, c.Message, n.Status.LastTest.Message)
	require.Empty(t, e.recv.requests())
	require.Eventually(t, func() bool { return e.countEvents(eventTestFailed) == 1 }, waitTimeout, waitTick)
}

// TestNotifierIgnoresBadToken: a token longer than 64 characters or
// outside [A-Za-z0-9-] sends nothing and leaves lastTest and Ready alone;
// a good one afterwards is served.
func TestNotifierIgnoresBadToken(t *testing.T) {
	t.Parallel()
	e := startNotifier(t, true)
	e.putSecret("hook", true, map[string]string{"url": e.recv.url()})
	e.createNotifier("n")
	e.waitReady("n", metav1.ConditionTrue, reasonNotifierReady)
	for _, bad := range []string{strings.Repeat("a", 65), "a b"} {
		e.passAfter("n", map[string]string{names.AnnotationTestDelivery: bad})
		n := e.getNotifier("n")
		require.Nil(t, n.Status.LastTest, "%q", bad)
		require.Empty(t, e.recv.requests(), "%q", bad)
		e.waitReady("n", metav1.ConditionTrue, reasonNotifierReady)
	}
	e.annotate("n", names.AnnotationTestDelivery, strings.Repeat("b", 64))
	n := e.waitTest("n", strings.Repeat("b", 64))
	require.True(t, n.Status.LastTest.Delivered)
	require.Len(t, e.recv.requests(), 1)
}

// TestValidTestToken: 1 to 64 of [A-Za-z0-9-].
func TestValidTestToken(t *testing.T) {
	for tok, want := range map[string]bool{
		"1-aa": true, "1734300000000-0a1b2c3d": true, strings.Repeat("x", 64): true,
		"": false, strings.Repeat("x", 65): false, "a b": false, "a_b": false, "é": false, "a\n": false,
	} {
		require.Equal(t, want, validTestToken(tok), "%q", tok)
	}
}

// handNotifier is a NotifierReconciler driven by hand, uncached, on a
// namespace of its own with a Ready json Notifier "n" of the receiver, on
// a frozen clock at a whole second.
type handNotifier struct {
	*notifierEnv
	r     *NotifierReconciler
	clock *scheduleClock
}

// newHandNotifier makes it; funcs, if set, intercept the reconciler's
// client (its uncached reader stays plain).
func newHandNotifier(t *testing.T, funcs *interceptor.Funcs) *handNotifier {
	t.Helper()
	e, _ := newTestEnvOn(t, server.Client, true)
	ne := &notifierEnv{testEnv: e, recv: newReceiver(t)}
	var c client.Client = e.c
	if funcs != nil {
		ww, err := client.NewWithWatch(server.Config, client.Options{Scheme: envtest.Scheme})
		require.NoError(t, err)
		c = interceptor.NewClient(ww, *funcs)
	}
	clock := &scheduleClock{t: time.Now().Truncate(time.Second)}
	r := &NotifierReconciler{Client: c, Now: clock.Now, Recorder: e.events, AllowAny: true,
		Notify: notify.NewClient(notify.Options{AllowAnyAddress: true}), Recheck: notifierRecheckForTests}
	r.apiReader = e.c
	ne.putSecret("hook", true, map[string]string{"url": ne.recv.url()})
	ne.createNotifier("n")
	h := &handNotifier{notifierEnv: ne, r: r, clock: clock}
	h.reconcile()
	require.Equal(t, reasonNotifierReady, meta.FindStatusCondition(ne.getNotifier("n").Status.Conditions, v1alpha1.ConditionReady).Reason)
	return h
}

func (h *handNotifier) reconcile() ctrl.Result {
	h.t.Helper()
	res, err := h.r.Reconcile(h.ctx, ctrl.Request{NamespacedName: h.key("n")})
	require.NoError(h.t, err)
	h.r.sends.Wait() // a test send runs in a goroutine of its own
	return res
}

// TestNotifierTestSentOnceWhenWriteFails: the status write after a test's
// send fails, with conflicts past the retries and then with other errors;
// the pass returns no error and asks to run again later, and the later
// passes write the remembered outcome without sending again: one POST,
// one Event.
func TestNotifierTestSentOnceWhenWriteFails(t *testing.T) {
	t.Parallel()
	var failures atomic.Int32
	const conflicts, others = 6, 2
	h := newHandNotifier(t, &interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if n, ok := obj.(*v1alpha1.Notifier); ok && n.Status.LastTest != nil {
				switch f := failures.Add(1); {
				case f <= conflicts:
					return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("notifiers").GroupResource(), n.Name, errors.New("stale"))
				case f <= conflicts+others:
					return apierrors.NewInternalError(errors.New("etcd is away"))
				}
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	h.annotate("n", names.AnnotationTestDelivery, "1-aa")
	for i := 0; i < 10 && h.getNotifier("n").Status.LastTest == nil; i++ {
		res := h.reconcile()
		require.Positive(t, res.RequeueAfter)
	}
	n := h.getNotifier("n")
	require.NotNil(t, n.Status.LastTest, "lastTest is written once the write works")
	require.Equal(t, "1-aa", n.Status.LastTest.Token)
	require.True(t, n.Status.LastTest.Delivered)
	require.GreaterOrEqual(t, failures.Load(), int32(conflicts+others+1))
	require.Equal(t, []string{"test-1-aa"}, h.recv.deliveryIDs())
	require.Equal(t, 1, h.countEvents(eventTestDelivered))
	h.reconcile()
	require.Len(t, h.recv.requests(), 1)
}

// TestNotifierTestWaitsForSameGeneration: when the Notifier read again
// before a test has another generation than the copy whose Secret was
// checked, nothing is sent and the pass runs again soon.
func TestNotifierTestWaitsForSameGeneration(t *testing.T) {
	t.Parallel()
	var stale atomic.Bool
	h := newHandNotifier(t, &interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			if n, ok := obj.(*v1alpha1.Notifier); ok && err == nil && stale.Load() {
				n.Generation--
			}
			return err
		},
	})
	stale.Store(true)
	h.reconcile() // the stale generation is observed: no status write below
	h.annotate("n", names.AnnotationTestDelivery, "1-aa")
	res := h.reconcile()
	require.Equal(t, statusConflictRequeue, res.RequeueAfter)
	require.Empty(t, h.recv.requests())
	require.Nil(t, h.getNotifier("n").Status.LastTest)
	stale.Store(false)
	h.reconcile()
	require.Equal(t, []string{"test-1-aa"}, h.recv.deliveryIDs())
}

// TestNotifierTestInterval: a test less than 5 s after the last is not
// sent: the pass runs again when the 5 s are up, and then sends it.
func TestNotifierTestInterval(t *testing.T) {
	t.Parallel()
	h := newHandNotifier(t, nil)
	h.r.Recheck = time.Minute
	h.annotate("n", names.AnnotationTestDelivery, "1-aa")
	h.reconcile()
	require.Equal(t, "1-aa", h.getNotifier("n").Status.LastTest.Token)

	h.clock.Advance(2 * time.Second)
	h.annotate("n", names.AnnotationTestDelivery, "2-bb")
	res := h.reconcile()
	require.Equal(t, 3*time.Second, res.RequeueAfter)
	require.Equal(t, []string{"test-1-aa"}, h.recv.deliveryIDs())
	require.Equal(t, "1-aa", h.getNotifier("n").Status.LastTest.Token)

	h.clock.Advance(3 * time.Second)
	h.reconcile()
	require.Equal(t, "2-bb", h.getNotifier("n").Status.LastTest.Token)
	require.Equal(t, []string{"test-1-aa", "test-2-bb"}, h.recv.deliveryIDs())
}

// TestNotifierNeedsSharedClient: SetupWithManager refuses a reconciler
// without the command's notify client.
func TestNotifierNeedsSharedClient(t *testing.T) {
	mgr := newTestManager(t, server.Config, "default")
	r := &NotifierReconciler{Client: mgr.GetClient(), Projects: &Projects{}}
	require.ErrorContains(t, r.SetupWithManager(mgr), "notify client")
}

// TestGatedStarterIdleNames: the delivery controller, gated on Notifiers
// as the Notifier controller is, logs a line of its own while it waits,
// not a second "notifiers are not served".
func TestGatedStarterIdleNames(t *testing.T) {
	n := &gatedStarter{name: notifierControllerName}
	d := &gatedStarter{name: notifierControllerName, controller: "the delivery controller"}
	require.Equal(t, "notifiers are not served", n.idle())
	require.Equal(t, "the delivery controller does not run", d.idle())
	require.Equal(t, "the notifier controller", n.what())
	require.Equal(t, "the delivery controller", d.what())
}

// TestNotifierTestIntervalAfterFailedWrite: a test was sent but its status
// write failed, so lastTest is not written; a new token 2 s later still
// waits for the 5 s since that send, then is sent.
func TestNotifierTestIntervalAfterFailedWrite(t *testing.T) {
	t.Parallel()
	h := newHandNotifier(t, &interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if n, ok := obj.(*v1alpha1.Notifier); ok && n.Status.LastTest != nil && n.Status.LastTest.Token == "1-aa" {
				return apierrors.NewInternalError(errors.New("etcd is away"))
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	h.r.Recheck = time.Minute
	h.annotate("n", names.AnnotationTestDelivery, "1-aa")
	h.reconcile()
	require.Equal(t, []string{"test-1-aa"}, h.recv.deliveryIDs())
	require.Nil(t, h.getNotifier("n").Status.LastTest, "the write failed")

	h.clock.Advance(2 * time.Second)
	h.annotate("n", names.AnnotationTestDelivery, "2-bb")
	res := h.reconcile()
	require.Equal(t, 3*time.Second, res.RequeueAfter)
	require.Equal(t, []string{"test-1-aa"}, h.recv.deliveryIDs(), "not sent within 5 s of the last send")

	h.clock.Advance(3 * time.Second)
	h.reconcile()
	require.Equal(t, "2-bb", h.getNotifier("n").Status.LastTest.Token)
	require.Equal(t, []string{"test-1-aa", "test-2-bb"}, h.recv.deliveryIDs())
}
