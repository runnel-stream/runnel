package operator

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/notify"
)

// Reasons of a Notifier's Ready condition besides those it shares with a
// Queue (reasonNotEnrolled, reasonNoAccess). A suspended Notifier whose
// Secret is fine is Ready.
const (
	reasonNotifierReady        = "Ready"
	reasonSecretNotFound       = "SecretNotFound"
	reasonSecretNotFromConsole = "SecretNotFromConsole"
	reasonURLKeyMissing        = "URLKeyMissing"
	reasonSigningKeyMissing    = "SigningKeyMissing"
	reasonBadURL               = "BadURL"
)

// Reasons of the Events emitted on a Notifier. DeliveryFailed is the
// delivery controller's (a Run given up on).
const (
	eventDeliveryFailed = "DeliveryFailed"
	eventTestDelivered  = "TestDelivered"
	eventTestFailed     = "TestFailed"
	notifyEventAction   = "Notify"
)

const (
	// notifierRecheck is how often a Notifier's Ready is checked again:
	// Secrets are not watched.
	notifierRecheck = time.Minute
	// notifierControllerName names the Notifier controller in logs.
	notifierControllerName = "notifier"
	notifierKind           = "Notifier"
	// notifierConcurrency is how many Notifiers are reconciled at once. A
	// test delivery holds no worker: it is sent by a goroutine of its own.
	notifierConcurrency = 4
	// testSendsPerNamespace is how many test deliveries of one namespace
	// are in flight at once.
	testSendsPerNamespace = 1
	// slotsBusyRequeue is how soon a pass that found its namespace's
	// sends all in flight runs again; it holds no worker meanwhile.
	slotsBusyRequeue = 500 * time.Millisecond
	// minTestInterval is NotifierReconciler.TestInterval when zero.
	minTestInterval = 5 * time.Second
	// maxTestToken is the longest test-delivery token served
	// (NotifierTest.Token's limit).
	maxTestToken = 64
	// maxDeliveryMessage is NotifierDelivery.Message's and
	// NotifierTest.Message's limit, in characters.
	maxDeliveryMessage = 256
	// testOnlySuffix ends every Ready message while the test-only flag
	// lifts the address rules.
	testOnlySuffix = " (any address allowed: test-only flag)"
	// notifierReadyMessage is the message of a Ready Notifier.
	notifierReadyMessage = "the Secret and its URL are acceptable"
	// noSecretAccessMessage is the NoAccess message: the console binds the
	// role in every environment namespace it makes.
	noSecretAccessMessage = "the operator may not read Secrets here (" + names.PullSecretReaderRole + " is not bound)"
)

// NotifierReconciler keeps each Notifier's Ready condition (the namespace
// enrolled, its Secret set in the console with the URL key, and the
// signing key when named, and the URL acceptable) and sends the test
// deliveries the console asks for with the test-delivery annotation. It
// sends nothing else: Runs are reported by the delivery controller. It
// puts no finalizer on a Notifier.
type NotifierReconciler struct {
	client.Client
	// Projects tells which namespaces are enrolled; SetupWithManager
	// requires it. Nil, for a reconciler driven by hand, counts every
	// namespace as ready.
	Projects *Projects
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Recorder emits Events on Notifiers; nil means the manager's.
	Recorder events.EventRecorder
	// StartCheck is how often, until the controller runs, SetupWithManager's
	// Runnable checks whether Notifiers are servable; zero means 10 s.
	StartCheck time.Duration
	// AllowAny is --notify-allow-any-address-for-tests: Ready accepts http
	// URLs and every Ready message ends with testOnlySuffix. Notify's own
	// options decide what a send may reach; they must agree.
	AllowAny bool
	// Refuse are the --notify-refuse-cidr ranges: Ready is false for a URL
	// whose host is an address in them (or in the built-in ranges).
	// Ignored with AllowAny, as by Notify.
	Refuse []netip.Prefix
	// Notify sends the test deliveries: the command's one client, shared
	// with the delivery controller; SetupWithManager requires it. A
	// reconciler driven by hand without one makes its own.
	Notify *notify.Client
	// Recheck is how often Ready is checked again; zero means
	// notifierRecheck.
	Recheck time.Duration
	// TestInterval is the least time between two test deliveries of a
	// Notifier; zero means minTestInterval (5 s).
	TestInterval time.Duration

	// apiReader reads straight from the API server (Secrets, and the
	// Notifier before a test); set by SetupWithManager, nil means the
	// embedded client.
	apiReader client.Reader
	// own is the client made by client() when Notify is nil.
	own     *notify.Client
	ownOnce sync.Once
	// sent remembers, per Notifier, the last test sent and its outcome,
	// so that a status write that fails after a send never makes a second
	// send: the next pass writes the remembered outcome. One entry per
	// Notifier, dropped when it is gone.
	sentMu sync.Mutex
	sent   map[types.NamespacedName]sentTest
	// told is, by Notifier, the try (UID and token) whose Event was
	// emitted: the pass that sent it and a later pass may both write its
	// outcome, and one Event tells of one try.
	told map[types.NamespacedName]string
	// testSlots bounds the test deliveries in flight per namespace.
	testSlots nsSlots
	// testing are the Notifiers whose test send is in flight; sends counts
	// those sends (the controller's Start waits for them). runCtx and
	// queue are the running controller's, bound at its start: a send runs
	// under runCtx and wakes its Notifier through queue. Nil when driven
	// by hand. Guarded by sentMu.
	testing map[types.NamespacedName]bool
	sends   sync.WaitGroup
	runCtx  context.Context
	queue   workqueue.TypedRateLimitingInterface[reconcile.Request]
}

// sentTest is a test try made, kept until the Notifier is gone.
type sentTest struct {
	uid   types.UID
	token string
	res   notify.Result
	at    metav1.Time
}

// SetupWithManager registers the controller with mgr. As the Schedule
// controller's, it is built and started by a leader-elected gatedStarter
// once Notifiers are servable, so that an operator whose deploy/base is
// old still becomes ready. It watches Notifiers: generation and
// annotation changes (the test-delivery mark). Secrets are not watched
// (the operator may not list or watch them): Ready is checked again every
// Recheck.
func (r *NotifierReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Projects == nil {
		return errors.New("operator: the Notifier controller needs Projects")
	}
	if r.StartCheck < 0 {
		return fmt.Errorf("operator: notifier start check interval %s is negative", r.StartCheck)
	}
	if r.Recheck < 0 {
		return fmt.Errorf("operator: notifier recheck interval %s is negative", r.Recheck)
	}
	r.apiReader = mgr.GetAPIReader()
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder(names.OperatorName)
	}
	if r.Notify == nil {
		return errors.New("operator: the Notifier controller needs the shared notify client")
	}
	return mgr.Add(r.starter(mgr))
}

// starter is the gatedStarter of the controller.
func (r *NotifierReconciler) starter(mgr ctrl.Manager) *gatedStarter {
	return &gatedStarter{
		mgr:   mgr,
		name:  notifierControllerName,
		list:  func() client.ObjectList { return &v1alpha1.NotifierList{} },
		obj:   &v1alpha1.Notifier{},
		build: r.newController,
		every: r.StartCheck,
	}
}

// newController builds the controller, not registered with mgr. Panics
// in a pass are recovered (RecoverPanic set here, whatever the manager's
// default), so a delivery can never stop the operator.
func (r *NotifierReconciler) newController(mgr ctrl.Manager) (controller.Controller, error) {
	skip, recoverPanic := true, true
	opts := controller.Options{Reconciler: r, MaxConcurrentReconciles: notifierConcurrency,
		SkipNameValidation: &skip, RecoverPanic: &recoverPanic}
	opts.DefaultFromConfig(mgr.GetControllerOptions())
	logger := mgr.GetLogger().WithValues("controller", notifierControllerName, "controllerGroup", v1alpha1.GroupVersion.Group, "controllerKind", notifierKind)
	opts.LogConstructor = func(req *reconcile.Request) logr.Logger {
		if req == nil {
			return logger
		}
		return logger.WithValues(notifierKind, req.String(), "namespace", req.Namespace, "name", req.Name)
	}
	c, err := controller.NewUnmanaged(notifierControllerName, opts)
	if err != nil {
		return nil, err
	}
	src := source.Kind[client.Object](mgr.GetCache(), &v1alpha1.Notifier{}, &handler.EnqueueRequestForObject{},
		predicate.Or(predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))
	if err := c.Watch(src); err != nil {
		return nil, err
	}
	bind := source.Func(func(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		r.sentMu.Lock()
		defer r.sentMu.Unlock()
		r.runCtx, r.queue = ctx, q
		return nil
	})
	if err := c.Watch(bind); err != nil {
		return nil, err
	}
	return &sendingController{Controller: c, sends: &r.sends}, nil
}

// notifyTarget is what a send needs, read from the Secret at send time and
// dropped after: never logged, never stored.
type notifyTarget struct {
	url        string
	signingKey []byte
	host       string
}

// target reads n's Secret through reader (uncached: the operator may only
// get Secrets) and checks it. A Notifier that cannot deliver has a
// readyState with ConditionFalse; its message never holds the URL. err is
// a failure to read that is worth a retry. It does not look at the
// namespace's enrolment nor add testOnlySuffix. Shared with the delivery
// controller.
func target(ctx context.Context, reader client.Reader, n *v1alpha1.Notifier, allowAny bool) (notifyTarget, readyState, error) {
	ref := n.Spec.SecretRef
	if errs := validation.IsDNS1123Subdomain(ref.Name); len(errs) > 0 {
		return notifyTarget{}, notReady(reasonSecretNotFound, "Secret %q cannot exist: its name is not a valid Secret name (%s)",
			ref.Name, strings.Join(errs, "; ")), nil
	}
	var s corev1.Secret
	switch err := reader.Get(ctx, types.NamespacedName{Namespace: n.Namespace, Name: ref.Name}, &s); {
	case apierrors.IsNotFound(err):
		return notifyTarget{}, notReady(reasonSecretNotFound, "Secret %s not found in this environment; set it in the console", ref.Name), nil
	case apierrors.IsForbidden(err):
		return notifyTarget{}, notReady(reasonNoAccess, "%s", noSecretAccessMessage), nil
	case err != nil:
		return notifyTarget{}, readyState{}, fmt.Errorf("reading Secret %s/%s: %w", n.Namespace, ref.Name, err)
	}
	if s.Labels[names.LabelManagedBy] != names.ConsoleName {
		return notifyTarget{}, notReady(reasonSecretNotFromConsole, "Secret %s was not set in the console", ref.Name), nil
	}
	if s.Type != "" && s.Type != corev1.SecretTypeOpaque {
		return notifyTarget{}, notReady(reasonSecretNotFromConsole, "Secret %s was not set in the console (its type is %s, not Opaque)",
			ref.Name, s.Type), nil
	}
	urlKey := ref.URLKey
	if urlKey == "" {
		urlKey = "url"
	}
	raw, ok := s.Data[urlKey]
	if !ok {
		return notifyTarget{}, notReady(reasonURLKeyMissing, "Secret %s has no key %s", ref.Name, urlKey), nil
	}
	var key []byte
	if ref.SigningKey != "" {
		if key, ok = s.Data[ref.SigningKey]; !ok {
			return notifyTarget{}, notReady(reasonSigningKeyMissing, "Secret %s has no key %s", ref.Name, ref.SigningKey), nil
		}
	}
	u, err := notify.CheckURL(string(raw), allowAny)
	if err != nil {
		msg := "the URL is not acceptable"
		var ue *notify.URLError
		if errors.As(err, &ue) {
			msg = ue.Msg
		}
		return notifyTarget{}, notReady(reasonBadURL, "the URL in Secret %s key %s: %s", ref.Name, urlKey, msg), nil
	}
	return notifyTarget{url: u.String(), signingKey: key, host: u.Hostname()},
		readyState{status: metav1.ConditionTrue, reason: reasonNotifierReady, msg: notifierReadyMessage}, nil
}

// sendOnce builds the body and headers of p in format f and makes one try
// with c. Its Result's message names the host at most. Shared with the
// delivery controller.
func sendOnce(ctx context.Context, c *notify.Client, t notifyTarget, f notify.Format, p notify.Payload, deliveryID string) notify.Result {
	body, err := notify.Body(f, p)
	if err != nil {
		return notify.Result{Outcome: notify.GiveUp, Message: t.host + ": the body cannot be made"}
	}
	return c.Send(ctx, t.url, notify.Headers(p.Event, deliveryID, t.signingKey, body), body)
}

// validTestToken: 1 to 64 of [A-Za-z0-9-], as the console makes them.
// The console's rights limit who may set the annotation, not its value:
// any other value is ignored.
func validTestToken(s string) bool {
	if s == "" || len(s) > maxTestToken {
		return false
	}
	for _, c := range []byte(s) {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-':
		default:
			return false
		}
	}
	return true
}

// Reconcile is one pass over a Notifier:
//  1. a Notifier that is gone: nothing;
//  2. its readiness: the namespace enrolled (syncing: again in 1 s), then
//     its Secret (target);
//  3. the Ready condition written when it changed, with the optimistic
//     lock;
//  4. a test-delivery token that is valid and not yet answered: the
//     Notifier read again, uncached, so a test answered by a pass whose
//     write the cache has not seen yet is not sent twice; then one try
//     (none when not Ready: the answer is the Ready message), and one
//     status write of lastTest and lastDelivery, retried on conflict on a
//     fresh read so that a try is never repeated for a conflict; the
//     Event after the write.
//
// It requeues every Recheck: Secrets are not watched.
func (r *NotifierReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// Step 1.
	var n v1alpha1.Notifier
	if err := r.Get(ctx, req.NamespacedName, &n); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Step 2.
	ready, t, err := r.readiness(ctx, &n)
	if err != nil {
		return ctrl.Result{}, err
	}
	if ready.reason == "" { // the namespace's cache is syncing
		return ctrl.Result{RequeueAfter: syncingRequeue}, nil
	}

	// Step 3. checked is the generation whose spec readiness checked: the
	// write below replaces n with what is stored, maybe newer.
	checked := n.Generation
	orig := n.DeepCopy()
	r.setCondition(&n, ready)
	n.Status.ObservedGeneration = n.Generation
	if !equality.Semantic.DeepEqual(orig.Status, n.Status) {
		if err := r.Status().Update(ctx, &n); err != nil {
			return r.statusFailed(ctx, client.IgnoreNotFound(err))
		}
	}

	// Step 4.
	token, marked := n.Annotations[names.AnnotationTestDelivery]
	switch {
	case !marked:
	case !validTestToken(token):
		log.FromContext(ctx).V(1).Info("test-delivery mark ignored: not 1 to 64 of [A-Za-z0-9-]")
	case n.Status.LastTest == nil || n.Status.LastTest.Token != token:
		wait, err := r.test(ctx, &n, checked, token, ready, t)
		if err != nil {
			return ctrl.Result{}, err
		}
		if wait > 0 {
			return ctrl.Result{RequeueAfter: min(wait, r.recheck())}, nil
		}
	}
	return ctrl.Result{RequeueAfter: r.recheck()}, nil
}

// readiness decides whether n can deliver. An empty reason: the
// namespace's cache is syncing.
func (r *NotifierReconciler) readiness(ctx context.Context, n *v1alpha1.Notifier) (readyState, notifyTarget, error) {
	switch r.projectState(n.Namespace) {
	case ProjectReady:
	case ProjectSyncing:
		return readyState{}, notifyTarget{}, nil
	case ProjectNoAccess:
		return notReady(reasonNotEnrolled, "%s", noAccessMessage(r.Projects, n.Namespace)), notifyTarget{}, nil
	default:
		return notReady(reasonNotEnrolled, "namespace %q is not enrolled: label it %s=%s and apply deploy/project"+consoleHint,
			n.Namespace, names.LabelEnvironment, names.EnvironmentEnabled), notifyTarget{}, nil
	}
	t, ready, err := target(ctx, r.reader(), n, r.AllowAny)
	if err != nil || ready.status != metav1.ConditionTrue {
		return ready, t, err
	}
	if why := r.unreachable(t.host); why != "" {
		urlKey := n.Spec.SecretRef.URLKey
		if urlKey == "" {
			urlKey = "url"
		}
		return notReady(reasonBadURL, "the URL in Secret %s key %s: %s", n.Spec.SecretRef.Name, urlKey, why), notifyTarget{}, nil
	}
	return ready, t, nil
}

// unreachable says why host can never be reached by a delivery, "" when
// it may be: localhost and names under .localhost, and an address
// literal that is not public or is in Refuse. No DNS lookup: a name is
// checked at each connect. Nothing is refused with AllowAny.
func (r *NotifierReconciler) unreachable(host string) string {
	if r.AllowAny {
		return ""
	}
	h := strings.TrimSuffix(strings.ToLower(host), ".")
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return "host " + host + " is not public"
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if notify.CheckAddr(ip, r.Refuse...) != nil {
			return "address " + ip.String() + " is not public"
		}
	}
	return ""
}

// test answers the test-delivery token of n. n is read again from the
// API server; nothing is done if it is gone, another, has the token
// answered already, or has another generation than checked, the one whose
// Secret and readiness were checked (then again soon). A try already made
// for the token (its write failed) is not made again: its outcome is
// written. Otherwise, while the last test (lastTest, or a try remembered
// whose write failed) is less than TestInterval old, nothing is sent
// until then. Then, when ready and a slot of the namespace's
// testSendsPerNamespace is free (none free: again in slotsBusyRequeue),
// one try is started in a goroutine of its own (startTest): the worker
// does not wait for it, and a pass while it is in flight does nothing.
// Not ready, the answer is the Ready message, written at once. A write
// that fails is logged and written at a later pass, never by sending
// again. wait > 0: run again after wait.
func (r *NotifierReconciler) test(ctx context.Context, cached *v1alpha1.Notifier, checked int64, token string, ready readyState, t notifyTarget) (time.Duration, error) {
	key := client.ObjectKeyFromObject(cached)
	var n v1alpha1.Notifier
	switch err := r.reader().Get(ctx, key, &n); {
	case apierrors.IsNotFound(err):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("reading notifier %s/%s: %w", cached.Namespace, cached.Name, err)
	}
	if n.UID != cached.UID || (n.Status.LastTest != nil && n.Status.LastTest.Token == token) {
		return 0, nil
	}
	if n.Generation != checked {
		return statusConflictRequeue, nil
	}
	sent, ok := r.remembered(key, n.UID, token)
	if !ok && r.inTest(key) {
		return 0, nil // its goroutine writes the answer and wakes the Notifier
	}
	if !ok {
		// The last test is the later of lastTest and the try remembered
		// for another token whose write failed.
		now := r.now()
		var last time.Time
		if lt := n.Status.LastTest; lt != nil {
			last = lt.Time.Time
		}
		if s, ok := r.lastSent(key, n.UID); ok && s.at.After(last) {
			last = s.at.Time
		}
		if !last.IsZero() {
			if wait := last.Add(r.testInterval()).Sub(now); wait > 0 {
				return wait, nil
			}
		}
		if ready.status == metav1.ConditionTrue {
			if r.testSlots.acquire(n.Namespace, 1, testSendsPerNamespace) == 0 {
				return slotsBusyRequeue, nil
			}
			r.startTest(ctx, &n, token, t, now)
			return 0, nil
		}
		sent = sentTest{uid: n.UID, token: token, res: notify.Result{Outcome: notify.GiveUp, Message: r.message(ready)}, at: metav1.NewTime(now)}
		r.remember(key, sent)
	}
	return r.answer(ctx, &n, sent), nil
}

// startTest sends the test token of n in a goroutine of its own, which
// holds the namespace's test slot (taken by the caller): it remembers the
// outcome, writes it on a fresh read of the Notifier (answer), frees the
// slot and the in-flight mark on every path, and wakes the Notifier. It
// runs under the controller's context and Start waits for it.
func (r *NotifierReconciler) startTest(ctx context.Context, n *v1alpha1.Notifier, token string, t notifyTarget, at time.Time) {
	key := client.ObjectKeyFromObject(n)
	logger := log.FromContext(ctx)
	project, env := r.projectOf(ctx, n.Namespace)
	p := notify.TestPayload(project, env, n.Name)
	format, uid := notify.Format(n.Spec.Format), n.UID
	r.sentMu.Lock()
	if r.testing == nil {
		r.testing = map[types.NamespacedName]bool{}
	}
	r.testing[key] = true
	sendCtx, q := r.runCtx, r.queue
	r.sentMu.Unlock()
	if sendCtx == nil { // driven by hand
		sendCtx = context.WithoutCancel(ctx)
	}
	sendCtx = log.IntoContext(sendCtx, logger)
	r.sends.Add(1)
	go func() {
		defer r.sends.Done()
		defer func() {
			if p := recover(); p != nil {
				logger.Error(fmt.Errorf("%v", p), "test delivery panicked")
			}
			r.testSlots.release(key.Namespace, 1)
			r.sentMu.Lock()
			delete(r.testing, key)
			r.sentMu.Unlock()
			if q != nil {
				q.Add(reconcile.Request{NamespacedName: key})
			}
		}()
		res := sendOnce(sendCtx, r.client(), t, format, p, notify.TestDeliveryID(token))
		logger.Info("test delivery", "delivered", res.Outcome == notify.Delivered, "httpStatus", res.HTTPStatus)
		sent := sentTest{uid: uid, token: token, res: res, at: metav1.NewTime(at)}
		r.remember(key, sent)
		var fresh v1alpha1.Notifier
		switch err := r.reader().Get(sendCtx, key, &fresh); {
		case apierrors.IsNotFound(err) || (err == nil && fresh.UID != uid):
			r.forget(key)
		case err != nil:
			logger.Error(err, "reading the notifier after a test delivery: its outcome is written later, not sent again")
		case fresh.Status.LastTest == nil || fresh.Status.LastTest.Token != token:
			r.answer(sendCtx, &fresh, sent)
		}
	}()
}

// inTest says whether a test send of the Notifier key is in flight.
func (r *NotifierReconciler) inTest(key types.NamespacedName) bool {
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	return r.testing[key]
}

// answer writes sent as n's lastTest and lastDelivery, first on n, then
// on a fresh read after each conflict, and emits the Event after the
// write. A write that fails is logged: a later pass writes the
// remembered outcome (wait: the recheck).
func (r *NotifierReconciler) answer(ctx context.Context, n *v1alpha1.Notifier, sent sentTest) time.Duration {
	key := client.ObjectKeyFromObject(n)
	logger := log.FromContext(ctx)
	token := sent.token
	res := sent.res
	delivered := res.Outcome == notify.Delivered
	msg := notify.Cut(res.Message, maxDeliveryMessage)
	lastTest := &v1alpha1.NotifierTest{Token: token, Time: sent.at, Delivered: delivered, HTTPStatus: int32(res.HTTPStatus), Message: msg}
	lastDelivery := &v1alpha1.NotifierDelivery{Time: sent.at, Event: string(notify.EventTest), Delivered: delivered,
		HTTPStatus: int32(res.HTTPStatus), Message: msg}
	first, gone := true, false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if !first {
			if err := r.reader().Get(ctx, key, n); err != nil {
				return err
			}
			if n.UID != sent.uid {
				gone = true
				return nil
			}
		}
		first = false
		n.Status.LastTest, n.Status.LastDelivery = lastTest, lastDelivery
		return r.Status().Update(ctx, n)
	})
	switch {
	case apierrors.IsNotFound(err) || (err == nil && gone):
		r.forget(key)
		return 0
	case err != nil:
		logger.Error(err, "writing the outcome of a test delivery: it is written again later, not sent again")
		return r.recheck()
	}
	if !r.tellOnce(key, sent) {
		return 0
	}
	if delivered {
		r.Recorder.Eventf(n, nil, corev1.EventTypeNormal, eventTestDelivered, notifyEventAction, "test delivered: %s", msg)
	} else {
		r.Recorder.Eventf(n, nil, corev1.EventTypeWarning, eventTestFailed, notifyEventAction, "test not delivered: %s", msg)
	}
	return 0
}

// remembered is the try made for token on the Notifier key of uid, if
// any.
func (r *NotifierReconciler) remembered(key types.NamespacedName, uid types.UID, token string) (sentTest, bool) {
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	s, ok := r.sent[key]
	if !ok || s.uid != uid || s.token != token {
		return sentTest{}, false
	}
	return s, true
}

// lastSent is the last try made for the Notifier key of uid, whatever its
// token.
func (r *NotifierReconciler) lastSent(key types.NamespacedName, uid types.UID) (sentTest, bool) {
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	s, ok := r.sent[key]
	if !ok || s.uid != uid {
		return sentTest{}, false
	}
	return s, true
}

func (r *NotifierReconciler) remember(key types.NamespacedName, s sentTest) {
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	if r.sent == nil {
		r.sent = map[types.NamespacedName]sentTest{}
	}
	r.sent[key] = s
}

// tellOnce says whether the Event of the try s is still to be emitted,
// and records that it now is.
func (r *NotifierReconciler) tellOnce(key types.NamespacedName, s sentTest) bool {
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	id := string(s.uid) + "/" + s.token
	if r.told[key] == id {
		return false
	}
	if r.told == nil {
		r.told = map[types.NamespacedName]string{}
	}
	r.told[key] = id
	return true
}

func (r *NotifierReconciler) forget(key types.NamespacedName) {
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	delete(r.sent, key)
	delete(r.told, key)
}

func (r *NotifierReconciler) testInterval() time.Duration {
	if r.TestInterval > 0 {
		return r.TestInterval
	}
	return minTestInterval
}

// projectOf is the project and environment that own namespace.
func (r *NotifierReconciler) projectOf(ctx context.Context, namespace string) (string, string) {
	return namespaceOwner(ctx, r.Client, namespace)
}

// namespaceOwner is the project and environment that own namespace, from
// its labels; empty for a namespace made by hand or not readable. Shared
// with the delivery controller.
func namespaceOwner(ctx context.Context, reader client.Reader, namespace string) (string, string) {
	var ns corev1.Namespace
	if err := reader.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return "", ""
	}
	return ns.Labels[names.LabelOwnerProject], ns.Labels[names.LabelOwnerEnvironment]
}

// message is ready's message as the condition holds it: with
// testOnlySuffix while the test-only flag is set.
func (r *NotifierReconciler) message(ready readyState) string {
	if r.AllowAny {
		return ready.msg + testOnlySuffix
	}
	return ready.msg
}

// setCondition sets n's Ready condition to ready.
func (r *NotifierReconciler) setCondition(n *v1alpha1.Notifier, ready readyState) {
	meta.SetStatusCondition(&n.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionReady, Status: ready.status, Reason: ready.reason, Message: conditionMessage(r.message(ready)),
		ObservedGeneration: n.Generation, LastTransitionTime: metav1.NewTime(r.now()),
	})
}

// statusFailed is the result of a pass whose status write returned err: a
// conflict is a quiet requeue; any other error is returned.
func (r *NotifierReconciler) statusFailed(ctx context.Context, err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		log.FromContext(ctx).V(1).Info("status write conflicted: trying again")
		return ctrl.Result{RequeueAfter: statusConflictRequeue}, nil
	}
	return ctrl.Result{}, err
}

// client is Notify, or for a reconciler driven by hand without one, a
// client of its own made once.
func (r *NotifierReconciler) client() *notify.Client {
	if r.Notify != nil {
		return r.Notify
	}
	r.ownOnce.Do(func() { r.own = notify.NewClient(notify.Options{AllowAnyAddress: r.AllowAny}) })
	return r.own
}

func (r *NotifierReconciler) recheck() time.Duration {
	if r.Recheck > 0 {
		return r.Recheck
	}
	return notifierRecheck
}

func (r *NotifierReconciler) projectState(namespace string) ProjectState {
	if r.Projects == nil {
		return ProjectReady
	}
	return r.Projects.State(namespace)
}

func (r *NotifierReconciler) reader() client.Reader {
	if r.apiReader != nil {
		return r.apiReader
	}
	return r.Client
}

func (r *NotifierReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
