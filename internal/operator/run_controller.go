package operator

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/imagemirror"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/registry"
)

// Config is what the Run controller needs besides the API client.
type Config struct {
	// ShimImage is the image of the shim's init container;
	// CoordinatorAddr is the coordinator's address as node pods reach it.
	ShimImage, CoordinatorAddr string
	// ImageMirrors are the operator's --image-mirror list: the images of
	// node containers under a mirror's From are pulled from its To.
	ImageMirrors imagemirror.Mirrors
	Coord        coordapi.Client
	Images       registry.Resolver
	// RegistryAllowHosts is the operator's --registry-allow-host list
	// (registry.HostAllowed; empty allows any host). Images obey it in
	// Images; a rill node's registry is checked against it at start.
	RegistryAllowHosts []string
	// BackoffMin and BackoffMax bound the restart backoff of a node and
	// the retry backoff of a run waiting for something (default 1 s, 2 min).
	BackoffMin, BackoffMax time.Duration
	// ProgressSettle is how long to wait for the coordinator to settle a
	// failed attempt's progress (default 30 s).
	ProgressSettle time.Duration
	// ProgressTimeout bounds each read of a run's progress for status
	// (default 2 s), well below the client's own timeout: a coordinator
	// that does not answer must not hold a reconcile worker for numbers
	// nothing waits for. The read a failure is counted with is bounded by
	// the client's own timeout only.
	ProgressTimeout time.Duration
	// ResolveTimeout bounds each image lookup of the start sequence
	// (default 30 s): a registry that accepts the connection and never
	// answers must not hold a reconcile worker. Expiry is transient: the Run
	// stays Pending and is retried with backoff.
	ResolveTimeout time.Duration
	// PullDeadline is how long a node's image may keep failing to pull,
	// from its first failed pull, before the run fails (default 5 min).
	PullDeadline time.Duration
	// KeepFinishedPods is how many finished pods are kept per node
	// (default 3).
	KeepFinishedPods int
	// DeniedNamespaces are namespaces where Runs are refused: a Run there
	// fails at start, before anything is read or created. A node pod runs
	// with the service account and secrets its pipeline names, so a Run in
	// the platform's own namespace could use the platform's credentials.
	DeniedNamespaces []string
	// PKI is the operator's certificate authority: node pods get its CA
	// bundle and verify the coordinator with it, and a run starts only once
	// the bundle is published in its namespace. Nil: plaintext.
	PKI *PKI
	// ScaleDownDelay is how long the desired replicas of a parallel node
	// must stay lower before they drop; zero drops them at once. The
	// operator's flag defaults it to DefaultScaleDownDelay.
	ScaleDownDelay time.Duration
	// RedirectAllow is the shim's EnvRedirectAllow in every node pod.
	RedirectAllow string
	// BrokerAddr is the credential broker's address as node pods reach it
	// (the shim's EnvBrokerAddr in the pods of nodes with credentials);
	// empty means DefaultBrokerAddr.
	BrokerAddr string
	// KeepEndedRuns is how long after its end a plain Run (not a Queue's)
	// is deleted, once its final record is stored in the run history; zero
	// never deletes one. The operator's flag defaults it to
	// DefaultKeepEndedRuns.
	KeepEndedRuns time.Duration
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Tracer emits the spans of runs and node attempts (trace.go); nil
	// emits none. It is a tracer of telemetry.Setup, whose provider takes
	// the span ids tracing.Emit gives.
	Tracer trace.Tracer
	// Metrics records the operator's metrics (metrics.go); nil records
	// none. The calls of the coordinator are recorded by Coord itself
	// (coordapi.WithObserver with Metrics.ObserveCoordinator).
	Metrics *Metrics
}

// brokerAddr is BrokerAddr, else DefaultBrokerAddr.
func (c Config) brokerAddr() string {
	if c.BrokerAddr == "" {
		return DefaultBrokerAddr
	}
	return c.BrokerAddr
}

// RunReconciler drives Runs: it starts them (run_start.go) and supervises
// their node pods.
type RunReconciler struct {
	client.Client
	Cfg Config
	// Recorder emits Events on Runs; nil means the manager's. Set it before
	// SetupWithManager to replace it.
	Recorder events.EventRecorder
	// Projects tells which namespaces are enrolled and serves their node
	// pods; SetupWithManager requires it. Nil, for a reconciler driven by
	// hand, counts every namespace as ready and reads pods through the
	// client.
	Projects *Projects

	// apiReader reads straight from the API server. Pipelines, Secrets,
	// ConfigMaps, NodeClasses, Credentials and the run's Namespace (for its
	// class annotation and project) are read through it: a Pipeline created together with its
	// Run may not be in a cache yet, and caching every Secret and ConfigMap
	// of the cluster is not wanted. Set by SetupWithManager; nil means the
	// embedded client.
	apiReader client.Reader
	// running counts the Running runs; set by SetupWithManager, nil counts
	// none.
	running *runningCounter
	// countEvery is how often running recounts; zero is countEvery.
	countEvery time.Duration
	// progressReads rations the progress reads of Running runs.
	progressReads progressMemo
	// scaleUpReads rations the reads of waiting pods' Events (scaleup.go).
	scaleUpReads scaleUpMemo
	// progressBlocked is the breaker shared by all runs: until this time
	// (Unix nanoseconds), after a failed read, no progress is read.
	// finalReadBlocked is the same for final reads.
	progressBlocked, finalReadBlocked atomic.Int64
	// jitter returns a random duration in [0, max); nil means math/rand.
	jitter func(max time.Duration) time.Duration
	// traces is the memory of the spans emitted (trace.go).
	traces runTraces
	// history is the memory of the run records sent (history.go).
	history historyMemo
}

// SetupWithManager registers the reconciler with mgr, reconciling up to
// concurrency Runs at once. It first fills the zero fields of Cfg with the
// defaults and refuses a non-positive BackoffMin. A failed reconcile is
// retried with exponential backoff from BackoffMin to BackoffMax, under an
// overall bucket limit across all Runs.
func (r *RunReconciler) SetupWithManager(mgr ctrl.Manager, concurrency int) error {
	if r.Projects == nil {
		return errors.New("operator: the Run controller needs Projects")
	}
	cfg, err := r.Cfg.withDefaults()
	if err != nil {
		return err
	}
	r.Cfg = cfg
	r.apiReader = mgr.GetAPIReader()
	r.running = &runningCounter{reader: mgr.GetClient(), metrics: r.Cfg.Metrics, every: r.countEvery}
	if err := mgr.Add(r.running); err != nil {
		return err
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder(names.OperatorName)
	}
	limiter := workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](r.Cfg.BackoffMin, r.Cfg.BackoffMax),
		&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(queueQPS), queueBurst)},
	)
	// Pod events come from the namespace caches of Projects, as do the
	// Runs of a namespace whose enrolment changed.
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.Run{}).
		WatchesRawSource(source.Channel(r.Projects.Events(), &handler.EnqueueRequestForObject{})).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: concurrency,
			RateLimiter:             limiter,
		}).
		Complete(r)
}

// Reconcile handles one Run: it starts it (run_start.go), supervises its
// node pods while it is Running, and winds it down once it is terminal;
// then it queues the run's record for the history when one is due
// (history.go), and deletes a plain Run --keep-ended-runs after its end.
// The record is built from the run as Reconcile read it, which was stored,
// never from what the pass changed in memory: the pass's writes come back
// as watch events, and their record with them. While the last numbers of a
// terminal run are not in the run as read, its final record is held
// (holdFinal). The first pass puts the history finalizer on the Run (ensureMeta). Of a Run being deleted only
// the finalizer is handled (finalizeRun): owner references remove its
// pods and ConfigMap.
func (r *RunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var run v1alpha1.Run
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		if apierrors.IsNotFound(err) {
			r.progressReads.forget(req.NamespacedName)
			r.scaleUpReads.forget(req.NamespacedName)
			r.traces.forget(req.NamespacedName)
			r.history.forget(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if run.DeletionTimestamp != nil {
		r.progressReads.forget(req.NamespacedName)
		r.scaleUpReads.forget(req.NamespacedName)
		r.traces.forget(req.NamespacedName)
		return r.finalizeRun(ctx, &run)
	}
	if err := r.ensureMeta(ctx, &run); err != nil {
		return ctrl.Result{}, err
	}
	stored := run.DeepCopy()
	res, last, err := r.pass(ctx, &run)
	switch {
	case !r.holdFinal(ctx, stored, last):
		res = r.historyPass(ctx, stored, res)
	case res.RequeueAfter > 0:
	case last == numbersSyncing:
		res.RequeueAfter = syncingHoldPoll
	default:
		res.RequeueAfter = windDownAfter
	}
	if err != nil {
		// Requeued with backoff; a wake-up beside an error is ignored.
		return ctrl.Result{}, err
	}
	return r.cleanUpEnded(ctx, stored, res)
}

// lastNumbers says whether the run a pass read holds its last numbers.
type lastNumbers int

const (
	// numbersHeld: it does, or nothing is to be waited for.
	numbersHeld lastNumbers = iota
	// numbersUnsettled: the final read of the terminal run is not settled
	// yet, and a later pass will try.
	numbersUnsettled
	// numbersSyncing: the same, for a namespace whose pod cache is syncing.
	numbersSyncing
	// numbersBehind: they are settled, but the run read is, or may be,
	// older than the stored one that has them.
	numbersBehind
)

// pass is the work of Reconcile on a Run not being deleted.
func (r *RunReconciler) pass(ctx context.Context, run *v1alpha1.Run) (res ctrl.Result, last lastNumbers, err error) {
	switch run.Status.Phase {
	case "", v1alpha1.RunPending:
		res, err = r.start(ctx, run)
		return res, numbersHeld, err
	case v1alpha1.RunRunning:
		res, err = r.superviseEnrolled(ctx, run)
		return res, numbersHeld, err
	}
	if !terminal(run.Status.Phase) {
		return ctrl.Result{}, numbersHeld, nil
	}
	r.scaleUpReads.forget(client.ObjectKeyFromObject(run))
	if state := r.projectState(run.Namespace); state != ProjectReady {
		// Its pods cannot be read; the change of the namespace's state
		// brings the run back. Syncing, as at every start of the operator,
		// lasts moments; the other states may last for ever.
		if state == ProjectSyncing && !run.Status.CoordinatorReleased {
			last = numbersSyncing
		}
		return ctrl.Result{}, last, nil
	}
	if run.Status.CoordinatorReleased {
		r.progressReads.forget(client.ObjectKeyFromObject(run))
		// The common case of a finished run: nothing left to do by the
		// cache, so no uncached read at all.
		pods, err := r.runPods(ctx, run)
		if err != nil {
			return ctrl.Result{}, numbersHeld, err
		}
		r.traceRun(run, pods)
		if len(wrapUp(pods, limitsOf(r.Cfg))) == 0 {
			return ctrl.Result{}, numbersHeld, nil
		}
	}
	res, last, err = r.windDown(ctx, run)
	return res, last, r.settled(run.Namespace, err)
}

// superviseEnrolled supervises a Running run whose namespace is
// ProjectReady. In a namespace that is no longer enrolled the run is left
// alone, its message saying so, and no Event is emitted: the operator has
// no rights there. A namespace whose cache is syncing is waited for. The
// change of the namespace's state brings the run back.
func (r *RunReconciler) superviseEnrolled(ctx context.Context, run *v1alpha1.Run) (ctrl.Result, error) {
	unsupervised := fmt.Sprintf("namespace %q is no longer enrolled; node pods are not supervised", run.Namespace)
	switch r.projectState(run.Namespace) {
	case ProjectReady:
	case ProjectSyncing:
		return ctrl.Result{}, nil
	default:
		if run.Status.Message == unsupervised {
			return ctrl.Result{}, nil
		}
		run.Status.Message = unsupervised
		return ctrl.Result{}, r.Status().Update(ctx, run)
	}
	if run.Status.Message == unsupervised {
		run.Status.Message = ""
		if err := r.Status().Update(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
	}
	res, err := r.supervise(ctx, run)
	return res, r.settled(run.Namespace, err)
}

// refused tells Projects of the answer err to a request on a pod or a
// ConfigMap in namespace (see Projects.Refused).
func (r *RunReconciler) refused(namespace string, err error) {
	if r.Projects != nil {
		r.Projects.Refused(namespace, err)
	}
}

// settled is err, or nil once namespace is no longer ProjectReady: the
// change of its state brings the run back, so no retry is wanted.
func (r *RunReconciler) settled(namespace string, err error) error {
	if err != nil && r.projectState(namespace) != ProjectReady {
		return nil
	}
	return err
}

// projectState is the enrolment of namespace; without Projects every
// namespace is ready.
func (r *RunReconciler) projectState(namespace string) ProjectState {
	if r.Projects == nil {
		return ProjectReady
	}
	return r.Projects.State(namespace)
}

// pods reads node pods: from the namespace caches of Projects, or through
// the client without Projects.
func (r *RunReconciler) pods() client.Reader {
	if r.Projects == nil {
		return r.Client
	}
	return r.Projects.Pods()
}

// supervise is one pass over a Running run (see supervisePass). A pass
// that went through then emits the spans its status allows, from the pods
// it read.
func (r *RunReconciler) supervise(ctx context.Context, run *v1alpha1.Run) (ctrl.Result, error) {
	lim := limitsOf(r.Cfg)
	lim.progressInterval = ProgressInterval(r.running.Load())
	w := &apiWorld{r: r, run: run}
	res, err := supervisePass(ctx, w, run, r.now, lim)
	if err == nil {
		r.traceRun(run, w.pods)
	}
	return res, err
}

// windDown is a pass over a terminal run (see windDownPass); then the spans
// of the run as the pass read it. last is about run, as Reconcile read it.
func (r *RunReconciler) windDown(ctx context.Context, run *v1alpha1.Run) (res ctrl.Result, last lastNumbers, err error) {
	lim := limitsOf(r.Cfg)
	lim.progressInterval = ProgressInterval(r.running.Load())
	w := &apiWorld{r: r, run: run}
	res, err = windDownPass(ctx, w, r.now, lim)
	if w.fresh != nil && w.fresh.DeletionTimestamp == nil {
		r.traceRun(w.fresh, w.pods)
	}
	switch {
	case run.Status.CoordinatorReleased:
		// Released only once they were stored.
	case !w.finalProgressDone() && (w.fresh == nil || !w.fresh.Status.CoordinatorReleased):
		last = numbersUnsettled
	case w.fresh == nil, w.fresh.ResourceVersion != run.ResourceVersion, apierrors.IsConflict(err):
		last = numbersBehind
	}
	return res, last, err
}

// runPods lists the pods controlled by the run, by node ID. Pods without a
// node or a valid attempt label are not the run's node pods and are left
// out.
func (r *RunReconciler) runPods(ctx context.Context, run *v1alpha1.Run) (map[string][]attemptPod, error) {
	var list corev1.PodList
	if err := r.pods().List(ctx, &list, client.InNamespace(run.Namespace),
		client.MatchingLabels{names.LabelRunUID: string(run.UID)}); err != nil {
		return nil, err
	}
	out := map[string][]attemptPod{}
	for i := range list.Items {
		addRunPod(out, run, &list.Items[i])
	}
	return out, nil
}

// addRunPod adds pod to pods if the run controls it and it is a node pod.
func addRunPod(pods map[string][]attemptPod, run *v1alpha1.Run, pod *corev1.Pod) {
	if !controlledBy(pod, run) {
		return
	}
	node := pod.Labels[names.LabelNode]
	attempt, err := strconv.Atoi(pod.Labels[names.LabelAttempt])
	if node == "" || err != nil || attempt < 1 {
		return
	}
	pods[node] = append(pods[node], attemptPod{attempt: attempt, pod: pod})
}

// apiWorld serves a supervision pass from the API server.
type apiWorld struct {
	r   *RunReconciler
	run *v1alpha1.Run
	// pods is what listPods returned last, which a supervision pass adds
	// the pods it read one by one to; fresh is what freshRun read last.
	// The spans of the pass are emitted from them.
	pods  map[string][]attemptPod
	fresh *v1alpha1.Run
}

func (w *apiWorld) listPods(ctx context.Context) (map[string][]attemptPod, error) {
	pods, err := w.r.runPods(ctx, w.run)
	w.pods = pods
	return pods, err
}

func (w *apiWorld) getPod(ctx context.Context, node string, attempt int) (*corev1.Pod, error) {
	var pod corev1.Pod
	err := w.r.reader().Get(ctx, types.NamespacedName{Namespace: w.run.Namespace, Name: PodName(w.run, node, attempt)}, &pod)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		w.r.refused(w.run.Namespace, err)
		return nil, err
	}
	if !controlledBy(&pod, w.run) || !isNodePod(&pod, node, attempt) {
		return nil, nil
	}
	return &pod, nil
}

func (w *apiWorld) getReplica(ctx context.Context, ref slotRef) (*corev1.Pod, error) {
	var pod corev1.Pod
	err := w.r.reader().Get(ctx, types.NamespacedName{Namespace: w.run.Namespace,
		Name: ReplicaPodName(w.run, ref.node, ref.slot, ref.attempt)}, &pod)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		w.r.refused(w.run.Namespace, err)
		return nil, err
	}
	if !controlledBy(&pod, w.run) || !isReplicaPod(&pod, ref) {
		return nil, nil
	}
	return &pod, nil
}

func (w *apiWorld) missingConfigMap(ctx context.Context) (string, error) {
	spec := w.run.Status.PipelineSpec
	if spec == nil || !slices.ContainsFunc(spec.Nodes, hasConfig) {
		return "", nil
	}
	name := ConfigMapName(w.run)
	var cm corev1.ConfigMap
	err := w.r.reader().Get(ctx, types.NamespacedName{Namespace: w.run.Namespace, Name: name}, &cm)
	switch {
	case apierrors.IsNotFound(err):
		return name, nil
	case err != nil:
		w.r.refused(w.run.Namespace, err)
		return "", err
	}
	if cm.DeletionTimestamp != nil {
		return name, nil
	}
	if owner := metav1.GetControllerOf(&cm); owner == nil || owner.UID != w.run.UID {
		return name, nil
	}
	return "", nil
}

func (w *apiWorld) coordStatus(ctx context.Context) (coordapi.RunStatus, bool, error) {
	st, found, err := w.r.Cfg.Coord.RunStatus(ctx, w.run.Namespace, string(w.run.UID))
	switch {
	case err != nil:
		log.FromContext(ctx).V(1).Info("coordinator status unavailable", "run", w.run.Name, "error", err.Error())
	case found:
		w.r.history.keepMetrics(client.ObjectKeyFromObject(w.run), w.run.UID, st.NodeMetrics)
	}
	return st, found, err
}

func (w *apiWorld) progressStatus(ctx context.Context) (coordapi.RunStatus, bool, error) {
	timeout := w.r.Cfg.ProgressTimeout
	if timeout <= 0 {
		timeout = DefaultProgressTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return w.coordStatus(ctx)
}

func (w *apiWorld) updateStatus(ctx context.Context, run *v1alpha1.Run) error {
	return w.r.Status().Update(ctx, run)
}

func (w *apiWorld) freshRun(ctx context.Context) (*v1alpha1.Run, error) {
	var fresh v1alpha1.Run
	if err := w.r.reader().Get(ctx, client.ObjectKeyFromObject(w.run), &fresh); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	w.fresh = &fresh
	return &fresh, nil
}

func (w *apiWorld) evict(ctx context.Context, e *coord.Ended) error {
	return w.r.Cfg.Coord.Evict(ctx, w.run.Namespace, string(w.run.UID), e)
}

// createPod creates the pod of a node attempt. An existing pod of that name
// counts as created only when this run controls it and it is that node
// attempt's pod (not, for instance, a replica pod of the same name).
func (w *apiWorld) createPod(ctx context.Context, run *v1alpha1.Run, c podRef) error {
	pod, err := w.r.buildPod(run, c.node, c.attempt)
	if err != nil {
		return &buildPodError{err}
	}
	err = w.r.Create(ctx, pod)
	if !apierrors.IsAlreadyExists(err) {
		w.r.refused(run.Namespace, err)
		return err
	}
	var existing corev1.Pod
	if err := w.r.reader().Get(ctx, client.ObjectKeyFromObject(pod), &existing); err != nil {
		w.r.refused(run.Namespace, err)
		return err
	}
	return foreign(&existing, run, isNodePod(&existing, c.node, c.attempt))
}

// isNodePod reports whether pod carries the labels of a node attempt's pod:
// its node and attempt, and no replica label.
func isNodePod(pod *corev1.Pod, node string, attempt int) bool {
	_, replica, _ := podSlot(pod)
	return !replica && pod.Labels[names.LabelNode] == node && pod.Labels[names.LabelAttempt] == strconv.Itoa(attempt)
}

// foreign is the error for an existing pod that holds the name of a pod to
// create: nil when run controls it and its labels match (labelsMatch).
func foreign(existing *corev1.Pod, run *v1alpha1.Run, labelsMatch bool) error {
	switch {
	case !controlledBy(existing, run):
		return &foreignPodError{name: existing.Name}
	case !labelsMatch:
		return &foreignPodError{name: existing.Name, otherLabels: true}
	}
	return nil
}

// createReplica creates the pod of a replica slot attempt. An existing pod
// of that name counts as created only when this run controls it and it is
// that slot attempt's pod: a node named like "<node>-r<slot>" has pods of
// the same names.
func (w *apiWorld) createReplica(ctx context.Context, run *v1alpha1.Run, ref slotRef) error {
	pod, err := w.r.buildReplicaPod(run, ref)
	if err != nil {
		return &buildPodError{err}
	}
	err = w.r.Create(ctx, pod)
	if !apierrors.IsAlreadyExists(err) {
		w.r.refused(run.Namespace, err)
		return err
	}
	var existing corev1.Pod
	if err := w.r.reader().Get(ctx, client.ObjectKeyFromObject(pod), &existing); err != nil {
		w.r.refused(run.Namespace, err)
		return err
	}
	return foreign(&existing, run, isReplicaPod(&existing, ref))
}

// deletePod deletes pod as the object observed: a pod re-created under its
// name is left alone.
func (w *apiWorld) deletePod(ctx context.Context, p *corev1.Pod) error {
	uid := p.UID
	err := w.r.Delete(ctx, p, client.Preconditions{UID: &uid})
	w.r.refused(p.Namespace, err)
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("deleting pod %s/%s: %w", p.Namespace, p.Name, err)
	}
	return nil
}

func (w *apiWorld) event(run *v1alpha1.Run, ev runEvent) { w.r.event(run, ev) }

func (w *apiWorld) restarted(run *v1alpha1.Run, rs []restartRecord) {
	w.r.Cfg.Metrics.restarted(run.Namespace, run.Spec.PipelineRef.Name, rs)
}

func (w *apiWorld) reportReplicaFailure(ctx context.Context, node string, slot, attempt, exitCode int, message string, start bool) (bool, error) {
	charged, err := w.r.Cfg.Coord.ReplicaFailed(ctx, w.run.Namespace, string(w.run.UID), node, slot, attempt, exitCode, message, start)
	if err != nil {
		log.FromContext(ctx).V(1).Info("reporting a replica failure failed", "run", w.run.Name, "node", node,
			"slot", slot, "attempt", attempt, "error", err.Error())
	}
	return charged, err
}

func (w *apiWorld) lastProgressRead() time.Time {
	return w.r.progressReads.last(client.ObjectKeyFromObject(w.run), w.run.UID)
}

func (w *apiWorld) markProgressRead(at time.Time) {
	w.r.progressReads.mark(client.ObjectKeyFromObject(w.run), w.run.UID, at)
}

func (w *apiWorld) finalProgressDone() bool {
	return w.r.progressReads.final(client.ObjectKeyFromObject(w.run), w.run.UID)
}

func (w *apiWorld) markFinalProgress() {
	w.r.progressReads.markFinal(client.ObjectKeyFromObject(w.run), w.run.UID)
}

func (w *apiWorld) finalReadGivenUp() time.Time {
	return w.r.progressReads.givenUp(client.ObjectKeyFromObject(w.run), w.run.UID)
}

func (w *apiWorld) markFinalReadGivenUp(at time.Time) {
	w.r.progressReads.markGivenUp(client.ObjectKeyFromObject(w.run), w.run.UID, at)
}

func (w *apiWorld) progressBlockedUntil() time.Time {
	return time.Unix(0, w.r.progressBlocked.Load())
}

func (w *apiWorld) finalReadBlockedUntil() time.Time {
	return time.Unix(0, w.r.finalReadBlocked.Load())
}

func (w *apiWorld) blockProgress(at time.Time, pause time.Duration) {
	raise(&w.r.progressBlocked, at.Add(pause))
	raise(&w.r.finalReadBlocked, at.Add(min(pause, progressBase)))
}

// raise moves v, in Unix nanoseconds, to until, never back.
func raise(v *atomic.Int64, until time.Time) {
	for {
		cur := v.Load()
		if cur >= until.UnixNano() || v.CompareAndSwap(cur, until.UnixNano()) {
			return
		}
	}
}

func (w *apiWorld) jitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	if w.r.jitter != nil {
		return w.r.jitter(max)
	}
	return rand.N(max)
}

// buildPodError: the pod of a node attempt cannot be built from the run's
// frozen status. Nothing a retry changes.
type buildPodError struct{ err error }

func (e *buildPodError) Error() string { return e.err.Error() }
func (e *buildPodError) Unwrap() error { return e.err }

// foreignPodError: the name of a pod to create is held by a pod this run
// does not control, or by one of its pods with other labels (another node
// or slot attempt).
type foreignPodError struct {
	name        string
	otherLabels bool
}

func (e *foreignPodError) Error() string {
	if e.otherLabels {
		return fmt.Sprintf("pod %s exists and is not the pod of this attempt (its labels differ)", e.name)
	}
	return fmt.Sprintf("pod %s exists and is not controlled by this run", e.name)
}

func controlledBy(obj metav1.Object, run *v1alpha1.Run) bool {
	owner := metav1.GetControllerOf(obj)
	return owner != nil && owner.UID == run.UID
}

func (r *RunReconciler) event(run *v1alpha1.Run, ev runEvent) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(run, nil, ev.typ, ev.reason, eventAction, "%s", ev.note)
}

const (
	// eventAction is the action of every Event on a Run.
	eventAction = "Supervise"
	// windDownAfter is when a run that just became terminal is looked at
	// again, should the watch event of its status write not come.
	windDownAfter = time.Second
	// syncingHoldPoll is when a run whose final record is held while its
	// namespace syncs is looked at again, should finalHoldMax pass before
	// the change of the namespace's state brings it back.
	syncingHoldPoll = 10 * time.Second
)

func terminal(p v1alpha1.RunPhase) bool {
	switch p {
	case v1alpha1.RunSucceeded, v1alpha1.RunFailed, v1alpha1.RunCancelled:
		return true
	}
	return false
}

func (r *RunReconciler) now() time.Time {
	if r.Cfg.Now != nil {
		return r.Cfg.Now()
	}
	return time.Now()
}

func (r *RunReconciler) reader() client.Reader {
	if r.apiReader != nil {
		return r.apiReader
	}
	return r.Client
}

// Defaults of Config.
const (
	DefaultBackoffMin       = time.Second
	DefaultBackoffMax       = 2 * time.Minute
	DefaultProgressSettle   = 30 * time.Second
	DefaultProgressTimeout  = 2 * time.Second
	DefaultPullDeadline     = 5 * time.Minute
	DefaultResolveTimeout   = 30 * time.Second
	DefaultKeepFinishedPods = 3
	DefaultScaleDownDelay   = time.Minute
	DefaultKeepEndedRuns    = 24 * time.Hour
)

// The overall retry limit of the workqueue across all Runs, as in
// controller-runtime's default limiter.
const (
	queueQPS   = 10
	queueBurst = 100
)

// withDefaults fills the zero fields of c with the defaults and checks the
// result.
func (c Config) withDefaults() (Config, error) {
	if c.BackoffMin == 0 {
		c.BackoffMin = DefaultBackoffMin
	}
	if c.BackoffMax == 0 {
		c.BackoffMax = DefaultBackoffMax
	}
	if c.ProgressSettle == 0 {
		c.ProgressSettle = DefaultProgressSettle
	}
	if c.ProgressTimeout == 0 {
		c.ProgressTimeout = DefaultProgressTimeout
	}
	if c.PullDeadline == 0 {
		c.PullDeadline = DefaultPullDeadline
	}
	if c.ResolveTimeout == 0 {
		c.ResolveTimeout = DefaultResolveTimeout
	}
	if c.KeepFinishedPods == 0 {
		c.KeepFinishedPods = DefaultKeepFinishedPods
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.BackoffMin <= 0 {
		return c, fmt.Errorf("operator: backoff minimum %s is not positive", c.BackoffMin)
	}
	if c.BackoffMax < c.BackoffMin {
		return c, fmt.Errorf("operator: backoff maximum %s is below the minimum %s", c.BackoffMax, c.BackoffMin)
	}
	return c, nil
}

// buildPod builds the pod of a node attempt from the run's frozen status.
func (r *RunReconciler) buildPod(run *v1alpha1.Run, node string, attempt int) (*corev1.Pod, error) {
	return r.buildPodFor(run, node, attempt, nil)
}

// buildReplicaPod builds the pod of a replica slot attempt from the run's
// frozen status.
func (r *RunReconciler) buildReplicaPod(run *v1alpha1.Run, ref slotRef) (*corev1.Pod, error) {
	if parallelOf(run.Status, ref.node) == nil {
		return nil, fmt.Errorf("run %s/%s: node %q is not parallel", run.Namespace, run.Name, ref.node)
	}
	return r.buildPodFor(run, ref.node, ref.attempt, &ref.slot)
}

// buildPodFor builds the pod of a node attempt, or of a replica slot
// attempt when slot is set.
func (r *RunReconciler) buildPodFor(run *v1alpha1.Run, node string, attempt int, slot *int) (*corev1.Pod, error) {
	if run.Status.PipelineSpec == nil {
		return nil, fmt.Errorf("run %s/%s has no frozen pipeline spec", run.Namespace, run.Name)
	}
	i := slices.IndexFunc(run.Status.PipelineSpec.Nodes, func(n v1alpha1.Node) bool { return n.ID == node })
	j := slices.IndexFunc(run.Status.Resolved, func(n v1alpha1.ResolvedNode) bool { return n.ID == node })
	if i < 0 || j < 0 {
		return nil, fmt.Errorf("run %s/%s: node %q is not in the frozen status", run.Namespace, run.Name, node)
	}
	p := map[string]any{}
	if raw := rawJSON(run.Status.Params); len(raw) > 0 {
		var err error
		if p, err = decodeParams(raw); err != nil {
			return nil, fmt.Errorf("run %s/%s: frozen params: %w", run.Namespace, run.Name, err)
		}
	}
	return BuildPod(PodParams{
		Run: run, Node: run.Status.PipelineSpec.Nodes[i], Resolved: run.Status.Resolved[j],
		Attempt: attempt, Params: p,
		ShimImage: r.Cfg.ShimImage, CoordinatorAddr: r.Cfg.CoordinatorAddr,
		TLS: r.Cfg.PKI != nil, RedirectAllow: r.Cfg.RedirectAllow, Slot: slot,
		BrokerAddr: r.Cfg.brokerAddr(), ImageMirrors: r.Cfg.ImageMirrors,
	}), nil
}
