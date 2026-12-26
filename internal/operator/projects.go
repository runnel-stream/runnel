package operator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// ProjectState is how far a namespace is enrolled as a project.
type ProjectState int

const (
	// ProjectNotLabelled: the namespace does not carry the project label,
	// is denied, or does not exist.
	ProjectNotLabelled ProjectState = iota
	// ProjectNoAccess: labelled; the operator may not list pods there.
	ProjectNoAccess
	// ProjectSyncing: access granted; the pod cache has not synced yet.
	ProjectSyncing
	// ProjectReady: the namespace's pod cache is synced and serves reads.
	ProjectReady
)

// ErrNotEnrolled is returned by the reader of Projects.Pods for a namespace
// that is not ProjectReady.
var ErrNotEnrolled = errors.New("operator: namespace is not enrolled")

// defaultProbe is how often a labelled namespace without access is probed
// again.
const defaultProbe = 30 * time.Second

// defaultEnrolWindow is how long after the operator first sees a labelled
// namespace a Forbidden probe is taken for an enrolment still under way
// (the label put on before the RoleBindings exist), and
// defaultEnrolProbe how soon such a namespace is probed again.
const (
	defaultEnrolWindow = 2 * time.Minute
	defaultEnrolProbe  = 3 * time.Second
)

// refusedConfirmTimeout bounds the access probe that confirms a Forbidden
// answer (Refused).
const refusedConfirmTimeout = 10 * time.Second

// eventBuffer is the capacity of the channel of Projects.Events.
const eventBuffer = 1024

// Projects tracks the enrolled namespaces: those that carry the label
// names.LabelEnvironment=names.EnvironmentEnabled and where the operator may list
// pods (the environment ClusterRoles bound there). It keeps one pod cache per enrolled namespace,
// holding the pods that carry names.LabelRunUID, and tells the Run
// controller what changed through Events.
//
// The manager it is set up with must cache only the Namespaces that carry
// the label.
type Projects struct {
	Config     *rest.Config
	Scheme     *runtime.Scheme
	HTTPClient *http.Client    // the manager's, shared by every namespace cache
	Mapper     meta.RESTMapper // the manager's
	Denied     []string        // never enrolled, labelled or not
	Probe      time.Duration   // zero: 30s
	// EnrolWindow is how long after a labelled namespace is first seen a
	// Forbidden probe counts as an enrolment under way: probed again after
	// EnrolProbe, not Probe, and its Runs told it is being enrolled. Zero
	// means 2 minutes; negative, no window.
	EnrolWindow time.Duration
	EnrolProbe  time.Duration // zero: 3s

	once   sync.Once
	events chan event.GenericEvent
	// requeue carries Namespaces to reconcile again: one whose cache lost
	// access to its pods.
	requeue chan event.GenericEvent
	// afterProbe, if not nil, is called after a successful access probe.
	// It exists for TestRoleRemovedBeforeFirstSync, which removes the Role
	// between the probe and the first sync of the namespace's cache.
	afterProbe func(namespace string)
	// ctx is the parent of every namespace cache's context; cancel ends
	// them all when the manager stops.
	ctx    context.Context
	cancel context.CancelFunc
	// reader is the manager's cache (Namespaces and Runs); direct lists
	// pods straight from the API server for the access probe.
	reader client.Reader
	direct client.Reader
	// runGVK is the Run's kind, as owner references name it.
	runGVK schema.GroupVersionKind
	// wg counts the goroutines of the namespace caches.
	wg sync.WaitGroup

	mu       sync.Mutex
	projects map[string]*project // by namespace; absent: ProjectNotLabelled
	// firstSeen is when each labelled namespace was first reconciled;
	// forgotten when it is dropped.
	firstSeen map[string]time.Time
	stopped   bool // the manager stopped: no more caches
}

// project is the enrolment of one labelled namespace.
type project struct {
	state ProjectState
	// enrolling: ProjectNoAccess within the early window (EnrolWindow).
	enrolling bool
	// unannounced: the state was set where the Runs could not be told
	// (a watch error handler); the next reconcile tells them.
	unannounced bool
	// cache, cancel and done are set from ProjectSyncing on: the pod
	// cache, what stops it, and closed once it has stopped.
	cache  cache.Cache
	cancel context.CancelFunc
	done   chan struct{}
}

func (p *Projects) init() {
	p.once.Do(func() {
		p.events = make(chan event.GenericEvent, eventBuffer)
		p.requeue = make(chan event.GenericEvent, eventBuffer)
		p.ctx, p.cancel = context.WithCancel(context.Background())
		p.projects = map[string]*project{}
		p.firstSeen = map[string]time.Time{}
	})
}

// SetupWithManager reconciles the Namespaces of mgr's cache and stops every
// namespace cache when mgr stops.
func (p *Projects) SetupWithManager(mgr ctrl.Manager) error {
	p.init()
	if p.Probe == 0 {
		p.Probe = defaultProbe
	}
	if p.Probe < 0 {
		return fmt.Errorf("operator: project probe interval %s is negative", p.Probe)
	}
	if p.EnrolWindow == 0 {
		p.EnrolWindow = defaultEnrolWindow
	}
	if p.EnrolProbe <= 0 {
		p.EnrolProbe = defaultEnrolProbe
	}
	gvk, err := apiutil.GVKForObject(&v1alpha1.Run{}, p.Scheme)
	if err != nil {
		return err
	}
	p.runGVK = gvk
	direct, err := client.New(p.Config, client.Options{Scheme: p.Scheme, HTTPClient: p.HTTPClient, Mapper: p.Mapper})
	if err != nil {
		return fmt.Errorf("operator: project probe client: %w", err)
	}
	p.direct = direct
	p.reader = mgr.GetClient()
	if err := mgr.Add(manager.RunnableFunc(p.run)); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("project").
		For(&corev1.Namespace{}).
		WatchesRawSource(source.Channel(p.requeue, &handler.EnqueueRequestForObject{})).
		Complete(reconcile.Func(p.reconcile))
}

// run waits for the manager to stop, then stops every namespace cache and
// waits for them.
func (p *Projects) run(ctx context.Context) error {
	<-ctx.Done()
	p.mu.Lock()
	p.stopped = true
	p.projects = map[string]*project{}
	p.mu.Unlock()
	p.cancel()
	p.wg.Wait()
	return nil
}

// State returns how far namespace is enrolled. A labelled namespace not
// looked at yet counts as ProjectSyncing.
func (p *Projects) State(namespace string) ProjectState {
	p.init()
	p.mu.Lock()
	var state ProjectState
	pr, ok := p.projects[namespace]
	if ok {
		state = pr.state
	}
	p.mu.Unlock()
	if ok {
		return state
	}
	if p.labelled(context.Background(), namespace) {
		return ProjectSyncing
	}
	return ProjectNotLabelled
}

// Enrolling reports whether namespace has no access yet within the early
// window after it was first seen: its enrolment is likely still under way.
func (p *Projects) Enrolling(namespace string) bool {
	p.init()
	p.mu.Lock()
	defer p.mu.Unlock()
	pr, ok := p.projects[namespace]
	return ok && pr.state == ProjectNoAccess && pr.enrolling
}

// early records namespace as seen now if it was not seen before, and
// reports whether it is still within the early window.
func (p *Projects) early(namespace string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	first, ok := p.firstSeen[namespace]
	if !ok {
		first = now
		if !p.stopped {
			p.firstSeen[namespace] = now
		}
	}
	return p.EnrolWindow > 0 && now.Sub(first) < p.EnrolWindow
}

// labelled reports whether the manager's cache holds namespace with the
// project label, and it is not denied.
func (p *Projects) labelled(ctx context.Context, namespace string) bool {
	if p.reader == nil || slices.Contains(p.Denied, namespace) {
		return false
	}
	var ns corev1.Namespace
	if err := p.reader.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return false
	}
	return ns.DeletionTimestamp == nil && ns.Labels[names.LabelEnvironment] == names.EnvironmentEnabled
}

// Ready returns the ProjectReady namespaces, sorted.
func (p *Projects) Ready() []string {
	p.init()
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for ns, pr := range p.projects {
		if pr.state == ProjectReady {
			out = append(out, ns)
		}
	}
	slices.Sort(out)
	return out
}

// Events delivers the Runs to reconcile: the controlling Run of a pod that
// changed, and every Run of a namespace whose state changed. The Object of
// each event carries the Run's name and namespace only.
func (p *Projects) Events() <-chan event.GenericEvent {
	p.init()
	return p.events
}

// Pods returns a reader of the node pods of one namespace at a time, from
// that namespace's cache. Get and List fail with ErrNotEnrolled unless the
// namespace is ProjectReady; a List names its namespace.
func (p *Projects) Pods() client.Reader {
	p.init()
	return podReader{p}
}

type podReader struct{ p *Projects }

func (r podReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c, err := r.p.readyCache(key.Namespace)
	if err != nil {
		return err
	}
	return c.Get(ctx, key, obj, opts...)
}

func (r podReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	ns := (&client.ListOptions{}).ApplyOptions(opts).Namespace
	if ns == "" {
		return errors.New("operator: pods are listed one namespace at a time")
	}
	c, err := r.p.readyCache(ns)
	if err != nil {
		return err
	}
	return c.List(ctx, list, opts...)
}

func (p *Projects) readyCache(namespace string) (cache.Cache, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pr, ok := p.projects[namespace]
	if !ok || pr.state != ProjectReady {
		return nil, fmt.Errorf("namespace %q: %w", namespace, ErrNotEnrolled)
	}
	return pr.cache, nil
}

// reconcile brings the enrolment of one namespace up to date.
func (p *Projects) reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ns := req.Name
	if !p.labelled(ctx, ns) {
		p.drop(ctx, ns)
		return reconcile.Result{}, nil
	}
	early := p.early(ns)
	p.mu.Lock()
	pr, ok := p.projects[ns]
	cached := ok && pr.cache != nil
	revoked := ok && pr.state == ProjectNoAccess && pr.unannounced
	if revoked {
		pr.unannounced = false
	}
	p.mu.Unlock()
	if cached {
		return reconcile.Result{}, nil // syncing or ready
	}
	if revoked {
		// Its Runs learn it now; its access is probed again after Probe,
		// not at once: a Role that allows listing pods but not watching
		// them would otherwise turn probe, sync and revoke without pause.
		p.notify(ctx, ns)
		return reconcile.Result{RequeueAfter: p.Probe}, nil
	}
	var probe corev1.PodList
	err := p.direct.List(ctx, &probe, client.InNamespace(ns), client.Limit(1))
	switch {
	case apierrors.IsForbidden(err):
		// Early on, the RoleBindings are likely being made right now: probe
		// again soon. The change from early to late tells the Runs too.
		p.setNoAccess(ctx, ns, early)
		if early {
			return reconcile.Result{RequeueAfter: p.EnrolProbe}, nil
		}
		return reconcile.Result{RequeueAfter: p.Probe}, nil
	case err != nil:
		return reconcile.Result{}, fmt.Errorf("namespace %s: probing access to pods: %w", ns, err)
	}
	if p.afterProbe != nil {
		p.afterProbe(ns)
	}
	return reconcile.Result{}, p.startCache(ctx, ns)
}

// drop forgets namespace and stops its cache, waiting for it to stop.
func (p *Projects) drop(ctx context.Context, namespace string) {
	p.mu.Lock()
	pr, ok := p.projects[namespace]
	var cancel context.CancelFunc
	var done chan struct{}
	if ok {
		cancel, done = pr.cancel, pr.done
	}
	delete(p.projects, namespace)
	delete(p.firstSeen, namespace)
	p.mu.Unlock()
	if !ok {
		return
	}
	if cancel != nil {
		cancel()
		<-done
	}
	p.notify(ctx, namespace)
}

func (p *Projects) setNoAccess(ctx context.Context, namespace string, enrolling bool) {
	p.mu.Lock()
	pr, ok := p.projects[namespace]
	changed := !ok || pr.state != ProjectNoAccess || pr.unannounced || pr.enrolling != enrolling
	if changed && !p.stopped {
		p.projects[namespace] = &project{state: ProjectNoAccess, enrolling: enrolling}
	}
	p.mu.Unlock()
	if changed {
		p.notify(ctx, namespace)
	}
}

// startCache starts the pod cache of namespace: ProjectSyncing until it
// has synced, then ProjectReady.
func (p *Projects) startCache(ctx context.Context, namespace string) error {
	nodePods, err := labels.NewRequirement(names.LabelRunUID, selection.Exists, nil)
	if err != nil {
		return err
	}
	pr := &project{state: ProjectSyncing, done: make(chan struct{})}
	c, err := cache.New(p.Config, cache.Options{
		// A list or watch refused as Forbidden means the Role is gone:
		// the namespace loses its enrolment until a probe succeeds again.
		// This costs no request: the informer retries anyway.
		DefaultWatchErrorHandler: func(ctx context.Context, r *toolscache.Reflector, err error) {
			if apierrors.IsForbidden(err) {
				p.revoke(namespace, pr)
			}
			toolscache.DefaultWatchErrorHandler(ctx, r, err)
		},
		Scheme:     p.Scheme,
		HTTPClient: p.HTTPClient,
		Mapper:     p.Mapper,
		ByObject: map[client.Object]cache.ByObject{&corev1.Pod{}: {
			Namespaces: map[string]cache.Config{namespace: {}},
			Label:      labels.NewSelector().Add(*nodePods),
		}},
		ReaderFailOnMissingInformer: true,
	})
	if err != nil {
		return fmt.Errorf("namespace %s: pod cache: %w", namespace, err)
	}
	cctx, cancel := context.WithCancel(p.ctx)
	// Registered before the cache starts, the informer does not block.
	inf, err := c.GetInformer(cctx, &corev1.Pod{}, cache.BlockUntilSynced(false))
	if err == nil {
		_, err = inf.AddEventHandler(p.podHandler(cctx))
	}
	if err != nil {
		cancel()
		return fmt.Errorf("namespace %s: pod informer: %w", namespace, err)
	}

	pr.cache, pr.cancel = c, cancel
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		cancel()
		return nil
	}
	p.projects[namespace] = pr
	p.wg.Add(1)
	p.mu.Unlock()

	logger := log.FromContext(ctx)
	done := pr.done
	go func() {
		defer p.wg.Done()
		defer close(done)
		started := make(chan error, 1)
		go func() { started <- c.Start(cctx) }()
		if c.WaitForCacheSync(cctx) {
			p.setReady(cctx, namespace, pr)
		}
		if err := <-started; err != nil {
			logger.Error(err, "pod cache stopped", "namespace", namespace)
		}
	}()
	p.notify(ctx, namespace)
	return nil
}

// revoke takes the enrolment of namespace away while pr is its project:
// ProjectNoAccess, the cache stopped (not waited for: revoke runs on the
// cache's own informer), and the namespace reconciled again at once to
// tell its Runs, then probed after Probe and every Probe.
func (p *Projects) revoke(namespace string, pr *project) bool {
	p.mu.Lock()
	current := p.projects[namespace] == pr && !p.stopped
	var cancel context.CancelFunc
	if current {
		p.projects[namespace] = &project{state: ProjectNoAccess, unannounced: true}
		cancel = pr.cancel
	}
	p.mu.Unlock()
	if !current {
		return false
	}
	cancel()
	ev := event.GenericEvent{Object: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}}
	select {
	case p.requeue <- ev:
	case <-p.ctx.Done():
	}
	return true
}

// Refused is told the answer err to one of the operator's own requests on
// a pod or a ConfigMap in namespace (never a Secret: pull secrets are
// granted apart from enrolment). A Forbidden answer to such a request while
// the namespace is Ready or Syncing takes its enrolment away at once, as
// revoke does, and Refused reports true. Forbidden is also the answer of
// admission (Pod Security, a quota, a terminating namespace), which says
// nothing about the Role; so the answer is confirmed first by the access
// probe, one direct list, made only on a Forbidden answer and bounded by
// 10 s; any answer but Forbidden, a timeout included, keeps the enrolment.
//
// While the old watch of a namespace's cache still streams after its Role
// went, the cache stays correct; the first refused write demotes the
// namespace. A namespace where nothing is written learns it when the watch
// ends (5 to 10 minutes; see the watch error handler).
func (p *Projects) Refused(namespace string, err error) bool {
	if !apierrors.IsForbidden(err) || p.direct == nil {
		return false
	}
	p.init()
	p.mu.Lock()
	pr := p.projects[namespace]
	cached := pr != nil && pr.cache != nil
	p.mu.Unlock()
	if !cached {
		return false // neither Ready nor Syncing
	}
	// Bounded: a confirmation that does not come in time is no
	// confirmation, and the namespace keeps its enrolment.
	ctx, cancel := context.WithTimeout(p.ctx, refusedConfirmTimeout)
	defer cancel()
	var probe corev1.PodList
	if err := p.direct.List(ctx, &probe, client.InNamespace(namespace), client.Limit(1)); !apierrors.IsForbidden(err) {
		return false
	}
	return p.revoke(namespace, pr)
}

func (p *Projects) setReady(ctx context.Context, namespace string, pr *project) {
	p.mu.Lock()
	current := p.projects[namespace] == pr
	if current {
		pr.state = ProjectReady
	}
	p.mu.Unlock()
	if current {
		p.notify(ctx, namespace)
	}
}

// notify sends every Run of namespace on Events.
func (p *Projects) notify(ctx context.Context, namespace string) {
	if p.reader == nil {
		return
	}
	var runs v1alpha1.RunList
	if err := p.reader.List(ctx, &runs, client.InNamespace(namespace)); err != nil {
		log.FromContext(ctx).Error(err, "listing the runs of a namespace whose enrolment changed", "namespace", namespace)
		return
	}
	for i := range runs.Items {
		p.send(ctx, namespace, runs.Items[i].Name)
	}
}

// send puts the key of a Run on Events, unless ctx or the Projects end
// first.
func (p *Projects) send(ctx context.Context, namespace, run string) {
	ev := event.GenericEvent{Object: &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: run}}}
	select {
	case p.events <- ev:
	case <-ctx.Done():
	case <-p.ctx.Done():
	}
}

// podHandler sends the controlling Run of every pod that changes.
func (p *Projects) podHandler(ctx context.Context) toolscache.ResourceEventHandler {
	onPod := func(obj any) {
		if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
			obj = tomb.Obj
		}
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return
		}
		ref := metav1.GetControllerOf(pod)
		if ref == nil || ref.Kind != p.runGVK.Kind {
			return
		}
		if gv, err := schema.ParseGroupVersion(ref.APIVersion); err != nil || gv.Group != p.runGVK.Group {
			return
		}
		p.send(ctx, pod.Namespace, ref.Name)
	}
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { onPod(obj) },
		UpdateFunc: func(_, obj any) { onPod(obj) },
		DeleteFunc: onPod,
	}
}
