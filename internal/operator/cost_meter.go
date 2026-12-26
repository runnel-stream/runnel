package operator

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/cost"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

const (
	// costWakeDelay is how long after a minute boundary the meter wakes to
	// meter the minute that closed, so that the caches have seen its end.
	costWakeDelay = 5 * time.Second
	// costRetryEvery is how often a minute the coordinator did not take
	// is posted again, until the next minute's wake.
	costRetryEvery = 10 * time.Second
	// costAttemptTimeout bounds the reads of one attempt at a minute.
	costAttemptTimeout = 10 * time.Second
)

// The outcomes of runnel_operator_cost_minutes_total.
const (
	costRecorded = "recorded"
	costDropped  = "dropped"
)

// CostMeter is the leader's meter of what the cluster's machines cost: 5
// seconds after each minute boundary it reads the Nodes, the NodeClasses,
// the PriceList and Runnel's pods, splits the minute that closed among
// them (cost.Split) and posts the points to a coordinator. A minute the
// coordinator does not take is posted again, the same points, every 10
// seconds until the next minute's wake, then dropped and logged: a minute
// is never metered late or estimated.
type CostMeter struct {
	// Client reads the Nodes, the NodeClasses, the PriceList, the Runs,
	// the environment Namespaces and the pods of SystemNamespace, from the
	// manager's cache.
	Client client.Reader
	// Projects serves the Run pods of the enrolled namespaces; nil meters
	// no Run pod.
	Projects *Projects
	Coord    interface {
		RecordCost(context.Context, []history.CostPoint) error
	}
	// SystemNamespace is the installation's own namespace: each of its
	// pods is on the system line.
	SystemNamespace string
	Now             func() time.Time
	// Metrics counts the minutes; nil counts nothing.
	Metrics *Metrics
	// StartCheck is how often, until the meter runs, SetupWithManager's
	// starter checks that it may read what it needs; zero means 10 s.
	StartCheck time.Duration

	// sleep waits d or until ctx ends, returning ctx's error then; nil
	// means a timer. A seam of the tests, which move a fake clock.
	sleep func(ctx context.Context, d time.Duration) error
}

// NeedLeaderElection: only the leader meters, so each minute is posted by
// one operator.
func (m *CostMeter) NeedLeaderElection() bool { return true }

// SetupWithManager adds the meter to mgr behind a leader-elected
// gatedStarter: it starts only once the operator may list and watch Nodes
// and PriceLists and the pods of SystemNamespace, so that an operator
// whose rights predate the meter (deploy/base not applied yet) creates
// none of its informers, and readiness never waits on them. Until then the
// reason is logged at the first check and once a minute, and the check
// repeated every StartCheck. A start that fails all the same (its first
// read, which fills the caches, fails: the rights went between the check
// and the start) removes the meter's informers, so readiness does not wait
// on them, and the checks resume.
func (m *CostMeter) SetupWithManager(mgr ctrl.Manager) error {
	if m.StartCheck < 0 {
		return fmt.Errorf("operator: cost meter start check interval %s is negative", m.StartCheck)
	}
	watcher, err := client.NewWithWatch(mgr.GetConfig(), client.Options{Scheme: mgr.GetScheme(),
		HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()})
	if err != nil {
		return fmt.Errorf("operator: cost meter access client: %w", err)
	}
	return mgr.Add(m.starter(mgr, watcher))
}

// starter is the meter's gatedStarter on mgr, its access checked with
// watcher (nil: lists only).
func (m *CostMeter) starter(mgr ctrl.Manager, watcher client.WithWatch) *gatedStarter {
	return &gatedStarter{
		mgr:          mgr,
		name:         "cost meter",
		logName:      "cost",
		controller:   "the cost meter",
		servableLine: "the cost meter may read nodes, pricelists and the pods of " + m.SystemNamespace,
		start:        m.Start,
		servable:     func(ctx context.Context) string { return m.access(ctx, watcher) },
		// The informers the meter alone makes; NodeClasses, Runs and
		// Namespaces are other controllers' too.
		alsoRemove: []client.Object{&corev1.Node{}, &v1alpha1.PriceList{}, &corev1.Pod{}},
		every:      m.StartCheck,
	}
}

// access says why the meter may not run, "" when it may: for each kind it
// reads, one uncached list of at most one object and one watch, opened
// and closed at once, as its informers list and watch them.
func (m *CostMeter) access(ctx context.Context, c client.WithWatch) string {
	ctx, cancel := context.WithTimeout(ctx, gateCheckTimeout)
	defer cancel()
	type kind struct {
		list       func() client.ObjectList
		kind, what string
		lacks      string
		opts       []client.ListOption
	}
	kinds := []kind{
		{func() client.ObjectList { return &corev1.NodeList{} }, "Node", "nodes", "its ClusterRole lacks nodes", nil},
		{func() client.ObjectList { return &v1alpha1.PriceListList{} }, "PriceList", "pricelists", "its ClusterRole lacks pricelists", nil},
	}
	if m.SystemNamespace != "" {
		kinds = append(kinds, kind{func() client.ObjectList { return &corev1.PodList{} }, "Pod", "pods in " + m.SystemNamespace,
			"its Role there lacks pods", []client.ListOption{client.InNamespace(m.SystemNamespace)}})
	}
	for _, k := range kinds {
		opts := append([]client.ListOption{client.Limit(1)}, k.opts...)
		if why := listWhy(c.List(ctx, k.list(), opts...), "list", k.kind, k.what, k.lacks); why != "" {
			return why
		}
		w, err := c.Watch(ctx, k.list(), k.opts...)
		if err == nil {
			w.Stop()
		}
		if why := listWhy(err, "watch", k.kind, k.what, k.lacks); why != "" {
			return why
		}
	}
	return ""
}

// Start meters every minute from the first whole minute this process
// leads for, until ctx ends; it returns nil then.
func (m *CostMeter) Start(ctx context.Context) error {
	if m.Client == nil || m.Coord == nil {
		return errors.New("operator: the cost meter needs a client and a coordinator")
	}
	// The caches of what the meter reads are filled now, not at the
	// first minute's wake; if they cannot be, the start fails and the
	// starter removes the informers.
	if _, err := m.attemptPoints(ctx, m.now().Truncate(time.Minute)); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("first read: %w", err)
	}
	now := m.now()
	next := now.Truncate(time.Minute)
	if next.Before(now) {
		next = next.Add(time.Minute)
	}
	for {
		if err := m.sleepUntil(ctx, next.Add(time.Minute+costWakeDelay)); err != nil {
			return nil
		}
		m.meterMinute(ctx, next)
		if ctx.Err() != nil {
			return nil
		}
		// Normally the next minute; after a stall (or a clock that jumped)
		// the latest minute that closed, since a minute is never metered
		// late.
		next = next.Add(time.Minute)
		if latest := m.now().Add(-costWakeDelay).Truncate(time.Minute).Add(-time.Minute); latest.After(next) {
			next = latest
		}
	}
}

// meterMinute computes the points of minute once and posts them, again
// every costRetryEvery until the next minute's wake; it reports whether
// the coordinator took them. A minute not taken by then is dropped.
func (m *CostMeter) meterMinute(ctx context.Context, minute time.Time) bool {
	deadline := minute.Add(2*time.Minute + costWakeDelay)
	var points []history.CostPoint
	var err error
	for {
		if points == nil {
			points, err = m.attemptPoints(ctx, minute)
		}
		if points != nil {
			if err = m.Coord.RecordCost(ctx, points); err == nil {
				m.Metrics.costMinute(ctx, costRecorded)
				return true
			}
		}
		if ctx.Err() != nil {
			return false
		}
		if !m.now().Add(costRetryEvery).Before(deadline) || m.wait(ctx, costRetryEvery) != nil {
			break
		}
	}
	if ctx.Err() != nil {
		return false
	}
	m.Metrics.costMinute(ctx, costDropped)
	log.FromContext(ctx).Error(nil, fmt.Sprintf("cost: minute %s not recorded: %v", minute.Format(time.RFC3339), err))
	return false
}

// attemptPoints is points within costAttemptTimeout.
func (m *CostMeter) attemptPoints(ctx context.Context, minute time.Time) ([]history.CostPoint, error) {
	ctx, cancel := context.WithTimeout(ctx, costAttemptTimeout)
	defer cancel()
	return m.points(ctx, minute)
}

// points reads the cluster and splits minute among the machines and pods.
// A failed read fails the whole minute; a namespace whose pods cannot be
// served (not enrolled any more) is left out of it.
func (m *CostMeter) points(ctx context.Context, minute time.Time) ([]history.CostPoint, error) {
	var nodes corev1.NodeList
	if err := m.Client.List(ctx, &nodes); err != nil {
		return nil, fmt.Errorf("nodes: %w", err)
	}
	var classes v1alpha1.NodeClassList
	if err := m.Client.List(ctx, &classes); err != nil {
		return nil, fmt.Errorf("node classes: %w", err)
	}
	var spec *v1alpha1.PriceListSpec
	var list v1alpha1.PriceList
	switch err := m.Client.Get(ctx, types.NamespacedName{Name: names.PriceListName}, &list); {
	case err == nil:
		spec = &list.Spec
	case !apierrors.IsNotFound(err):
		return nil, fmt.Errorf("price list: %w", err)
	}

	machines := make([]cost.Machine, 0, len(nodes.Items))
	for i := range nodes.Items {
		n := &nodes.Items[i]
		machines = append(machines, cost.Machine{
			Name: n.Name, Labels: n.Labels,
			MilliCPU: n.Status.Allocatable.Cpu().MilliValue(), MemoryBytes: n.Status.Allocatable.Memory().Value(),
			Kept: kept(classes.Items, n.Labels),
		})
	}

	var pods []cost.Pod
	if m.SystemNamespace != "" {
		// The system line holds the pods of the installation's own
		// namespace only: the appliers of the environments are in no cache
		// and request 10m CPU each, so they are left out.
		var sys corev1.PodList
		if err := m.Client.List(ctx, &sys, client.InNamespace(m.SystemNamespace)); err != nil {
			return nil, fmt.Errorf("pods of %s: %w", m.SystemNamespace, err)
		}
		for i := range sys.Items {
			if p, ok := meteredPod(&sys.Items[i]); ok {
				p.System = true
				pods = append(pods, p)
			}
		}
	}
	if m.Projects != nil {
		runs, err := m.runPods(ctx)
		if err != nil {
			return nil, err
		}
		pods = append(pods, runs...)
	}

	var currency string
	if spec != nil {
		currency = spec.Currency
	}
	return cost.Split(minute, machines, pods, cost.NewPrices(spec), currency), nil
}

// runPods are the Run pods of the enrolled namespaces, each named by its
// Run: project and environment from its namespace's labels, pipeline and
// queue from the Run, empty when the Run is gone.
func (m *CostMeter) runPods(ctx context.Context) ([]cost.Pod, error) {
	type runLine struct{ pipeline, queue string }
	var out []cost.Pod
	for _, ns := range m.Projects.Ready() {
		var list corev1.PodList
		if err := m.Projects.Pods().List(ctx, &list, client.InNamespace(ns)); err != nil {
			if errors.Is(err, ErrNotEnrolled) {
				continue
			}
			return nil, fmt.Errorf("pods of %s: %w", ns, err)
		}
		// A namespace that cannot be read fails the minute: its Runs'
		// points without project and environment would be kept for ever.
		var nsLabels map[string]string
		if len(list.Items) > 0 {
			var namespace corev1.Namespace
			if err := m.Client.Get(ctx, types.NamespacedName{Name: ns}, &namespace); err != nil {
				return nil, fmt.Errorf("namespace %s: %w", ns, err)
			}
			nsLabels = namespace.Labels
		}
		lines := map[string]runLine{} // by Run UID
		for i := range list.Items {
			pod := &list.Items[i]
			uid := pod.Labels[names.LabelRunUID]
			if uid == "" {
				continue
			}
			p, ok := meteredPod(pod)
			if !ok {
				continue
			}
			line, seen := lines[uid]
			if !seen {
				var err error
				if line.pipeline, line.queue, err = m.runOf(ctx, pod, uid); err != nil {
					return nil, err
				}
				lines[uid] = line
			}
			p.Project, p.Environment = nsLabels[names.LabelOwnerProject], nsLabels[names.LabelOwnerEnvironment]
			p.Pipeline, p.Queue, p.Run = line.pipeline, line.queue, uid
			out = append(out, p)
		}
	}
	return out, nil
}

// runOf returns the pipeline and the queue of the Run of pod, whose UID is
// uid; both empty when that Run is gone.
func (m *CostMeter) runOf(ctx context.Context, pod *corev1.Pod, uid string) (pipeline, queue string, err error) {
	name := pod.Labels[names.LabelRun]
	if ref := metav1.GetControllerOf(pod); ref != nil && ref.Kind == "Run" {
		name = ref.Name
	}
	if name == "" {
		return "", "", nil
	}
	var run v1alpha1.Run
	switch err := m.Client.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: name}, &run); {
	case apierrors.IsNotFound(err):
		return "", "", nil
	case err != nil:
		return "", "", fmt.Errorf("run %s/%s: %w", pod.Namespace, name, err)
	case string(run.UID) != uid:
		return "", "", nil // a later Run of the same name
	}
	return run.Spec.PipelineRef.Name, run.Labels[names.LabelQueue], nil
}

// meteredPod is pod as the split sees it, with no line yet; ok is false
// for a pod not bound to a machine or with no time of binding.
func meteredPod(pod *corev1.Pod) (cost.Pod, bool) {
	if pod.Spec.NodeName == "" {
		return cost.Pod{}, false
	}
	var start time.Time
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue {
			start = c.LastTransitionTime.Time
		}
	}
	if start.IsZero() {
		return cost.Pod{}, false
	}
	p := cost.Pod{Machine: pod.Spec.NodeName, Start: start, End: podEnd(pod)}
	for _, c := range pod.Spec.Containers {
		p.MilliCPU += c.Resources.Requests.Cpu().MilliValue()
		p.MemoryBytes += c.Resources.Requests.Memory().Value()
	}
	return p, true
}

// podEnd is when pod stopped taking its machine: the last of its
// containers' ends once it has finished, else its deletion timestamp, else
// zero (still running).
func podEnd(pod *corev1.Pod) time.Time {
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		var end time.Time
		for _, s := range pod.Status.ContainerStatuses {
			if t := s.State.Terminated; t != nil && t.FinishedAt.After(end) {
				end = t.FinishedAt.Time
			}
		}
		if !end.IsZero() {
			return end
		}
	}
	if pod.DeletionTimestamp != nil {
		return pod.DeletionTimestamp.Time
	}
	return time.Time{}
}

// kept says whether a machine with labels nodeLabels is kept for Runnel's
// work: its labels match the nodeSelector of a NodeClass. An empty
// selector matches nothing.
func kept(classes []v1alpha1.NodeClass, nodeLabels map[string]string) bool {
	for i := range classes {
		sel := classes[i].Spec.NodeSelector
		if len(sel) > 0 && labels.SelectorFromSet(sel).Matches(labels.Set(nodeLabels)) {
			return true
		}
	}
	return false
}

func (m *CostMeter) now() time.Time {
	if m.Now == nil {
		return time.Now().UTC()
	}
	return m.Now().UTC()
}

// sleepUntil waits until t by the meter's clock, or until ctx ends.
func (m *CostMeter) sleepUntil(ctx context.Context, t time.Time) error {
	if d := t.Sub(m.now()); d > 0 {
		return m.wait(ctx, d)
	}
	return ctx.Err()
}

// wait waits d, or until ctx ends.
func (m *CostMeter) wait(ctx context.Context, d time.Duration) error {
	if m.sleep != nil {
		return m.sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
