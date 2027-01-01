package api

// The machines of each NodeClass, for GET /api/nodeclasses: how many Nodes
// there are, what they hold, whether a Run works on them and since when
// none does. Everything comes from the Kubernetes API (Nodes, the Runs'
// pods, the PriceList) and from Runnel's own run history (the cost points,
// which name the machine each Run's pod was on, minute by minute); no
// cloud is asked and no cloud's label is read.
//
// One reading costs one paged list of the Nodes, one list of the Runs'
// pods (by label) per environment, one get of the PriceList and, for idle
// Nodes only, one query of the history per idleNodesPerQuery of them; and
// one or two gets for the coordinators. It serves every request for nodeCountsTTL.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/cost"
	"runnel.stream/runnel/internal/names"
)

const (
	// nodeCountsTTL is how long one reading of the cluster is served.
	nodeCountsTTL = 15 * time.Second
	// nodeCountsTimeout bounds one reading: a slow one leaves the counts
	// out, never the classes.
	nodeCountsTimeout = 10 * time.Second
	// idleQueryTimeout bounds the history's part of a reading.
	idleQueryTimeout = 5 * time.Second
	// nodePage and podPage are the most objects of one page of a list. A
	// Node is large (it lists its images), and a cluster may have
	// thousands: only what is counted is kept of a page.
	nodePage = 250
	podPage  = 500
	// idleNodesPerQuery is the most Nodes one history query names: the
	// sidecar takes 1000 parameters and 64 KiB.
	idleNodesPerQuery = 500
	// idleLookback is how far back the history is searched for the last
	// Run on a Node.
	idleLookback = 30 * 24 * time.Hour

	gpuResource = corev1.ResourceName("nvidia.com/gpu")
)

// nodeCounts are the machines of one class. BusyNodes is null when the
// Runs' pods could not be read. IdleSince is null while a Run's pod is on
// one of the Nodes, when there is no Node, and when it is not known.
type nodeCounts struct {
	// Nodes is how many Nodes carry the labels of the class's nodeSelector;
	// a Node of two classes is counted in both, and a class without a
	// nodeSelector has none.
	Nodes int `json:"nodes"`
	Ready int `json:"ready"`
	// GPUs is the sum of the Nodes' allocatable nvidia.com/gpu, and
	// ExtendedResources of every other extended resource the class names in
	// its resources.
	GPUs                int64            `json:"gpus"`
	ExtendedResources   map[string]int64 `json:"extendedResources,omitempty"`
	OldestNodeCreatedAt *time.Time       `json:"oldestNodeCreatedAt"`
	BusyNodes           *int             `json:"busyNodes"`
	IdleSince           *time.Time       `json:"idleSince"`
	// HourlyCost is what the Nodes cost per hour by the PriceList; left
	// out when there is no Node or one has no price.
	HourlyCost *float64 `json:"hourlyCost,omitempty"`
	Currency   string   `json:"currency,omitempty"`
}

// nodeReport is one reading of the cluster.
type nodeReport struct {
	asOf    time.Time
	byClass map[string]*nodeCounts
	// other is how many Nodes no class matches.
	other int
	// coordinators is nil without worker coordinators.
	coordinators *coordinatorCounts
	// message says what could not be read, "" when all was.
	message string
}

// coordinatorCounts are the coordinators of an installation with worker
// coordinators (runnel install --worker-node-selector).
type coordinatorCounts struct {
	// Workers is how many worker coordinators are ready, and Machines how
	// many machines are to run one.
	Workers  int32 `json:"workers"`
	Machines int32 `json:"machines"`
	// Base is how many base coordinators, beside the operator, are ready.
	Base int32 `json:"base"`
}

// readCoordinators counts the coordinators; nil when the installation has
// no worker coordinators.
func (a *api) readCoordinators(ctx context.Context) (*coordinatorCounts, error) {
	var ds appsv1.DaemonSet
	err := a.Reader.Get(ctx, client.ObjectKey{Namespace: names.SystemNamespace, Name: names.WorkerCoordinatorName}, &ds)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var base appsv1.Deployment
	if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: names.SystemNamespace, Name: names.CoordinatorName}, &base); err != nil {
		return nil, err
	}
	return &coordinatorCounts{Workers: ds.Status.NumberReady, Machines: ds.Status.DesiredNumberScheduled, Base: base.Status.ReadyReplicas}, nil
}

// nodeCounter makes the reports, one at a time, and keeps the last.
type nodeCounter struct {
	mu   sync.Mutex
	last *nodeReport
	key  string // the classes last was made for
}

// nodeInfo is what is kept of a Node.
type nodeInfo struct {
	name        string
	labels      map[string]string
	created     time.Time
	ready       bool
	allocatable corev1.ResourceList
	busy        bool
	// ended is when the last finished pod of a Run on it ended; zero: none
	// is left to tell.
	ended time.Time
	// quiet is the first minute from which the history has seen the Node,
	// when it never saw a Run's pod on it.
	quiet time.Time
}

// nodeReport is the report for classes, at most nodeCountsTTL old.
func (a *api) nodeReport(ctx context.Context, classes []v1alpha1.NodeClass) (*nodeReport, error) {
	var key strings.Builder
	for _, c := range classes {
		fmt.Fprintf(&key, "%s/%s/%s;", c.Name, c.UID, c.ResourceVersion)
	}
	a.nodes.mu.Lock()
	defer a.nodes.mu.Unlock()
	now := a.Now().UTC()
	if l := a.nodes.last; l != nil && a.nodes.key == key.String() && now.Sub(l.asOf) < nodeCountsTTL {
		return l, nil
	}
	ctx, cancel := context.WithTimeout(ctx, nodeCountsTimeout)
	defer cancel()
	r, err := a.readNodes(ctx, now, classes)
	if err != nil {
		return nil, err
	}
	a.nodes.last, a.nodes.key = r, key.String()
	return r, nil
}

// readNodes reads the cluster and counts.
func (a *api) readNodes(ctx context.Context, now time.Time, classes []v1alpha1.NodeClass) (*nodeReport, error) {
	nodes, err := a.listNodes(ctx, classes)
	if err != nil {
		return nil, err
	}
	r := &nodeReport{asOf: now, byClass: map[string]*nodeCounts{}}
	podsErr := a.markPods(ctx, nodes)
	if podsErr != nil {
		r.message = fmt.Sprintf("busyNodes and idleSince are unknown: the pods of the runs cannot be read: %v", podsErr)
	}
	if r.coordinators, err = a.readCoordinators(ctx); err != nil {
		if r.message != "" {
			r.message += "; "
		}
		r.message += fmt.Sprintf("the coordinators cannot be read: %v", err)
	}

	members := make([][]*nodeInfo, len(classes))
	for _, n := range nodes {
		matched := false
		for i := range classes {
			if classHas(&classes[i], n.labels) {
				members[i] = append(members[i], n)
				matched = true
			}
		}
		if !matched {
			r.other++
		}
	}

	if podsErr == nil {
		var idle []*nodeInfo
		seen := map[*nodeInfo]bool{}
		for _, m := range members {
			if slices.ContainsFunc(m, func(n *nodeInfo) bool { return n.busy }) {
				continue
			}
			for _, n := range m {
				if !seen[n] {
					seen[n] = true
					idle = append(idle, n)
				}
			}
		}
		// Without the history what the pods say stands alone.
		_ = a.markHistory(ctx, now, idle)
	}

	prices, currency := a.nodePrices(ctx)
	for i := range classes {
		c := countNodes(&classes[i], members[i], podsErr == nil)
		if c.HourlyCost = hourlyCost(members[i], prices); c.HourlyCost != nil {
			c.Currency = currency
		}
		if c.IdleSince != nil && c.IdleSince.After(now) {
			c.IdleSince = &now
		}
		r.byClass[classes[i].Name] = c
	}
	return r, nil
}

// classHas says whether a Node with labels is one of c's. A class without
// a nodeSelector has no Nodes of its own, as for the cost meter.
func classHas(c *v1alpha1.NodeClass, labels map[string]string) bool {
	for k, v := range c.Spec.NodeSelector {
		if got, ok := labels[k]; !ok || got != v {
			return false
		}
	}
	return len(c.Spec.NodeSelector) > 0
}

// extendedResources are the extended resources c names in its resources,
// but nvidia.com/gpu, which is always counted.
func extendedResources(c *v1alpha1.NodeClass) []corev1.ResourceName {
	var out []corev1.ResourceName
	for _, l := range []corev1.ResourceList{c.Spec.Resources.Requests, c.Spec.Resources.Limits} {
		for name := range l {
			domain, _, extended := strings.Cut(string(name), "/")
			if extended && domain != "kubernetes.io" && !strings.HasSuffix(domain, ".kubernetes.io") && name != gpuResource &&
				!slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}
	return out
}

// countNodes counts nodes, the Nodes of c.
func countNodes(c *v1alpha1.NodeClass, nodes []*nodeInfo, podsRead bool) *nodeCounts {
	out := &nodeCounts{Nodes: len(nodes)}
	extended := extendedResources(c)
	busy := 0
	for _, n := range nodes {
		if n.ready {
			out.Ready++
		}
		if n.busy {
			busy++
		}
		out.GPUs += quantity(n.allocatable, gpuResource)
		for _, name := range extended {
			if q := quantity(n.allocatable, name); q > 0 {
				if out.ExtendedResources == nil {
					out.ExtendedResources = map[string]int64{}
				}
				out.ExtendedResources[string(name)] += q
			}
		}
		if out.OldestNodeCreatedAt == nil || n.created.Before(*out.OldestNodeCreatedAt) {
			t := n.created
			out.OldestNodeCreatedAt = &t
		}
	}
	if podsRead {
		out.BusyNodes = &busy
		if busy == 0 {
			out.IdleSince = idleSince(nodes)
		}
	}
	return out
}

// idleSince is since when no Run's pod is on any of nodes, none of them
// busy: the end of the last one known; with none known, the first minute
// the history has seen every one of them without one (idle at least since
// then); nil when even that is not known of one of them.
func idleSince(nodes []*nodeInfo) *time.Time {
	var ended, quiet time.Time
	allSeen := len(nodes) > 0
	for _, n := range nodes {
		if n.ended.After(ended) {
			ended = n.ended
		}
		if n.quiet.IsZero() {
			allSeen = false
		} else if quiet.IsZero() || n.quiet.Before(quiet) {
			quiet = n.quiet
		}
	}
	switch {
	case !ended.IsZero():
		return &ended
	case allSeen:
		return &quiet
	}
	return nil
}

func quantity(l corev1.ResourceList, name corev1.ResourceName) int64 {
	q := l[name]
	return q.Value()
}

// hourlyCost sums the prices of nodes: nil when there is none, or one has
// no price.
func hourlyCost(nodes []*nodeInfo, prices cost.Prices) *float64 {
	if len(nodes) == 0 {
		return nil
	}
	var sum int64
	for _, n := range nodes {
		_, micros, _, ok := prices.For(n.labels)
		if !ok {
			return nil
		}
		sum += micros
	}
	m := money(sum)
	return &m
}

// nodePrices reads the PriceList; without one, or when it cannot be read,
// nothing has a price.
func (a *api) nodePrices(ctx context.Context) (cost.Prices, string) {
	var pl v1alpha1.PriceList
	if err := a.Reader.Get(ctx, client.ObjectKey{Name: priceListName}, &pl); err != nil {
		return cost.Prices{}, ""
	}
	return cost.NewPrices(&pl.Spec), pl.Spec.Currency
}

// listNodes reads the Nodes page by page, keeping of each what the counts
// for classes take.
func (a *api) listNodes(ctx context.Context, classes []v1alpha1.NodeClass) ([]*nodeInfo, error) {
	keep := []corev1.ResourceName{gpuResource}
	for i := range classes {
		keep = append(keep, extendedResources(&classes[i])...)
	}
	var out []*nodeInfo
	for next := ""; ; {
		var page corev1.NodeList
		if err := a.Reader.List(ctx, &page, client.Limit(nodePage), client.Continue(next)); err != nil {
			return nil, err
		}
		for i := range page.Items {
			n := &page.Items[i]
			info := &nodeInfo{name: n.Name, labels: n.Labels, created: n.CreationTimestamp.UTC(), allocatable: corev1.ResourceList{}}
			for _, name := range keep {
				if q, ok := n.Status.Allocatable[name]; ok {
					info.allocatable[name] = *resource.NewQuantity(q.Value(), resource.DecimalSI)
				}
			}
			for _, c := range n.Status.Conditions {
				if c.Type == corev1.NodeReady {
					info.ready = c.Status == corev1.ConditionTrue
				}
			}
			out = append(out, info)
		}
		if next = page.Continue; next == "" {
			return out, nil
		}
	}
}

// markPods marks on nodes what the pods of Runs in the projects'
// environments say: a pod that has not ended makes its Node busy, one that
// has says when. An environment not made yet, or going, whose pods the
// console may not read is passed over.
func (a *api) markPods(ctx context.Context, nodes []*nodeInfo) error {
	byName := make(map[string]*nodeInfo, len(nodes))
	for _, n := range nodes {
		byName[n.name] = n
	}
	var projects v1alpha1.ProjectList
	if err := a.Reader.List(ctx, &projects); err != nil {
		return err
	}
	for i := range projects.Items {
		for _, env := range projects.Items[i].Status.Environments {
			if env.Namespace == "" {
				continue
			}
			err := a.eachRunPod(ctx, env.Namespace, func(p *corev1.Pod) {
				if n := byName[p.Spec.NodeName]; n != nil {
					n.mark(p)
				}
			})
			if err != nil && !(apierrors.IsForbidden(err) && env.Phase != v1alpha1.EnvironmentReady) {
				return err
			}
		}
	}
	return nil
}

// eachRunPod calls f with each pod of a Run in ns.
func (a *api) eachRunPod(ctx context.Context, ns string, f func(*corev1.Pod)) error {
	for next := ""; ; {
		var page corev1.PodList
		if err := a.Reader.List(ctx, &page, client.InNamespace(ns), client.HasLabels{names.LabelRunUID},
			client.Limit(podPage), client.Continue(next)); err != nil {
			return err
		}
		for i := range page.Items {
			f(&page.Items[i])
		}
		if next = page.Continue; next == "" {
			return nil
		}
	}
}

// mark takes a Run's pod on n into account. The end of a finished pod is
// its last container's; a pod that ended without saying when (lost with
// its machine) tells nothing, nor does one from before n was made (an
// earlier machine of the same name).
func (n *nodeInfo) mark(p *corev1.Pod) {
	if p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
		n.busy = true
		return
	}
	for _, s := range p.Status.ContainerStatuses {
		if t := s.State.Terminated; t != nil && !t.FinishedAt.Time.Before(n.created) && t.FinishedAt.After(n.ended) {
			n.ended = t.FinishedAt.UTC()
		}
	}
}

// markHistory completes nodes, which have no Run's pod now, from the cost
// points of the run history, for the pods that are gone: the last minute a
// Run's pod was on the Node, to the end of that minute, or, with none, the
// first minute the Node was seen.
func (a *api) markHistory(ctx context.Context, now time.Time, nodes []*nodeInfo) error {
	if a.History == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, idleQueryTimeout)
	defer cancel()
	for part := range slices.Chunk(nodes, idleNodesPerQuery) {
		machines := make([]string, len(part))
		from := now
		for i, n := range part {
			machines[i] = n.name
			if n.created.Before(from) {
				from = n.created
			}
		}
		if limit := now.Add(-idleLookback); from.Before(limit) {
			from = limit
		}
		uses, err := a.History.machineUses(ctx, from.Truncate(time.Minute), machines)
		if err != nil {
			return err
		}
		for _, n := range part {
			u, ok := uses[n.name]
			if !ok {
				continue
			}
			born := n.created.Truncate(time.Minute)
			switch {
			case u.used == nil:
				if u.first != nil && !u.first.Before(born) {
					n.quiet = *u.first
				}
			case !u.used.Before(born) && n.ended.Before(*u.used):
				// A pod known to have ended within that minute is more exact.
				n.ended = u.used.Add(time.Minute)
			}
		}
	}
	return nil
}
