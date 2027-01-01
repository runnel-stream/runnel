package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
)

// countsNow is the clock of the tests of the counts.
var countsNow = time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

func ago(d time.Duration) time.Time { return countsNow.Add(-d) }

// countsEnv is the API over a fake client of objs, its lists counted and,
// with onList set, answered by it first.
type countsEnv struct {
	t      *testing.T
	a      *api
	clock  time.Time
	lists  map[string]int
	onList func(list client.ObjectList, opts *client.ListOptions) (done bool, err error)
}

func newCounts(t *testing.T, objs ...client.Object) *countsEnv {
	t.Helper()
	scheme, err := kube.NewScheme()
	require.NoError(t, err)
	e := &countsEnv{t: t, clock: countsNow, lists: map[string]int{}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			e.lists[fmt.Sprintf("%T", list)]++
			if e.onList != nil {
				var o client.ListOptions
				o.ApplyOptions(opts)
				if done, err := e.onList(list, &o); done || err != nil {
					return err
				}
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
	e.a = &api{Config: Config{Client: c, Reader: c, Now: func() time.Time { return e.clock }}}
	return e
}

// classJSON is an entry of GET /api/nodeclasses; raw says which fields
// were there.
type classJSON struct {
	Name                string           `json:"name"`
	Nodes               int              `json:"nodes"`
	Ready               int              `json:"ready"`
	GPUs                int64            `json:"gpus"`
	ExtendedResources   map[string]int64 `json:"extendedResources"`
	OldestNodeCreatedAt *time.Time       `json:"oldestNodeCreatedAt"`
	BusyNodes           *int             `json:"busyNodes"`
	IdleSince           *time.Time       `json:"idleSince"`
	HourlyCost          *float64         `json:"hourlyCost"`
	Currency            string           `json:"currency"`
	raw                 map[string]json.RawMessage
}

type classesJSON struct {
	NodeClasses  []json.RawMessage `json:"nodeClasses"`
	OtherNodes   *int              `json:"otherNodes"`
	NodesAsOf    *time.Time        `json:"nodesAsOf"`
	NodesMessage string            `json:"nodesMessage"`
	Coordinators json.RawMessage   `json:"coordinators"`
	class        map[string]classJSON
}

func (e *countsEnv) get() classesJSON {
	e.t.Helper()
	w := httptest.NewRecorder()
	e.a.listNodeClasses(w, httptest.NewRequest("GET", "/api/nodeclasses", nil))
	return readClasses(e.t, w)
}

func readClasses(t *testing.T, w *httptest.ResponseRecorder) classesJSON {
	t.Helper()
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	out := decodeBody[classesJSON](t, w)
	out.class = map[string]classJSON{}
	for _, b := range out.NodeClasses {
		var c classJSON
		require.NoError(t, json.Unmarshal(b, &c))
		require.NoError(t, json.Unmarshal(b, &c.raw))
		out.class[c.Name] = c
	}
	return out
}

func class(name string, sel map[string]string, limits ...string) *v1alpha1.NodeClass {
	nc := &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.NodeClassSpec{NodeSelector: sel}}
	for _, l := range limits {
		if nc.Spec.Resources.Limits == nil {
			nc.Spec.Resources.Limits = corev1.ResourceList{}
		}
		nc.Spec.Resources.Limits[corev1.ResourceName(l)] = resource.MustParse("1")
	}
	return nc
}

func machine(name string, age time.Duration, lbls map[string]string, alloc map[string]string) *corev1.Node {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls, CreationTimestamp: metav1.NewTime(ago(age))}}
	n.Status.Allocatable = corev1.ResourceList{"cpu": resource.MustParse("4")}
	for k, v := range alloc {
		n.Status.Allocatable[corev1.ResourceName(k)] = resource.MustParse(v)
	}
	n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	return n
}

// envs is project p with environment dev in namespace p-dev.
func envs() *v1alpha1.Project {
	return &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Status: v1alpha1.ProjectStatus{
		Environments: []v1alpha1.EnvironmentStatus{{Name: "dev", Namespace: "p-dev", Phase: v1alpha1.EnvironmentReady}}}}
}

// runPod is a Run's pod on node; ended zero: running.
func runPod(name, node string, ended time.Time) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "p-dev", Name: name, Labels: map[string]string{names.LabelRunUID: "u"}},
		Spec: corev1.PodSpec{NodeName: node}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if !ended.IsZero() {
		p.Status.Phase = corev1.PodSucceeded
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(ended)}}}}
	}
	return p
}

var (
	gpuSel = map[string]string{"pool": "gpu"}
	oneGPU = map[string]string{"nvidia.com/gpu": "1"}
)

func TestNodeCounts(t *testing.T) {
	notReady := machine("g2", 3*time.Hour, map[string]string{"pool": "gpu", "disk": "ssd"},
		map[string]string{"nvidia.com/gpu": "4", "example.com/fpga": "2"})
	notReady.Status.Conditions[0].Status = corev1.ConditionFalse
	e := newCounts(t,
		class("gpu", gpuSel, "nvidia.com/gpu", "example.com/fpga"),
		class("ssd", map[string]string{"disk": "ssd"}),
		class("none", map[string]string{"pool": "none"}),
		class("anywhere", nil),
		machine("g1", time.Hour, gpuSel, oneGPU),
		notReady,
		machine("s1", time.Minute, map[string]string{"disk": "ssd"}, nil),
		machine("o1", time.Hour, map[string]string{"pool": "system"}, nil),
		machine("o2", time.Hour, nil, nil),
	)
	got := e.get()
	require.Empty(t, got.NodesMessage)
	require.Equal(t, countsNow, *got.NodesAsOf)

	gpu := got.class["gpu"]
	require.Equal(t, 2, gpu.Nodes)
	require.Equal(t, 1, gpu.Ready)
	require.EqualValues(t, 5, gpu.GPUs)
	require.Equal(t, map[string]int64{"example.com/fpga": 2}, gpu.ExtendedResources)
	require.Equal(t, ago(3*time.Hour), *gpu.OldestNodeCreatedAt)
	require.NotContains(t, gpu.raw, "hourlyCost")

	// g2 is a node of both classes; a resource the class does not name is
	// not shown.
	ssd := got.class["ssd"]
	require.Equal(t, 2, ssd.Nodes)
	require.EqualValues(t, 4, ssd.GPUs)
	require.NotContains(t, ssd.raw, "extendedResources")

	for _, name := range []string{"none", "anywhere"} {
		c := got.class[name]
		require.Zero(t, c.Nodes, name)
		require.Equal(t, 0, *c.BusyNodes, name)
		require.Equal(t, "null", string(c.raw["oldestNodeCreatedAt"]), name)
		require.Equal(t, "null", string(c.raw["idleSince"]), name)
	}

	// The rest is a number, never a class a picker could offer.
	require.Equal(t, 2, *got.OtherNodes)
	require.Len(t, got.NodeClasses, 4)
}

func TestNodeCountsBusyAndIdle(t *testing.T) {
	objs := func(pods ...client.Object) []client.Object {
		return append(pods, class("gpu", gpuSel), envs(), machine("g1", 2*time.Hour, gpuSel, oneGPU), machine("g2", 2*time.Hour, gpuSel, oneGPU))
	}
	unlabelled := runPod("web", "g1", time.Time{})
	unlabelled.Labels = nil
	pending := runPod("pending", "", time.Time{})
	pending.Status.Phase = corev1.PodPending
	lost := runPod("lost", "g1", ago(time.Minute))
	lost.Status.Phase, lost.Status.ContainerStatuses = corev1.PodFailed, nil

	for name, tc := range map[string]struct {
		pods []client.Object
		busy int
		idle time.Time
	}{
		"busy":                     {[]client.Object{runPod("a", "g1", time.Time{}), runPod("b", "g1", time.Time{}), runPod("c", "g2", ago(time.Hour))}, 1, time.Time{}},
		"idle since the last end":  {[]client.Object{runPod("a", "g1", ago(50*time.Minute)), runPod("b", "g2", ago(42*time.Minute))}, 0, ago(42 * time.Minute)},
		"no pod left":              {nil, 0, time.Time{}},
		"not a run's pod":          {[]client.Object{unlabelled}, 0, time.Time{}},
		"not on a node":            {[]client.Object{pending}, 0, time.Time{}},
		"an end that is not known": {[]client.Object{lost}, 0, time.Time{}},
		"an earlier node's pod":    {[]client.Object{runPod("a", "g1", ago(3*time.Hour))}, 0, time.Time{}},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCounts(t, objs(tc.pods...)...).get().class["gpu"]
			require.Equal(t, tc.busy, *c.BusyNodes)
			if tc.idle.IsZero() {
				require.Equal(t, "null", string(c.raw["idleSince"]))
				return
			}
			require.Equal(t, tc.idle, *c.IdleSince)
		})
	}
}

// Pods that are gone: the cost points say when a Run's pod was last on the
// node.
func TestNodeCountsIdleFromHistory(t *testing.T) {
	use := func(node, line string, at time.Time) costPoint { return costPoint{TS: at, Line: line, Machine: node} }
	for name, tc := range map[string]struct {
		pods   []client.Object
		points []costPoint
		down   bool
		want   time.Time
	}{
		"the end of the last minute of use": {points: []costPoint{use("g1", "project", ago(50*time.Minute)), use("g1", "project", ago(43*time.Minute)),
			use("g1", "idle", ago(42*time.Minute)), use("g2", "idle", ago(100*time.Minute))}, want: ago(42 * time.Minute)},
		"a pod ended in that minute": {pods: []client.Object{runPod("a", "g1", ago(43*time.Minute-20*time.Second))},
			points: []costPoint{use("g1", "project", ago(43*time.Minute))}, want: ago(43*time.Minute - 20*time.Second)},
		"a later use than the pod left": {pods: []client.Object{runPod("a", "g1", ago(80*time.Minute))},
			points: []costPoint{use("g1", "project", ago(43*time.Minute))}, want: ago(42 * time.Minute)},
		"never used": {points: []costPoint{use("g1", "idle", ago(90*time.Minute)), use("g1", "idle", ago(5*time.Minute)),
			use("g2", "system", ago(100*time.Minute))}, want: ago(100 * time.Minute)},
		"one node never seen":        {points: []costPoint{use("g1", "idle", ago(90*time.Minute))}},
		"an earlier node of a name":  {points: []costPoint{use("g1", "project", ago(5*time.Hour)), use("g2", "idle", ago(90*time.Minute))}},
		"another machine":            {points: []costPoint{use("x", "project", ago(5*time.Minute))}},
		"no history, a pod left":     {down: true, pods: []client.Object{runPod("a", "g1", ago(80*time.Minute))}, want: ago(80 * time.Minute)},
		"no history and no pod left": {down: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newCounts(t, append(tc.pods, class("gpu", gpuSel), envs(),
				machine("g1", 2*time.Hour, gpuSel, oneGPU), machine("g2", 3*time.Hour, gpuSel, oneGPU))...)
			side := newFakeSidecar(t)
			side.down = tc.down
			side.addCost(tc.points...)
			var err error
			e.a.History, err = NewHistory(side.srv.URL)
			require.NoError(t, err)
			c := e.get().class["gpu"]
			require.Equal(t, 0, *c.BusyNodes)
			if tc.want.IsZero() {
				require.Nil(t, c.IdleSince)
				return
			}
			require.NotNil(t, c.IdleSince)
			require.Equal(t, tc.want, *c.IdleSince)
		})
	}
}

func TestNodeCountsCost(t *testing.T) {
	list := &v1alpha1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: names.PriceListName}, Spec: v1alpha1.PriceListSpec{
		Currency: "USD", Machines: []v1alpha1.MachinePrice{{Name: "gpu", NodeSelector: gpuSel, PerHour: "0.25"}}}}
	got := newCounts(t, list, class("gpu", gpuSel), class("ssd", map[string]string{"disk": "ssd"}), class("none", map[string]string{"a": "b"}),
		machine("g1", time.Hour, gpuSel, nil), machine("g2", time.Hour, map[string]string{"pool": "gpu", "disk": "ssd"}, nil),
		machine("s1", time.Hour, map[string]string{"disk": "ssd"}, nil)).get()
	require.Equal(t, 0.5, *got.class["gpu"].HourlyCost)
	require.Equal(t, "USD", got.class["gpu"].Currency)
	require.NotContains(t, got.class["ssd"].raw, "hourlyCost", "s1 has no price")
	require.NotContains(t, got.class["none"].raw, "hourlyCost", "no node")
}

// What cannot be read is left out and said; the classes are always there.
func TestNodeCountsUnreadable(t *testing.T) {
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "x"}, "", errors.New("no"))
	objs := []client.Object{class("gpu", gpuSel), envs(), machine("g1", time.Hour, gpuSel, oneGPU)}

	e := newCounts(t, objs...)
	e.onList = func(l client.ObjectList, _ *client.ListOptions) (bool, error) {
		if _, ok := l.(*corev1.NodeList); ok {
			return true, forbidden
		}
		return false, nil
	}
	got := e.get()
	require.Contains(t, got.NodesMessage, "may not list nodes")
	require.Nil(t, got.OtherNodes)
	require.Nil(t, got.NodesAsOf)
	require.NotContains(t, got.class["gpu"].raw, "nodes")

	pods := func(l client.ObjectList, _ *client.ListOptions) (bool, error) {
		if _, ok := l.(*corev1.PodList); ok {
			return true, forbidden
		}
		return false, nil
	}
	e = newCounts(t, objs...)
	e.onList = pods
	got = e.get()
	require.Contains(t, got.NodesMessage, "busyNodes and idleSince are unknown")
	require.Equal(t, 1, got.class["gpu"].Nodes)
	require.Equal(t, "null", string(got.class["gpu"].raw["busyNodes"]))
	require.Nil(t, got.class["gpu"].IdleSince)

	// An environment that is still being made is no failure.
	p := envs()
	p.Status.Environments[0].Phase = v1alpha1.EnvironmentCreating
	e = newCounts(t, class("gpu", gpuSel), p, machine("g1", time.Hour, gpuSel, oneGPU))
	e.onList = pods
	got = e.get()
	require.Empty(t, got.NodesMessage)
	require.Equal(t, 0, *got.class["gpu"].BusyNodes)
}

// The Nodes come in pages and the pods by label; one reading serves the
// requests of nodeCountsTTL, unless the classes change.
func TestNodeCountsReads(t *testing.T) {
	e := newCounts(t, class("gpu", gpuSel), envs())
	pages := map[string]*corev1.NodeList{
		"":  {ListMeta: metav1.ListMeta{Continue: "2"}, Items: []corev1.Node{*machine("g1", time.Hour, gpuSel, oneGPU)}},
		"2": {Items: []corev1.Node{*machine("g2", time.Hour, gpuSel, oneGPU)}},
	}
	e.onList = func(l client.ObjectList, o *client.ListOptions) (bool, error) {
		switch l := l.(type) {
		case *corev1.NodeList:
			require.EqualValues(t, nodePage, o.Limit)
			pages[o.Continue].DeepCopyInto(l)
			return true, nil
		case *corev1.PodList:
			require.Equal(t, "p-dev", o.Namespace)
			require.Equal(t, names.LabelRunUID, o.LabelSelector.String())
			require.EqualValues(t, podPage, o.Limit)
		}
		return false, nil
	}
	require.Equal(t, 2, e.get().class["gpu"].Nodes)
	require.Equal(t, 2, e.lists["*v1.NodeList"])
	require.Equal(t, 1, e.lists["*v1.PodList"])

	e.clock = e.clock.Add(nodeCountsTTL - time.Second)
	require.Equal(t, countsNow, *e.get().NodesAsOf)
	require.Equal(t, 2, e.lists["*v1.NodeList"])

	require.NoError(t, e.a.Client.Create(t.Context(), class("more", gpuSel)))
	require.Equal(t, 2, e.get().class["more"].Nodes)
	require.Equal(t, 4, e.lists["*v1.NodeList"])

	e.clock = e.clock.Add(nodeCountsTTL)
	require.Equal(t, e.clock, *e.get().NodesAsOf)
	require.Equal(t, 6, e.lists["*v1.NodeList"])
}

// The statement names at most idleNodesPerQuery nodes.
func TestNodeCountsHistoryPages(t *testing.T) {
	e := newCounts(t)
	side := newFakeSidecar(t)
	var err error
	e.a.History, err = NewHistory(side.srv.URL)
	require.NoError(t, err)
	nodes := make([]*nodeInfo, idleNodesPerQuery+1)
	for i := range nodes {
		nodes[i] = &nodeInfo{name: fmt.Sprintf("n%d", i), created: ago(time.Hour)}
	}
	last := nodes[len(nodes)-1]
	side.addCost(costPoint{TS: ago(10 * time.Minute), Line: "project", Machine: last.name})
	require.NoError(t, e.a.markHistory(t.Context(), countsNow, nodes))
	require.Equal(t, ago(9*time.Minute), last.ended)
	require.Len(t, side.queries, 2)
	require.False(t, slices.ContainsFunc(nodes[:idleNodesPerQuery], func(n *nodeInfo) bool { return !n.ended.IsZero() }))
}

// The coordinators are there only with worker coordinators; what cannot be
// read is said and leaves the rest.
func TestNodeCountsCoordinators(t *testing.T) {
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Namespace: names.SystemNamespace, Name: name}
	}
	dep := &appsv1.Deployment{ObjectMeta: meta(names.CoordinatorName), Status: appsv1.DeploymentStatus{ReadyReplicas: 1}}
	got := newCounts(t, class("gpu", gpuSel), dep).get()
	require.Empty(t, got.Coordinators)
	require.Empty(t, got.NodesMessage)

	ds := &appsv1.DaemonSet{ObjectMeta: meta(names.WorkerCoordinatorName), Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 3, NumberReady: 2}}
	got = newCounts(t, class("gpu", gpuSel), dep, ds).get()
	require.JSONEq(t, `{"workers":2,"machines":3,"base":1}`, string(got.Coordinators))
	require.Empty(t, got.NodesMessage)

	got = newCounts(t, class("gpu", gpuSel), ds, machine("g1", time.Hour, gpuSel, oneGPU)).get()
	require.Empty(t, got.Coordinators)
	require.Contains(t, got.NodesMessage, "the coordinators cannot be read")
	require.Equal(t, 1, got.class["gpu"].Nodes)
}
