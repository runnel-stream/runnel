package operator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// startProjects runs a manager holding only a Projects, as the admin, told
// about namespace ns alone; kube-system is denied.
func startProjects(t *testing.T, ns string) *Projects {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	mgr := newTestManager(t, server.Config, ns)
	p := &Projects{Config: server.Config, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(),
		Mapper: mgr.GetRESTMapper(), Denied: []string{"kube-system"}, Probe: 200 * time.Millisecond}
	require.NoError(t, p.SetupWithManager(mgr))
	runManager(t, mgr, ctx, cancel)
	return p
}

// waitState waits for namespace ns to reach state.
func waitState(t *testing.T, p *Projects, ns string, state ProjectState) {
	t.Helper()
	require.Eventually(t, func() bool { return p.State(ns) == state }, waitTimeout, waitTick,
		"namespace %s: state %d, want %d", ns, p.State(ns), state)
}

// setLabel puts the project label on namespace ns, or removes it.
func setLabel(t *testing.T, c client.Client, ns string, on bool) {
	t.Helper()
	var obj corev1.Namespace
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: ns}, &obj))
	orig := obj.DeepCopy()
	if on {
		if obj.Labels == nil {
			obj.Labels = map[string]string{}
		}
		obj.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
	} else {
		delete(obj.Labels, names.LabelEnvironment)
	}
	require.NoError(t, c.Patch(context.Background(), &obj, client.MergeFrom(orig)))
}

// unlabelledNamespace creates a namespace without the project label.
func unlabelledNamespace(t *testing.T, c client.Client) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}
	require.NoError(t, c.Create(context.Background(), ns))
	return ns.Name
}

func TestLabelledNamespaceBecomesReady(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	p := startProjects(t, e.ns)
	waitState(t, p, e.ns, ProjectReady)
	require.Equal(t, []string{e.ns}, p.Ready())
	var pods corev1.PodList
	require.NoError(t, p.Pods().List(e.ctx, &pods, client.InNamespace(e.ns)))
}

func TestUnlabelledIsNotEnrolled(t *testing.T) {
	t.Parallel()
	ns := unlabelledNamespace(t, server.Client)
	p := startProjects(t, ns)
	require.Never(t, func() bool { return p.State(ns) != ProjectNotLabelled }, time.Second, waitTick)
	require.Empty(t, p.Ready())
	var pods corev1.PodList
	require.ErrorIs(t, p.Pods().List(context.Background(), &pods, client.InNamespace(ns)), ErrNotEnrolled)
}

func TestDeniedNamespaceIsNeverEnrolled(t *testing.T) {
	// Not parallel: it labels kube-system, which other tests do not watch.
	setLabel(t, server.Client, "kube-system", true)
	t.Cleanup(func() { setLabel(t, server.Client, "kube-system", false) })
	p := startProjects(t, "kube-system")
	require.Never(t, func() bool { return p.State("kube-system") != ProjectNotLabelled }, time.Second, waitTick)
	require.Empty(t, p.Ready())
}

func TestLabelRemovedStopsCache(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	p := startProjects(t, e.ns)
	waitState(t, p, e.ns, ProjectReady)

	setLabel(t, e.c, e.ns, false)
	waitState(t, p, e.ns, ProjectNotLabelled)
	require.Empty(t, p.Ready())
	var pods corev1.PodList
	require.ErrorIs(t, p.Pods().List(e.ctx, &pods, client.InNamespace(e.ns)), ErrNotEnrolled)
	var pod corev1.Pod
	require.ErrorIs(t, p.Pods().Get(e.ctx, e.key("x"), &pod), ErrNotEnrolled)

	// Labelled again, it is enrolled again.
	setLabel(t, e.c, e.ns, true)
	waitState(t, p, e.ns, ProjectReady)
}

func TestPodEventReachesItsRun(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	run := e.createRun("r", "")
	p := startProjects(t, e.ns)
	waitState(t, p, e.ns, ProjectReady)
	// Drain the events of the state changes.
	for quiet := false; !quiet; {
		select {
		case <-p.Events():
		case <-time.After(200 * time.Millisecond):
			quiet = true
		}
	}

	ctrlRef := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "r-node", Namespace: e.ns,
			Labels: map[string]string{names.LabelRunUID: string(run.UID)},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1alpha1.GroupVersion.String(), Kind: "Run", Name: run.Name, UID: run.UID, Controller: &ctrlRef,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox:1.36"}}},
	}
	require.NoError(t, e.c.Create(e.ctx, pod))

	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-p.Events():
			if ev.Object.GetNamespace() == e.ns && ev.Object.GetName() == run.Name {
				return
			}
		case <-deadline:
			t.Fatal("no event for the run of the pod within 5s")
		}
	}
}

func TestPodsReaderRefusesOtherNamespaces(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	p := startProjects(t, e.ns)
	waitState(t, p, e.ns, ProjectReady)

	var pods corev1.PodList
	require.Error(t, p.Pods().List(e.ctx, &pods), "a list across all namespaces")
	other := unlabelledNamespace(t, e.c)
	require.ErrorIs(t, p.Pods().List(e.ctx, &pods, client.InNamespace(other)), ErrNotEnrolled)
	var pod corev1.Pod
	require.ErrorIs(t, p.Pods().Get(e.ctx, types.NamespacedName{Namespace: other, Name: "x"}, &pod), ErrNotEnrolled)
}
