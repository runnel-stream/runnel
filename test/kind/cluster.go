//go:build kind

package kind

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// Images the test pipelines use. Both are loaded into the kind node by
// `make kind-up`; their tags are not latest, so the kubelet never pulls them.
var (
	busybox   = "busybox:1.36"
	testprogs = names.Product + "-testprogs:dev"
)

// Labels of the system Deployments' pods (deploy/base).
const appLabel = "app.kubernetes.io/name"

var (
	operatorApp    = names.OperatorName
	coordinatorApp = names.Product + "-coordinator"
)

const (
	pollEvery = 500 * time.Millisecond
	// serviceAccountWait bounds waiting for a new namespace's default
	// ServiceAccount.
	serviceAccountWait = time.Minute
	// logTail is how many log lines of each pod a failed test prints.
	logTail = "200"
	// systemLogTail is how many lines of the operator and the coordinator.
	systemLogTail = "500"
)

// env is the cluster the tests run against, set up by TestMain.
type env struct {
	root       string // the module root
	kubeconfig string // private copy of the guarded kubeconfig, in home
	kubectlBin string
	home       string // empty HOME for kubectl
	c          client.WithWatch
	storage    DevStorage
	// manifestReplicas are the replicas of the system Deployments in the
	// rendered overlay.
	manifestReplicas map[string]int32
	fwd              forwarder
}

var cluster *env

func setup() (*env, error) {
	root, err := ModuleRoot()
	if err != nil {
		return nil, err
	}
	home, err := os.MkdirTemp("", names.Product+"-kind-home-")
	if err != nil {
		return nil, err
	}
	e, err := setupIn(root, home)
	if err != nil {
		_ = os.RemoveAll(home)
	}
	return e, err
}

// setupIn sets up the env with home as kubectl's HOME and the directory of
// the private kubeconfig.
func setupIn(root, home string) (*env, error) {
	kubeconfig, cfg, err := PrivateKubeconfig(filepath.Join(root, KubeconfigPath), home)
	if err != nil {
		return nil, err
	}
	kubectl, err := exec.LookPath("kubectl")
	if err != nil {
		return nil, fmt.Errorf("kubectl is required: %w", err)
	}
	objs, err := Render(filepath.Join(root, OverlayDir))
	if err != nil {
		return nil, err
	}
	st, err := DevStorageOf(objs)
	if err != nil {
		return nil, err
	}
	scheme, err := kube.NewScheme()
	if err != nil {
		return nil, err
	}
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, err
	}
	reps := map[string]int32{}
	for _, app := range systemApps {
		d := findIn(objs, names.SystemNamespace, "Deployment", app)
		if d == nil {
			return nil, fmt.Errorf("the overlay has no Deployment %s", app)
		}
		// The rendered YAML decodes numbers as float64 or int64.
		v, found, err := unstructured.NestedFieldNoCopy(d.Object, "spec", "replicas")
		if err != nil {
			return nil, err
		}
		reps[app] = 1
		switch n := v.(type) {
		case int64:
			reps[app] = int32(n)
		case float64:
			reps[app] = int32(n)
		default:
			if found {
				return nil, fmt.Errorf("deployment %s: spec.replicas is %T", app, v)
			}
		}
	}
	return &env{root: root, kubeconfig: kubeconfig, kubectlBin: kubectl, home: home, c: c, storage: st, manifestReplicas: reps}, nil
}

// kubectl is a kubectl command bound to the private copy of the guarded
// kubeconfig (see PrivateKubeconfig) and its context.
func (e *env) kubectl(args ...string) *exec.Cmd {
	return KubectlCommand(e.kubectlBin, e.kubeconfig, e.home, args...)
}

// kubectlOutput runs kubectl and returns its combined output.
func (e *env) kubectlOutput(args ...string) (string, error) {
	out, err := e.kubectl(args...).CombinedOutput()
	return string(out), err
}

func ctx(t *testing.T) context.Context { return t.Context() }

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var nonName = regexp.MustCompile(`[^a-z0-9]+`)

// newNamespace creates a namespace for t, enrolled as a project, and
// deletes it at cleanup.
func newNamespace(t *testing.T) string {
	t.Helper()
	name := newBareNamespace(t)
	// The manifest before the label: the operator probes a labelled
	// namespace as soon as it sees the label and, while it has no access
	// there yet, only every 30 s.
	applyProject(t, name)
	labelProject(t, name)
	return name
}

// newBareNamespace creates a namespace for t that is not enrolled, and
// deletes it at cleanup.
func newBareNamespace(t *testing.T) string {
	t.Helper()
	slug := strings.Trim(nonName.ReplaceAllString(strings.ToLower(t.Name()), "-"), "-")
	if len(slug) > 40 {
		slug = strings.TrimRight(slug[:40], "-")
	}
	name := "e2e-" + slug + "-" + randHex(3)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	require.NoError(t, cluster.c.Create(ctx(t), ns))
	t.Cleanup(func() {
		err := cluster.c.Delete(context.Background(), ns, client.PropagationPolicy(metav1.DeletePropagationBackground))
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting namespace %s: %v", name, err)
		}
	})
	// Node pods run as the default ServiceAccount, which admission
	// requires to exist; a pod refused for its absence would cost an
	// attempt.
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, name, names.DefaultServiceAccount, serviceAccountWait, pollEvery))
	return name
}

// labelProject labels namespace ns as a project.
func labelProject(t *testing.T, ns string) {
	t.Helper()
	args := []string{"label", "namespace", ns, names.LabelEnvironment + "=" + names.EnvironmentEnabled}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
}

// applyProject applies the enrolment manifest deploy/project in ns.
func applyProject(t *testing.T, ns string) {
	t.Helper()
	args := []string{"apply", "-n", ns, "-k", filepath.Join(cluster.root, "deploy", "project")}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
}

// Pipeline building blocks. Every node is declared fully inline (command,
// recovery, outputs, and input where it has one), so the operator looks up
// no image: the loaded images are in no registry.

var outputPort = []v1.Output{{Name: pipeline.DefaultPort}}

// source is a node without an input.
func source(id, image string, mode v1.RecoveryMode, command ...string) v1.Node {
	return v1.Node{ID: id, Image: image, Command: command, Recovery: mode, Outputs: outputPort}
}

// sink is a node with an input.
func sink(id, image string, mode v1.RecoveryMode, command ...string) v1.Node {
	n := source(id, image, mode, command...)
	n.Input = &v1.PortSpec{}
	return n
}

// chain joins nodes in order, each node's output to the next one's input.
// lagLimits, by upstream node id, sets the limit of that node's edge.
func chain(lagLimits map[string]string, nodes ...v1.Node) v1.PipelineSpec {
	spec := v1.PipelineSpec{Nodes: nodes}
	for i := 1; i < len(nodes); i++ {
		e := v1.Edge{From: nodes[i-1].ID, Port: pipeline.DefaultPort, To: nodes[i].ID}
		if l, ok := lagLimits[e.From]; ok {
			q := resource.MustParse(l)
			e.LagLimit = &q
		}
		spec.Edges = append(spec.Edges, e)
	}
	return spec
}

func rawJSON(s string) *apiextensionsv1.JSON { return &apiextensionsv1.JSON{Raw: []byte(s)} }

func restarts(n int32) *int32 { return &n }

// startRun creates a Pipeline and a Run of it, both called name, in ns.
// params is the Run's params as JSON ("" for none). At cleanup both are
// deleted; if the test failed, the run is dumped first.
func startRun(t *testing.T, ns, name string, spec v1.PipelineSpec, params string, maxRestarts *int32) *v1.Run {
	t.Helper()
	p := &v1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: spec}
	require.NoError(t, cluster.c.Create(ctx(t), p))
	run := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: name}, MaxRestarts: maxRestarts},
	}
	if params != "" {
		run.Spec.Params = rawJSON(params)
	}
	require.NoError(t, cluster.c.Create(ctx(t), run))
	t.Cleanup(func() {
		if t.Failed() {
			dump(t, run)
		}
		bg := context.Background()
		for _, o := range []client.Object{run, p} {
			if err := cluster.c.Delete(bg, o); err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("deleting %s/%s: %v", ns, o.GetName(), err)
			}
		}
	})
	t.Logf("started run %s/%s (uid %s)", ns, name, run.UID)
	return run
}

// getRun reads run afresh.
func getRun(t *testing.T, run *v1.Run) *v1.Run {
	t.Helper()
	var r v1.Run
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: run.Namespace, Name: run.Name}, &r))
	return &r
}

func terminal(r *v1.Run) bool {
	switch r.Status.Phase {
	case v1.RunSucceeded, v1.RunFailed, v1.RunCancelled:
		return true
	}
	return false
}

// summary is a one-line view of a run's status, for failure messages.
func summary(r *v1.Run) string {
	s := fmt.Sprintf("phase %q message %q", r.Status.Phase, r.Status.Message)
	for _, n := range r.Status.Nodes {
		s += fmt.Sprintf("; %s: %s attempt %d %q", n.ID, n.Phase, n.Attempt, n.Message)
	}
	return s
}

// waitRun polls run until cond holds and returns it; it fails the test
// after timeout.
func waitRun(t *testing.T, run *v1.Run, timeout time.Duration, what string, cond func(*v1.Run) bool) *v1.Run {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		r := getRun(t, run)
		if cond(r) {
			return r
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s/%s: timed out after %v waiting for %s; %s", run.Namespace, run.Name, timeout, what, summary(r))
		}
		time.Sleep(pollEvery)
	}
}

// waitFinished waits for run to reach a terminal phase.
func waitFinished(t *testing.T, run *v1.Run, timeout time.Duration) *v1.Run {
	t.Helper()
	return waitRun(t, run, timeout, "a terminal phase", terminal)
}

// requirePhase asserts r's phase, printing its status otherwise.
func requirePhase(t *testing.T, want v1.RunPhase, r *v1.Run) {
	t.Helper()
	require.Equal(t, want, r.Status.Phase, "run %s/%s: %s", r.Namespace, r.Name, summary(r))
}

// nodeOf is node id's status in r, nil while it has none.
func nodeOf(r *v1.Run, id string) *v1.NodeStatus {
	for i := range r.Status.Nodes {
		if r.Status.Nodes[i].ID == id {
			return &r.Status.Nodes[i]
		}
	}
	return nil
}

// attempt is node id's newest attempt in r's status, 0 while unknown.
func attempt(r *v1.Run, id string) int {
	if n := nodeOf(r, id); n != nil {
		return int(n.Attempt)
	}
	return 0
}

// portOf is the status of node's output port in r, nil while unknown.
func portOf(r *v1.Run, node, port string) *v1.PortStatus {
	if n := nodeOf(r, node); n != nil {
		for i := range n.Ports {
			if n.Ports[i].Name == port {
				return &n.Ports[i]
			}
		}
	}
	return nil
}

// released is the released length of node's output port as the run's
// status last recorded it (at most one progress interval old), 0 while
// unknown.
func released(r *v1.Run, node string) int64 {
	if p := portOf(r, node, pipeline.DefaultPort); p != nil {
		return p.Bytes
	}
	return 0
}

// cancel sets spec.cancel.
func cancel(t *testing.T, run *v1.Run) {
	t.Helper()
	r := getRun(t, run)
	orig := r.DeepCopy()
	r.Spec.Cancel = true
	require.NoError(t, cluster.c.Patch(ctx(t), r, client.MergeFrom(orig)))
}

// runPods lists the pods of run.
func runPods(t *testing.T, run *v1.Run) []corev1.Pod {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(run.Namespace),
		client.MatchingLabels{names.LabelRunUID: string(run.UID)}))
	return pods.Items
}

// nodePods lists the pods of one node of run.
func nodePods(t *testing.T, run *v1.Run, node string) []corev1.Pod {
	t.Helper()
	var out []corev1.Pod
	for _, p := range runPods(t, run) {
		if p.Labels[names.LabelNode] == node {
			out = append(out, p)
		}
	}
	return out
}

// replicaPods lists the replica pods of node of run: those with a slot
// label.
func replicaPods(t *testing.T, run *v1.Run, node string) []corev1.Pod {
	t.Helper()
	return slices.DeleteFunc(nodePods(t, run, node), func(p corev1.Pod) bool { return podSlot(&p) < 0 })
}

// podSlot is a replica pod's slot, -1 for a pod without a valid slot label.
func podSlot(p *corev1.Pod) int {
	s, ok := p.Labels[names.LabelReplica]
	if !ok {
		return -1
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return -1
	}
	return n
}

// podLive reports whether p runs and is not being deleted.
func podLive(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodRunning && p.DeletionTimestamp == nil
}

func podAttempt(p *corev1.Pod) int {
	n, _ := strconv.Atoi(p.Labels[names.LabelAttempt])
	return n
}

func podFinished(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

// livePod is the pod of node's newest attempt in r when it runs and is not
// being deleted, else nil.
func livePod(t *testing.T, r *v1.Run, node string) *corev1.Pod {
	t.Helper()
	ns := nodeOf(r, node)
	if ns == nil || ns.Phase != v1.NodeRunning {
		return nil
	}
	for _, p := range nodePods(t, r, node) {
		if podAttempt(&p) == int(ns.Attempt) && p.Status.Phase == corev1.PodRunning && p.DeletionTimestamp == nil {
			return &p
		}
	}
	return nil
}

// waitLivePod waits until node runs attempt want in a live pod.
func waitLivePod(t *testing.T, run *v1.Run, node string, want int, timeout time.Duration) *corev1.Pod {
	t.Helper()
	var pod *corev1.Pod
	waitRun(t, run, timeout, fmt.Sprintf("%s attempt %d to run", node, want), func(r *v1.Run) bool {
		if attempt(r, node) != want {
			return false
		}
		pod = livePod(t, r, node)
		return pod != nil
	})
	return pod
}

// waitNoPodRunning waits until no pod of run is unfinished.
func waitNoPodRunning(t *testing.T, run *v1.Run, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var left []string
		for _, p := range runPods(t, run) {
			if !podFinished(&p) {
				left = append(left, fmt.Sprintf("%s (%s)", p.Name, p.Status.Phase))
			}
		}
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s/%s: pods still unfinished after %v: %v", run.Namespace, run.Name, timeout, left)
		}
		time.Sleep(pollEvery)
	}
}

// deletePod deletes a pod without waiting. force kills it at once
// (--grace-period=0 --force); otherwise it is terminated gracefully and
// its containers get SIGTERM.
func deletePod(t *testing.T, ns, name string, force bool) {
	t.Helper()
	args := []string{"-n", ns, "delete", "pod", name, "--wait=false"}
	if force {
		args = append(args, "--grace-period=0", "--force")
	}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
}

// systemPod is a live pod of a system Deployment, chosen at random among
// the ready ones (the coordinator runs several replicas), nil if none is
// ready.
func systemPod(t *testing.T, app string) *corev1.Pod {
	t.Helper()
	ready := readySystemPods(t, app)
	if len(ready) == 0 {
		return nil
	}
	return &ready[mrand.IntN(len(ready))]
}

// readySystemPods lists the ready pods of a system Deployment that are not
// being deleted.
func readySystemPods(t *testing.T, app string) []corev1.Pod {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(names.SystemNamespace),
		client.MatchingLabels{appLabel: app}))
	var ready []corev1.Pod
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil && podReady(&p) {
			ready = append(ready, p)
		}
	}
	return ready
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// waitSystemPod waits until the system Deployment app (its Deployment has
// the app's name) has as many ready pods other than old as it has
// replicas, and returns one of them.
func waitSystemPod(t *testing.T, app string, old types.UID, timeout time.Duration) *corev1.Pod {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var d appsv1.Deployment
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: names.SystemNamespace, Name: app}, &d))
		want := int32(1)
		if d.Spec.Replicas != nil {
			want = *d.Spec.Replicas
		}
		ready := slices.DeleteFunc(readySystemPods(t, app), func(p corev1.Pod) bool { return p.UID == old })
		if len(ready) >= int(want) && len(ready) > 0 {
			return &ready[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s has %d ready pods besides %s after %v, want %d", app, len(ready), old, timeout, want)
		}
		time.Sleep(pollEvery)
	}
}

// dump prints what a failed test needs: the run, its pods and their
// statuses, the last log lines of each pod, and the operator's and the
// coordinator's logs.
func dump(t *testing.T, run *v1.Run) {
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	ns := run.Namespace
	section("run "+ns+"/"+run.Name, "-n", ns, "get", "runs."+names.APIGroup, run.Name, "-o", "yaml")
	selector := names.LabelRunUID + "=" + string(run.UID)
	section("pods of the run", "-n", ns, "get", "pods", "-l", selector, "-o", "wide", "--show-labels")
	var pods corev1.PodList
	err := cluster.c.List(context.Background(), &pods, client.InNamespace(ns), client.MatchingLabels{names.LabelRunUID: string(run.UID)})
	if err != nil {
		t.Logf("listing pods: %v", err)
	}
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	for _, p := range pods.Items {
		var status bytes.Buffer
		fmt.Fprintf(&status, "phase %s reason %q message %q deleting %v", p.Status.Phase, p.Status.Reason, p.Status.Message, p.DeletionTimestamp != nil)
		for _, cs := range append(slices.Clone(p.Status.InitContainerStatuses), p.Status.ContainerStatuses...) {
			fmt.Fprintf(&status, "\n  %s: ready %v restarts %d state %+v", cs.Name, cs.Ready, cs.RestartCount, cs.State)
		}
		t.Logf("==== status of pod %s ====\n%s", p.Name, status.String())
		section("logs of pod "+p.Name, "-n", ns, "logs", p.Name, "--all-containers", "--prefix", "--tail", logTail)
	}
	section("events in "+ns, "-n", ns, "get", "events", "--sort-by=.lastTimestamp")
	for _, app := range []string{operatorApp, coordinatorApp} {
		section("logs of "+app, "-n", names.SystemNamespace, "logs", "-l", appLabel+"="+app,
			"--all-containers", "--prefix", "--tail", systemLogTail)
	}
}

// sizeFromEnv is the data size of the large tests: $RUNNEL_KIND_BYTES or
// 64 MiB.
func sizeFromEnv(t *testing.T) int64 {
	t.Helper()
	n, err := ParseSize(os.Getenv(envKindBytes), defaultKindBytes)
	require.NoError(t, err, envKindBytes)
	return n
}

var envKindBytes = names.EnvPrefix + "KIND_BYTES"

const defaultKindBytes = 64 << 20

// scaleSystem sets the replicas of the system Deployment app (its
// Deployment has the app's name). The caller restores them: see
// restoreSystemScale.
func scaleSystem(t *testing.T, app string, replicas int) {
	t.Helper()
	args := []string{"-n", names.SystemNamespace, "scale", "deployment/" + app, "--replicas", strconv.Itoa(replicas)}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
	t.Logf("scaled %s to %d", app, replicas)
}

// waitSystemGone waits until the system Deployment app has no pod left,
// not even one shutting down.
func waitSystemGone(t *testing.T, app string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var pods corev1.PodList
		require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(names.SystemNamespace),
			client.MatchingLabels{appLabel: app}))
		if len(pods.Items) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still has %d pods after %v", app, len(pods.Items), timeout)
		}
		time.Sleep(pollEvery)
	}
}

// waitSystemRollout waits until the system Deployment app has rolled out,
// all its replicas ready.
func waitSystemRollout(t *testing.T, app string) {
	t.Helper()
	rolloutStatus(t, app)
	waitSystemPod(t, app, "", 5*time.Minute)
}

// rolloutStatus waits with `kubectl rollout status` (usable at cleanup,
// where t's context has ended).
func rolloutStatus(t *testing.T, app string) {
	t.Helper()
	args := []string{"-n", names.SystemNamespace, "rollout", "status", "deployment/" + app, "--timeout", "5m"}
	out, err := cluster.kubectlOutput(args...)
	require.NoError(t, err, "kubectl %s: %s", strings.Join(args, " "), out)
}

// systemApps are the system Deployments a test may scale.
var systemApps = []string{operatorApp, coordinatorApp}

// restoreSystemScale reads the replicas of the operator and the
// coordinator Deployments now, before the caller scales them, and at t's
// cleanup puts each back and waits for its rollout: a failed test that
// scaled them must not leave later tests without them. The cleanup
// reports its failures with t.Errorf and goes on, so that one failure does
// not leave the other Deployment unrestored.
func restoreSystemScale(t *testing.T) {
	t.Helper()
	want := map[string]int32{}
	for _, app := range systemApps {
		var d appsv1.Deployment
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: names.SystemNamespace, Name: app}, &d))
		want[app] = 1
		if d.Spec.Replicas != nil {
			want[app] = *d.Spec.Replicas
		}
	}
	t.Cleanup(func() {
		for _, app := range systemApps {
			if err := cluster.setReplicas(app, want[app]); err != nil {
				t.Errorf("restoring %s to %d replicas: %v", app, want[app], err)
			}
		}
		for _, app := range systemApps {
			if out, err := cluster.rollout(app); err != nil {
				t.Errorf("rollout of %s: %v: %s", app, err, out)
			}
		}
	})
}

// setReplicas sets the replicas of system Deployment app, unless it has
// them already.
func (e *env) setReplicas(app string, n int32) error {
	var d appsv1.Deployment
	if err := e.c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: app}, &d); err != nil {
		return err
	}
	if d.Spec.Replicas != nil && *d.Spec.Replicas == n {
		return nil
	}
	orig := d.DeepCopy()
	d.Spec.Replicas = &n
	return e.c.Patch(context.Background(), &d, client.MergeFrom(orig))
}

// rollout waits for system Deployment app to roll out.
func (e *env) rollout(app string) (string, error) {
	return e.kubectlOutput("-n", names.SystemNamespace, "rollout", "status", "deployment/"+app, "--timeout", "5m")
}

// restoreManifestScale, at the suite's start, puts the system Deployments
// back to the replicas of the rendered overlay when they differ: a suite
// killed while a test had scaled them (a timeout panic runs no cleanup)
// would otherwise leave this one without an operator or coordinators.
func (e *env) restoreManifestScale() error {
	for app, n := range e.manifestReplicas {
		var d appsv1.Deployment
		if err := e.c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: app}, &d); err != nil {
			return err
		}
		if d.Spec.Replicas != nil && *d.Spec.Replicas == n {
			continue
		}
		have := "unset"
		if d.Spec.Replicas != nil {
			have = strconv.Itoa(int(*d.Spec.Replicas))
		}
		fmt.Fprintf(os.Stderr, "kind tests: %s has %s replicas, the manifests %d: restoring\n", app, have, n)
		if err := e.setReplicas(app, n); err != nil {
			return err
		}
		if out, err := e.rollout(app); err != nil {
			return fmt.Errorf("rollout of %s: %w: %s", app, err, out)
		}
	}
	return nil
}
