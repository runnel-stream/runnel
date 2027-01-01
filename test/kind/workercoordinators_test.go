//go:build kind

package kind

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/names"
)

// workerCoordinatorLabel marks the nodes TestWorkerCoordinators gives a
// coordinator; the test sets it and removes it.
const (
	workerCoordinatorLabel = "runnel.stream/e2e-coordinator"
	controlPlaneNode       = ClusterName + "-control-plane"
)

// labelCoordinatorNode sets workerCoordinatorLabel on node to value, or
// removes it when value is empty.
func labelCoordinatorNode(ctx context.Context, node, value string) error {
	v := "null"
	if value != "" {
		v = fmt.Sprintf("%q", value)
	}
	patch := fmt.Sprintf(`{"metadata":{"labels":{%q:%s}}}`, workerCoordinatorLabel, v)
	return cluster.c.Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}}, client.RawPatch(types.MergePatchType, []byte(patch)))
}

// coordinatorsByRole are the coordinator pods that are not being deleted:
// the worker ones by node, and the others (the base ones).
func coordinatorsByRole(t *testing.T) (workers map[string][]corev1.Pod, base []corev1.Pod) {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(names.SystemNamespace), client.MatchingLabels{appLabel: coordinatorApp}))
	workers = map[string][]corev1.Pod{}
	for _, p := range pods.Items {
		switch {
		case p.DeletionTimestamp != nil:
		case p.Labels[names.LabelCoordinatorRole] == names.CoordinatorRoleWorker:
			workers[p.Spec.NodeName] = append(workers[p.Spec.NodeName], p)
		default:
			base = append(base, p)
		}
	}
	return workers, base
}

// TestWorkerCoordinators: runnel install --worker-node-selector over the
// objects of `make kind-up` puts one coordinator on each labelled node and
// leaves one base coordinator. Both nodes of the kind cluster are labelled,
// with a value each, and the flag lists both:
// the control-plane, where the system and the run's pods are too, and the
// worker, whose taint the coordinators tolerate. A run is owned by a worker
// coordinator. Its node then loses the label, as a machine that leaves the
// pool: the other worker coordinator takes the run over, never the base
// one, and the run ends as an undisturbed one does. At cleanup the
// DaemonSet is removed, the overlay applied again and the labels removed.
func TestWorkerCoordinators(t *testing.T) {
	size := sizeFromEnv(t)
	want := undisturbedDigests(t, size)
	nodes := []string{controlPlaneNode, WorkerNode}

	// t's context has ended at cleanup. The worker coordinators go first:
	// the control-plane, which carries the system too, has CPU for the one
	// there or for the overlay's roll-outs (three coordinators at once and a
	// second operator), not for both. The base coordinator carries what
	// runs are left. Foreground: their pods are gone before the roll-outs,
	// and none is left on the worker, where the node-loss tests refuse to
	// find a system pod.
	t.Cleanup(func() {
		if out, err := cluster.kubectlOutput("-n", names.SystemNamespace, "delete", "daemonset", names.WorkerCoordinatorName,
			"--ignore-not-found", "--cascade=foreground", "--timeout", "2m"); err != nil {
			t.Errorf("deleting the DaemonSet %s: %v: %s", names.WorkerCoordinatorName, err, out)
		}
		overlay := filepath.Join(cluster.root, OverlayDir)
		if out, err := cluster.kubectlOutput("apply", "-k", overlay); err != nil {
			t.Errorf("restoring the overlay with kubectl apply -k %s: %v\n%s", overlay, err, out)
		}
		for _, app := range []string{names.OperatorName, names.CoordinatorName, names.ConsoleName} {
			if out, err := cluster.rollout(app); err != nil {
				t.Errorf("rollout of %s after restoring the overlay: %v: %s", app, err, out)
			}
		}
		for _, n := range nodes {
			if err := labelCoordinatorNode(context.Background(), n, ""); err != nil {
				t.Errorf("removing the label %s of node %s: %v", workerCoordinatorLabel, n, err)
			}
		}
	})
	// A value each, as two pools of machines have.
	for i, n := range nodes {
		require.NoError(t, labelCoordinatorNode(ctx(t), n, fmt.Sprintf("pool-%d", i)), "node %s", n)
	}

	target, err := install.LoadKubeconfig(cluster.kubeconfig, KubeContext)
	require.NoError(t, err)
	require.True(t, target.Explicit)
	require.NoError(t, requireLoopback(target.Server), "install target")
	var stdout, stderr bytes.Buffer
	// The install may wait twice: for the workers, then for the Deployments.
	ictx, cancel := context.WithTimeout(ctx(t), 2*installWait+3*time.Minute)
	defer cancel()
	code := install.Main(ictx, []string{
		"--kubeconfig", cluster.kubeconfig,
		"--context", KubeContext,
		"--dev-minio",
		"--registry", "",
		"--tag", "dev",
		"--image-pull-policy", string(corev1.PullNever),
		"--wait", installWait.String(),
		"--force-conflicts",
		"--reapply",
		"--no-rills",
		"--worker-node-selector", workerCoordinatorLabel + "=pool-0,pool-1",
		"--worker-toleration", SpotTaintKey + "=true:NoSchedule",
		"--coordinator-memory-limit", "512Mi", // two and the base fit the test VM
	}, strings.NewReader(""), &stdout, &stderr, func(string) string { return "" })
	t.Logf("runnel install:\n%s%s", stdout.String(), stderr.String())
	require.Equal(t, 0, code, "runnel install exit code; stderr: %s", stderr.String())

	// One worker coordinator per labelled node, and one base one. The pods
	// of the Deployment before may still be leaving, but are being deleted.
	workers, base := coordinatorsByRole(t)
	require.Len(t, workers, len(nodes), "nodes with a worker coordinator")
	for _, n := range nodes {
		require.Len(t, workers[n], 1, "worker coordinators on %s", n)
		require.True(t, podReady(&workers[n][0]), "%s is not ready", workers[n][0].Name)
		require.Equal(t, names.WorkerPriorityClass, workers[n][0].Spec.PriorityClassName)
		require.EqualValues(t, 1000000, *workers[n][0].Spec.Priority, "from the PriorityClass")
	}
	require.Len(t, base, 1, "base coordinators")
	require.True(t, podReady(&base[0]), "%s is not ready", base[0].Name)

	// ownerNode is the node of the worker coordinator that owns the run; ""
	// while the membership changes, and never the base coordinator.
	runs := startReplicaRuns(t, size, 1, newNamespace(t))
	ownerNode := func() string {
		owner, _ := runOwner(t, runs[0])
		_, base := coordinatorsByRole(t)
		for _, p := range base {
			require.NotEqual(t, p.Name, owner, "the base coordinator owns the run beside a worker one")
		}
		workers, _ := coordinatorsByRole(t)
		for n, ps := range workers {
			for _, p := range ps {
				if p.Name == owner {
					return n
				}
			}
		}
		return ""
	}
	var left string
	waitFor(t, time.Minute, "a worker coordinator to own the run", func() bool { left = ownerNode(); return left != "" })

	requireRunning(t, runs, size)
	began := time.Now()
	require.NoError(t, labelCoordinatorNode(ctx(t), left, ""))
	t.Logf("node %s, whose coordinator owns the run, lost the label at %s", left, began.Format("15:04:05.000"))
	waitFor(t, 2*time.Minute, "the other worker coordinator to own the run", func() bool {
		n := ownerNode()
		return n != "" && n != left
	})
	workers, base = coordinatorsByRole(t)
	require.Empty(t, workers[left], "coordinators on %s, which lost the label", left)
	require.Len(t, workers, len(nodes)-1)
	require.Len(t, base, 1)
	requireUndisturbed(t, runs, size, want, began)
}
