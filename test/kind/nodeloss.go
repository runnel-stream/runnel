//go:build kind

package kind

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// Helpers of the node-loss tests: they place a run's pods on the worker
// node WorkerNode (onSpot), kill its container (loseWorker) and start it
// again (restoreWorker). Docker is reached only through DockerCommand, and
// a container is killed or started only after OwnWorker accepted a fresh
// inspect of it, by its verified ID once one is recorded (WorkerByID).

// lossKind is how a test loses the worker.
type lossKind string

const (
	// lossDeleted kills the worker's container, then deletes its Node
	// object, as a cloud does when it reclaims a spot instance.
	lossDeleted lossKind = "deleted"
	// lossUnreachable kills the worker's container; its Node object stays
	// and goes NotReady once Kubernetes notices.
	lossUnreachable lossKind = "unreachable"
	// lossBlip kills the worker's container and starts it again after
	// blipPause, before Kubernetes notices.
	lossBlip lossKind = "blip"
)

const (
	blipPause = 3 * time.Second
	// workerRestoreWait bounds waiting for the worker's Node to be back and
	// Ready after its container started.
	workerRestoreWait = 5 * time.Minute
	// workerReadyWait bounds requireWorker's wait for a worker whose
	// container runs but whose Node is not ready yet (slow to join, still
	// booting after the previous test).
	workerReadyWait = 2 * time.Minute
	// absentRepairAfter is how long the container may run with no Node
	// object before ensureWorker kills and starts it once (see there).
	absentRepairAfter = 90 * time.Second
	// repairWait is the fresh bound ensureWorker gives the kubelet to boot
	// and register after that repair, counted from after its Docker calls.
	repairWait = 2 * time.Minute
	// addressGrace is how long a freshly Ready Node may report another
	// address than the container's before ensureWorker gives up on it.
	addressGrace = 30 * time.Second
	// networkWait bounds ensureWorker's wait, once the worker's Node is
	// Ready, for its kindnet and kube-proxy pods to run and be Ready again.
	networkWait = 2 * time.Minute
	// dockerWait bounds one Docker command.
	dockerWait = time.Minute
	// apiWait bounds one API call of the restore, which may run as a
	// cleanup, where t's context has ended.
	apiWait = 30 * time.Second
	// lossToleration is the tolerationSeconds of onSpot's tolerations of
	// an unreachable or not-ready node.
	lossToleration = int64(5)
	recreateHint   = "recreate the cluster: make kind-down kind-up"
)

// workerCleanups records the tests that registered restoreWorker, so that
// it is registered once per test and loseWorker can insist on it.
var workerCleanups struct {
	sync.Mutex
	m map[*testing.T]bool
}

// worker is what this process knows of the worker's container: the ID
// verified against the kubeconfig's Node (WorkerDockerAllowed has the
// rules), and, once a repair or an address change made the worker
// unusable, the error every later requireWorker and restore fails with at
// once instead of repeating the waits.
var worker struct {
	sync.Mutex
	id     string
	broken error
	// podCIDR is the worker Node's spec.podCIDR as last logged
	// (logPodCIDR).
	podCIDR string
}

// recordWorkerID records id as the verified container, the first time; a
// later different id is refused.
func recordWorkerID(id string) error {
	worker.Lock()
	defer worker.Unlock()
	if worker.id == "" {
		worker.id = id
		return nil
	}
	if worker.id != id {
		return fmt.Errorf("container %s is %s, not %s, the one whose address matched the Node earlier in this process",
			WorkerNode, shortID(id), shortID(worker.id))
	}
	return nil
}

func workerID() string {
	worker.Lock()
	defer worker.Unlock()
	return worker.id
}

func workerBroken() error {
	worker.Lock()
	defer worker.Unlock()
	return worker.broken
}

// markWorkerBroken records err, with the recreate hint, as the reason the
// worker is unusable for the rest of this process, and returns it.
func markWorkerBroken(err error) error {
	err = fmt.Errorf("%w: %s", err, recreateHint)
	worker.Lock()
	defer worker.Unlock()
	if worker.broken == nil {
		worker.broken = err
	}
	return err
}

func workerCleanupRegistered(t *testing.T) bool {
	workerCleanups.Lock()
	defer workerCleanups.Unlock()
	return workerCleanups.m[t]
}

// requireWorker checks that the worker node is there to be killed and
// registers its restore.
//
//   - No worker container at all (a cluster created before the worker
//     existed): it fails at once with the recreate message, rather than
//     leave a test waiting on a Pending pod.
//   - The container stopped (a suite that ended without its cleanups, as a
//     go test timeout does): it starts it and waits, as restoreWorker does.
//   - The container runs but its Node is absent or not ready yet (slow to
//     join, still booting): it waits up to workerReadyWait and then fails
//     naming that state.
//   - The Node lacks the spot label or taint: the recreate message.
//   - An earlier test of this process found the worker beyond repair
//     (markWorkerBroken): that error, at once.
//
// It then fails if any pod of runnel-system or runnel-otel (coordinator,
// operator, MinIO, the OTLP receiver) is scheduled on the worker, since
// killing the worker would kill those too.
//
// Last it registers restoreWorker with t.Cleanup, once per test. Cleanups
// run last-in first-out, and a node-loss test calls newNamespace before
// requireWorker, so the worker is started again before the test's
// namespace is deleted: a namespace whose pods sit on a dead node would
// wait for them, and later tests need the worker Ready even when this one
// failed half-way.
func requireWorker(t *testing.T) {
	t.Helper()
	if err := workerBroken(); err != nil {
		t.Fatalf("the worker %s: %v", WorkerNode, err)
	}
	c, err := inspectWorker()
	switch {
	case errors.Is(err, errNoWorkerContainer):
		t.Fatalf("the cluster has no worker %s: %s", WorkerNode, recreateHint)
	case err != nil:
		t.Fatalf("the worker %s: %v", WorkerNode, err)
	case !c.Running:
		t.Logf("the worker's container %s is stopped (a suite that ended without its cleanups?): starting it", WorkerNode)
		if err := ensureWorker(workerRestoreWait, t.Logf, true); err != nil {
			t.Fatalf("restoring the worker: %v", err)
		}
	default:
		if err := ensureWorker(workerReadyWait, t.Logf, false); err != nil {
			t.Fatalf("the worker's container %s runs: %v", WorkerNode, err)
		}
	}
	logPodCIDR(t.Logf)
	for _, ns := range []string{names.SystemNamespace, OTLPSinkNamespace} {
		var pods corev1.PodList
		if err := cluster.c.List(ctx(t), &pods, client.InNamespace(ns)); err != nil {
			t.Fatalf("listing pods of %s: %v", ns, err)
		}
		for _, p := range pods.Items {
			if p.Spec.NodeName == WorkerNode {
				t.Fatalf("pod %s/%s runs on the worker %s, which the test would kill: no system pod may tolerate the taint %s",
					ns, p.Name, WorkerNode, SpotTaintKey)
			}
		}
	}
	workerCleanups.Lock()
	if workerCleanups.m == nil {
		workerCleanups.m = map[*testing.T]bool{}
	}
	first := !workerCleanups.m[t]
	workerCleanups.m[t] = true
	workerCleanups.Unlock()
	if first {
		t.Cleanup(func() {
			workerCleanups.Lock()
			delete(workerCleanups.m, t)
			workerCleanups.Unlock()
			restoreWorker(t)
		})
	}
}

// onSpot places node n's pods on the worker: a selector of SpotLabel, a
// toleration of the spot taint, and tolerations of an unreachable or
// not-ready node for lossToleration seconds instead of Kubernetes' default
// 300, so that a lost pod is evicted soon.
func onSpot(n v1.Node) v1.Node {
	sel := map[string]string{}
	for k, v := range n.NodeSelector {
		sel[k] = v
	}
	sel[SpotLabel] = SpotLabelValue
	n.NodeSelector = sel
	secs := lossToleration
	n.Tolerations = append(slices.Clone(n.Tolerations),
		corev1.Toleration{Key: SpotTaintKey, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		corev1.Toleration{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &secs},
		corev1.Toleration{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &secs},
	)
	return n
}

// loseWorker kills the worker's container while the pods live run on it,
// and returns the time of the kill (this machine's clock, taken just
// before `docker kill`). It fails unless requireWorker registered the
// restore for t, and unless live holds at least one pod and each, read
// afresh, is on the worker, Running and not being deleted: a loss that
// lands when nothing runs there proves nothing. Before the kill, the
// container's address on the kind network must be the Node's InternalIP
// (CheckWorkerIP), so that the container killed is the node of this
// cluster's kubeconfig. For lossDeleted it then deletes the worker's Node
// object; for lossBlip it starts the container again after blipPause.
func loseWorker(t *testing.T, kind lossKind, live []corev1.Pod) time.Time {
	t.Helper()
	if !workerCleanupRegistered(t) {
		t.Fatalf("lose the worker (%s): call requireWorker first, so that the worker is restored at cleanup", kind)
	}
	if len(live) == 0 {
		t.Fatalf("lose the worker (%s): no live pod of the run given", kind)
	}
	for _, lp := range live {
		var p corev1.Pod
		if err := cluster.c.Get(ctx(t), types.NamespacedName{Namespace: lp.Namespace, Name: lp.Name}, &p); err != nil {
			t.Fatalf("lose the worker (%s): reading pod %s/%s: %v", kind, lp.Namespace, lp.Name, err)
		}
		switch {
		case p.Spec.NodeName != WorkerNode:
			t.Fatalf("lose the worker (%s): pod %s/%s is on node %q, not %s", kind, p.Namespace, p.Name, p.Spec.NodeName, WorkerNode)
		case !podLive(&p):
			t.Fatalf("lose the worker (%s): pod %s/%s is not live (phase %s, deleting %v)", kind, p.Namespace, p.Name, p.Status.Phase, p.DeletionTimestamp != nil)
		}
	}
	c, err := inspectWorker()
	if err != nil {
		t.Fatalf("lose the worker (%s): %v", kind, err)
	}
	if !c.Running {
		t.Fatalf("lose the worker (%s): its container %s is not running", kind, WorkerNode)
	}
	var n corev1.Node
	if err := cluster.c.Get(ctx(t), types.NamespacedName{Name: WorkerNode}, &n); err != nil {
		t.Fatalf("lose the worker (%s): reading node %s: %v", kind, WorkerNode, err)
	}
	if err := CheckWorkerIP(c, &n); err != nil {
		t.Fatalf("lose the worker (%s): refusing the kill: %v", kind, err)
	}
	if err := recordWorkerID(c.ID); err != nil {
		t.Fatalf("lose the worker (%s): refusing the kill: %v", kind, err)
	}
	if err := WorkerDockerAllowed("kill", workerID(), c, false); err != nil {
		t.Fatalf("lose the worker (%s): %v", kind, err)
	}
	target, err := WorkerByID(c, workerID())
	if err != nil {
		t.Fatalf("lose the worker (%s): %v", kind, err)
	}
	at := time.Now()
	if out, err := runDocker("kill", target); err != nil {
		t.Fatalf("lose the worker (%s): docker kill %s: %v: %s", kind, WorkerNode, err, out)
	}
	t.Logf("killed the worker %s (%s) with %d live pods of the run on it", WorkerNode, kind, len(live))
	switch kind {
	case lossDeleted:
		if err := cluster.c.Delete(ctx(t), &n); err != nil && !apierrors.IsNotFound(err) {
			t.Fatalf("lose the worker (%s): deleting node %s: %v", kind, WorkerNode, err)
		}
		t.Logf("deleted the Node object %s", WorkerNode)
	case lossBlip:
		time.Sleep(blipPause)
		// The stopped container has no address to compare with the Node's;
		// OwnWorker and the verified ID are checked here, and the address
		// once it runs again (restoreWorker waits for the Node to carry it).
		c, err := inspectWorker()
		if err != nil {
			t.Fatalf("lose the worker (%s): %v", kind, err)
		}
		if err := WorkerDockerAllowed("start", workerID(), c, false); err != nil {
			t.Fatalf("lose the worker (%s): %v", kind, err)
		}
		target, err := WorkerByID(c, workerID())
		if err != nil {
			t.Fatalf("lose the worker (%s): %v", kind, err)
		}
		if out, err := runDocker("start", target); err != nil {
			t.Fatalf("lose the worker (%s): docker start %s: %v: %s", kind, WorkerNode, err, out)
		}
		t.Logf("started the worker %s again after %v", WorkerNode, blipPause)
	case lossUnreachable:
	default:
		t.Fatalf("lose the worker: unknown kind %q", kind)
	}
	return at
}

// restoreWorker starts the worker's container unless it runs, then waits
// up to workerRestoreWait for its Node to be the worker again, and up to
// networkWait for its network pods, as ensureWorker describes. It is safe
// to call when the worker was never lost, after a blip, or when it was
// restored already. Once the worker is marked broken it fails at once with
// t.Fatalf; called from a cleanup, that ends this cleanup only (the testing
// package runs the remaining ones, Go issue 41355).
func restoreWorker(t *testing.T) {
	t.Helper()
	if err := ensureWorker(workerRestoreWait, t.Logf, false); err != nil {
		t.Fatalf("restoring the worker: %v", err)
	}
	logPodCIDR(t.Logf)
}

// logPodCIDR logs the worker Node's spec.podCIDR with the one logged before
// in this process: a Node deleted and registered again may get another
// range, which the CNI on the node must follow.
func logPodCIDR(logf func(string, ...any)) {
	n, err := getWorkerNode()
	if err != nil {
		logf("NODELOSS-INFO podCIDR: reading node %s: %v", WorkerNode, err)
		return
	}
	worker.Lock()
	before := worker.podCIDR
	worker.podCIDR = n.Spec.PodCIDR
	worker.Unlock()
	if before == "" {
		before = "-"
	}
	logf("NODELOSS-INFO podCIDR before=%s after=%s", before, n.Spec.PodCIDR)
}

// networkPods are the name prefixes of the DaemonSet pods kind runs on
// every node for its network: the CNI (kindnet) and the service proxy.
var networkPods = []string{"kindnet", "kube-proxy"}

// waitWorkerNetwork waits up to networkWait until, for each prefix of
// networkPods, a DaemonSet pod of kube-system scheduled on the worker is
// Ready, not being deleted, with every container running and ready since
// the worker's container c last started (a status left from before a kill
// does not pass). A Node is Ready as soon as its kubelet reports, before
// the CNI on it has caught up; pods started meanwhile may lack a network.
func waitWorkerNetwork(c WorkerContainer, logf func(string, ...any)) error {
	// Container start times are reported in whole seconds.
	since := c.StartedAt.Truncate(time.Second)
	began := time.Now()
	deadline := began.Add(networkWait)
	for {
		why := ""
		lctx, cancel := context.WithTimeout(context.Background(), apiWait)
		var pods corev1.PodList
		err := cluster.c.List(lctx, &pods, client.InNamespace(metav1.NamespaceSystem))
		cancel()
		if err != nil {
			why = "listing " + metav1.NamespaceSystem + ": " + err.Error()
		} else {
			for _, prefix := range networkPods {
				if why = networkPodProblem(pods.Items, prefix, since); why != "" {
					break
				}
			}
		}
		if why == "" {
			logf("the worker's network pods %v are Ready (waited %v)", networkPods, time.Since(began).Round(time.Second))
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("node %s is Ready, but its network is not after %v: %s", WorkerNode, networkWait, why)
		}
		time.Sleep(pollEvery)
	}
}

// networkPodProblem is why no DaemonSet pod called prefix-… on the worker,
// among pods, is Ready with every container running and ready since since;
// "" when one is.
func networkPodProblem(pods []corev1.Pod, prefix string, since time.Time) string {
	why := fmt.Sprintf("no %s pod on it", prefix)
	for i := range pods {
		p := &pods[i]
		if p.Spec.NodeName != WorkerNode || !strings.HasPrefix(p.Name, prefix+"-") ||
			!slices.ContainsFunc(p.OwnerReferences, func(o metav1.OwnerReference) bool { return o.Kind == "DaemonSet" }) {
			continue
		}
		if p.DeletionTimestamp != nil {
			why = fmt.Sprintf("pod %s is being deleted", p.Name)
			continue
		}
		if len(p.Status.ContainerStatuses) == 0 {
			why = fmt.Sprintf("pod %s reports no container", p.Name)
			continue
		}
		fresh := ""
		for _, cs := range p.Status.ContainerStatuses {
			if cs.State.Running == nil || cs.State.Running.StartedAt.Time.Before(since) || !cs.Ready {
				fresh = fmt.Sprintf("pod %s: container %s is not running and ready since the worker started at %s (state %+v, ready %v)",
					p.Name, cs.Name, since.UTC().Format(time.RFC3339), cs.State, cs.Ready)
				break
			}
		}
		switch {
		case fresh != "":
			why = fresh
		case !podReady(p):
			why = fmt.Sprintf("pod %s is not Ready", p.Name)
		default:
			return ""
		}
	}
	return why
}

// ensureWorker starts the worker's container unless it runs, then waits up
// to wait for its Node to exist and to be the worker as WorkerNodeProblem
// has it: Ready by a kubelet report after the container's last start (a
// Ready left from before a kill, or the unreachable and not-ready taints,
// do not pass), at the container's address, with the spot label and
// taint. A deleted Node comes back because the kubelet registers it at its
// start, with the label and taint of its own flags (kind-config.yaml).
// When the wait passes, the container's ID is recorded as verified
// (recordWorkerID); a running container other than the verified one is
// refused, and every kill and start follows WorkerDockerAllowed, with
// unverifiedStart passed on.
//
// Before a start the container is stopped and has no address, so the
// address check of a start is the wait's: the Node must carry the
// container's new address before it passes. If the Node is freshly Ready
// at another address for addressGrace, Docker gave the restarted
// container a new address, which kind cannot follow: the error says so and
// the worker is marked broken.
//
// The kubelet registers only at its start. If the container runs and the
// Node object stays absent for absentRepairAfter (the Node deleted while
// the container ran, as when a blip and a deletion overlap), the kubelet
// will not register again: ensureWorker kills and starts the container
// once (no Node, so no address to compare: the verified ID stands in for
// it), and waits again, at least repairWait from after the repair. If the
// Node is still not there, the worker is marked broken and the error says
// to recreate the cluster.
//
// Every API call has its own deadline, apiWait, and none uses a test's
// context: it runs as a cleanup too.
func ensureWorker(wait time.Duration, logf func(string, ...any), unverifiedStart bool) error {
	if err := workerBroken(); err != nil {
		return err
	}
	c, err := inspectWorker()
	if err != nil {
		return err
	}
	if id := workerID(); id != "" && c.ID != id {
		return fmt.Errorf("container %s is %s, not %s, the one whose address matched the Node earlier in this process",
			WorkerNode, shortID(c.ID), shortID(id))
	}
	if !c.Running {
		if c, err = startWorker(unverifiedStart); err != nil {
			return err
		}
		logf("started the worker %s", WorkerNode)
	}
	deadline := time.Now().Add(wait)
	var absentSince, addressSince time.Time
	repaired := false
	for {
		n, err := getWorkerNode()
		absent := apierrors.IsNotFound(err)
		why := ""
		switch {
		case absent:
			why = "has no Node object"
			addressSince = time.Time{}
			if absentSince.IsZero() {
				absentSince = time.Now()
			}
			if !repaired && time.Since(absentSince) > absentRepairAfter {
				logf("the worker's container %s runs with no Node object for %v: the kubelet registers only at its start; killing and starting it once",
					WorkerNode, absentRepairAfter)
				cur, err := inspectWorker()
				if err != nil {
					return err
				}
				if err := WorkerDockerAllowed("kill", workerID(), cur, false); err != nil {
					return markWorkerBroken(fmt.Errorf("node %s has no Node object while its container runs, and the repair is refused: %w", WorkerNode, err))
				}
				target, err := WorkerByID(cur, workerID())
				if err != nil {
					return markWorkerBroken(fmt.Errorf("node %s has no Node object while its container runs, and the repair is refused: %w", WorkerNode, err))
				}
				if out, err := runDocker("kill", target); err != nil {
					return fmt.Errorf("docker kill %s: %w: %s", WorkerNode, err, out)
				}
				if c, err = startWorker(false); err != nil {
					return err
				}
				repaired, absentSince = true, time.Time{}
				if d := time.Now().Add(repairWait); d.After(deadline) {
					deadline = d
				}
				continue
			}
		case err != nil:
			why = "unreadable: " + err.Error()
		default:
			absentSince = time.Time{}
			var kind ProblemKind
			why, kind = WorkerNodeProblem(n, c)
			switch kind {
			case ProblemConfig:
				return fmt.Errorf("node %s %s: %s", WorkerNode, why, recreateHint)
			case ProblemAddress:
				if addressSince.IsZero() {
					addressSince = time.Now()
				}
				if time.Since(addressSince) > addressGrace {
					return markWorkerBroken(errors.New(AddressChanged(c, n)))
				}
			default:
				addressSince = time.Time{}
			}
		}
		if why == "" {
			if err := recordWorkerID(c.ID); err != nil {
				return err
			}
			return waitWorkerNetwork(c, logf)
		}
		if time.Now().After(deadline) {
			err := fmt.Errorf("node %s %s after %v", WorkerNode, why, wait)
			if repaired {
				return markWorkerBroken(fmt.Errorf("%w, although its container was killed and started again", err))
			}
			return err
		}
		time.Sleep(pollEvery)
	}
}

// getWorkerNode reads the worker's Node within apiWait.
func getWorkerNode() (*corev1.Node, error) {
	c, cancel := context.WithTimeout(context.Background(), apiWait)
	defer cancel()
	var n corev1.Node
	if err := cluster.c.Get(c, types.NamespacedName{Name: WorkerNode}, &n); err != nil {
		return nil, err
	}
	return &n, nil
}

// startWorker starts the worker's container, after OwnWorker accepted a
// fresh inspect and WorkerDockerAllowed the start, and returns it as
// inspected after the start (its new StartedAt and address), which must be
// the same container.
func startWorker(unverifiedStart bool) (WorkerContainer, error) {
	before, err := inspectWorker()
	if err != nil {
		return WorkerContainer{}, err
	}
	if err := WorkerDockerAllowed("start", workerID(), before, unverifiedStart); err != nil {
		return WorkerContainer{}, err
	}
	// By the verified ID once one is recorded; by name only for the start
	// WorkerDockerAllowed permits before that (unverifiedStart).
	target := WorkerByName()
	if id := workerID(); id != "" {
		if target, err = WorkerByID(before, id); err != nil {
			return WorkerContainer{}, err
		}
	}
	if out, err := runDocker("start", target); err != nil {
		return WorkerContainer{}, fmt.Errorf("docker start %s: %w: %s", WorkerNode, err, out)
	}
	c, err := inspectWorker()
	if err != nil {
		return WorkerContainer{}, err
	}
	if c.ID != before.ID {
		return WorkerContainer{}, fmt.Errorf("container %s was %s before docker start and is %s after it", WorkerNode, shortID(before.ID), shortID(c.ID))
	}
	if !c.Running {
		return WorkerContainer{}, fmt.Errorf("container %s is not running after docker start", WorkerNode)
	}
	return c, nil
}

// errNoWorkerContainer is inspectWorker's error when Docker has no
// container WorkerNode.
var errNoWorkerContainer = errors.New("no container " + WorkerNode)

// inspectWorker runs `docker inspect` on the worker's container and
// returns it once OwnWorker accepts it.
func inspectWorker() (WorkerContainer, error) {
	out, err := runDocker("inspect", WorkerByName())
	if err != nil {
		if NoSuchContainer(out) {
			return WorkerContainer{}, errNoWorkerContainer
		}
		return WorkerContainer{}, fmt.Errorf("docker inspect %s: %w: %s", WorkerNode, err, out)
	}
	return InspectedWorker(out)
}

// runDocker runs `docker sub <target>` (DockerCommand) and returns its
// standard output, or its standard error with the error. It kills the
// command after dockerWait.
func runDocker(sub string, target WorkerTarget) ([]byte, error) {
	cmd, err := DockerCommand(sub, target)
	if err != nil {
		return nil, err
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			return stderr.Bytes(), err
		}
		return stdout.Bytes(), nil
	case <-time.After(dockerWait):
		_ = cmd.Process.Kill()
		<-done
		return stderr.Bytes(), fmt.Errorf("docker %s did not finish in %v", sub, dockerWait)
	}
}

// waitReplaced waits until every node id in before has a pod of an attempt
// higher than before[id] in the API, and returns the time, by this
// machine's clock, of the first poll that saw them all: the same clock as
// loseWorker's kill time, never the API server's. Its precision is the
// poll interval, pollEvery.
func waitReplaced(t *testing.T, run *v1.Run, before map[string]int, timeout time.Duration) time.Time {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		pods := runPods(t, run)
		seen := time.Now()
		found := map[string]bool{}
		for _, p := range pods {
			id := p.Labels[names.LabelNode]
			if old, ok := before[id]; ok && podAttempt(&p) > old {
				found[id] = true
			}
		}
		if len(found) == len(before) {
			return seen
		}
		if time.Now().After(deadline) {
			var missing []string
			for id, a := range before {
				if !found[id] {
					missing = append(missing, fmt.Sprintf("%s (attempt > %d)", id, a))
				}
			}
			slices.Sort(missing)
			t.Fatalf("run %s/%s: no replacement pod after %v for %v; %s", run.Namespace, run.Name, timeout, missing, summary(getRun(t, run)))
		}
		time.Sleep(pollEvery)
	}
}

// waitSlotsReplaced is waitReplaced for the replica slots of the parallel
// node of run: it waits until every slot in before has a replica pod of an
// attempt higher than before[slot] in the API (attempts are numbered per
// slot), and returns the time, by this machine's clock, of the first poll
// that saw them all.
func waitSlotsReplaced(t *testing.T, run *v1.Run, node string, before map[int]int, timeout time.Duration) time.Time {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		pods := replicaPods(t, run, node)
		seen := time.Now()
		found := map[int]bool{}
		for _, p := range pods {
			s := podSlot(&p)
			if old, ok := before[s]; ok && podAttempt(&p) > old {
				found[s] = true
			}
		}
		if len(found) == len(before) {
			return seen
		}
		if time.Now().After(deadline) {
			var missing []string
			for s, a := range before {
				if !found[s] {
					missing = append(missing, fmt.Sprintf("slot %d (attempt > %d)", s, a))
				}
			}
			slices.Sort(missing)
			r := getRun(t, run)
			replicas := "unset"
			if n := nodeOf(r, node); n != nil && n.Replicas != nil {
				replicas = fmt.Sprint(*n.Replicas)
			}
			t.Fatalf("run %s/%s: no replacement replica pod of %s after %v for %v (replicas wanted now: %s); %s",
				run.Namespace, run.Name, node, timeout, missing, replicas, summary(r))
		}
		time.Sleep(pollEvery)
	}
}

// requireSlotsUncounted asserts that no replica slot of the parallel node
// of r ended counted: each slot's last failure, if any, was not counted.
// The node's own consecutiveFailures is requireUncounted's.
func requireSlotsUncounted(t *testing.T, r *v1.Run, node string) {
	t.Helper()
	n := nodeOf(r, node)
	if n == nil {
		t.Fatalf("run %s/%s: no status of node %s; %s", r.Namespace, r.Name, node, summary(r))
	}
	ok := true
	for _, s := range n.Slots {
		if f := s.LastFailure; f != nil && f.Counted {
			ok = false
			t.Errorf("run %s/%s: slot %d of %s: the ending of attempt %d was counted (reason %q, exit code %d, message %q)",
				r.Namespace, r.Name, s.Slot, node, f.Attempt, f.Reason, f.ExitCode, f.Message)
		}
	}
	if !ok {
		t.FailNow()
	}
}

// requireUncounted asserts that r counted no restart: for every node,
// consecutiveFailures is 0 and its last failure, if any, was not counted.
// Uncounted restarts still raise the attempt and emit NodeFailed events;
// those are not failures.
func requireUncounted(t *testing.T, r *v1.Run) {
	t.Helper()
	ok := true
	for _, n := range r.Status.Nodes {
		if n.ConsecutiveFailures != 0 {
			ok = false
			t.Errorf("run %s/%s: node %s has consecutiveFailures %d, want 0; %s", r.Namespace, r.Name, n.ID, n.ConsecutiveFailures, summary(r))
		}
		if f := n.LastFailure; f != nil && f.Counted {
			ok = false
			t.Errorf("run %s/%s: node %s: the failure of attempt %d was counted (reason %q, exit code %d, message %q)",
				r.Namespace, r.Name, n.ID, f.Attempt, f.Reason, f.ExitCode, f.Message)
		}
	}
	if !ok {
		t.FailNow()
	}
}

// recordLoss logs one measurement of a node-loss test in the form the
// measurements are collected from.
func recordLoss(t *testing.T, kind lossKind, what string, d time.Duration) {
	t.Helper()
	t.Logf("NODELOSS kind=%s what=%s seconds=%.1f", kind, what, d.Seconds())
}
