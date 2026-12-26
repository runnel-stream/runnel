package kind

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// The labels kind puts on a node's container.
const (
	kindClusterLabel = "io.x-k8s.kind.cluster"
	kindRoleLabel    = "io.x-k8s.kind.role"
)

// inspected is what OwnWorker reads of one container in `docker inspect`
// output.
type inspected struct {
	ID    string `json:"Id"`
	Name  string `json:"Name"`
	State struct {
		Running   bool   `json:"Running"`
		StartedAt string `json:"StartedAt"`
	} `json:"State"`
	Config struct {
		Labels map[string]string `json:"Labels"`
	} `json:"Config"`
	NetworkSettings struct {
		Networks map[string]struct {
			IPAddress         string `json:"IPAddress"`
			GlobalIPv6Address string `json:"GlobalIPv6Address"`
		} `json:"Networks"`
	} `json:"NetworkSettings"`
}

// kindNetwork is the Docker network kind attaches its nodes to.
const kindNetwork = "kind"

// WorkerContainer is the worker's container as `docker inspect` shows it.
type WorkerContainer struct {
	// ID is Docker's container ID: the same name may be a different
	// container on another daemon, or after a recreate.
	ID      string
	Running bool
	// StartedAt is when Docker last started it, by the Docker VM's clock
	// (the clock the kubelet inside it uses too).
	StartedAt time.Time
	// IPs are its addresses on the kind network; none while it is stopped.
	IPs []string
	// inspected is true only for a container InspectedWorker returned
	// (WorkerByID requires it).
	inspected bool
}

// OwnWorker checks the output of `docker inspect runnel-e2e-worker` before a
// test kills or starts that container: nil only when it is exactly one
// container, named WorkerNode, whose kind labels say cluster ClusterName
// and role worker. A container of the same name that another kind cluster
// or a person made is refused.
func OwnWorker(inspectJSON []byte) error {
	_, err := InspectedWorker(inspectJSON)
	return err
}

// InspectedWorker is the container of `docker inspect runnel-e2e-worker`,
// once OwnWorker accepts it.
func InspectedWorker(inspectJSON []byte) (WorkerContainer, error) {
	var cs []inspected
	if err := json.Unmarshal(inspectJSON, &cs); err != nil {
		return WorkerContainer{}, fmt.Errorf("docker inspect %s: %w", WorkerNode, err)
	}
	if len(cs) != 1 {
		return WorkerContainer{}, fmt.Errorf("docker inspect %s: %d containers, want 1", WorkerNode, len(cs))
	}
	c := &cs[0]
	if strings.TrimPrefix(c.Name, "/") != WorkerNode {
		return WorkerContainer{}, fmt.Errorf("docker inspect %s: the container is called %q", WorkerNode, c.Name)
	}
	if got := c.Config.Labels[kindClusterLabel]; got != ClusterName {
		return WorkerContainer{}, fmt.Errorf("container %s: label %s is %q, not %q: not this kind cluster's", WorkerNode, kindClusterLabel, got, ClusterName)
	}
	if got := c.Config.Labels[kindRoleLabel]; got != "worker" {
		return WorkerContainer{}, fmt.Errorf("container %s: label %s is %q, not %q", WorkerNode, kindRoleLabel, got, "worker")
	}
	if c.ID == "" {
		return WorkerContainer{}, fmt.Errorf("container %s: docker inspect shows no Id", WorkerNode)
	}
	w := WorkerContainer{ID: c.ID, Running: c.State.Running, inspected: true}
	if c.State.StartedAt != "" {
		at, err := time.Parse(time.RFC3339Nano, c.State.StartedAt)
		if err != nil {
			return WorkerContainer{}, fmt.Errorf("container %s: StartedAt %q: %w", WorkerNode, c.State.StartedAt, err)
		}
		w.StartedAt = at
	}
	if n, ok := c.NetworkSettings.Networks[kindNetwork]; ok {
		for _, ip := range []string{n.IPAddress, n.GlobalIPv6Address} {
			if ip != "" {
				w.IPs = append(w.IPs, ip)
			}
		}
	}
	return w, nil
}

// CheckWorkerIP ties the container to the Node behind the guarded
// kubeconfig: nil only when one of the container's addresses on the kind
// network is an InternalIP of n. A container of the same name and labels
// on another Docker daemon (DOCKER_HOST, DOCKER_CONTEXT) fails it. A
// stopped container has no address and always fails it.
func CheckWorkerIP(c WorkerContainer, n *corev1.Node) error {
	var internal []string
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeInternalIP {
			internal = append(internal, a.Address)
		}
	}
	for _, ip := range c.IPs {
		if slices.Contains(internal, ip) {
			return nil
		}
	}
	return fmt.Errorf("container %s has addresses %v on the %s network, node %s has InternalIP %v: not the node of this cluster's kubeconfig",
		WorkerNode, c.IPs, kindNetwork, n.Name, internal)
}

// ProblemKind says whether waiting can cure a WorkerNodeProblem.
type ProblemKind int

const (
	// ProblemNone: the Node is the worker the tests need.
	ProblemNone ProblemKind = iota
	// ProblemWait: not Ready yet, a Ready from before the container's
	// start, or an unreachable or not-ready taint. Waiting cures it.
	ProblemWait
	// ProblemAddress: freshly Ready, but not at the container's address.
	// kind fixes the kubelet's node-ip at creation, so if Docker gave the
	// restarted container another address, waiting does not cure it; one
	// more status post might, so the caller allows a short grace.
	ProblemAddress
	// ProblemConfig: the spot label or taint is missing. The kubelet sets
	// them once, at registration: waiting does not cure it.
	ProblemConfig
)

// WorkerNodeProblem is why node n is not yet the worker the tests need,
// given its container c as inspected after its last start ("" and
// ProblemNone when it is). The kubelet's own report must postdate the
// container's start: the Ready condition True with a heartbeat after
// c.StartedAt, so that a Ready left from before a kill does not count, and
// no unreachable or not-ready taint. Then the container's address must be
// an InternalIP of n, and n must carry the spot label and taint.
func WorkerNodeProblem(n *corev1.Node, c WorkerContainer) (string, ProblemKind) {
	var ready *corev1.NodeCondition
	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == corev1.NodeReady {
			ready = &n.Status.Conditions[i]
		}
	}
	switch {
	case ready == nil || ready.Status != corev1.ConditionTrue:
		return "is not Ready", ProblemWait
	case !ready.LastHeartbeatTime.After(c.StartedAt):
		return fmt.Sprintf("reports Ready from %s, not since its container started at %s",
			ready.LastHeartbeatTime.UTC().Format(time.RFC3339), c.StartedAt.UTC().Format(time.RFC3339Nano)), ProblemWait
	}
	for _, tt := range n.Spec.Taints {
		if tt.Key == corev1.TaintNodeUnreachable || tt.Key == corev1.TaintNodeNotReady {
			return "still has the taint " + tt.Key, ProblemWait
		}
	}
	if err := CheckWorkerIP(c, n); err != nil {
		return err.Error(), ProblemAddress
	}
	if n.Labels[SpotLabel] != SpotLabelValue {
		return fmt.Sprintf("lacks the label %s=%s", SpotLabel, SpotLabelValue), ProblemConfig
	}
	if !slices.ContainsFunc(n.Spec.Taints, func(tt corev1.Taint) bool {
		return tt.Key == SpotTaintKey && tt.Value == "true" && tt.Effect == corev1.TaintEffectNoSchedule
	}) {
		return fmt.Sprintf("lacks the taint %s=true:NoSchedule", SpotTaintKey), ProblemConfig
	}
	return "", ProblemNone
}

// AddressChanged is the message of a worker whose Node, freshly Ready,
// reports another InternalIP than the restarted container's address.
func AddressChanged(c WorkerContainer, n *corev1.Node) string {
	var internal []string
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeInternalIP {
			internal = append(internal, a.Address)
		}
	}
	return fmt.Sprintf("the worker's address changed on restart: its container now has %v on the %s network, its Node still reports InternalIP %v (kind fixes the kubelet's node-ip at creation)",
		c.IPs, kindNetwork, internal)
}

// WorkerDockerAllowed decides whether a test may run `docker sub` (kill
// or start) on the container c, as freshly inspected, given recorded, the
// container ID verified earlier in this process ("" while none is). The
// rules, strict:
//
//   - The ID is recorded the first time c's address is proved to be the
//     InternalIP of the kubeconfig's Node: CheckWorkerIP before a kill, or
//     a wait of ensureWorker that passed (which includes that check).
//   - Once recorded, kill and start need the same ID: a container of the
//     same name and labels on another Docker daemon, or after a recreate,
//     is refused.
//   - Before an ID is recorded, there is no kill and no start, with one
//     exception: unverifiedStart (only requireWorker sets it) allows the
//     start of a stopped container, which is how a crashed earlier run
//     leaves the worker; a stopped container has no address to check.
//     The ID is then recorded only once the wait after the start passes,
//     with the address matching.
func WorkerDockerAllowed(sub, recorded string, c WorkerContainer, unverifiedStart bool) error {
	if sub != "kill" && sub != "start" {
		return fmt.Errorf("docker %s %s: refused: only kill and start are decided here", sub, WorkerNode)
	}
	if recorded != "" {
		if c.ID != recorded {
			return fmt.Errorf("docker %s %s: refused: the container is %s, not %s, the one whose address matched the Node earlier",
				sub, WorkerNode, shortID(c.ID), shortID(recorded))
		}
		return nil
	}
	if sub == "start" && unverifiedStart && !c.Running {
		return nil
	}
	return fmt.Errorf("docker %s %s: refused: no container has yet been proved to be the Node of this cluster's kubeconfig in this process", sub, WorkerNode)
}

// shortID is a container ID as Docker's short form.
func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

// NoSuchContainer reports whether the standard error of a failed `docker
// inspect` says the container does not exist.
func NoSuchContainer(stderr []byte) bool {
	return strings.Contains(strings.ToLower(string(stderr)), "no such container")
}

// dockerSubcommands are the only Docker subcommands a test may run.
var dockerSubcommands = map[string]bool{"inspect": true, "kill": true, "start": true}

// WorkerTarget is the container argument of a Docker command: the name
// WorkerNode (WorkerByName), or the full ID of the container verified
// earlier in this process (WorkerByID). DockerCommand checks it again, so a
// WorkerTarget built any other way is still refused there unless it holds
// the name or a full ID.
type WorkerTarget struct{ arg string }

// WorkerByName targets the container by its name WorkerNode: for inspect,
// and for the one start allowed before an ID is recorded (a stopped worker
// left by a crashed run, see WorkerDockerAllowed).
func WorkerByName() WorkerTarget { return WorkerTarget{arg: WorkerNode} }

// WorkerByID targets the container c by its ID, for kill and start: only
// when c came from InspectedWorker (so OwnWorker accepted it), its ID is a
// full 64-character Docker ID, and it is recorded, the ID verified against
// the kubeconfig's Node earlier in this process. A container replaced under
// the same name between the inspect and the command is then not touched:
// Docker finds no container of that ID.
func WorkerByID(c WorkerContainer, recorded string) (WorkerTarget, error) {
	switch {
	case !c.inspected:
		return WorkerTarget{}, fmt.Errorf("container %s: refused: not read by docker inspect", shortID(c.ID))
	case !fullContainerID(c.ID):
		return WorkerTarget{}, fmt.Errorf("container %q: refused: not a full container ID", c.ID)
	case recorded == "" || c.ID != recorded:
		return WorkerTarget{}, fmt.Errorf("container %s: refused: not %s, the ID recorded as verified", shortID(c.ID), shortID(recorded))
	}
	return WorkerTarget{arg: c.ID}, nil
}

// fullContainerID reports whether s is a full Docker container ID: 64
// lower-case hexadecimal characters.
func fullContainerID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// DockerCommand is `docker sub <target>`. It refuses any subcommand but
// inspect, kill and start, and any target but the name WorkerNode or, for
// kill and start, a full container ID (no flags, no other name, no short
// ID; WorkerByID is how a caller gets one, from the recorded ID);
// inspect gets --type=container so that it never matches an image. A
// caller kills or starts the container only after OwnWorker accepted its
// inspect output.
//
// The environment is the test process's own without KUBECONFIG: Docker
// needs the user's HOME (its CLI config and context live there) and
// DOCKER_* settings. The test process's HOME is never changed; only the
// kubectl children get an empty one (KubectlCommand).
func DockerCommand(sub string, target WorkerTarget) (*exec.Cmd, error) {
	if !dockerSubcommands[sub] {
		return nil, fmt.Errorf("docker %s: refused: only inspect, kill and start", sub)
	}
	switch {
	case target.arg == WorkerNode:
	case sub != "inspect" && fullContainerID(target.arg):
	default:
		return nil, fmt.Errorf("docker %s %q: refused: the only argument may be the container %s or, for kill and start, its full ID", sub, target.arg, WorkerNode)
	}
	full := []string{sub}
	if sub == "inspect" {
		full = append(full, "--type=container")
	}
	cmd := exec.Command("docker", append(full, target.arg)...)
	env := []string{}
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "KUBECONFIG=") {
			env = append(env, e)
		}
	}
	cmd.Env = env
	return cmd, nil
}
