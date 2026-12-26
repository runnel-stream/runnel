package kind

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The fixture's start time and address on the kind network.
var (
	fixtureStarted = time.Date(2026, 11, 28, 10, 0, 0, 123456789, time.UTC)
	fixtureIP      = "172.18.0.3"
	fixtureID      = "4f1c0e2b9a7d5c3e1f0a9b8c7d6e5f4a3b2c1d0e9f8a7b6c5d4e3f2a1b0c9d8e"
)

// inspectOf is `docker inspect` output of one container, as Docker prints
// it (trimmed to what OwnWorker reads, plus a little around it). A stopped
// container has no address.
func inspectOf(name, cluster, role string, running bool) string {
	ip := ""
	if running {
		ip = fixtureIP
	}
	return fmt.Sprintf(`{
		"Id": "%s",
		"Name": "/%s",
		"State": {"Status": "running", "Running": %v, "Pid": 4242, "StartedAt": "%s"},
		"Config": {
			"Hostname": "%s",
			"Image": "kindest/node:v1.35.0",
			"Labels": {"io.x-k8s.kind.cluster": "%s", "io.x-k8s.kind.role": "%s"}
		},
		"NetworkSettings": {"Networks": {"kind": {"IPAddress": "%s", "GlobalIPv6Address": ""}}}
	}`, fixtureID, name, running, fixtureStarted.Format(time.RFC3339Nano), name, cluster, role, ip)
}

func TestOwnWorker(t *testing.T) {
	worker := inspectOf(WorkerNode, ClusterName, "worker", true)
	require.NoError(t, OwnWorker([]byte("["+worker+"]")))
	require.NoError(t, OwnWorker([]byte("[\n"+worker+"\n]\n")), "with Docker's line breaks")

	for what, in := range map[string]string{
		"another cluster":   "[" + inspectOf(WorkerNode, "other", "worker", true) + "]",
		"the control-plane": "[" + inspectOf(WorkerNode, ClusterName, "control-plane", true) + "]",
		"another name":      "[" + inspectOf("postgres", ClusterName, "worker", true) + "]",
		"no labels":         `[{"Name": "/` + WorkerNode + `", "Config": {"Labels": null}}]`,
		"empty array":       "[]",
		"two containers":    "[" + worker + "," + worker + "]",
		"malformed JSON":    "[" + worker,
		"an object":         worker,
		"nothing":           "",
	} {
		require.Error(t, OwnWorker([]byte(in)), what)
	}
}

func TestInspectedWorker(t *testing.T) {
	c, err := InspectedWorker([]byte("[" + inspectOf(WorkerNode, ClusterName, "worker", true) + "]"))
	require.NoError(t, err)
	require.Equal(t, WorkerContainer{ID: fixtureID, Running: true, StartedAt: fixtureStarted, IPs: []string{fixtureIP}, inspected: true}, c)
	c, err = InspectedWorker([]byte("[" + inspectOf(WorkerNode, ClusterName, "worker", false) + "]"))
	require.NoError(t, err)
	require.False(t, c.Running)
	require.Empty(t, c.IPs)
	_, err = InspectedWorker([]byte("[" + inspectOf(WorkerNode, "other", "worker", true) + "]"))
	require.Error(t, err, "not this cluster's worker")
	bad := strings.Replace(inspectOf(WorkerNode, ClusterName, "worker", true), fixtureStarted.Format(time.RFC3339Nano), "yesterday", 1)
	_, err = InspectedWorker([]byte("[" + bad + "]"))
	require.ErrorContains(t, err, "StartedAt")
	noID := strings.Replace(inspectOf(WorkerNode, ClusterName, "worker", true), fixtureID, "", 1)
	_, err = InspectedWorker([]byte("[" + noID + "]"))
	require.ErrorContains(t, err, "no Id")
}

// workerNodeAt is the worker's Node, Ready with a heartbeat at beat,
// labelled, tainted and at fixtureIP.
func workerNodeAt(beat time.Time) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: WorkerNode, Labels: map[string]string{SpotLabel: SpotLabelValue}},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{{Key: SpotTaintKey, Value: "true", Effect: corev1.TaintEffectNoSchedule}}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue, LastHeartbeatTime: metav1.NewTime(beat)},
			},
			Addresses: []corev1.NodeAddress{
				{Type: corev1.NodeHostName, Address: WorkerNode},
				{Type: corev1.NodeInternalIP, Address: fixtureIP},
			},
		},
	}
}

func TestCheckWorkerIP(t *testing.T) {
	c := WorkerContainer{Running: true, IPs: []string{fixtureIP}}
	n := workerNodeAt(fixtureStarted)
	require.NoError(t, CheckWorkerIP(c, n))
	require.NoError(t, CheckWorkerIP(WorkerContainer{IPs: []string{"fc00:f853:ccd:e793::3", fixtureIP}}, n), "dual stack")

	other := n.DeepCopy()
	other.Status.Addresses[1].Address = "172.18.0.9"
	require.ErrorContains(t, CheckWorkerIP(c, other), "not the node of this cluster's kubeconfig")
	hostOnly := n.DeepCopy()
	hostOnly.Status.Addresses = hostOnly.Status.Addresses[:1]
	require.Error(t, CheckWorkerIP(c, hostOnly), "no InternalIP")
	require.Error(t, CheckWorkerIP(WorkerContainer{}, n), "a stopped container has no address")
}

func TestWorkerNodeProblem(t *testing.T) {
	c := WorkerContainer{Running: true, StartedAt: fixtureStarted, IPs: []string{fixtureIP}}
	after := fixtureStarted.Add(5 * time.Second)

	why, kind := WorkerNodeProblem(workerNodeAt(after), c)
	require.Empty(t, why)
	require.Equal(t, ProblemNone, kind)

	for what, tc := range map[string]struct {
		edit func(*corev1.Node)
		want string
		kind ProblemKind
	}{
		"stale Ready": {func(n *corev1.Node) {
			n.Status.Conditions[1].LastHeartbeatTime = metav1.NewTime(fixtureStarted.Add(-30 * time.Second))
		}, "not since its container started", ProblemWait},
		"heartbeat in the start's second": {func(n *corev1.Node) {
			n.Status.Conditions[1].LastHeartbeatTime = metav1.NewTime(fixtureStarted.Truncate(time.Second))
		}, "not since its container started", ProblemWait},
		"not Ready": {func(n *corev1.Node) {
			n.Status.Conditions[1].Status = corev1.ConditionUnknown
		}, "is not Ready", ProblemWait},
		"no Ready condition": {func(n *corev1.Node) {
			n.Status.Conditions = n.Status.Conditions[:1]
		}, "is not Ready", ProblemWait},
		"unreachable taint": {func(n *corev1.Node) {
			n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoExecute})
		}, "node.kubernetes.io/unreachable", ProblemWait},
		"not-ready taint": {func(n *corev1.Node) {
			n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule})
		}, "node.kubernetes.io/not-ready", ProblemWait},
		"another address": {func(n *corev1.Node) {
			n.Status.Addresses[1].Address = "172.18.0.9"
		}, "not the node of this cluster's kubeconfig", ProblemAddress},
		"no label": {func(n *corev1.Node) {
			n.Labels = nil
		}, "lacks the label runnel.stream/pool=spot", ProblemConfig},
		"no spot taint": {func(n *corev1.Node) {
			n.Spec.Taints = nil
		}, "lacks the taint runnel.stream/spot=true:NoSchedule", ProblemConfig},
		"spot taint of another effect": {func(n *corev1.Node) {
			n.Spec.Taints[0].Effect = corev1.TaintEffectPreferNoSchedule
		}, "lacks the taint", ProblemConfig},
	} {
		n := workerNodeAt(after)
		tc.edit(n)
		why, kind := WorkerNodeProblem(n, c)
		require.Contains(t, why, tc.want, what)
		require.Equal(t, tc.kind, kind, what)
	}
}

func TestAddressChanged(t *testing.T) {
	msg := AddressChanged(WorkerContainer{IPs: []string{"172.18.0.4"}}, workerNodeAt(fixtureStarted))
	require.Contains(t, msg, "address changed on restart")
	require.Contains(t, msg, "172.18.0.4")
	require.Contains(t, msg, fixtureIP)
}

// TestWorkerDockerAllowed: the rules of kill and start by the verified
// container ID.
func TestWorkerDockerAllowed(t *testing.T) {
	const other = "9e8d7c6b5a4f3e2d1c0b9a8f7e6d5c4b3a2f1e0d9c8b7a6f5e4d3c2b1a0f9e8d"
	running := WorkerContainer{ID: fixtureID, Running: true, IPs: []string{fixtureIP}}
	stopped := WorkerContainer{ID: fixtureID}
	for _, tc := range []struct {
		what            string
		sub, recorded   string
		c               WorkerContainer
		unverifiedStart bool
		allowed         bool
	}{
		{"kill of the verified container", "kill", fixtureID, running, false, true},
		{"start of the verified container", "start", fixtureID, stopped, false, true},
		{"start of the verified container, unverifiedStart irrelevant", "start", fixtureID, stopped, true, true},
		{"kill of another container", "kill", other, running, false, false},
		{"start of another container", "start", other, stopped, false, false},
		{"start of another container despite unverifiedStart", "start", other, stopped, true, false},
		{"kill before any verification", "kill", "", running, false, false},
		{"kill before any verification, unverifiedStart", "kill", "", running, true, false},
		{"start before any verification", "start", "", stopped, false, false},
		{"requireWorker's start of a stopped container", "start", "", stopped, true, true},
		{"unverified start of a running container", "start", "", running, true, false},
		{"another subcommand", "inspect", fixtureID, running, false, false},
		{"rm", "rm", fixtureID, stopped, true, false},
	} {
		err := WorkerDockerAllowed(tc.sub, tc.recorded, tc.c, tc.unverifiedStart)
		if tc.allowed {
			require.NoError(t, err, tc.what)
		} else {
			require.Error(t, err, tc.what)
		}
	}
}

func TestNoSuchContainer(t *testing.T) {
	require.True(t, NoSuchContainer([]byte("Error: No such container: runnel-e2e-worker\n")))
	require.True(t, NoSuchContainer([]byte("Error response from daemon: no such container: runnel-e2e-worker")))
	require.False(t, NoSuchContainer([]byte("Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?")))
	require.False(t, NoSuchContainer(nil))
}

func TestDockerCommandRefuses(t *testing.T) {
	byName := WorkerByName()
	for _, tc := range []struct {
		sub    string
		target WorkerTarget
	}{
		{"rm", byName},
		{"stop", byName},
		{"info", WorkerTarget{}},
		{"restart", byName},
		{"exec", byName},
		{"", byName},
		{"kill", WorkerTarget{}},
		{"kill", WorkerTarget{arg: ClusterName + "-control-plane"}},
		{"kill", WorkerTarget{arg: "postgres"}},
		{"kill", WorkerTarget{arg: "--signal=KILL"}},
		{"kill", WorkerTarget{arg: "--signal=KILL " + WorkerNode}},
		{"start", WorkerTarget{arg: "-a"}},
		{"kill", WorkerTarget{arg: fixtureID[:12]}},
		{"kill", WorkerTarget{arg: fixtureID + "0"}},
		{"kill", WorkerTarget{arg: strings.ToUpper(fixtureID)}},
		{"start", WorkerTarget{arg: fixtureID[:63] + "g"}},
		{"kill", WorkerTarget{arg: fixtureID + " " + WorkerNode}},
		{"inspect", WorkerTarget{arg: fixtureID}},
		{"inspect", WorkerTarget{arg: WorkerNode + " postgres"}},
		{"rm", WorkerTarget{arg: fixtureID}},
	} {
		_, err := DockerCommand(tc.sub, tc.target)
		require.Error(t, err, "%s %q", tc.sub, tc.target.arg)
	}

	t.Setenv("KUBECONFIG", "/somewhere/else")
	byID := WorkerTarget{arg: fixtureID}
	for _, tc := range []struct {
		sub    string
		target WorkerTarget
		want   string
	}{
		{"inspect", byName, WorkerNode},
		{"kill", byName, WorkerNode},
		{"start", byName, WorkerNode},
		{"kill", byID, fixtureID},
		{"start", byID, fixtureID},
	} {
		cmd, err := DockerCommand(tc.sub, tc.target)
		require.NoError(t, err, tc.sub)
		require.Equal(t, tc.sub, cmd.Args[1], tc.sub)
		require.Equal(t, tc.want, cmd.Args[len(cmd.Args)-1], tc.sub)
		require.NotNil(t, cmd.Env, "%s: an explicit environment, not the inherited one", tc.sub)
		require.False(t, slices.ContainsFunc(cmd.Env, func(e string) bool { return strings.HasPrefix(e, "KUBECONFIG=") }),
			"%s: environment has KUBECONFIG: %q", tc.sub, cmd.Env)
	}
	cmd, err := DockerCommand("inspect", byName)
	require.NoError(t, err)
	require.Equal(t, []string{"inspect", "--type=container", WorkerNode}, cmd.Args[1:], "inspect never matches an image")
	cmd, err = DockerCommand("kill", byID)
	require.NoError(t, err)
	require.Equal(t, []string{"kill", fixtureID}, cmd.Args[1:], "kill by ID, nothing else")
}

// TestWorkerByID: a target by ID only for an inspected container whose
// full ID is the recorded one.
func TestWorkerByID(t *testing.T) {
	c, err := InspectedWorker([]byte("[" + inspectOf(WorkerNode, ClusterName, "worker", true) + "]"))
	require.NoError(t, err)
	target, err := WorkerByID(c, fixtureID)
	require.NoError(t, err)
	require.Equal(t, fixtureID, target.arg)

	const other = "9e8d7c6b5a4f3e2d1c0b9a8f7e6d5c4b3a2f1e0d9c8b7a6f5e4d3c2b1a0f9e8d"
	_, err = WorkerByID(c, "")
	require.Error(t, err, "nothing recorded")
	_, err = WorkerByID(c, other)
	require.Error(t, err, "another ID recorded")
	_, err = WorkerByID(WorkerContainer{ID: fixtureID, Running: true}, fixtureID)
	require.ErrorContains(t, err, "not read by docker inspect")
	short := strings.Replace(inspectOf(WorkerNode, ClusterName, "worker", true), fixtureID, fixtureID[:12], 1)
	cs, err := InspectedWorker([]byte("[" + short + "]"))
	require.NoError(t, err)
	_, err = WorkerByID(cs, fixtureID[:12])
	require.ErrorContains(t, err, "not a full container ID")
	flag := strings.Replace(inspectOf(WorkerNode, ClusterName, "worker", true), fixtureID, "--signal=KILL", 1)
	cf, err := InspectedWorker([]byte("[" + flag + "]"))
	require.NoError(t, err)
	_, err = WorkerByID(cf, "--signal=KILL")
	require.Error(t, err, "a flag as ID")

	require.Equal(t, WorkerNode, WorkerByName().arg)
}
