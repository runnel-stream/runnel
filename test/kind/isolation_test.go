//go:build kind

package kind

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// seqTrCat is TestThreeNodePlainImages' pipeline: busybox seq 1 n → tr → cat.
func seqTrCat(n int) v1.PipelineSpec {
	return chain(nil,
		source("seq", busybox, v1.RecoveryReplay, "seq", "1", strconv.Itoa(n)),
		sink("tr", busybox, v1.RecoveryReplay, "tr", "0-9", "a-j"),
		sink("cat", busybox, v1.RecoveryReplay, "cat"),
	)
}

// TestUnenrolledNamespace: a Run in a namespace that is not enrolled stays
// Pending, saying so, and no pod appears for it; once the namespace is
// labelled and the enrolment manifest applied, it succeeds.
func TestUnenrolledNamespace(t *testing.T) {
	ns := newBareNamespace(t)
	run := startRun(t, ns, "unenrolled", v1.PipelineSpec{Nodes: []v1.Node{
		source("say", busybox, v1.RecoveryReplay, "echo", "hi"),
	}}, "", nil)
	waitRun(t, run, time.Minute, "Pending, not enrolled", func(r *v1.Run) bool {
		return r.Status.Phase == v1.RunPending && strings.Contains(r.Status.Message, "not enrolled")
	})
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(time.Second) {
		r := getRun(t, run)
		requirePhase(t, v1.RunPending, r)
		require.Contains(t, r.Status.Message, "not enrolled")
		require.Empty(t, runPods(t, run), "a pod appeared in a namespace that is not enrolled")
	}

	labelProject(t, ns)
	applyProject(t, ns)
	// The operator probes a labelled namespace it has no access to every
	// 30 s.
	r := waitFinished(t, run, 3*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	require.Equal(t, []byte("hi\n"), streamBytes(t, run, "say", pipeline.DefaultPort))
}

// TestReadAPI: after TestThreeNodePlainImages' pipeline, a service account
// bound to the stream reader role in the namespace reads cat's stream
// through the read API and gets exactly the bytes the store holds; the
// list of streams shows the three nodes, all sealed.
func TestReadAPI(t *testing.T) {
	ns := newNamespace(t)
	run := startRun(t, ns, "three", seqTrCat(200000), "", nil)
	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)

	streamReader(t, ns, "reader", true)
	token := tokenFor(t, ns, "reader", names.TokenAudience)
	status, got := readStreamAPI(t, token, ns, run.Name, "cat", pipeline.DefaultPort)
	require.Equal(t, http.StatusOK, status, "reading cat's stream: %s", got)
	stored := streamBytes(t, run, "cat", pipeline.DefaultPort)
	requireSameBytes(t, stored, got, "cat's stream through the read API")
	requireSameBytes(t, SeqTr(200000), got, "cat's stream")

	status, streams := newReadAPI(t).listStreams(t, token, ns, run.Name)
	require.Equal(t, http.StatusOK, status)
	var nodes []string
	for _, s := range streams {
		nodes = append(nodes, s.Node)
		require.True(t, s.Sealed, "%s's stream is not sealed: %+v", s.Node, s)
		require.Equal(t, pipeline.DefaultPort, s.Port)
		require.Equal(t, uint64(len(stored)), s.Length, "%s's stream length", s.Node)
	}
	slices.Sort(nodes)
	require.Equal(t, []string{"cat", "seq", "tr"}, nodes)
}

// Isolation (done-criterion 8).

const (
	// tickLines and tickInterval pace the runs in progress of
	// TestIsolation: long enough to outlast every group before the end.
	tickLines    = 3000
	tickInterval = 50 * time.Millisecond
	// coordinatorShimAddr is the coordinator Service's shim port, as the
	// operator gives it to node pods.
	coordinatorShimAddr = names.CoordinatorServerName + ":8044"
	// connectWait is how long a TCP connection is given in the network
	// checks.
	connectWait = 5
)

// tickCat is ticker → cat in replay mode, writing lines 0 to n-1 one per
// interval.
func tickCat(n int, interval time.Duration) v1.PipelineSpec {
	return chain(nil,
		source("tick", testprogs, v1.RecoveryReplay,
			"ticker", "-interval", interval.String(), "-count", strconv.Itoa(n), "-checkpoints=false"),
		sink("cat", testprogs, v1.RecoveryReplay, "cat"),
	)
}

// lines is "0\n1\n…" up to n-1.
func lines(n int) []byte {
	var b bytes.Buffer
	for i := range n {
		b.WriteString(strconv.Itoa(i))
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// project is one namespace of TestIsolation: its finished run, its run in
// progress, and a reader's token.
type project struct {
	ns       string
	finished *v1.Run
	paced    *v1.Run
	token    string // of "reader", bound to the stream reader role
}

func newProject(t *testing.T, suffix string) *project {
	t.Helper()
	p := &project{ns: newNamespace(t)}
	p.finished = startRun(t, p.ns, "finished-"+suffix, seqTrCat(1000), "", nil)
	p.paced = startRun(t, p.ns, "paced-"+suffix, tickCat(tickLines, tickInterval), "", nil)
	streamReader(t, p.ns, "reader", true)
	p.token = tokenFor(t, p.ns, "reader", names.TokenAudience)
	return p
}

// TestIsolation: projects A and B, each with a finished run and one in
// progress. Holding credentials of A only, nothing of B can be read or
// written: not through the read API, not by a pod presenting its token,
// not by a reference; the operator holds no rights beyond its projects,
// the coordinator none beyond its Leases, and the network lets project
// pods reach the coordinator only. Each refusal is paired with the same
// request succeeding for the rightful caller, so that it cannot be an
// accident of a broken setup.
func TestIsolation(t *testing.T) {
	a, b := newProject(t, "a"), newProject(t, "b")
	for _, p := range []*project{a, b} {
		r := waitFinished(t, p.finished, 5*time.Minute)
		requirePhase(t, v1.RunSucceeded, r)
		waitLivePod(t, p.paced, "cat", 1, 2*time.Minute)
	}

	t.Run("read API", func(t *testing.T) {
		api := newReadAPI(t)
		read := func(token, ns, run string) int {
			status, body := api.readStream(t, token, ns, run, "cat", pipeline.DefaultPort)
			t.Logf("GET %s/%s cat: %d %.80q", ns, run, status, body)
			return status
		}
		// A's reader on B's run; B's reader may.
		require.Equal(t, http.StatusForbidden, read(a.token, b.ns, b.finished.Name))
		require.Equal(t, http.StatusOK, read(b.token, b.ns, b.finished.Name))
		require.Equal(t, http.StatusForbidden, read(a.token, b.ns, b.paced.Name))
		require.Equal(t, http.StatusOK, read(b.token, b.ns, b.paced.Name))
		// A run name that exists only in B, asked under A.
		require.Equal(t, http.StatusNotFound, read(a.token, a.ns, b.finished.Name))
		require.Equal(t, http.StatusOK, read(a.token, a.ns, a.finished.Name))
		// No token; a token of the API server's default audience.
		require.Equal(t, http.StatusUnauthorized, read("", a.ns, a.finished.Name))
		require.Equal(t, http.StatusUnauthorized, read(tokenFor(t, a.ns, "reader", ""), a.ns, a.finished.Name))
		// A service account of A without the binding, on A itself.
		streamReader(t, a.ns, "unbound", false)
		require.Equal(t, http.StatusForbidden, read(tokenFor(t, a.ns, "unbound", names.TokenAudience), a.ns, a.finished.Name))
		require.Equal(t, http.StatusOK, read(a.token, a.ns, a.paced.Name))
	})

	// probePod is a pod of A with A's default service account, a token
	// of audience runnel-coordinator and the CA bundle, as a node pod has.
	probePod := toolPod(t, a.ns, "probe", true)

	t.Run("plain pod", func(t *testing.T) {
		// Not a node pod: refused when it authenticates. The answer comes
		// from the coordinator after the TLS handshake verified it; A's own
		// node pods are admitted meanwhile, as A's run in progress shows.
		require.Equal(t, []string{"error auth"}, probeFrom(t, probePod, true))
		requireProgress(t, a.paced)
	})

	t.Run("forged node", func(t *testing.T) {
		r := getRun(t, b.paced)
		require.False(t, terminal(r), "B's run finished before the forgery; raise tickLines: %s", summary(r))
		cat := nodeOf(r, "cat")
		require.NotNil(t, cat)
		before := projectKeys(t, a, b)

		// The pod is created plain and forged once it runs: the garbage
		// collector removes a pod whose owner is in another namespace soon
		// after the owner reference appears, and the kubelet would not start
		// a pod that is already being deleted. Its program ignores SIGTERM,
		// so it stays for its grace period, and the probe runs at once.
		forged := toolPod(t, a.ns, "forged", true)
		orig := forged.DeepCopy()
		forged.Labels = map[string]string{
			names.LabelRun:     b.paced.Name,
			names.LabelRunUID:  string(b.paced.UID),
			names.LabelNode:    "cat",
			names.LabelAttempt: strconv.Itoa(int(cat.Attempt)),
		}
		forged.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: v1.GroupVersion.String(), Kind: "Run", Name: b.paced.Name, UID: b.paced.UID,
			Controller: ptr(true),
		}}
		require.NoError(t, cluster.c.Patch(ctx(t), forged, client.MergeFrom(orig)))
		got := probeFrom(t, forged, true)
		require.Equal(t, "error auth", got[len(got)-1], "answers %q", got)
		// The forgery itself was judged: a coordinator refused this pod for
		// naming a run its namespace does not have.
		requireCoordinatorLogged(t, fmt.Sprintf("refused a HELLO: %q",
			fmt.Sprintf("kube: pod %s/%s: controlled by run %s, which does not exist in its namespace", a.ns, forged.Name, b.paced.Name)))

		time.Sleep(2 * time.Second)
		after := projectKeys(t, a, b)
		for _, k := range after {
			if !slices.Contains(before, k) {
				require.True(t, writtenByRunInProgress(k, a, b), "object %s appeared during the forgery", k)
			}
		}
		requireNoKeys(t, objectPrefix(a.ns, string(b.paced.UID)))
	})

	t.Run("references", func(t *testing.T) {
		// A Pipeline that exists only in B. B's own run of it succeeded.
		run := &v1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "borrowed", Namespace: a.ns},
			Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: b.finished.Name}},
		}
		require.NoError(t, cluster.c.Create(ctx(t), run))
		r := waitFinished(t, run, time.Minute)
		requirePhase(t, v1.RunFailed, r)
		require.Contains(t, r.Status.Message, "not found")
		require.Contains(t, r.Status.Message, b.finished.Name)
		require.Empty(t, r.Status.Nodes, "status of a run whose pipeline was not found")
		require.Empty(t, r.Status.Resolved, "resolved pipeline of a run whose pipeline was not found")
		require.Empty(t, runPods(t, r))
		requirePhase(t, v1.RunSucceeded, getRun(t, b.finished))
	})

	t.Run("plaintext", func(t *testing.T) {
		// The TLS server resets a connection whose first bytes are no
		// handshake: no answer comes back.
		got := probeFrom(t, probePod, false)
		require.Len(t, got, 1, "answers %q", got)
		require.True(t, strings.HasPrefix(got[0], "dial reading the answer: ") && strings.HasSuffix(got[0], "connection reset by peer"),
			"answer %q", got[0])
		// The same pod with TLS reaches the coordinator.
		require.Equal(t, []string{"error auth"}, probeFrom(t, probePod, true))
	})

	t.Run("operator rights", func(t *testing.T) {
		bare := newBareNamespace(t)
		operator := "system:serviceaccount:" + names.SystemNamespace + ":" + names.OperatorName
		for _, c := range [][]string{
			{"get", "secrets", "-n", a.ns},
			{"list", "pods", "--all-namespaces"},
			{"get", "configmaps", "-n", "kube-system"},
			{"create", "pods", "-n", bare},
		} {
			require.False(t, canI(t, operator, c...), "the operator may %v", c)
			require.True(t, canI(t, "", c...), "the test's own user may not %v", c)
		}
		require.True(t, canI(t, operator, "create", "pods", "-n", a.ns))
	})

	t.Run("coordinator rights", func(t *testing.T) {
		coordinator := "system:serviceaccount:" + names.SystemNamespace + ":" + names.CoordinatorName
		own := readySystemPods(t, coordinatorApp)
		require.NotEmpty(t, own)
		member := own[0].Name // each replica's Lease is named after its pod
		// Deleting and updating (a PUT, the verb its Role grants) the
		// operator's leader-election Lease: RBAC allows both, the policy
		// refuses them; the test's own user may.
		for _, c := range []struct {
			args  []string
			stdin string
		}{
			{args: []string{"delete", "lease", names.OperatorName}},
			{args: []string{"replace", "-f", "-"}, stdin: leaseUpdate(t, names.OperatorName)},
		} {
			out, err := dryRun(t, coordinator, c.stdin, c.args...)
			require.Error(t, err, "the coordinator may %v: %s", c.args, out)
			require.Contains(t, out, names.CoordinatorLeasePolicy, "refused by something else than the lease policy")
			out, err = dryRun(t, "", c.stdin, c.args...)
			require.NoError(t, err, "the test's own user may not %v: %s", c.args, out)
		}
		// Its own membership Lease it may update.
		out, err := dryRun(t, coordinator, leaseUpdate(t, member), "replace", "-f", "-")
		require.NoError(t, err, "the coordinator may not update its own Lease: %s", out)
	})

	t.Run("network", func(t *testing.T) {
		requireNetworkPolicyEnforced(t)
		op := systemPod(t, operatorApp)
		require.NotNil(t, op, "no ready operator pod")
		healthAddr := op.Status.PodIP + ":" + strconv.Itoa(int(containerPort(t, op, "health")))
		minio := "minio." + names.SystemNamespace + ".svc:" + minioPort

		require.True(t, connects(t, probePod, coordinatorShimAddr), "a pod of A cannot reach the coordinator")
		require.False(t, connects(t, probePod, healthAddr), "a pod of A reaches the operator's health port")
		require.False(t, connects(t, probePod, minio), "a pod of A reaches the dev MinIO")
		// Their rightful callers do: the kubelet's probes keep the
		// operator ready, and the coordinator stores every stream.
		require.True(t, podReady(op))
		requireProgress(t, a.paced)

		outsider := toolPod(t, newBareNamespace(t), "outsider", false)
		require.False(t, connects(t, outsider, coordinatorShimAddr), "a pod of a namespace that is not enrolled reaches the coordinator")
	})

	// B's run went on undisturbed, and so did A's.
	for _, p := range []*project{a, b} {
		r := waitFinished(t, p.paced, 5*time.Minute)
		requirePhase(t, v1.RunSucceeded, r)
		want := lines(tickLines)
		wantDigest := harness.Digest{Len: uint64(len(want)), SHA256: sha256.Sum256(want)}
		for _, n := range []string{"tick", "cat"} {
			require.Equal(t, 1, attempt(r, n), "%s/%s %s's attempt", p.ns, p.paced.Name, n)
			require.Equal(t, wantDigest, streamDigest(t, p.paced, n, pipeline.DefaultPort), "%s/%s %s's stream", p.ns, p.paced.Name, n)
		}
	}
}

// requireProgress waits until run's tick has released more than when it
// was called.
func requireProgress(t *testing.T, run *v1.Run) {
	t.Helper()
	from := released(getRun(t, run), "tick")
	waitRun(t, run, 30*time.Second, "tick's progress", func(r *v1.Run) bool {
		return released(r, "tick") > from || terminal(r)
	})
}

// objectPrefix is the key prefix of a namespace's objects, or of one run's
// in it.
func objectPrefix(ns string, run ...string) string {
	p := keyPrefix + "/" + ns + "/"
	if len(run) > 0 {
		p += "runs/" + run[0] + "/"
	}
	return p
}

// projectKeys lists every object key under the projects' namespaces.
func projectKeys(t *testing.T, ps ...*project) []string {
	t.Helper()
	var keys []string
	withStore(t, func(s *objstore.S3) error {
		keys = keys[:0]
		for _, p := range ps {
			objs, err := s.List(context.Background(), objectPrefix(p.ns))
			if err != nil {
				return err
			}
			for _, o := range objs {
				keys = append(keys, o.Key)
			}
		}
		return nil
	})
	return keys
}

// requireNoKeys asserts that no object key starts with prefix.
func requireNoKeys(t *testing.T, prefix string) {
	t.Helper()
	withStore(t, func(s *objstore.S3) error {
		objs, err := s.List(context.Background(), prefix)
		if err == nil {
			require.Empty(t, objs, "objects under %s", prefix)
		}
		return err
	})
}

// writtenByRunInProgress reports whether key belongs to a stream of a run
// in progress of the projects, which goes on writing meanwhile.
func writtenByRunInProgress(key string, ps ...*project) bool {
	for _, p := range ps {
		for _, n := range []string{"tick", "cat"} {
			if strings.HasPrefix(key, stream.PortPrefix(keyPrefix, streamKey(p.paced, n, pipeline.DefaultPort))) {
				return true
			}
		}
	}
	return false
}

// toolPod creates a pod running the test programs' image that sleeps, as
// ns's default service account, and waits until it runs. With
// coordinatorVolumes it mounts what a node pod has to reach the
// coordinator: a token of audience runnel-coordinator and the CA bundle
// the operator publishes in an enrolled namespace. Its sleep ignores
// SIGTERM (it is the container's first process), so a deleted pod stays
// for its grace period. It is deleted at cleanup. It sleeps for a day: the
// soak's scraper lives for the whole soak (more than an hour).
func toolPod(t *testing.T, ns, name string, coordinatorVolumes bool) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  ptr(false),
			TerminationGracePeriodSeconds: ptr(int64(60)),
			Containers: []corev1.Container{{
				Name: "tool", Image: testprogs, Command: []string{"sleep", "86400"},
			}},
		},
	}
	if coordinatorVolumes {
		pod.Spec.Volumes = []corev1.Volume{
			{Name: "token", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
					Audience: names.TokenAudience, Path: "token", ExpirationSeconds: ptr(int64(3600)),
				}}},
			}}},
			{Name: "ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: names.CABundleConfigMap},
			}}},
		}
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
			{Name: "token", MountPath: names.TokenDir, ReadOnly: true},
			{Name: "ca", MountPath: names.CADir, ReadOnly: true},
		}
	}
	require.NoError(t, cluster.c.Create(ctx(t), pod))
	t.Cleanup(func() {
		err := cluster.c.Delete(context.Background(), pod, client.GracePeriodSeconds(0))
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting pod %s/%s: %v", ns, name, err)
		}
	})
	deadline := time.Now().Add(2 * time.Minute)
	for {
		var p corev1.Pod
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: ns, Name: name}, &p))
		if p.Status.Phase == corev1.PodRunning {
			return &p
		}
		if time.Now().After(deadline) {
			t.Fatalf("pod %s/%s does not run after 2m: phase %s %q", ns, name, p.Status.Phase, p.Status.Message)
		}
		time.Sleep(pollEvery)
	}
}

// execIn runs script with sh in pod's container and returns its output.
func execIn(t *testing.T, pod *corev1.Pod, script string) string {
	t.Helper()
	args := []string{"-n", pod.Namespace, "exec", pod.Name, "-c", pod.Spec.Containers[0].Name, "--", "sh", "-c", script}
	cmd := cluster.kubectl(args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "kubectl %s: %s %s", strings.Join(args, " "), out, stderr.String())
	return string(out)
}

// probeFrom runs probe in pod against the coordinator Service's shim port,
// with the pod's token, over TLS verified with its CA bundle or, without
// tls, in plain TCP. A redirect is followed once, by a second probe to the
// address it names: the run a HELLO names may be another replica's. It
// returns the answers, one per probe.
func probeFrom(t *testing.T, pod *corev1.Pod, tls bool) []string {
	t.Helper()
	flags := "-token-file " + names.TokenFile
	if tls {
		flags += " -ca-file " + names.CAFile
	}
	script := fmt.Sprintf(`out=$(probe -addr %s %s); echo "$out"
case "$out" in "redirect "*) probe -addr "${out#redirect }" %s;; esac`, coordinatorShimAddr, flags, flags)
	got := strings.Split(strings.TrimSpace(execIn(t, pod, script)), "\n")
	t.Logf("probe from %s/%s (tls %v): %q", pod.Namespace, pod.Name, tls, got)
	return got
}

// connects reports whether a TCP connection from pod to addr (host:port)
// is established within connectWait seconds.
func connects(t *testing.T, pod *corev1.Pod, addr string) bool {
	t.Helper()
	i := strings.LastIndexByte(addr, ':')
	out := strings.TrimSpace(execIn(t, pod, fmt.Sprintf("nc -z -w %d %s %s && echo open || echo closed", connectWait, addr[:i], addr[i+1:])))
	t.Logf("TCP from %s/%s to %s: %s", pod.Namespace, pod.Name, addr, out)
	return out == "open"
}

// requireNetworkPolicyEnforced fails the test (skips it with
// $RUNNEL_KIND_ALLOW_NO_NETPOL=1) unless the cluster enforces NetworkPolicy:
// in a scratch namespace, a connection that works must stop working once a
// policy denies all ingress there.
func requireNetworkPolicyEnforced(t *testing.T) {
	t.Helper()
	ns := newBareNamespace(t)
	srv := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "server", Namespace: ns},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  ptr(false),
			TerminationGracePeriodSeconds: ptr(int64(0)),
			Containers: []corev1.Container{{
				Name: "httpd", Image: busybox, Command: []string{"httpd", "-f", "-p", "8080"},
			}},
		},
	}
	require.NoError(t, cluster.c.Create(ctx(t), srv))
	cli := toolPod(t, ns, "client", false)
	var addr string
	waitFor(t, time.Minute, "the server pod to run", func() bool {
		require.NoError(t, cluster.c.Get(ctx(t), client.ObjectKeyFromObject(srv), srv))
		addr = srv.Status.PodIP + ":8080"
		return srv.Status.Phase == corev1.PodRunning && srv.Status.PodIP != ""
	})
	waitFor(t, 30*time.Second, "a connection to the server", func() bool { return connects(t, cli, addr) })

	deny := `{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"deny-all"},"spec":{"podSelector":{},"policyTypes":["Ingress"]}}`
	cmd := cluster.kubectl("-n", ns, "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(deny)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "kubectl apply: %s", out)
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(time.Second) {
		if !connects(t, cli, addr) {
			t.Logf("NetworkPolicy is enforced: a deny-all policy blocked a connection that worked before it")
			return
		}
	}
	const why = "NetworkPolicy is not enforced on this cluster: a deny-all policy did not block a connection that worked before it"
	if os.Getenv(envAllowNoNetpol) == "1" {
		t.Skipf("%s (%s=1)", why, envAllowNoNetpol)
	}
	t.Fatalf("%s; set %s=1 to skip the network checks on such a cluster", why, envAllowNoNetpol)
}

// envAllowNoNetpol, set to 1, skips the network checks of TestIsolation on
// a cluster that does not enforce NetworkPolicy instead of failing them.
var envAllowNoNetpol = names.EnvPrefix + "KIND_ALLOW_NO_NETPOL"

func ptr[T any](v T) *T { return &v }

// requireCoordinatorLogged waits until a ready coordinator pod has logged a
// line containing want; a HELLO may have landed on any of them.
func requireCoordinatorLogged(t *testing.T, want string) {
	t.Helper()
	waitFor(t, 10*time.Second, fmt.Sprintf("a coordinator to log %q", want), func() bool {
		for _, p := range readySystemPods(t, coordinatorApp) {
			out, err := cluster.kubectlOutput("-n", names.SystemNamespace, "logs", p.Name, "--since", "5m")
			require.NoError(t, err, "logs of %s: %s", p.Name, out)
			for _, l := range strings.Split(out, "\n") {
				if strings.Contains(l, want) {
					t.Logf("%s: %s", p.Name, l)
					return true
				}
			}
		}
		return false
	})
}

// waitFor polls cond until it holds; it fails the test after timeout.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(pollEvery)
	}
}

// containerPort is the number of pod's container port called name.
func containerPort(t *testing.T, pod *corev1.Pod, name string) int32 {
	t.Helper()
	for _, c := range pod.Spec.Containers {
		for _, p := range c.Ports {
			if p.Name == name {
				return p.ContainerPort
			}
		}
	}
	t.Fatalf("pod %s has no port %q", pod.Name, name)
	return 0
}

// canI asks `kubectl auth can-i` as user (the test's own user when it is
// empty).
func canI(t *testing.T, user string, args ...string) bool {
	t.Helper()
	a := append([]string{"auth", "can-i"}, args...)
	if user != "" {
		a = append(a, "--as", user)
	}
	out, err := cluster.kubectlOutput(a...)
	answer := strings.TrimSpace(out)
	t.Logf("can-i %v as %q: %s", args, user, answer)
	if err != nil && answer != "no" {
		t.Fatalf("kubectl %s: %v: %s", strings.Join(a, " "), err, out)
	}
	return err == nil && answer == "yes"
}

// dryRun runs a kubectl command on objects of the system namespace as user
// (the test's own user when it is empty), with stdin as its input, as a
// server-side dry run, which passes admission without changing anything.
func dryRun(t *testing.T, user, stdin string, args ...string) (string, error) {
	t.Helper()
	a := append([]string{"-n", names.SystemNamespace}, args...)
	a = append(a, "--dry-run=server")
	if user != "" {
		a = append(a, "--as", user)
	}
	cmd := cluster.kubectl(a...)
	cmd.Stdin = strings.NewReader(stdin)
	b, err := cmd.CombinedOutput()
	out := string(b)
	t.Logf("%v as %q: %s", args, user, strings.TrimSpace(out))
	return out, err
}

// leaseUpdate is the Lease name of the system namespace as JSON, with an
// annotation added and without its resourceVersion, so that replacing it
// is an unconditional update.
func leaseUpdate(t *testing.T, name string) string {
	t.Helper()
	var l coordinationv1.Lease
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: names.SystemNamespace, Name: name}, &l))
	l.APIVersion, l.Kind = "coordination.k8s.io/v1", "Lease"
	l.ResourceVersion = ""
	l.ManagedFields = nil
	if l.Annotations == nil {
		l.Annotations = map[string]string{}
	}
	l.Annotations[names.APIGroup+"/probe"] = "x"
	b, err := json.Marshal(&l)
	require.NoError(t, err)
	return string(b)
}
