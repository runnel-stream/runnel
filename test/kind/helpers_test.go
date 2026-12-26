package kind

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"runnel.stream/runnel/internal/names"
)

func TestConsecutive(t *testing.T) {
	n, err := Consecutive([]byte("0\n1\n2\n"))
	require.NoError(t, err)
	require.Equal(t, 3, n)
	n, err = Consecutive(nil)
	require.NoError(t, err)
	require.Zero(t, n)

	for in, want := range map[string]string{
		"0\n1\n3\n": `line 2 is "3", want "2"`, // gap
		"0\n1\n1\n": `line 2 is "1", want "2"`, // duplicate
		"1\n2\n":    `line 0 is "1", want "0"`, // not from 0
		"0\n1\n2":   `partial line "2"`,
		"0\n\n1\n":  `line 1 is "", want "1"`,
	} {
		_, err := Consecutive([]byte(in))
		require.ErrorContains(t, err, want, "%q", in)
	}
}

func TestWholeLines(t *testing.T) {
	require.Equal(t, "0\n1\n", string(WholeLines([]byte("0\n1\n2"))))
	require.Equal(t, "0\n", string(WholeLines([]byte("0\n"))))
	require.Empty(t, WholeLines([]byte("12")))
}

func TestParseSize(t *testing.T) {
	n, err := ParseSize("", 64<<20)
	require.NoError(t, err)
	require.Equal(t, int64(64<<20), n)
	n, err = ParseSize("1048576", 64<<20)
	require.NoError(t, err)
	require.Equal(t, int64(1<<20), n)
	for _, bad := range []string{"0", "-1", "1Mi", "x"} {
		_, err := ParseSize(bad, 1)
		require.Error(t, err, bad)
	}
}

func TestForwardedPort(t *testing.T) {
	p, ok := ForwardedPort("Forwarding from 127.0.0.1:54321 -> 9000\n")
	require.True(t, ok)
	require.Equal(t, 54321, p)
	for _, line := range []string{
		"Forwarding from [::1]:54321 -> 9000",
		"Handling connection for 54321",
		"Forwarding from 10.0.0.1:54321 -> 9000",
		"Forwarding from 127.0.0.1:99999 -> 9000",
	} {
		_, ok := ForwardedPort(line)
		require.False(t, ok, line)
	}
}

// TestSeqTr compares with the real seq and tr where the machine has them.
func TestSeqTr(t *testing.T) {
	require.Equal(t, "b\nc\nd\ne\nf\ng\nh\ni\nj\nba\nbb\n", string(SeqTr(11)))
	if _, err := exec.LookPath("seq"); err != nil {
		t.Skip("no seq")
	}
	out, err := exec.Command("sh", "-c", "seq 1 200000 | tr 0-9 a-j").Output()
	require.NoError(t, err)
	require.Equal(t, out, SeqTr(200000))
}

// TestOverlay renders the kind overlay (client-side) and checks what the
// tests rely on: the operator's short backoffs, pull deadline and
// scale-down delay, the coordinator's batch lease grace, loaded images
// never pulled, the OTLP receiver both push to, and the dev storage the
// tests read streams with.
func TestOverlay(t *testing.T) {
	root, err := ModuleRoot()
	require.NoError(t, err)
	objs, err := Render(filepath.Join(root, OverlayDir))
	require.NoError(t, err)

	containers := func(deploy string) []any {
		d := find(objs, "Deployment", deploy)
		require.NotNil(t, d, deploy)
		cs, _, err := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
		require.NoError(t, err)
		require.Len(t, cs, 1, deploy)
		return cs
	}
	field := func(c any, key string) any { return c.(map[string]any)[key] }

	op := containers(names.OperatorName)[0]
	require.Equal(t, "Never", field(op, "imagePullPolicy"))
	var args []string
	for _, a := range field(op, "args").([]any) {
		args = append(args, a.(string))
	}
	for _, want := range []string{"--backoff-min=200ms", "--backoff-max=2s", "--pull-deadline=20s"} {
		require.Contains(t, args, want)
	}
	// Ended Runs keep the default --keep-ended-runs (24h): later tests
	// read Runs long after their end. history_test.go sets its own for its
	// run's span.
	require.False(t, slices.ContainsFunc(args, func(a string) bool { return strings.HasPrefix(a, "--keep-ended-runs") }), args)
	// The base's arguments are kept.
	require.True(t, slices.ContainsFunc(args, func(a string) bool { return strings.HasPrefix(a, "--shim-image=") }), args)

	coordinator := containers(names.Product + "-coordinator")[0]
	require.Equal(t, "Never", field(coordinator, "imagePullPolicy"))
	require.Equal(t, "Never", field(containers(names.BrokerName)[0], "imagePullPolicy"))
	// The parallel tests' timing: a 10 s scale-down delay, and one 10 s
	// batch lease grace replacing the base's.
	require.Contains(t, args, "--scale-down-delay=10s")
	var grace []string
	for _, a := range field(coordinator, "args").([]any) {
		if strings.HasPrefix(a.(string), "--batch-lease-grace") {
			grace = append(grace, a.(string))
		}
	}
	require.Equal(t, []string{"--batch-lease-grace=10s"}, grace)
	// Retention and trimming on the test cluster's time scale: appended
	// last, so that each overrides the base's value of the same flag.
	var cargs []string
	for _, a := range field(coordinator, "args").([]any) {
		cargs = append(cargs, a.(string))
	}
	short := []string{"--retention-sweep=5s", "--retention-adopt=20s", "--retention-default=30s", "--trim-interval=5s", "--trim-settle=10s", "--idle-evict=90s", "--queue-sweep=10s",
		"--history-compact-interval=1m"}
	require.GreaterOrEqual(t, len(cargs), len(short))
	require.Equal(t, short, cargs[len(cargs)-len(short):])
	// The console's query sidecar keeps its history cache within 1Gi.
	cd := find(objs, "Deployment", names.ConsoleName)
	require.NotNil(t, cd)
	vols, _, err := unstructured.NestedSlice(cd.Object, "spec", "template", "spec", "volumes")
	require.NoError(t, err)
	var cacheLimit any
	for _, v := range vols {
		if field(v, "name") == "history-cache" {
			cacheLimit = field(v, "emptyDir").(map[string]any)["sizeLimit"]
		}
	}
	require.Equal(t, "1Gi", cacheLimit, "the query sidecar's history cache")
	// MinIO is pulled by the node (make kind-up pulls it ahead), never Never.
	minio := containers("minio")[0]
	require.Equal(t, "IfNotPresent", field(minio, "imagePullPolicy"))
	// The test store is Guaranteed: requests equal limits for CPU and
	// memory on every container, the init container too, and its Go
	// collector is held below its limit.
	md := find(objs, "Deployment", "minio")
	inits, _, err := unstructured.NestedSlice(md.Object, "spec", "template", "spec", "initContainers")
	require.NoError(t, err)
	for _, c := range append([]any{minio}, inits...) {
		res, ok := field(c, "resources").(map[string]any)
		require.True(t, ok, "minio container %v has no resources", field(c, "name"))
		req, lim := res["requests"].(map[string]any), res["limits"].(map[string]any)
		for _, r := range []string{"cpu", "memory"} {
			require.NotEmpty(t, req[r], "%v: request %s", field(c, "name"), r)
			require.Equal(t, req[r], lim[r], "%v: %s request and limit", field(c, "name"), r)
		}
	}
	require.True(t, slices.ContainsFunc(field(minio, "env").([]any), func(e any) bool {
		return e.(map[string]any)["name"] == "GOMEMLIMIT"
	}), "minio's GOMEMLIMIT")

	// Both push their telemetry to the tests' OTLP receiver, which runs in
	// a namespace of its own.
	for _, c := range []any{op, coordinator} {
		var endpoints []string
		for _, e := range field(c, "env").([]any) {
			if e.(map[string]any)["name"] == "OTEL_EXPORTER_OTLP_ENDPOINT" {
				endpoints = append(endpoints, e.(map[string]any)["value"].(string))
			}
		}
		require.Equal(t, []string{OTLPSinkURL}, endpoints)
	}
	// The base's environments are kept. The operator's patch adds the
	// whole env list (the base has none, and a JSON patch cannot append to
	// a list that does not exist): should the base gain one, this fails
	// rather than letting the patch replace it.
	base, err := Render(filepath.Join(root, "deploy", "base"))
	require.NoError(t, err)
	for _, deploy := range []string{names.OperatorName, names.Product + "-coordinator"} {
		d := find(base, "Deployment", deploy)
		require.NotNil(t, d, deploy)
		cs, _, err := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
		require.NoError(t, err)
		baseEnv, _ := cs[0].(map[string]any)["env"].([]any)
		overlayEnv, _ := field(containers(deploy)[0], "env").([]any)
		for _, e := range baseEnv {
			require.Contains(t, overlayEnv, e, "%s: the base's env entry %v", deploy, e)
		}
	}
	require.True(t, slices.ContainsFunc(field(coordinator, "env").([]any), func(e any) bool {
		return e.(map[string]any)["name"] == "S3_ENDPOINT"
	}), "the coordinator's environment from the base is kept")
	for _, kind := range []string{"Deployment", "Service"} {
		require.NotNil(t, findIn(objs, OTLPSinkNamespace, kind, OTLPSinkName), kind)
	}
	require.NotNil(t, findIn(objs, "", "Namespace", OTLPSinkNamespace))

	st, err := DevStorageOf(objs)
	require.NoError(t, err)
	require.Equal(t, DevStorage{Bucket: names.Product, Region: "us-east-1", AccessKey: "runnel-dev", SecretKey: "runnel-dev-secret"}, st)
}

func TestDevStorageOfData(t *testing.T) {
	cm := &unstructured.Unstructured{Object: map[string]any{
		"kind": "ConfigMap", "metadata": map[string]any{"name": storageName, "namespace": names.SystemNamespace},
		"data": map[string]any{"bucket": "b", "region": "r"},
	}}
	sec := &unstructured.Unstructured{Object: map[string]any{
		"kind": "Secret", "metadata": map[string]any{"name": storageName, "namespace": names.SystemNamespace},
		"data": map[string]any{"accessKeyID": "YWs=", "secretAccessKey": "c2s="},
	}}
	st, err := DevStorageOf([]*unstructured.Unstructured{cm, sec})
	require.NoError(t, err)
	require.Equal(t, DevStorage{Bucket: "b", Region: "r", AccessKey: "ak", SecretKey: "sk"}, st)

	_, err = DevStorageOf([]*unstructured.Unstructured{cm})
	require.ErrorContains(t, err, "no ConfigMap and Secret")
	delete(sec.Object["data"].(map[string]any), "secretAccessKey")
	_, err = DevStorageOf([]*unstructured.Unstructured{cm, sec})
	require.ErrorContains(t, err, `has no "secretAccessKey"`)
}

// TestGenLines: GenLines writes what test/progs/gen writes, across chunk
// boundaries and with a size that is not whole lines.
func TestGenLines(t *testing.T) {
	root, err := ModuleRoot()
	require.NoError(t, err)
	bin := filepath.Join(t.TempDir(), "gen")
	out, err := exec.Command("go", "build", "-o", bin, filepath.Join(root, "test", "progs", "gen")).CombinedOutput()
	require.NoError(t, err, "%s", out)
	for _, tc := range []struct {
		n    int64
		seed uint64
		line int
	}{{0, 1, 100}, {1000, 61, 100}, {3*genChunk + 777, 61, 100}, {2*genChunk + 5, 7, 64}, {genChunk + 1, 3, 0}} {
		want, err := exec.Command(bin, "-bytes", strconv.FormatInt(tc.n, 10), "-seed", strconv.FormatUint(tc.seed, 10),
			"-line", strconv.Itoa(tc.line)).Output()
		require.NoError(t, err)
		require.Equal(t, want, GenLines(tc.n, tc.seed, tc.line), "%+v", tc)
	}
}

// TestParseScrape reads the Prometheus text format as the coordinator and
// the operator serve it: comments skipped, labels with escapes, a value
// with a timestamp, and the helpers that match by some labels only.
func TestParseScrape(t *testing.T) {
	text := `# HELP runnel_stream_delivered_bytes_total bytes sent
# TYPE runnel_stream_delivered_bytes_total counter
runnel_stream_delivered_bytes_total{consumer="cat",namespace="a",node="tr",otel_scope_name="runnel.stream/namespace/a",pipeline="p",port="out"} 1234
runnel_stream_delivered_bytes_total{consumer="x",namespace="b",node="tr",pipeline="p",port="out"} 6 1700000000000
runnel_coordinator_runs 2

runnel_ext_counter_total{name="say \"hi\"\\n",namespace="a"} 1.5e+03
`
	sc, err := ParseScrape(text)
	require.NoError(t, err)
	require.Len(t, sc, 4)
	require.Equal(t, float64(1240), sc.Sum("runnel_stream_delivered_bytes_total", nil))
	require.Equal(t, float64(1234), sc.Sum("runnel_stream_delivered_bytes_total", labels("namespace", "a", "port", "out")))
	require.Empty(t, sc.Find("runnel_stream_delivered_bytes_total", labels("namespace", "c")))
	v, ok := sc.Max("runnel_coordinator_runs", nil)
	require.True(t, ok)
	require.Equal(t, float64(2), v)
	require.Equal(t, float64(1500), sc.Sum("runnel_ext_counter_total", labels("name", `say "hi"\n`)))
	require.Equal(t, 2, sc.CountSeries("runnel_stream_"))
	require.True(t, sc.Has("runnel_coordinator_runs"))
	require.False(t, sc.Has("runnel_coordinator"))

	for _, bad := range []string{`m{a="b} 1`, `m{a=b} 1`, `m{a="b"}`, `m 1 2 3`, `m x`} {
		_, err := ParseScrape(bad)
		require.Error(t, err, bad)
	}
}

// TestDeletedBeforeEnd: the request time of a graceful delete is the
// deletion timestamp minus its grace period.
func TestDeletedBeforeEnd(t *testing.T) {
	at := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	pod := func(requested, finished time.Time, grace *int64) *corev1.Pod {
		ts := metav1.NewTime(requested.Add(time.Duration(*grace) * time.Second))
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &ts, DeletionGracePeriodSeconds: grace},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: "node", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(finished)}},
			}}},
		}
	}
	grace := int64(30)
	require.True(t, DeletedBeforeEnd(pod(at, at.Add(2*time.Second), &grace), "node"), "ended 2 s after the request, within the grace")
	require.False(t, DeletedBeforeEnd(pod(at, at.Add(-time.Second), &grace), "node"), "ended before the request")
	require.False(t, DeletedBeforeEnd(pod(at, at.Add(2*time.Second), &grace), "other"), "another container")
	require.False(t, DeletedBeforeEnd(&corev1.Pod{}, "node"), "not deleted")

	// No grace period recorded: the deletion timestamp is the request.
	noGrace := func(finished time.Time) *corev1.Pod {
		p := pod(at, finished, &grace)
		ts := metav1.NewTime(at)
		p.DeletionTimestamp, p.DeletionGracePeriodSeconds = &ts, nil
		return p
	}
	require.True(t, DeletedBeforeEnd(noGrace(at.Add(time.Second)), "node"), "nil grace: ended after the request")
	require.True(t, DeletedBeforeEnd(noGrace(at), "node"), "nil grace: ended at the request")
	require.False(t, DeletedBeforeEnd(noGrace(at.Add(-time.Second)), "node"), "nil grace: ended before the request")
}

// TestKindConfigWorker: the kind config has one control-plane and one
// worker, the worker registers with the spot label and taint, and the
// control-plane with no taint at all (an explicit empty list).
func TestKindConfigWorker(t *testing.T) {
	root, err := ModuleRoot()
	require.NoError(t, err)
	cpTaints, err := KindControlPlaneTaints(root)
	require.NoError(t, err)
	require.NotNil(t, cpTaints, "an explicit empty list")
	require.Empty(t, cpTaints)
	labels, taints, err := KindWorker(root)
	require.NoError(t, err)
	require.Equal(t, map[string]string{SpotLabel: SpotLabelValue}, labels)
	require.Equal(t, []corev1.Taint{{Key: SpotTaintKey, Value: "true", Effect: corev1.TaintEffectNoSchedule}}, taints)
	require.Equal(t, "runnel.stream/pool", SpotLabel)
	require.Equal(t, "spot", SpotLabelValue)
	require.Equal(t, "runnel.stream/spot", SpotTaintKey)
	require.Equal(t, "runnel-e2e-worker", WorkerNode)
}

// TestKindConfigErrors: configs KindWorker and KindControlPlaneTaints
// refuse, written to a temporary module root.
func TestKindConfigErrors(t *testing.T) {
	const cp = `  - role: control-plane
    kubeadmConfigPatches:
      - |
        kind: InitConfiguration
        nodeRegistration:
          taints: []
`
	worker := func(args string) string {
		return `  - role: worker
    kubeadmConfigPatches:
      - |
        kind: JoinConfiguration
        nodeRegistration:
          kubeletExtraArgs:
` + args
	}
	good := worker(`            node-labels: "runnel.stream/pool=spot"
            register-with-taints: "runnel.stream/spot=true:NoSchedule"
`)
	write := func(t *testing.T, nodes string) string {
		root := t.TempDir()
		dir := filepath.Join(root, filepath.Dir(KindConfigPath))
		require.NoError(t, os.MkdirAll(dir, 0o755))
		cfg := "kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n" + nodes
		require.NoError(t, os.WriteFile(filepath.Join(root, KindConfigPath), []byte(cfg), 0o644))
		return root
	}

	// The fixture itself is accepted.
	root := write(t, cp+good)
	_, _, err := KindWorker(root)
	require.NoError(t, err)
	_, err = KindControlPlaneTaints(root)
	require.NoError(t, err)

	for what, c := range map[string]struct{ nodes, want string }{
		"no worker":         {cp, "one control-plane and one worker"},
		"two workers":       {cp + good + good, "one control-plane and one worker"},
		"no control-plane":  {good, "one control-plane and one worker"},
		"label without =":   {cp + worker(`            node-labels: "runnel.stream/pool"`+"\n"), `node label "runnel.stream/pool" is not key=value`},
		"taint w/o effect":  {cp + worker(`            register-with-taints: "runnel.stream/spot=true"`+"\n"), "has no effect"},
		"taint without key": {cp + worker(`            register-with-taints: "=true:NoSchedule"`+"\n"), "has no key"},
		"list form": {cp + worker(`            - name: node-labels
              value: "runnel.stream/pool=spot"
`), "kubeadm patch"},
		"two join patches": {cp + `  - role: worker
    kubeadmConfigPatches:
      - |
        kind: JoinConfiguration
      - |
        kind: JoinConfiguration
`, "more than one JoinConfiguration patch"},
		"no join patch": {cp + "  - role: worker\n", "no JoinConfiguration patch"},
	} {
		_, _, err := KindWorker(write(t, c.nodes))
		require.ErrorContains(t, err, c.want, what)
	}

	for what, c := range map[string]struct{ nodes, want string }{
		"no init patch": {"  - role: control-plane\n" + good, "no InitConfiguration patch"},
		"taints unset": {`  - role: control-plane
    kubeadmConfigPatches:
      - |
        kind: InitConfiguration
        nodeRegistration: {}
` + good, "does not set nodeRegistration.taints"},
	} {
		_, err := KindControlPlaneTaints(write(t, c.nodes))
		require.ErrorContains(t, err, c.want, what)
	}
}

// TestOverlayStaysOffTheWorker: no workload the overlay deploys tolerates
// the worker's taint, so no system pod (coordinator, operator, MinIO, the
// OTLP receiver) can land on the node the tests kill.
func TestOverlayStaysOffTheWorker(t *testing.T) {
	root, err := ModuleRoot()
	require.NoError(t, err)
	objs, err := Render(filepath.Join(root, OverlayDir))
	require.NoError(t, err)
	templates := 0
	for _, o := range objs {
		spec, ok := podSpecOf(o)
		if !ok {
			continue
		}
		templates++
		tols, _, err := unstructured.NestedSlice(spec, "tolerations")
		require.NoError(t, err, "%s %s/%s", o.GetKind(), o.GetNamespace(), o.GetName())
		for _, tol := range tols {
			m := tol.(map[string]any)
			key, _ := m["key"].(string)
			op, _ := m["operator"].(string)
			require.NotEqual(t, SpotTaintKey, key, "%s %s/%s tolerates the worker's taint", o.GetKind(), o.GetNamespace(), o.GetName())
			require.False(t, key == "" && op == string(corev1.TolerationOpExists),
				"%s %s/%s tolerates every taint", o.GetKind(), o.GetNamespace(), o.GetName())
		}
	}
	// The operator, the coordinator, MinIO and the OTLP receiver at least.
	require.GreaterOrEqual(t, templates, 4)
}

// podSpecOf is the pod spec of a workload object, or of a Pod.
func podSpecOf(o *unstructured.Unstructured) (map[string]any, bool) {
	var path []string
	switch o.GetKind() {
	case "Pod":
		path = []string{"spec"}
	case "Deployment", "StatefulSet", "DaemonSet", "ReplicaSet", "Job", "ReplicationController":
		path = []string{"spec", "template", "spec"}
	case "CronJob":
		path = []string{"spec", "jobTemplate", "spec", "template", "spec"}
	default:
		return nil, false
	}
	spec, ok, _ := unstructured.NestedMap(o.Object, path...)
	return spec, ok
}

func TestParseCompat(t *testing.T) {
	out := []byte("compat client=boto3 at=100 serial=AAN0000001 expires=220\n" +
		"compat client=boto3 at=120 serial=AAN0000001 expires=220\n" +
		"compat client=boto3 at=140 serial=BBN0000002 expires=260\n" +
		"compat client=boto3 at=160 error=\"NoCredentialsError: x\"\n" +
		"compat client=boto3 at=300 serial=BBN0000002 expires=260\n\n")
	res, err := ParseCompat("boto3", out)
	require.NoError(t, err)
	require.Equal(t, 5, res.Fetches)
	require.Equal(t, []string{"AAN0000001", "BBN0000002"}, res.Serials)
	require.Len(t, res.Errors, 1)
	require.Equal(t, []string{"compat client=boto3 at=300 serial=BBN0000002 expires=260"}, res.Expired)

	_, err = ParseCompat("boto3", []byte("compat client=gcloud at=1 serial=A expires=2\n"))
	require.ErrorContains(t, err, "not boto3")
	_, err = ParseCompat("boto3", []byte("Traceback (most recent call last):\n"))
	require.ErrorContains(t, err, "not a compat line")
}
