//go:build kind

package kind

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// okPipeline is a pipeline of one stand-in node that succeeds whatever the
// item's params: it has no params schema.
func okPipeline() v1.PipelineSpec {
	n := v1.Node{
		ID: itemNode, Image: testprogs, Command: []string{"item"}, Config: rawJSON(`{"mode":"ok"}`),
		Recovery: v1.RecoveryAtomic, Outputs: outputPort, Resources: smallResources(),
	}
	return v1.PipelineSpec{Nodes: []v1.Node{n}}
}

// The lines of TestQueuePushNode: gen writes lines of pushLineLen bytes
// (LF included) from pushSeed, one every pushLineEvery, so that the push
// node sends each line on its own (it sends a partial batch once its input
// has been quiet for a second) and its pod can be killed half-way.
const (
	pushLineLen   = 24
	pushSeed      = 7
	pushLineEvery = 2 * time.Second
)

// cliImage is the image of the runnel tool (Dockerfile target cli), and
// cliBinary the tool in it, as docs/guide/queues.md's node example runs it.
var (
	cliImage  = names.Product + "-cli:dev"
	cliBinary = "/usr/local/bin/" + names.Product
)

// TestQueuePushNode (done-criterion 6): a pipeline gen → runnel queue push
// <queue> -f - --param line, whose push node runs the cli image under a
// service account bound to runnel-queue-pusher, queues one item per line,
// keyed by the line's hash. Its pod is killed once half-way: the queue
// still holds exactly one item per line, and every item ends done.
func TestQueuePushNode(t *testing.T) {
	lines := countFromEnv(t, envQueuePushLines, 40, 20)
	ns := newNamespace(t)
	createPipeline(t, ns, "ok", okPipeline())
	q := createQueue(t, ns, "lines", queueSpec("ok", 5))
	bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
	qc := newQueueConn(t, q, pusherAccount)
	w := watchQueue(t, q)

	size := int64(lines * pushLineLen)
	rate := int64(pushLineLen / int(pushLineEvery/time.Second))
	gen := source("gen", testprogs, v1.RecoveryReplay, "gen", "-bytes", strconv.FormatInt(size, 10),
		"-seed", strconv.Itoa(pushSeed), "-line", strconv.Itoa(pushLineLen), "-rate", strconv.FormatInt(rate, 10))
	gen.Resources = smallResources()
	push := v1.Node{
		ID: "push", Image: cliImage,
		Command:            []string{cliBinary, "queue", "push", q.Name, "-f", "-", "--param", "line"},
		Recovery:           v1.RecoveryAtomic,
		ServiceAccountName: pusherAccount,
		Input:              &v1.PortSpec{}, Outputs: outputPort, Resources: smallResources(),
	}
	run := startRun(t, ns, "feed", chain(nil, gen, push), "", restarts(3))

	pod := waitLivePod(t, run, "push", 1, 3*time.Minute)
	waitFor(t, time.Duration(lines)*pushLineEvery+2*time.Minute, fmt.Sprintf("a third of %d items to be pushed", lines), func() bool {
		if r := getRun(t, run); terminal(r) {
			t.Fatalf("the feeding run finished before its push node was killed; raise %s (now %d): %s", envQueuePushLines, lines, summary(r))
		}
		return len(qc.items(t)) >= lines/3
	})
	have := len(qc.items(t))
	require.True(t, have > 0 && have < lines, "the kill was not mid-way: %d of %d lines were queued; change %s", have, lines, envQueuePushLines)
	deletePod(t, ns, pod.Name, true)
	t.Logf("killed push pod %s with %d of %d items pushed", pod.Name, have, lines)

	r := waitFinished(t, run, time.Duration(lines)*pushLineEvery+10*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	require.GreaterOrEqual(t, attempt(r, "push"), 2, "the push node's attempts")

	want := map[string]bool{}
	for _, l := range strings.Split(strings.TrimSuffix(string(GenLines(size, pushSeed, pushLineLen)), "\n"), "\n") {
		want[lineKey(l)] = true
	}
	require.Len(t, want, lines, "distinct lines of gen")
	final := qc.waitFinal(t, lines, drainTimeout(lines))
	all := qc.items(t)
	require.Len(t, all, lines, "items in the queue")
	got := map[string]bool{}
	for id, it := range all {
		require.Equal(t, queue.StateDone, it.State, "item %s: %s", id, it.Message)
		require.True(t, want[it.Key], "item %s has key %q, the hash of no line", id, it.Key)
		got[it.Key] = true
	}
	require.Len(t, got, lines)
	require.Len(t, final, lines)
	time.Sleep(settleWatch)
	snap := w.snapshot()
	requireWatched(t, snap)
	for id, runs := range snap.byItem() {
		require.Len(t, runs, 1, "Run UIDs of item %s", id)
	}
	t.Logf("proved: the push node (image %s, service account %s) queued exactly %d items, one per line keyed by its hash, "+
		"across a kill of its pod with %d of %d queued (push attempt %d); every item had exactly one Run UID (polled every 500 ms) and is done",
		cliImage, pusherAccount, lines, have, lines, attempt(r, "push"))
}

// TestQueueReport (done-criterion 7, without the item that fails once,
// which a cluster cannot stage): the tool, built here and run as a host
// process with a port-forward, a CA file and a token file (never a
// kubeconfig), pushes 50 lines of which 10 were pushed and done before
// and 5 always fail, waits, prints the right counts and each failed line's
// key, tries and message, and exits 1; a file whose items all succeed
// exits 0.
func TestQueueReport(t *testing.T) {
	ns := newNamespace(t)
	createPipeline(t, ns, "item", itemPipeline())
	spec := queueSpec("item", 8)
	spec.MaxAttempts = i32(2)
	spec.RetryBackoff = backoff(time.Second, 2*time.Second)
	spec.MaxRestarts = i32(0)
	q := createQueue(t, ns, "report", spec)
	bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
	qc := newQueueConn(t, q, pusherAccount)
	w := watchQueue(t, q)

	line := func(mode string, n int) string { return fmt.Sprintf(`{"mode":%q,"seconds":0,"n":%d}`, mode, n) }
	var lines []string
	for i := range 50 {
		mode := "ok"
		if i >= 45 {
			mode = "fail"
		}
		lines = append(lines, line(mode, i))
	}
	var before []queue.PushItem
	for _, l := range lines[:10] {
		before = append(before, queue.PushItem{Key: lineKey(l), Params: []byte(l)})
	}
	for i, r := range qc.push(t, before) {
		require.Equal(t, "created", r.Result, lines[i])
	}
	for id, it := range qc.waitFinal(t, len(before), 5*time.Minute) {
		require.Equal(t, queue.StateDone, it.State, "item %s pushed before", id)
	}

	bin := buildTool(t)
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, caBundle(t), 0o600))
	tokenFile := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte(tokenFor(t, ns, pusherAccount, names.TokenAudience)), 0o600))
	pod, err := readyCoordinator()
	require.NoError(t, err)
	pf, err := startPortForward(cluster, names.SystemNamespace, "pod/"+pod, coordinatorAPIPort)
	require.NoError(t, err)
	t.Cleanup(pf.stop)
	push := func(file string) (string, string, int) {
		return runTool(t, bin, "queue", "push", q.Name, "-f", file, "--wait", "--wait-timeout", "10m",
			"--namespace", ns, "--coordinator", "https://127.0.0.1:"+strconv.Itoa(pf.port),
			"--ca-file", caFile, "--server-name", names.CoordinatorServerName, "--token-file", tokenFile)
	}

	file := filepath.Join(dir, "items.jsonl")
	require.NoError(t, os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o600))
	out, errOut, code := push(file)
	t.Logf("runnel queue push (exit %d), stdout:\n%s\nstderr:\n%s", code, out, errOut)
	require.Equal(t, 1, code, "exit code with failed items")
	final := qc.waitFinal(t, len(lines), time.Minute)
	time.Sleep(settleWatch)
	snapR := w.snapshot()
	requireWatched(t, snapR)
	byItem := snapR.byItem()
	require.Contains(t, out, "pushed 50: 40 created, 10 already there, 0 refused, 0 bad lines")
	require.Regexp(t, regexp.MustCompile(`(?m)^skipped  10   \(already done before this push\)$`), out, "the skipped line as the tool prints it")
	for _, re := range []string{`(?m)^done\s+35$`, `(?m)^failed\s+5$`, `(?m)^dropped\s+0$`} {
		require.Regexp(t, regexp.MustCompile(re), out)
	}
	var failedLine string
	for _, l := range lines[45:] {
		key := lineKey(l)
		var shown string
		for _, o := range strings.Split(out, "\n") {
			if strings.Contains(o, key) {
				shown = o
			}
		}
		require.NotEmpty(t, shown, "no report line for %s (key %s)", l, key)
		id := queue.ItemID(key)
		it := final[id]
		require.Equal(t, queue.StateFailed, it.State, "item of %s", l)
		runs := byItem[id]
		require.Len(t, runs, 2, "Runs of the item of %s", l)
		requireRunMessage(t, it.Message, &runs[1], "item of "+l)
		require.Equal(t, reportLine(id, key, 2, it.Message), shown, "the report line of the item of %s", l)
		failedLine = shown
	}

	var good []string
	for i := range 10 {
		good = append(good, line("ok", 100+i))
	}
	file2 := filepath.Join(dir, "good.jsonl")
	require.NoError(t, os.WriteFile(file2, []byte(strings.Join(good, "\n")+"\n"), 0o600))
	out, errOut, code = push(file2)
	t.Logf("runnel queue push (exit %d), stdout:\n%s\nstderr:\n%s", code, out, errOut)
	require.Equal(t, 0, code, "exit code when all items succeed")
	for _, re := range []string{`(?m)^done\s+10$`, `(?m)^failed\s+0$`} {
		require.Regexp(t, regexp.MustCompile(re), out)
	}
	// The newcomer's path: the first column of a failed line is what
	// `runnel queue requeue` takes, run with an admin's token.
	bindQueueRole(t, ns, adminAccount, names.QueueAdminRole)
	adminToken := filepath.Join(dir, "admin-token")
	require.NoError(t, os.WriteFile(adminToken, []byte(tokenFor(t, ns, adminAccount, names.TokenAudience)), 0o600))
	id := strings.Fields(failedLine)[0]
	require.Len(t, id, 32, "the first column of %q", failedLine)
	var rqOut, rqErr string
	waitFor(t, accessWait, "runnel queue requeue to succeed (the admin binding seen)", func() bool {
		rqOut, rqErr, code = runTool(t, bin, "queue", "requeue", q.Name, id,
			"--namespace", ns, "--coordinator", "https://127.0.0.1:"+strconv.Itoa(pf.port),
			"--ca-file", caFile, "--server-name", names.CoordinatorServerName, "--token-file", adminToken)
		return code == 0
	})
	t.Logf("runnel queue requeue %s (exit %d), stdout:\n%s\nstderr:\n%s", id, code, rqOut, rqErr)
	v := qc.waitItem(t, id, time.Minute, "the requeued item to wait or run again", func(v queueapi.ItemView) bool {
		// It fails again quickly; attempt 3 shows it started again.
		return v.State == queue.StateWaiting || v.State == queue.StateRunning || v.Attempt >= 3
	})
	t.Logf("requeued item %s: state %s attempt %d try %d", id, v.State, v.Attempt, v.Try)
	t.Log("proved: the tool's --wait report counts done 35, skipped 10, failed 5, lists each failed item as id, key, tries 2 and its last Run's message, exits 1; " +
		"all good: exit 0; the id of a failed line, given to `runnel queue requeue` with an admin's token, runs the item again")
}

// buildTool builds cmd/runnel into a temporary directory.
func buildTool(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), names.Product)
	cmd := exec.CommandContext(ctx(t), "go", "build", "-o", bin, "./cmd/"+names.Product)
	cmd.Dir = cluster.root
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go build: %s", out)
	return bin
}

// runTool runs the tool with args, with an environment of PATH and an
// empty HOME only (nothing that names a cluster), and returns its stdout,
// stderr and exit code.
func runTool(t *testing.T, bin string, args ...string) (string, string, int) {
	t.Helper()
	c, cancel := context.WithTimeout(ctx(t), 15*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(c, bin, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir()}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		var ee *exec.ExitError
		require.True(t, errors.As(err, &ee), "running %s: %v; stderr %s", bin, err, stderr.String())
		code = ee.ExitCode()
	}
	return stdout.String(), stderr.String(), code
}

// queueRoute is one request of the queue API.
type queueRoute struct {
	name, method, path string
	body               []byte
}

// queueRoutes are the six routes of the queue API on queue name in ns, the
// item routes on item id.
func queueRoutes(ns, name, id string) []queueRoute {
	base := names.QueueAPIPrefix + "/namespaces/" + url.PathEscape(ns) + "/queues/" + url.PathEscape(name)
	return []queueRoute{
		{"push", http.MethodPost, base + "/items", []byte(`{"key":"isolation-probe","params":{}}` + "\n")},
		{"list", http.MethodGet, base + "/items?state=waiting", nil},
		{"get", http.MethodGet, base + "/items/" + id, nil},
		{"stats", http.MethodGet, base + "/stats", nil},
		{"requeue", http.MethodPost, base + "/items/" + id + "/requeue", nil},
		{"drop", http.MethodDelete, base + "/items/" + id, nil},
	}
}

// pushOne is a push body of one item of key.
func pushOne(key string) []byte {
	return []byte(fmt.Sprintf(`{"key":%q,"params":{}}`+"\n", key))
}

// TestQueueIsolation (done-criterion 8): a token of project A gets 403 on
// every route of project B's queue, and the same 403 for a queue name B
// does not have; a service account of B without a role cannot push, bound
// to runnel-queue-pusher it can push and read but not requeue or drop,
// bound to runnel-queue-admin it can; a project token gets 401 on the four
// dispatch routes. Each refusal is paired with a success of the rightful
// caller.
func TestQueueIsolation(t *testing.T) {
	nsA, nsB := newNamespace(t), newNamespace(t)
	paused := v1.QueueSpec{MaxConcurrent: i32(0)} // nothing runs: no pipeline needed
	qa := createQueue(t, nsA, "qa", paused)
	qb := createQueue(t, nsB, "qb", paused)
	bindQueueRole(t, nsA, adminAccount, names.QueueAdminRole)
	bindQueueRole(t, nsB, adminAccount, names.QueueAdminRole)
	ensureServiceAccount(t, nsB, "user")
	tokenA := tokenFor(t, nsA, adminAccount, names.TokenAudience)
	tokenB := tokenFor(t, nsB, adminAccount, names.TokenAudience)
	tokenUser := tokenFor(t, nsB, "user", names.TokenAudience)
	api := newReadAPI(t)

	// The rightful callers: A's admin on A's queue, B's admin on B's.
	newQueueConn(t, qa, adminAccount).push(t, []queue.PushItem{{Key: "a-1", Params: []byte(`{}`)}})
	bAdmin := newQueueConn(t, qb, adminAccount)
	bAdmin.push(t, []queue.PushItem{{Key: "b-1", Params: []byte(`{}`)}})
	id := queue.ItemID("b-1")

	// A's token on B's queue, and on a name B does not have.
	missing := "nosuch-" + randHex(3)
	existing, absent := queueRoutes(nsB, qb.Name, id), queueRoutes(nsB, missing, id)
	for i, rt := range existing {
		status, _, body := api.send(t, rt.method, tokenA, rt.path, rt.body)
		require.Equal(t, http.StatusForbidden, status, "A's token, %s on B's queue: %s", rt.name, body)
		status2, _, body2 := api.send(t, absent[i].method, tokenA, absent[i].path, absent[i].body)
		require.Equal(t, http.StatusForbidden, status2, "A's token, %s on a queue B does not have: %s", rt.name, body2)
		require.Equal(t, string(body), string(body2), "A's token, %s: the answers for an existing and a missing queue differ", rt.name)
	}
	// B's admin reads B's queue.
	status, _, body := api.send(t, http.MethodGet, tokenB, existing[3].path, nil)
	require.Equal(t, http.StatusOK, status, "B's admin, stats: %s", body)

	// A service account of B without a role.
	status, _, body = api.send(t, http.MethodPost, tokenUser, existing[0].path, pushOne("user-1"))
	require.Equal(t, http.StatusForbidden, status, "push without a role: %s", body)

	// Bound to the pusher role: push and get, not requeue or drop.
	bindQueueRole(t, nsB, "user", names.QueuePusherRole)
	waitFor(t, accessWait, "the pusher binding to be seen", func() bool {
		status, _, body = api.send(t, http.MethodPost, tokenUser, existing[0].path, pushOne("user-1"))
		return status == http.StatusOK
	})
	require.Contains(t, string(body), `"result":"created"`)
	userID := queue.ItemID("user-1")
	userRoutes := queueRoutes(nsB, qb.Name, userID)
	status, _, body = api.send(t, http.MethodGet, tokenUser, userRoutes[2].path, nil)
	require.Equal(t, http.StatusOK, status, "pusher, get: %s", body)
	for _, rt := range userRoutes[4:] {
		status, _, body = api.send(t, rt.method, tokenUser, rt.path, nil)
		require.Equal(t, http.StatusForbidden, status, "pusher, %s: %s", rt.name, body)
	}

	// Bound to the admin role as well: drop, then requeue the dropped item.
	bindQueueRole(t, nsB, "user", names.QueueAdminRole)
	waitFor(t, accessWait, "the admin binding to allow drop", func() bool {
		status, _, body = api.send(t, http.MethodDelete, tokenUser, userRoutes[5].path, nil)
		return status == http.StatusNoContent
	})
	waitFor(t, accessWait, "the admin binding to allow requeue", func() bool {
		status, _, body = api.send(t, http.MethodPost, tokenUser, userRoutes[4].path, nil)
		return status == http.StatusNoContent
	})
	require.Equal(t, queue.StateWaiting, bAdmin.get(t, userID).State, "the requeued item")

	// The dispatch routes are the operator's alone.
	dispatch := names.DispatchAPIPrefix + "/namespaces/" + nsB + "/queues/" + qb.Name
	for _, rt := range []queueRoute{
		{"lease", http.MethodPost, dispatch + "/lease", []byte(`{}`)},
		{"finish", http.MethodPost, dispatch + "/finish", []byte(`{}`)},
		{"running", http.MethodGet, dispatch + "/running?uid=" + string(qb.UID), nil},
		{"stats", http.MethodGet, dispatch + "/stats?uid=" + string(qb.UID), nil},
	} {
		for who, tok := range map[string]string{"A's admin": tokenA, "B's admin": tokenB, "B's user": tokenUser} {
			status, _, body = api.send(t, rt.method, tok, rt.path, rt.body)
			require.Equal(t, http.StatusUnauthorized, status, "%s on the dispatch route %s: %s", who, rt.name, body)
		}
	}
	t.Log("proved: project A's token gets the same 403 on all six routes of B's queue and of a queue B does not have; " +
		"no role: push 403; pusher: push and get, requeue and drop 403; admin: drop and requeue; project tokens: 401 on the four dispatch routes")
}

// TestQueueDeletion (done-criterion 9): deleting a Queue with running
// items removes its Runs and their pods, the Queue itself (its finalizer is
// removed), and, through the coordinator's sweep of gone Queues (10 s
// passes in the overlay, the gone-Queue pass every sixth, two sightings a
// minute apart), its objects in the bucket.
func TestQueueDeletion(t *testing.T) {
	ns := newNamespace(t)
	createPipeline(t, ns, "item", itemPipeline())
	q := createQueue(t, ns, "doomed", queueSpec("item", 3))
	bindQueueRole(t, ns, pusherAccount, names.QueuePusherRole)
	qc := newQueueConn(t, q, pusherAccount)

	var items []queue.PushItem
	for i := range 5 {
		items = append(items, queue.PushItem{Key: fmt.Sprintf("sleep-%d", i), Params: itemParams("sleep", 600)})
	}
	qc.push(t, items)
	sel := client.MatchingLabels{names.LabelQueueUID: string(q.UID)}
	alivePods := func() int {
		var pods corev1.PodList
		require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(ns), sel))
		n := 0
		for _, p := range pods.Items {
			if podAlive(&p) {
				n++
			}
		}
		return n
	}
	waitFor(t, 3*time.Minute, "3 running items with alive pods", func() bool {
		return len(runsOfQueue(t, q)) >= 3 && alivePods() >= 3
	})
	objects := queueObjects(t, q)
	require.Positive(t, objects, "objects of the queue before its deletion")

	require.NoError(t, cluster.c.Delete(ctx(t), q))
	began := time.Now()
	waitFor(t, 5*time.Minute, "the queue's Runs to go", func() bool { return len(runsOfQueue(t, q)) == 0 })
	runsGone := time.Since(began)
	waitFor(t, 5*time.Minute, "the queue's pods to go", func() bool {
		var pods corev1.PodList
		require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(ns), sel))
		return len(pods.Items) == 0
	})
	podsGone := time.Since(began)
	waitFor(t, 3*time.Minute, "the Queue object to go", func() bool {
		var got v1.Queue
		err := cluster.c.Get(ctx(t), types.NamespacedName{Namespace: ns, Name: q.Name}, &got)
		return apierrors.IsNotFound(err)
	})
	queueGone := time.Since(began)
	deadline := time.Now().Add(6 * time.Minute)
	left := objects
	for left > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d objects of queue %s/%s (uid %s) are still in the bucket %v after its deletion", left, ns, q.Name, q.UID, time.Since(began).Round(time.Second))
		}
		time.Sleep(5 * time.Second)
		left = queueObjects(t, q)
	}
	t.Logf("proved: after the Queue's deletion its Runs went in %v, their pods in %v, the Queue in %v, and its %d objects left the bucket in %v",
		runsGone.Round(time.Second), podsGone.Round(time.Second), queueGone.Round(time.Second), objects, time.Since(began).Round(time.Second))
}
