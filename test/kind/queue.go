//go:build kind

package kind

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	mrand "math/rand/v2"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// Queues on the cluster (queue_test.go). A test creates a pipeline of the
// stand-in program test/progs/item (or of the example in examples/queue),
// a Queue of it, service accounts bound to the queue roles, and talks to
// the queue API through a `kubectl port-forward` to a coordinator pod's API
// port, verifying the server with the CA bundle the operator publishes, as
// readapi.go does. A watch polls the queue's Runs and pods every 500 ms and
// keeps what it saw, since finished Runs go keepRuns after they end.

const (
	// itemNode is the one node of the stand-in pipeline.
	itemNode = "work"
	// queueCallTimeout bounds one request of the queue API.
	queueCallTimeout = 30 * time.Second
	// queueCallWait is how long a request is repeated on an answer that
	// can change by itself: a 503, a queue the coordinator does not know
	// yet, a broken port-forward, a role binding not seen yet.
	queueCallWait = 3 * time.Minute
	// accessWait bounds waiting for a role change to be seen: the
	// coordinator caches each access decision for 10 s.
	accessWait = 45 * time.Second
	// statsLag bounds waiting for Stats to agree: done, failed and dropped
	// are counted at most every 5 minutes (coordinator memo).
	statsLag = 6 * time.Minute
	// statusLag bounds waiting for Queue.status to agree: the operator
	// writes it from the counts, every 5 minutes once the queue is idle,
	// and the counts themselves can be 5 minutes old at that write.
	statusLag = 11 * time.Minute
	// podsGoneWait bounds waiting at cleanup for a queue's pods to go.
	podsGoneWait = 5 * time.Minute
	// queueKeepRuns is the keepRuns of the tests' queues: finished Runs
	// and their pods go quickly, so the node is not filled.
	queueKeepRuns = 30 * time.Second
	// queueKeepRunsLong is the keepRuns of the tests that read the Runs
	// after the fact and have few items.
	queueKeepRunsLong = 15 * time.Minute
)

// The service accounts a test binds to the queue roles.
const (
	pusherAccount = "queue-pusher"
	adminAccount  = "queue-admin"
)

// itemSchema is the params schema of the stand-in pipeline: mode is
// required and one of three words, seconds a number defaulting to 0.
const itemSchema = `{"type":"object","required":["mode"],"properties":{` +
	`"mode":{"type":"string","enum":["ok","fail","sleep"]},` +
	`"seconds":{"type":"integer","minimum":0,"default":0}}}`

// requireRunMessage asserts that a failed item's message is its last
// Run's: queue.Truncate of the Run's status.message as the Run controller
// wrote it, not empty. The program's own words (the stand-in prints
// "no face found" on stderr) are not captured; they are in the pod's log.
// As a check on today's format (`node "work" gave up after N attempts
// (...); last: exit 1`), it names the exit code.
func requireRunMessage(t *testing.T, itemMessage string, last *v1.Run, what string) {
	t.Helper()
	require.NotEmpty(t, itemMessage, "%s: the item's message", what)
	require.Equal(t, queue.Truncate(last.Status.Message), itemMessage, "%s: the item's message is its last Run's (%s)", what, runLine(last))
	require.Contains(t, itemMessage, "exit 1", "%s: the message names the node's exit code", what)
}

// reportText is s as the tool's report shows a message: runs of white
// space made one space, cut to 200 characters (internal/queuecli, clean),
// for a message of printable characters.
func reportText(s string) string {
	r := []rune(strings.Join(strings.Fields(s), " "))
	if len(r) > 200 {
		r = r[:200]
	}
	return strings.TrimRight(string(r), " ")
}

// reportLine is the line the tool's --wait report prints for a failed
// item (internal/queuecli, report.go): two spaces, the item id, two
// spaces, the key, two spaces, "tries N", two spaces, the message, each
// column cleaned and cut to 200 characters.
func reportLine(id, key string, tries int, message string) string {
	return fmt.Sprintf("  %s  %s  tries %d  %s", reportText(id), reportText(key), tries, reportText(message))
}

// smallResources are the requests of every node pod of these tests: the
// stand-in does nothing, and many of them share one kind node.
func smallResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{Requests: corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("10m"),
		corev1.ResourceMemory: resource.MustParse("16Mi"),
	}}
}

// itemPipeline is the stand-in pipeline: one node running test/progs/item
// with the item's mode and seconds as its config.
func itemPipeline() v1.PipelineSpec {
	n := v1.Node{
		ID: itemNode, Image: testprogs, Command: []string{"item"},
		Config:   rawJSON(`{"mode":"{{$.mode}}","seconds":"{{$.seconds}}"}`),
		Recovery: v1.RecoveryAtomic, Outputs: outputPort, Resources: smallResources(),
	}
	return v1.PipelineSpec{Params: rawJSON(itemSchema), Nodes: []v1.Node{n}}
}

// itemParams is the params of a stand-in item.
func itemParams(mode string, seconds int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"mode":%q,"seconds":%d}`, mode, seconds))
}

// queueSpec is a Queue spec of pipeline with maxConcurrent, the tests'
// short keepRuns and the defaults otherwise; the caller adjusts it.
func queueSpec(pipeline string, maxConcurrent int32) v1.QueueSpec {
	return v1.QueueSpec{
		PipelineRef:   &corev1.LocalObjectReference{Name: pipeline},
		MaxConcurrent: &maxConcurrent,
		KeepRuns:      &metav1.Duration{Duration: queueKeepRuns},
	}
}

func i32(n int32) *int32                   { return &n }
func dur(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }
func backoff(lo, hi time.Duration) *v1.RetryBackoff {
	return &v1.RetryBackoff{Min: dur(lo), Max: dur(hi)}
}

// countFromEnv is the item count of a test: $env when set, else def, or
// short with -short.
func countFromEnv(t *testing.T, env string, def, short int) int {
	t.Helper()
	if s := os.Getenv(env); s != "" {
		n, err := strconv.Atoi(s)
		require.NoError(t, err, env)
		require.Positive(t, n, env)
		return n
	}
	if testing.Short() {
		return short
	}
	return def
}

// createPipeline creates the Pipeline name in ns, deleted at cleanup.
func createPipeline(t *testing.T, ns, name string, spec v1.PipelineSpec) *v1.Pipeline {
	t.Helper()
	p := &v1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: spec}
	require.NoError(t, cluster.c.Create(ctx(t), p))
	t.Cleanup(func() {
		if err := cluster.c.Delete(context.Background(), p); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting pipeline %s/%s: %v", ns, name, err)
		}
	})
	return p
}

// createQueue creates the Queue name in ns. At cleanup it is dumped when the
// test failed, then deleted, and the cleanup waits until its pods are gone.
func createQueue(t *testing.T, ns, name string, spec v1.QueueSpec) *v1.Queue {
	t.Helper()
	q := &v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: spec}
	require.NoError(t, cluster.c.Create(ctx(t), q))
	t.Cleanup(func() {
		if t.Failed() {
			dumpQueue(t, q)
		}
		queueConns.Delete(q.UID)
		deleteQueueAndWait(t, q)
	})
	t.Logf("created queue %s/%s (uid %s)", ns, name, q.UID)
	return q
}

// deleteQueueAndWait deletes q and waits until it and its pods are gone;
// it only logs what is left after podsGoneWait (usable at cleanup).
func deleteQueueAndWait(t *testing.T, q *v1.Queue) {
	bg := context.Background()
	if err := cluster.c.Delete(bg, q); err != nil && !apierrors.IsNotFound(err) {
		t.Logf("deleting queue %s/%s: %v", q.Namespace, q.Name, err)
		return
	}
	deadline := time.Now().Add(podsGoneWait)
	for {
		var pods corev1.PodList
		err := cluster.c.List(bg, &pods, client.InNamespace(q.Namespace), client.MatchingLabels{names.LabelQueueUID: string(q.UID)})
		var left v1.Queue
		gerr := cluster.c.Get(bg, types.NamespacedName{Namespace: q.Namespace, Name: q.Name}, &left)
		if err == nil && len(pods.Items) == 0 && apierrors.IsNotFound(gerr) {
			return
		}
		if time.Now().After(deadline) {
			t.Logf("cleanup: queue %s/%s: after %v, %d pods left (list error %v), queue get: %v",
				q.Namespace, q.Name, podsGoneWait, len(pods.Items), err, gerr)
			return
		}
		time.Sleep(time.Second)
	}
}

// getQueue reads q afresh.
func getQueue(t *testing.T, q *v1.Queue) *v1.Queue {
	t.Helper()
	var got v1.Queue
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: q.Namespace, Name: q.Name}, &got))
	return &got
}

// ensureServiceAccount creates the ServiceAccount name in ns unless it
// exists.
func ensureServiceAccount(t *testing.T, ns, name string) {
	t.Helper()
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
	if err := cluster.c.Create(ctx(t), sa); err != nil && !apierrors.IsAlreadyExists(err) {
		require.NoError(t, err, "creating ServiceAccount %s/%s", ns, name)
	}
}

// bindQueueRole creates the ServiceAccount serviceAccount in ns (unless it
// exists) and binds the ClusterRole clusterRole to it in ns. The
// coordinator may take up to about 10 s to see the binding.
func bindQueueRole(t *testing.T, ns, serviceAccount, clusterRole string) {
	t.Helper()
	ensureServiceAccount(t, ns, serviceAccount)
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: serviceAccount + "-" + clusterRole, Namespace: ns},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: clusterRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: serviceAccount, Namespace: ns}},
	}
	if err := cluster.c.Create(ctx(t), rb); err != nil && !apierrors.IsAlreadyExists(err) {
		require.NoError(t, err, "binding %s to %s/%s", clusterRole, ns, serviceAccount)
	}
	t.Logf("bound %s to %s/%s", clusterRole, ns, serviceAccount)
}

// queueConn is a client of one Queue's API through a port-forward to a
// ready coordinator pod, with a token of a service account. The
// port-forward is started on first use and again, to a ready pod chosen
// afresh, when it has died or a request broke: the chaos test kills
// coordinator pods under it.
type queueConn struct {
	ns, queue, account string
	token              string
	pool               *x509.CertPool

	mu  sync.Mutex
	pf  *portForward
	cli *queueapi.Client
}

// queueConns are the connections made for each Queue UID, for the helpers
// that take only the Queue (waitQueueIdle, dumpQueue).
var queueConns sync.Map // types.UID → *queueConn

// newQueueConn is a connection to the Queue q as serviceAccount of q's
// namespace (which must exist), closed at cleanup.
func newQueueConn(t *testing.T, q *v1.Queue, serviceAccount string) *queueConn {
	t.Helper()
	qc := newQueueConnTo(t, q.Namespace, q.Name, serviceAccount)
	queueConns.LoadOrStore(q.UID, qc) // forgotten at createQueue's cleanup, after its dump
	return qc
}

// newQueueConnTo is a connection to the queue name in ns, which need not
// exist, as serviceAccount of ns.
func newQueueConnTo(t *testing.T, ns, name, serviceAccount string) *queueConn {
	t.Helper()
	pool, err := pki.Pool(caBundle(t))
	require.NoError(t, err)
	qc := &queueConn{ns: ns, queue: name, account: serviceAccount,
		token: tokenFor(t, ns, serviceAccount, names.TokenAudience), pool: pool}
	t.Cleanup(qc.reset)
	return qc
}

// queueClient is a queue API client of queue in ns as serviceAccount,
// through a port-forward to a coordinator pod's API port that is stopped at
// cleanup. It is not restarted when it dies; queueConn is.
func queueClient(t *testing.T, ns, queue, serviceAccount string) *queueapi.Client {
	t.Helper()
	qc := newQueueConnTo(t, ns, queue, serviceAccount)
	c, err := qc.client()
	require.NoError(t, err)
	return c
}

// client returns the client through a live port-forward, starting one
// when there is none.
func (qc *queueConn) client() (*queueapi.Client, error) {
	qc.mu.Lock()
	defer qc.mu.Unlock()
	if qc.pf != nil {
		select {
		case <-qc.pf.done:
			qc.pf, qc.cli = nil, nil
		default:
			return qc.cli, nil
		}
	}
	pod, err := readyCoordinator()
	if err != nil {
		return nil, err
	}
	pf, err := startPortForward(cluster, names.SystemNamespace, "pod/"+pod, coordinatorAPIPort)
	if err != nil {
		return nil, err
	}
	tok := qc.token
	pool := qc.pool
	qc.pf = pf
	qc.cli = queueapi.NewClient("https://127.0.0.1:"+strconv.Itoa(pf.port), qc.ns, qc.queue,
		func() (string, error) { return tok, nil },
		func() (*tls.Config, error) {
			return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: names.CoordinatorServerName}, nil
		})
	return qc.cli, nil
}

// reset stops the port-forward; the next request starts another.
func (qc *queueConn) reset() {
	qc.mu.Lock()
	defer qc.mu.Unlock()
	if qc.pf != nil {
		qc.pf.stop()
		qc.pf, qc.cli = nil, nil
	}
}

// readyCoordinator is the name of a ready coordinator pod not being
// deleted, chosen at random (usable at cleanup).
func readyCoordinator() (string, error) {
	var pods corev1.PodList
	if err := cluster.c.List(context.Background(), &pods, client.InNamespace(names.SystemNamespace),
		client.MatchingLabels{appLabel: coordinatorApp}); err != nil {
		return "", err
	}
	var ready []string
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil && podReady(&p) {
			ready = append(ready, p.Name)
		}
	}
	if len(ready) == 0 {
		return "", errors.New("no ready coordinator pod")
	}
	return ready[mrand.IntN(len(ready))], nil
}

// final reports whether err is an answer no repeat changes.
func finalAnswer(err error) bool {
	return errors.Is(err, queue.ErrNoItem) || errors.Is(err, queue.ErrWrongState) || errors.Is(err, queueapi.ErrUnauthenticated)
}

// call runs f with the client, repeating it for up to wait on any answer
// that is not final: after a 503 it waits the Retry-After, after a
// transport error or an unexpected status it starts another port-forward.
// It returns nil, a final answer, or the last error after wait.
func (qc *queueConn) call(wait time.Duration, f func(context.Context, *queueapi.Client) error) error {
	deadline := time.Now().Add(wait)
	for {
		c, err := qc.client()
		if err == nil {
			cctx, cancel := context.WithTimeout(context.Background(), queueCallTimeout)
			err = f(cctx, c)
			cancel()
			if err == nil || finalAnswer(err) {
				return err
			}
		}
		pause := time.Second
		var busy *queueapi.BusyError
		switch {
		case errors.As(err, &busy):
			pause = max(busy.RetryAfter, 500*time.Millisecond)
		case errors.Is(err, queueapi.ErrNoQueue), errors.Is(err, queueapi.ErrForbidden), errors.Is(err, queue.ErrConflict):
		default:
			qc.reset()
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(pause)
	}
}

// push pushes items in requests of at most queue.MaxPushItems, repeating
// each request on answers that can change, and returns the results in
// order. An item answered busy or error fails the test: no key here was
// pushed after its record expired, and every line is valid.
func (qc *queueConn) push(t *testing.T, items []queue.PushItem) []queue.PushResult {
	t.Helper()
	res, err := qc.pushErr(items)
	require.NoError(t, err, "pushing %d items to %s/%s", len(items), qc.ns, qc.queue)
	return res
}

// pushErr is push that returns its error instead of failing the test.
func (qc *queueConn) pushErr(items []queue.PushItem) ([]queue.PushResult, error) {
	var out []queue.PushResult
	for start := 0; start < len(items); start += queue.MaxPushItems {
		batch := items[start:min(start+queue.MaxPushItems, len(items))]
		var res []queue.PushResult
		err := qc.call(queueCallWait, func(c context.Context, cl *queueapi.Client) error {
			var err error
			res, err = cl.Push(c, batch)
			return err
		})
		if err != nil {
			return out, err
		}
		for i, r := range res {
			switch r.Result {
			case "created", "exists":
			case "busy":
				return out, fmt.Errorf("item %d (key %q) answered busy: no key of this test was pushed after its record expired", start+i, batch[i].Key)
			default:
				return out, fmt.Errorf("item %d (key %q) answered %q: %s", start+i, batch[i].Key, r.Result, r.Error)
			}
		}
		out = append(out, res...)
	}
	return out, nil
}

// get reads item id with its history.
func (qc *queueConn) get(t *testing.T, id string) queueapi.ItemView {
	t.Helper()
	var v queueapi.ItemView
	err := qc.call(queueCallWait, func(c context.Context, cl *queueapi.Client) error {
		var err error
		v, err = cl.Get(c, id)
		return err
	})
	require.NoError(t, err, "getting item %s of %s/%s", id, qc.ns, qc.queue)
	return v
}

// stats reads the queue's counts.
func (qc *queueConn) stats(t *testing.T) queue.Stats {
	t.Helper()
	var s queue.Stats
	err := qc.call(queueCallWait, func(c context.Context, cl *queueapi.Client) error {
		var err error
		s, err = cl.Stats(c)
		return err
	})
	require.NoError(t, err, "stats of %s/%s", qc.ns, qc.queue)
	return s
}

// list reads every item in state st, page after page.
func (qc *queueConn) list(t *testing.T, st queue.State) []queueapi.ItemView {
	t.Helper()
	var all []queueapi.ItemView
	after := ""
	for {
		var page []queueapi.ItemView
		var next string
		err := qc.call(queueCallWait, func(c context.Context, cl *queueapi.Client) error {
			var err error
			page, next, err = cl.List(c, st, after, 1000)
			return err
		})
		require.NoError(t, err, "listing %s items of %s/%s", st, qc.ns, qc.queue)
		all = append(all, page...)
		if next == "" {
			return all
		}
		after = next
	}
}

// allStates are the states an item can be listed in.
var allStates = []queue.State{queue.StateWaiting, queue.StateRetrying, queue.StateRunning, queue.StateDone, queue.StateFailed, queue.StateDropped}

// items reads every item of the queue, by id.
func (qc *queueConn) items(t *testing.T) map[string]queueapi.ItemView {
	t.Helper()
	m := map[string]queueapi.ItemView{}
	for _, st := range allStates {
		for _, it := range qc.list(t, st) {
			m[it.ID] = it
		}
	}
	return m
}

// requeue requeues item id (admin), repeating a conflict.
func (qc *queueConn) requeue(t *testing.T, id string) {
	t.Helper()
	err := qc.call(queueCallWait, func(c context.Context, cl *queueapi.Client) error { return cl.Requeue(c, id) })
	require.NoError(t, err, "requeue of %s in %s/%s", id, qc.ns, qc.queue)
}

// waitFinal waits until want items are done or failed, and returns them by
// id. The listings come from the index, which is current, not from the
// lagging counts.
func (qc *queueConn) waitFinal(t *testing.T, want int, timeout time.Duration) map[string]queueapi.ItemView {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		m := map[string]queueapi.ItemView{}
		for _, st := range []queue.State{queue.StateDone, queue.StateFailed} {
			for _, it := range qc.list(t, st) {
				m[it.ID] = it
			}
		}
		if len(m) >= want {
			return m
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %s/%s: %d of %d items final after %v", qc.ns, qc.queue, len(m), want, timeout)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitItem polls item id until cond holds and returns it.
func (qc *queueConn) waitItem(t *testing.T, id string, timeout time.Duration, what string, cond func(queueapi.ItemView) bool) queueapi.ItemView {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		v := qc.get(t, id)
		if cond(v) {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("item %s of %s/%s: timed out after %v waiting for %s; state %s attempt %d try %d message %q",
				id, qc.ns, qc.queue, timeout, what, v.State, v.Attempt, v.Try, v.Message)
		}
		time.Sleep(time.Second)
	}
}

// waitQueueIdle waits until q has nothing waiting, retrying or running,
// read twice a second apart from the index listings (not the lagging
// counts), through a connection a test made to q.
func waitQueueIdle(t *testing.T, q *v1.Queue, timeout time.Duration) {
	t.Helper()
	v, ok := queueConns.Load(q.UID)
	require.True(t, ok, "waitQueueIdle: no connection to queue %s/%s was made", q.Namespace, q.Name)
	qc := v.(*queueConn)
	deadline := time.Now().Add(timeout)
	idleOnce := false
	for {
		busy := 0
		for _, st := range []queue.State{queue.StateWaiting, queue.StateRetrying, queue.StateRunning} {
			var page []queueapi.ItemView
			err := qc.call(queueCallWait, func(c context.Context, cl *queueapi.Client) error {
				var err error
				page, _, err = cl.List(c, st, "", 1)
				return err
			})
			require.NoError(t, err)
			busy += len(page)
		}
		if busy == 0 && idleOnce {
			return
		}
		idleOnce = busy == 0
		if time.Now().After(deadline) {
			t.Fatalf("queue %s/%s is not idle after %v", q.Namespace, q.Name, timeout)
		}
		time.Sleep(time.Second)
	}
}

// runsOfQueue lists the Runs of q that exist now, oldest first.
func runsOfQueue(t *testing.T, q *v1.Queue) []v1.Run {
	t.Helper()
	var runs v1.RunList
	require.NoError(t, cluster.c.List(ctx(t), &runs, client.InNamespace(q.Namespace),
		client.MatchingLabels{names.LabelQueueUID: string(q.UID)}))
	sortRuns(runs.Items)
	return runs.Items
}

func sortRuns(runs []v1.Run) {
	sort.SliceStable(runs, func(i, j int) bool {
		a, b := runs[i].CreationTimestamp.Time, runs[j].CreationTimestamp.Time
		if !a.Equal(b) {
			return a.Before(b)
		}
		return runs[i].Name < runs[j].Name
	})
}

// runAnnotation is the number in annotation key of r, 0 when absent.
func runAnnotation(r *v1.Run, key string) int {
	n, _ := strconv.Atoi(r.Annotations[key])
	return n
}

func runAttempt(r *v1.Run) int { return runAnnotation(r, names.AnnotationQueueAttempt) }
func runTry(r *v1.Run) int     { return runAnnotation(r, names.AnnotationQueueTry) }

// runLine is one line describing r, for logs and failure messages.
func runLine(r *v1.Run) string {
	return fmt.Sprintf("%s item %s attempt %s try %s life %s timeout %q phase %q failedAtStart %v created %s completed %v finalizers %v deleting %v message %q",
		r.Name, r.Labels[names.LabelQueueItem], r.Annotations[names.AnnotationQueueAttempt], r.Annotations[names.AnnotationQueueTry],
		r.Annotations[names.AnnotationQueueLife], r.Annotations[names.AnnotationQueueTimeout], r.Status.Phase, r.Status.FailedAtStart,
		r.CreationTimestamp.UTC().Format(time.RFC3339), completion(r), r.Finalizers, r.DeletionTimestamp != nil, r.Status.Message)
}

func completion(r *v1.Run) string {
	if r.Status.CompletionTime == nil {
		return "-"
	}
	return r.Status.CompletionTime.UTC().Format(time.RFC3339)
}

// podAlive reports whether p counts as alive for these tests: Pending or
// Running, whatever its deletion timestamp (stricter than the dispatcher,
// which forgives a pod 30 s past its deletion time).
func podAlive(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodPending || p.Status.Phase == corev1.PodRunning
}

// queueWatch polls a Queue's Runs and pods every pollEvery and keeps what
// it saw.
type queueWatch struct {
	q      *v1.Queue
	cancel context.CancelFunc
	done   chan struct{}

	mu sync.Mutex
	// runs is the last view of every Run seen, by UID (not by name: a Run
	// made again under its attempt's name is another Run); a Run keeps its
	// last view after it is deleted.
	runs map[types.UID]v1.Run
	// maxActive is the most Runs at once without a final phase that were
	// not being deleted; maxActiveAt when it was first reached.
	maxActive   int
	maxActiveAt time.Time
	// maxPods is the most pods at once that were Pending or Running;
	// maxPodsActive the most of those at once whose Run had no final phase
	// in the same poll.
	maxPods, maxPodsActive int
	// lastAlive is the last time a pod of each Run (by UID) was seen alive.
	lastAlive map[string]time.Time
	// overlaps lists the moments an item had alive pods of two Runs.
	overlaps []string
	polls    int
	errs     int
	lastErr  error
	// lastOK is the time of the last successful poll, maxGap the longest
	// time between two successful polls (or from the start to the first).
	lastOK time.Time
	maxGap time.Duration
}

// watchQueue starts polling q's Runs and pods; it stops at cleanup or at
// stop.
func watchQueue(t *testing.T, q *v1.Queue) *queueWatch {
	t.Helper()
	wctx, cancel := context.WithCancel(context.Background())
	w := &queueWatch{q: q, cancel: cancel, done: make(chan struct{}), runs: map[types.UID]v1.Run{}, lastAlive: map[string]time.Time{},
		lastOK: time.Now()}
	t.Cleanup(w.stop)
	go func() {
		defer close(w.done)
		tick := time.NewTicker(pollEvery)
		defer tick.Stop()
		for {
			w.poll(wctx)
			select {
			case <-wctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return w
}

// poll takes one look.
func (w *queueWatch) poll(c context.Context) {
	sel := client.MatchingLabels{names.LabelQueueUID: string(w.q.UID)}
	var runs v1.RunList
	var pods corev1.PodList
	err := cluster.c.List(c, &runs, client.InNamespace(w.q.Namespace), sel)
	if err == nil {
		err = cluster.c.List(c, &pods, client.InNamespace(w.q.Namespace), sel)
	}
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil {
		if c.Err() == nil {
			w.errs++
			w.lastErr = err
		}
		return
	}
	w.polls++
	w.maxGap = max(w.maxGap, now.Sub(w.lastOK))
	w.lastOK = now
	active := 0
	open := map[string]bool{} // UIDs of the Runs without a final phase
	for _, r := range runs.Items {
		w.runs[r.UID] = r
		if !terminal(&r) {
			open[string(r.UID)] = true
			if r.DeletionTimestamp == nil {
				active++
			}
		}
	}
	if active > w.maxActive {
		w.maxActive, w.maxActiveAt = active, now
	}
	alive, aliveActive := 0, 0
	byItem := map[string]map[string]bool{}
	for _, p := range pods.Items {
		if !podAlive(&p) {
			continue
		}
		alive++
		run := p.Labels[names.LabelRunUID]
		if open[run] {
			aliveActive++
		}
		w.lastAlive[run] = now
		item := p.Labels[names.LabelQueueItem]
		if byItem[item] == nil {
			byItem[item] = map[string]bool{}
		}
		byItem[item][run] = true
	}
	w.maxPods = max(w.maxPods, alive)
	w.maxPodsActive = max(w.maxPodsActive, aliveActive)
	for item, rs := range byItem {
		if len(rs) > 1 {
			w.overlaps = append(w.overlaps, fmt.Sprintf("%s: item %s has alive pods of runs %v", now.Format(time.RFC3339Nano), item, slices.Sorted(maps.Keys(rs))))
		}
	}
}

// stop ends the polling.
func (w *queueWatch) stop() {
	w.cancel()
	<-w.done
}

// snapshot is what the watch saw so far.
type watchSnapshot struct {
	runs          map[types.UID]v1.Run
	maxActive     int
	maxActiveAt   time.Time
	maxPods       int
	maxPodsActive int
	maxGap        time.Duration
	lastAlive     map[string]time.Time
	overlaps      []string
	polls, errs   int
	lastErr       error
}

func (w *queueWatch) snapshot() watchSnapshot {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := watchSnapshot{runs: map[types.UID]v1.Run{}, maxActive: w.maxActive, maxActiveAt: w.maxActiveAt, maxPods: w.maxPods,
		maxPodsActive: w.maxPodsActive, maxGap: max(w.maxGap, time.Since(w.lastOK)),
		lastAlive: map[string]time.Time{}, overlaps: slices.Clone(w.overlaps), polls: w.polls, errs: w.errs, lastErr: w.lastErr}
	for k, v := range w.runs {
		s.runs[k] = *v.DeepCopy()
	}
	for k, v := range w.lastAlive {
		s.lastAlive[k] = v
	}
	return s
}

// byItem groups the Runs seen (each Run UID once) by item id, each group
// by life, attempt and creation.
func (s watchSnapshot) byItem() map[string][]v1.Run {
	m := map[string][]v1.Run{}
	for _, r := range s.runs {
		id := r.Labels[names.LabelQueueItem]
		m[id] = append(m[id], r)
	}
	for _, rs := range m {
		sort.SliceStable(rs, func(i, j int) bool {
			a, b := &rs[i], &rs[j]
			if la, lb := a.Annotations[names.AnnotationQueueLife], b.Annotations[names.AnnotationQueueLife]; la != lb {
				return la < lb
			}
			if runAttempt(a) != runAttempt(b) {
				return runAttempt(a) < runAttempt(b)
			}
			return a.CreationTimestamp.Before(&b.CreationTimestamp)
		})
	}
	return m
}

// logWatch logs what the watch saw at most at once.
func logWatch(t *testing.T, s watchSnapshot) {
	t.Helper()
	t.Logf("watch: %d polls, %d list errors (last %v), longest blind gap %v; most Runs without a final phase at once %d (at %s); "+
		"most pods Pending or Running at once %d, %d of them of Runs without a final phase",
		s.polls, s.errs, s.lastErr, s.maxGap.Round(time.Millisecond), s.maxActive, s.maxActiveAt.Format(time.RFC3339), s.maxPods, s.maxPodsActive)
}

// requireSlots asserts, for a queue of one-node pipelines that nothing
// disturbs, that the watch never saw more than maxConcurrent Runs holding
// a slot (no final phase, not being deleted), nor more than maxConcurrent
// pods Pending or Running. A Run has one pod at a time, and it reaches a
// final phase only once that pod has ended, so a pod of an ended Run that
// is not yet cleaned is no longer Pending or Running: the pod bound is
// maxConcurrent as well.
func requireSlots(t *testing.T, s watchSnapshot, maxConcurrent int) {
	t.Helper()
	require.LessOrEqual(t, s.maxActive, maxConcurrent, "Runs holding a slot at once (polled every 500 ms)")
	require.LessOrEqual(t, s.maxPodsActive, maxConcurrent, "pods of Runs without a final phase Pending or Running at once (polled every 500 ms)")
	require.LessOrEqual(t, s.maxPods, maxConcurrent, "pods of the queue Pending or Running at once (polled every 500 ms)")
}

// maxWatchGap is the longest the watch may go without a successful poll:
// well under the tests' keepRuns of 30 s, so that no Run can be made and
// cleaned unseen.
const maxWatchGap = 10 * time.Second

// requireWatched asserts what every claim resting on the watch needs: it
// polled, and was never blind for maxWatchGap or more; and that no two
// Run UIDs share one item, life and attempt (a Run made again under its
// attempt's name, which no test here provokes by stripping finalizers).
func requireWatched(t *testing.T, s watchSnapshot) {
	t.Helper()
	require.Positive(t, s.polls, "the watch never polled successfully (last error %v)", s.lastErr)
	require.Less(t, s.maxGap, maxWatchGap, "the observer was blind for %v (%d list errors, last %v)", s.maxGap.Round(time.Millisecond), s.errs, s.lastErr)
	type slot struct {
		item, life string
		attempt    int
	}
	seen := map[slot][]string{}
	for _, r := range s.runs {
		k := slot{r.Labels[names.LabelQueueItem], r.Annotations[names.AnnotationQueueLife], runAttempt(&r)}
		seen[k] = append(seen[k], runLine(&r))
	}
	for k, lines := range seen {
		require.Len(t, lines, 1, "Run UIDs of item %s life %s attempt %d:\n%s", k.item, k.life, k.attempt, strings.Join(lines, "\n"))
	}
}

// firstCreated is the earliest creation time of the Runs seen.
func (s watchSnapshot) firstCreated() time.Time {
	var first time.Time
	for _, r := range s.runs {
		if c := r.CreationTimestamp.Time; first.IsZero() || c.Before(first) {
			first = c
		}
	}
	return first
}

// waitCounts polls Stats until its counts are want's (the time of the
// oldest waiting item aside) and then Queue.status until its counts are
// want's too (it has no dropped count).
func waitCounts(t *testing.T, qc *queueConn, q *v1.Queue, want queue.Stats) {
	t.Helper()
	began := time.Now()
	var s queue.Stats
	waitFor(t, statsLag, fmt.Sprintf("Stats of %s/%s to be %+v", q.Namespace, q.Name, want), func() bool {
		s = qc.stats(t)
		s.OldestWaiting = time.Time{}
		return s == want
	})
	t.Logf("Stats agreed after %v: %+v", time.Since(began).Round(time.Second), s)
	began = time.Now()
	var st v1.QueueStatus
	waitFor(t, statusLag, fmt.Sprintf("Queue.status of %s/%s to be %+v", q.Namespace, q.Name, want), func() bool {
		st = getQueue(t, q).Status
		return st.Waiting == want.Waiting && st.Retrying == want.Retrying && st.Running == want.Running &&
			st.Done == want.Done && st.Failed == want.Failed
	})
	t.Logf("Queue.status agreed after %v more: waiting %d retrying %d running %d done %d failed %d",
		time.Since(began).Round(time.Second), st.Waiting, st.Retrying, st.Running, st.Done, st.Failed)
}

// lineKey is the key the runnel tool gives a line by default: the SHA-256
// of its text, in hex.
func lineKey(line string) string {
	sum := sha256.Sum256([]byte(line))
	return hex.EncodeToString(sum[:])
}

// dumpQueue prints what a failed queue test needs: the Queue, its Stats,
// the last 20 of its Runs with phases and annotations, the namespace's
// events, and the operator's and the coordinators' logs (usable at
// cleanup).
func dumpQueue(t *testing.T, q *v1.Queue) {
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	section("queue "+q.Namespace+"/"+q.Name, "-n", q.Namespace, "get", "queues."+names.APIGroup, q.Name, "-o", "yaml")
	if v, ok := queueConns.Load(q.UID); ok {
		var s queue.Stats
		qc := v.(*queueConn)
		err := qc.call(10*time.Second, func(c context.Context, cl *queueapi.Client) error {
			var err error
			s, err = cl.Stats(c)
			return err
		})
		qc.reset() // the connection's own cleanup has run already
		t.Logf("==== stats ====\n%+v (error %v)", s, err)
	}
	var runs v1.RunList
	err := cluster.c.List(context.Background(), &runs, client.InNamespace(q.Namespace), client.MatchingLabels{names.LabelQueueUID: string(q.UID)})
	sortRuns(runs.Items)
	var b strings.Builder
	fmt.Fprintf(&b, "%d runs (list error %v); the last 20:\n", len(runs.Items), err)
	for _, r := range runs.Items[max(0, len(runs.Items)-20):] {
		b.WriteString(runLine(&r) + "\n")
	}
	t.Logf("==== runs of the queue ====\n%s", b.String())
	section("pods of the queue", "-n", q.Namespace, "get", "pods", "-l", names.LabelQueueUID+"="+string(q.UID), "-o", "wide")
	section("events in "+q.Namespace, "-n", q.Namespace, "get", "events", "--sort-by=.lastTimestamp")
	for _, app := range []string{operatorApp, coordinatorApp} {
		section("logs of "+app, "-n", names.SystemNamespace, "logs", "-l", appLabel+"="+app,
			"--all-containers", "--prefix", "--tail", systemLogTail)
	}
}

// queueObjects is the number of objects the bucket holds under q's prefix.
func queueObjects(t *testing.T, q *v1.Queue) int {
	t.Helper()
	_, n := storedBytes(t, queue.QueuesDir(keyPrefix, q.Namespace)+string(q.UID)+"/")
	return n
}
