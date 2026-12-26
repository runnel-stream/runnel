package queue

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// podGoneAfter is how long past its deletion timestamp a pod that is not
// terminal stops counting as alive: the dispatcher's rule (stuckTerminating).
const podGoneAfter = 30 * time.Second

// recorder watches the Runs and pods of a namespace from the start and
// keeps every Run and pod it saw. Each kind comes from one watch, whose
// events the API server orders, so "at once" below means "at one point of
// that order". It checks, at every event:
//
//	P2a: no two Runs of one item both lack a final phase and a deletion
//	     timestamp;
//	P2b: no pods of two different Runs of one item both count as alive (not
//	     Succeeded or Failed, not more than 30 s past their deletion
//	     timestamp) — stronger than "of two attempts": a Run vanished and
//	     made again for the same attempt counts too;
//	bound: the Runs of each queue without a final phase and a deletion
//	     timestamp (those that hold a slot) are counted, and their most kept.
//
// And, from the resource versions of both watches once it has caught up
// (crossCheck): no Run of an item is created while a pod of another Run of
// that item counts as alive — the dispatcher's rule, stated directly.
// Resource versions are etcd revisions, ordered across kinds on the one
// etcd of envtest; that is what lets two watches be compared.
type recorder struct {
	c  client.Reader
	ns string

	mu   sync.Mutex
	runs map[types.UID]*runRec
	pods map[types.UID]*podRec
	// liveRuns: item → the UIDs of its Runs without a final phase or a
	// deletion timestamp.
	liveRuns map[string]map[types.UID]bool
	// livePods: item → pod UID → the UID of its Run, for alive pods.
	livePods map[string]map[types.UID]string
	// live and most: queue UID → Runs holding a slot now, and at most.
	live, most map[string]int
	violations []string
}

// runRec is what the recorder knows of one Run.
type runRec struct {
	UID                       types.UID
	Name, QueueUID, Item, Life string
	Attempt, Try              int
	Created                   time.Time
	Phase                     v1alpha1.RunPhase
	Message                   string
	FailedAtStart, Timeout    bool
	// EndedAt: first seen in a final phase; DeletingAt: first seen with a
	// deletion timestamp; GoneAt: its delete event.
	EndedAt, DeletingAt, GoneAt time.Time
	Finalizer                   bool
	// CreateRV: its creation; EndRV: when it stopped holding a slot
	// (final, deleting or gone); LastRV: the last event seen.
	CreateRV, EndRV, LastRV uint64
}

func (r *runRec) holds() bool {
	return !finalPhase(r.Phase) && r.DeletingAt.IsZero() && r.GoneAt.IsZero()
}

// podRec is what the recorder knows of one pod.
type podRec struct {
	UID, RunUID     types.UID
	Name, Item      string
	Attempt         int
	Created, Dead   time.Time // Dead: first seen not alive, or gone
	everAlive, gone bool
	// CreateRV: its creation; DeadRV: when it stopped counting as alive;
	// LastRV: the last event seen. lingered: it was deleted while not
	// terminal (it outlived its Run's end, or its Run).
	CreateRV, DeadRV, LastRV uint64
	lingered                 bool
}

func parseRV(s string) uint64 {
	n, _ := strconv.ParseUint(s, 10, 64)
	return n
}

func startRecorder(t *testing.T, ctx context.Context, ns string) *recorder {
	t.Helper()
	wc, err := client.NewWithWatch(server.Config, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	r := &recorder{c: server.Client, ns: ns, runs: map[types.UID]*runRec{}, pods: map[types.UID]*podRec{},
		liveRuns: map[string]map[types.UID]bool{}, livePods: map[string]map[types.UID]string{},
		live: map[string]int{}, most: map[string]int{}}
	var runs v1alpha1.RunList
	require.NoError(t, wc.List(ctx, &runs, client.InNamespace(ns)))
	require.Empty(t, runs.Items)
	var pods corev1.PodList
	require.NoError(t, wc.List(ctx, &pods, client.InNamespace(ns)))
	require.Empty(t, pods.Items)
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); r.watch(ctx, wc, &v1alpha1.RunList{}, ns, runs.ResourceVersion, r.onRun) }()
	go func() { defer wg.Done(); r.watch(ctx, wc, &corev1.PodList{}, ns, pods.ResourceVersion, r.onPod) }()
	t.Cleanup(func() { cancel(); wg.Wait() })
	return r
}

// watch follows list's kind in ns from rv, watching again from the last
// version seen when a watch ends. A watch that cannot go on from there
// (its history expired) is a violation: events were lost.
func (r *recorder) watch(ctx context.Context, wc client.WithWatch, list client.ObjectList, ns, rv string, handle func(watch.EventType, client.Object)) {
	for ctx.Err() == nil {
		w, err := wc.Watch(ctx, list, client.InNamespace(ns), &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: rv, AllowWatchBookmarks: true}})
		if err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		for ev := range w.ResultChan() {
			if ev.Type == watch.Error {
				if st := apierrors.FromObject(ev.Object); apierrors.IsGone(st) || apierrors.IsResourceExpired(st) {
					r.violate("recorder: the watch of %T expired at %s: events were lost", list, rv)
					w.Stop()
					return
				}
				break
			}
			obj, ok := ev.Object.(client.Object)
			if !ok {
				continue
			}
			rv = obj.GetResourceVersion()
			if ev.Type != watch.Bookmark {
				handle(ev.Type, obj)
			}
		}
		w.Stop()
	}
}

func (r *recorder) violate(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.violateLocked(format, args...)
}

func (r *recorder) violateLocked(format string, args ...any) {
	msg := time.Now().Format("15:04:05.000") + " " + fmt.Sprintf(format, args...)
	if len(r.violations) < 100 {
		r.violations = append(r.violations, msg)
	}
}

func (r *recorder) onRun(typ watch.EventType, obj client.Object) {
	run := obj.(*v1alpha1.Run)
	now := time.Now()
	rv := parseRV(run.ResourceVersion)
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.runs[run.UID]
	held := false
	if rec == nil {
		rec = &runRec{UID: run.UID, Name: run.Name, QueueUID: run.Labels[names.LabelQueueUID], Item: run.Labels[names.LabelQueueItem],
			Life: run.Annotations[names.AnnotationQueueLife], Created: run.CreationTimestamp.Time, CreateRV: rv}
		rec.Attempt, _ = strconv.Atoi(run.Annotations[names.AnnotationQueueAttempt])
		rec.Try, _ = strconv.Atoi(run.Annotations[names.AnnotationQueueTry])
		r.runs[run.UID] = rec
	} else {
		held = rec.holds()
	}
	if !finalPhase(rec.Phase) {
		rec.Phase, rec.Message, rec.FailedAtStart = run.Status.Phase, run.Status.Message, run.Status.FailedAtStart
		if finalPhase(run.Status.Phase) {
			rec.EndedAt = now
		}
	} else if run.Status.Phase != rec.Phase {
		r.violateLocked("run %s changed its final phase %s to %q", run.Name, rec.Phase, run.Status.Phase)
	}
	_, rec.Timeout = run.Annotations[names.AnnotationQueueTimeout]
	if run.DeletionTimestamp != nil && rec.DeletingAt.IsZero() {
		rec.DeletingAt = now
	}
	rec.Finalizer = slices.Contains(run.Finalizers, names.QueueFinalizer)
	if typ == watch.Deleted {
		rec.GoneAt = now
		rec.Finalizer = false
	}
	rec.LastRV = rv
	if !rec.holds() && rec.EndRV == 0 {
		rec.EndRV = rv
	}
	if rec.Item == "" {
		return
	}
	switch holds := rec.holds(); {
	case holds && !held:
		set := r.liveRuns[rec.Item]
		if set == nil {
			set = map[types.UID]bool{}
			r.liveRuns[rec.Item] = set
		}
		set[rec.UID] = true
		if len(set) > 1 {
			r.violateLocked("P2a: item %s has %d Runs without a final phase at once: %s", rec.Item, len(set), r.runNames(set))
		}
		r.live[rec.QueueUID]++
		r.most[rec.QueueUID] = max(r.most[rec.QueueUID], r.live[rec.QueueUID])
	case !holds && held:
		delete(r.liveRuns[rec.Item], rec.UID)
		r.live[rec.QueueUID]--
	}
}

func (r *recorder) runNames(set map[types.UID]bool) string {
	var out []string
	for uid := range set {
		if rec := r.runs[uid]; rec != nil {
			out = append(out, fmt.Sprintf("%s (attempt %d, uid %s)", rec.Name, rec.Attempt, uid))
		}
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}

func (r *recorder) onPod(typ watch.EventType, obj client.Object) {
	pod := obj.(*corev1.Pod)
	now := time.Now()
	rv := parseRV(pod.ResourceVersion)
	item := pod.Labels[names.LabelQueueItem]
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.pods[pod.UID]
	if rec == nil {
		rec = &podRec{UID: pod.UID, RunUID: types.UID(pod.Labels[names.LabelRunUID]), Name: pod.Name, Item: item, Created: pod.CreationTimestamp.Time, CreateRV: rv}
		rec.Attempt, _ = strconv.Atoi(pod.Annotations[names.AnnotationQueueAttempt])
		r.pods[pod.UID] = rec
	}
	alive := typ != watch.Deleted && podAlive(pod) &&
		(pod.DeletionTimestamp == nil || now.Sub(pod.DeletionTimestamp.Time) <= podGoneAfter)
	if typ == watch.Deleted {
		rec.gone = true
	}
	rec.LastRV = rv
	if !alive && rec.DeadRV == 0 {
		rec.DeadRV = rv
		rec.lingered = typ == watch.Deleted && podAlive(pod)
	}
	if item == "" {
		return
	}
	set := r.livePods[item]
	if set == nil {
		set = map[types.UID]string{}
		r.livePods[item] = set
	}
	if !alive {
		if rec.Dead.IsZero() {
			rec.Dead = now
		}
		delete(set, pod.UID)
		return
	}
	rec.everAlive = true
	set[pod.UID] = string(rec.RunUID)
	runs := map[string]bool{}
	for _, ru := range set {
		runs[ru] = true
	}
	if len(runs) > 1 {
		var desc []string
		for pu := range set {
			p := r.pods[pu]
			desc = append(desc, fmt.Sprintf("%s (run %s, attempt %d)", p.Name, p.RunUID, p.Attempt))
		}
		sort.Strings(desc)
		r.violateLocked("P2b: item %s has pods of %d Runs alive at once: %s", item, len(runs), strings.Join(desc, ", "))
	}
}

// Violations returns what the checks found so far.
func (r *recorder) Violations() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.violations)
}

// Most is the most Runs of the queue of uid that held a slot at once.
func (r *recorder) Most(uid types.UID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.most[string(uid)]
}

// Runs returns copies of the Runs of the queue of uid, by item, each
// item's in order of creation.
func (r *recorder) Runs(uid types.UID) map[string][]runRec {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string][]runRec{}
	for _, rec := range r.runs {
		if rec.QueueUID == string(uid) {
			out[rec.Item] = append(out[rec.Item], *rec)
		}
	}
	for _, runs := range out {
		sort.Slice(runs, func(i, j int) bool {
			if runs[i].Attempt != runs[j].Attempt {
				return runs[i].Attempt < runs[j].Attempt
			}
			return runs[i].Created.Before(runs[j].Created)
		})
	}
	return out
}

// Pods returns copies of the pods of item.
func (r *recorder) Pods(item string) []podRec {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []podRec
	for _, p := range r.pods {
		if p.Item == item {
			out = append(out, *p)
		}
	}
	return out
}

// Count counts the Runs of the queue of uid for which f holds.
func (r *recorder) Count(uid types.UID, f func(*runRec) bool) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, rec := range r.runs {
		if rec.QueueUID == string(uid) && f(rec) {
			n++
		}
	}
	return n
}

// AlivePod reports whether item has a pod alive now.
func (r *recorder) AlivePod(item string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.livePods[item]) > 0
}

// requireClean waits until the recorder has caught up, then fails t with
// every violation it found, those of crossCheck included.
func (r *recorder) requireClean(t *testing.T) {
	t.Helper()
	r.caughtUp(t)
	v := r.Violations()
	cross, _ := r.crossCheck()
	v = append(v, cross...)
	if len(v) > 0 {
		t.Errorf("the recorder found %d violations:\n%s", len(v), strings.Join(v, "\n"))
	}
}

// caughtUp waits until the recorder has seen what a fresh list shows:
// every Run and pod listed, at its listed resource version or later, and
// the end of every Run and pod it knows that the list no longer shows.
// The tests call it after quiescence, before they read the recorder.
func (r *recorder) caughtUp(t *testing.T) {
	t.Helper()
	var why string
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if why = r.behind(); why == "" {
			return
		}
		time.Sleep(pollTick)
	}
	t.Fatalf("the recorder did not catch up: %s", why)
}

// behind says what the recorder has not seen yet of a fresh list; "" when
// nothing.
func (r *recorder) behind() string {
	ctx := context.Background()
	var runs v1alpha1.RunList
	var pods corev1.PodList
	if err := r.c.List(ctx, &runs, client.InNamespace(r.ns)); err != nil {
		return err.Error()
	}
	if err := r.c.List(ctx, &pods, client.InNamespace(r.ns)); err != nil {
		return err.Error()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	listed := map[types.UID]bool{}
	for _, run := range runs.Items {
		listed[run.UID] = true
		rec := r.runs[run.UID]
		if rec == nil || rec.LastRV < parseRV(run.ResourceVersion) {
			return "run " + run.Name + " at " + run.ResourceVersion
		}
	}
	for _, p := range pods.Items {
		listed[p.UID] = true
		rec := r.pods[p.UID]
		if rec == nil || rec.LastRV < parseRV(p.ResourceVersion) {
			return "pod " + p.Name + " at " + p.ResourceVersion
		}
	}
	for uid, rec := range r.runs {
		if !listed[uid] && rec.GoneAt.IsZero() {
			return "the deletion of run " + rec.Name
		}
	}
	for uid, rec := range r.pods {
		if !listed[uid] && !rec.gone {
			return "the deletion of pod " + rec.Name
		}
	}
	return ""
}

// crossCheck compares the two watches by resource version. A violation is
// a Run created while a pod of another Run of its item counted as alive
// (created before it, not yet terminal or deleted; pods are deleted with
// grace 0 here, so the 30 s rule never comes into it). waited counts, by
// queue UID, the pods that lingered (deleted while not terminal, after
// their Run had ended or vanished) and after whose deletion the next Run
// of their item was created: a Run created after a lingering pod of its
// item was retired.
func (r *recorder) crossCheck() (violations []string, waited map[string]int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	waited = map[string]int{}
	runsOf := map[string][]*runRec{}
	for _, rec := range r.runs {
		if rec.Item != "" {
			runsOf[rec.Item] = append(runsOf[rec.Item], rec)
		}
	}
	podsOf := map[string][]*podRec{}
	for _, p := range r.pods {
		if p.Item != "" {
			podsOf[p.Item] = append(podsOf[p.Item], p)
		}
	}
	for item, runs := range runsOf {
		for _, run := range runs {
			for _, p := range podsOf[item] {
				if p.RunUID != run.UID && p.CreateRV < run.CreateRV && (p.DeadRV == 0 || p.DeadRV > run.CreateRV) {
					violations = append(violations, fmt.Sprintf("cross-kind: run %s (uid %s, attempt %d) created at %d while pod %s of run %s (attempt %d) was alive (%d..%d)",
						run.Name, run.UID, run.Attempt, run.CreateRV, p.Name, p.RunUID, p.Attempt, p.CreateRV, p.DeadRV))
				}
			}
		}
		for _, p := range podsOf[item] {
			owner := r.runs[p.RunUID]
			if !p.lingered || owner == nil || owner.EndRV == 0 || owner.EndRV > p.DeadRV {
				continue
			}
			var next *runRec
			for _, run := range runs {
				if run.UID != owner.UID && run.CreateRV > owner.EndRV && (next == nil || run.CreateRV < next.CreateRV) {
					next = run
				}
			}
			if next != nil && next.CreateRV > p.DeadRV {
				waited[owner.QueueUID]++
			}
		}
	}
	sort.Strings(violations)
	return violations, waited
}

// itemOf is the item of the Run of uid.
func (r *recorder) itemOf(uid types.UID) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec := r.runs[uid]; rec != nil {
		return rec.Item
	}
	return ""
}

// Live is the number of Runs of the queue of uid holding a slot now.
func (r *recorder) Live(uid types.UID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.live[string(uid)]
}
