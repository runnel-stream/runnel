package operator

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
)

// This file says why a pod waits for a machine: what the cluster autoscaler
// last said about it, read from the pod's Events, and which node of a run
// waits. It is text only: no outcome depends on it, so a read that fails
// leaves the scheduler's own message.

// Reasons of the Events the cluster autoscaler writes on a pod.
const (
	reasonFailedScaleUp     = "FailedScaleUp"
	reasonNotTriggerScaleUp = "NotTriggerScaleUp"
	reasonTriggeredScaleUp  = "TriggeredScaleUp"

	// autoscalerSource is the component those Events come from.
	autoscalerSource = "cluster-autoscaler"
)

const (
	// scaleUpEvery is how often one pod's Events are read at most.
	scaleUpEvery = 20 * time.Second
	// maxScaleUpReads and scaleUpBudget bound the reads of one pass, in
	// number and in all their time: a run of many waiting replicas, or a
	// slow API server, must not hold a reconcile worker. Pods not read in
	// a pass come first in the next.
	maxScaleUpReads = 8
	scaleUpBudget   = 2 * time.Second
	// maxScaleUpEvents bounds one read; the autoscaler has three reasons,
	// and repeats of an Event are counted on it.
	maxScaleUpEvents = 100
)

// scaleUp is what the cluster autoscaler last said about a pod: the reason
// and the message of its Event, as it wrote them. The zero value is
// nothing said.
type scaleUp struct {
	reason, message string
}

// words is s as a waiting message says it, "" when nothing was said. The
// message is cluster-written text: one line of it, without control
// characters.
func (s scaleUp) words() string {
	var what, why string
	switch s.reason {
	case reasonFailedScaleUp:
		what = "the autoscaler could not add one"
		why = cutSuffixFold(s.why(), "Pod is at risk of not being scheduled.")
	case reasonNotTriggerScaleUp:
		what = "the autoscaler is not adding one"
		why = cutPrefixFold(s.why(), "Pod didn't trigger scale-up:")
	case reasonTriggeredScaleUp:
		return "the autoscaler is adding one"
	default:
		return ""
	}
	return describeAs(what, why)
}

// why is the message as one clean line, without the mark client-go's event
// recorder puts before a message that stands for several.
func (s scaleUp) why() string {
	return cutPrefixFold(sanitiseTermination(s.message), "(combined from similar events):")
}

func cutPrefixFold(s, prefix string) string {
	if len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix) {
		s = s[len(prefix):]
	}
	return strings.TrimSpace(s)
}

func cutSuffixFold(s, suffix string) string {
	if at := len(s) - len(suffix); at >= 0 && strings.EqualFold(s[at:], suffix) {
		s = s[:at]
	}
	return strings.TrimSpace(s)
}

// waitingForNode is the waiting text of an unscheduled pod: what the
// autoscaler said first (it is the reason a person can act on), then the
// scheduler's message.
func waitingForNode(class, scheduler string, said scaleUp) string {
	words := said.words()
	switch {
	case words == "":
	case strings.HasSuffix(words, "."):
		scheduler = words + " " + scheduler
	default:
		scheduler = words + "; " + scheduler
	}
	switch {
	case class != "":
		return fmt.Sprintf("waiting for a node (class %q): %s", class, scheduler)
	case words != "":
		return "waiting for a node: " + scheduler
	}
	return scheduler
}

// unscheduled reports whether pod exists, has not ended and has been
// refused a machine by the scheduler so far.
func unscheduled(pod *corev1.Pod) bool {
	if pod == nil || finished(pod) {
		return false
	}
	c := condition(pod, corev1.PodScheduled)
	return c != nil && c.Status == corev1.ConditionFalse
}

// roomMessages puts into st, the next status of a Running run, that the run
// waits for room on the coordinator: on every node whose pod runs with
// nothing else to say, and on the run when it has no message. The
// coordinator says so only when asked, which most passes do not: between two
// readings the message of the status before stays.
func roomMessages(was v1alpha1.RunStatus, st *v1alpha1.RunStatus, cv coordView) {
	why := cv.status.Waiting
	if known := cv.read && cv.err == nil; !known {
		why = roomMessage(was)
	}
	said := false
	for i := range st.Nodes {
		ns := &st.Nodes[i]
		if strings.HasPrefix(ns.Message, coord.WaitingForRoom) {
			ns.Message = "" // an older reading's, on a node this pass left as it was
		}
		if why != "" && ns.Phase == v1alpha1.NodeRunning && ns.Message == "" {
			ns.Message, said = why, true
		}
	}
	if said && st.Message == "" {
		st.Message = why
	}
}

// roomMessage is what st says of waiting for room on the coordinator; ""
// when it says nothing of it.
func roomMessage(st v1alpha1.RunStatus) string {
	for i := range st.Nodes {
		if m := st.Nodes[i].Message; strings.HasPrefix(m, coord.WaitingForRoom) {
			return m
		}
	}
	return ""
}

// waitingMessage is the message of a Running run with status st: the first
// node, in the pipeline's order, that waits for a machine, with its own
// message, and how many others do; "" when none does. A parallel node
// waits when its first live replica does, which is the one its message is
// about (parallelPhase).
func waitingMessage(st v1alpha1.RunStatus, pods map[string][]attemptPod) string {
	first, more := "", 0
	for i := range st.Nodes {
		ns := &st.Nodes[i]
		if ns.Phase != v1alpha1.NodeRunning || ns.Message == "" || !unscheduled(shownPod(ns, pods[ns.ID])) {
			continue
		}
		if first != "" {
			more++
			continue
		}
		first = ns.ID
	}
	switch {
	case first == "":
		return ""
	case more > 0:
		// Before the text, whose end may be cut.
		return fmt.Sprintf("node %q and %d more: %s", first, more, nodeOf(st, first).Message)
	}
	return fmt.Sprintf("node %q: %s", first, nodeOf(st, first).Message)
}

// shownPod is the pod ns.Message is about: that of the node's newest
// attempt, or of a parallel node's first live slot; nil when pods lack it.
func shownPod(ns *v1alpha1.NodeStatus, pods []attemptPod) *corev1.Pod {
	slot, attempt := -1, int(ns.Attempt)
	for i := range ns.Slots {
		if slotLive(&ns.Slots[i]) {
			slot, attempt = i, int(ns.Slots[i].Attempt)
			break
		}
	}
	for _, p := range pods {
		n, replica, ok := podSlot(p.pod)
		if !replica {
			n = -1
		}
		if ok && n == slot && p.attempt == attempt {
			return p.pod
		}
	}
	return nil
}

// unscheduledPods are the pods of a run that wait for a machine.
func unscheduledPods(pods map[string][]attemptPod) []*corev1.Pod {
	var out []*corev1.Pod
	for _, node := range sortedKeys(pods) {
		for _, p := range pods[node] {
			if unscheduled(p.pod) && p.pod.DeletionTimestamp == nil {
				out = append(out, p.pod)
			}
		}
	}
	return out
}

// newestScaleUp is what the autoscaler last said about a pod, from the
// pod's Events. "Not adding one" that follows a failed scale-up (the
// group is in backoff) yields to the failure, which carries the cause:
// the failure is what was said until a newer scale-up is triggered. Two
// Events of one second (they are stored to the second) are told apart by
// what matters more, so that the text does not change from read to read.
func newestScaleUp(events []corev1.Event) scaleUp {
	rank := []string{reasonTriggeredScaleUp, reasonNotTriggerScaleUp, reasonFailedScaleUp}
	newer := func(e, than *corev1.Event) bool {
		return than == nil || cmp.Or(
			eventTime(e).Compare(eventTime(than)),
			cmp.Compare(slices.Index(rank, e.Reason), slices.Index(rank, than.Reason)),
			cmp.Compare(e.Name, than.Name)) > 0
	}
	// newest of all three, and of the two that start or end an attempt.
	var newest, attempt *corev1.Event
	for i := range events {
		e := &events[i]
		if !slices.Contains(rank, e.Reason) || (e.Source.Component != autoscalerSource && e.ReportingController != autoscalerSource) {
			continue
		}
		if newer(e, newest) {
			newest = e
		}
		if e.Reason != reasonNotTriggerScaleUp && newer(e, attempt) {
			attempt = e
		}
	}
	if newest == nil {
		return scaleUp{}
	}
	if newest.Reason == reasonNotTriggerScaleUp && attempt != nil && attempt.Reason == reasonFailedScaleUp {
		newest = attempt
	}
	return scaleUp{reason: newest.Reason, message: newest.Message}
}

// eventTime is when e last happened.
func eventTime(e *corev1.Event) time.Time {
	t := e.LastTimestamp.Time
	if e.Series != nil {
		t = maxTime(t, e.Series.LastObservedTime.Time)
	}
	t = maxTime(t, e.EventTime.Time)
	if t.IsZero() {
		t = e.CreationTimestamp.Time
	}
	return t
}

// scaleUpMemo remembers, per run, what the autoscaler said about the run's
// waiting pods and when that was read. It holds only pods that waited at
// the run's last pass, and a run that is Running: the reconciler forgets
// the others. One run is reconciled by one worker at a time, so an entry
// taken is not changed by another before it is put back.
type scaleUpMemo struct {
	mu sync.Mutex
	m  map[types.NamespacedName]scaleUpEntry
}

// scaleUpEntry is never changed once in the memo: put stores a new one.
type scaleUpEntry struct {
	pods map[types.UID]scaleUpRead
	// blocked is until when nothing is read, after a read that failed;
	// logged is whether that was logged.
	blocked time.Time
	logged  bool
}

type scaleUpRead struct {
	at   time.Time
	said scaleUp
}

func (m *scaleUpMemo) get(key types.NamespacedName) scaleUpEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.m[key]
}

func (m *scaleUpMemo) put(key types.NamespacedName, e scaleUpEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.m == nil {
		m.m = map[types.NamespacedName]scaleUpEntry{}
	}
	m.m[key] = e
}

func (m *scaleUpMemo) forget(key types.NamespacedName) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.m, key)
}

// scaleUps is what the autoscaler last said about each of pods, the
// waiting pods of the run, reading the Events of those due (scaleUpEvery)
// within the bounds of one pass. A read that fails, as where the
// operator's role does not grant list on events yet, is no error: nothing
// is known then of any of the run's pods, and nothing is read for
// scaleUpEvery.
//
// The Events are read uncached (an informer would hold every Event of the
// cluster) and as core/v1, the API the autoscaler writes them with
// (client-go's tools/record), whose field selector finds a pod's by UID.
func (w *apiWorld) scaleUps(ctx context.Context, pods []*corev1.Pod, now time.Time) map[types.UID]scaleUp {
	memo, key := &w.r.scaleUpReads, client.ObjectKeyFromObject(w.run)
	if len(pods) == 0 {
		memo.forget(key)
		return nil
	}
	old := memo.get(key)
	e := scaleUpEntry{pods: map[types.UID]scaleUpRead{}, blocked: old.blocked, logged: old.logged}
	var due []*corev1.Pod
	for _, p := range pods {
		r, ok := old.pods[p.UID]
		if ok {
			e.pods[p.UID] = r
		}
		if !ok || !now.Before(r.at.Add(scaleUpEvery)) {
			due = append(due, p)
		}
	}
	// The longest unread first; one never read has the zero time.
	slices.SortStableFunc(due, func(a, b *corev1.Pod) int { return e.pods[a.UID].at.Compare(e.pods[b.UID].at) })
	if now.Before(e.blocked) {
		due = nil
	}
	rctx, cancel := context.WithTimeout(ctx, scaleUpBudget)
	defer cancel()
	for _, p := range due[:min(len(due), maxScaleUpReads)] {
		var list corev1.EventList
		err := w.r.reader().List(rctx, &list, client.InNamespace(p.Namespace), client.Limit(maxScaleUpEvents),
			client.MatchingFields{"involvedObject.uid": string(p.UID), "involvedObject.name": p.Name})
		if err != nil {
			// Not told to refused: it says nothing about the enrolment.
			if !e.logged {
				log.FromContext(ctx).V(1).Info("events of a waiting pod not read: its message lacks what the autoscaler said",
					"namespace", p.Namespace, "pod", p.Name, "error", err.Error())
			}
			e = scaleUpEntry{blocked: now.Add(scaleUpEvery), logged: true}
			break
		}
		e.pods[p.UID] = scaleUpRead{at: now, said: newestScaleUp(list.Items)}
	}
	memo.put(key, e)
	out := make(map[types.UID]scaleUp, len(e.pods))
	for uid, r := range e.pods {
		out[uid] = r.said
	}
	return out
}
