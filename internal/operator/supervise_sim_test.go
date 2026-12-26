package operator

import (
	"context"
	"errors"
	"math/rand/v2"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

// The simulation drives supervisePass, the reconciler's real pass, against
// an in-memory world that can serve a stale Run (one or two writes behind),
// a stale pod list (missing the newest created pod, or still showing a
// deleted one), can lose the answer to a pod create that the API server
// persisted (a client timeout), and can kill the operator before any call.

// simCrash is the panic that kills the simulated operator.
type simCrash struct{}

type simMode struct {
	staleRun, stalePods, crashes, lostCreates bool
}

type simWorld struct {
	t    *testing.T
	rng  *rand.Rand
	mode simMode
	now  time.Time

	spec     v1alpha1.RunSpec
	meta     metav1.ObjectMeta
	history  []v1alpha1.RunStatus // index = resourceVersion
	terminal int                  // version that first stored a terminal phase; 0: none

	pods     map[string]*corev1.Pod // the truth, by name
	gone     []*corev1.Pod          // deleted pods a stale list may still show
	newest   string                 // name of the pod created last
	progress uint64                 // what the coordinator reports for node a
	// done and parallel are what the coordinator reports for node a when it
	// is parallel (replicas_test.go).
	done     bool
	parallel *coord.ParallelStatus

	created  map[podRef]int // creates per node attempt
	lastMade map[string]int // newest attempt created per node
	// createdSlots and lastSlotMade are created and lastMade for replica
	// pods, by slot.
	createdSlots map[slotRef]int
	lastSlotMade map[string]int

	pass        *v1alpha1.Run // the run object of the current pass
	windingDown bool          // the pass is windDownPass
	clean       bool          // the pass is neither stale nor killed
	// proof is the version the current pass proved current: by writing it,
	// or by reading it uncached while it equals what the pass decided on.
	proof        int
	calls, crash int
	released     int // successful evictions
	// progressRead is the operator's memory of its last progress read; a
	// crash loses it.
	progressRead time.Time
	finalRead    bool
	givenUp      time.Time
	// coordErr, when set, fails every coordinator read; coordCalls counts
	// them; breaker is the shared progress breaker.
	coordErr   error
	coordCalls int
	breaker    time.Time
	// finalBreaker is the breaker of final reads.
	finalBreaker time.Time
	// charge answers reportReplicaFailure (nil: not charged); reports logs
	// the calls.
	charge  func(ref slotRef) (bool, error)
	reports []chargeRequest
	// stopped counts deletions of running replica pods.
	stopped int

	// mu guards what reportReplicaFailure touches: the pass makes reports
	// concurrently. reportDelay is how long each takes.
	mu          sync.Mutex
	reportDelay time.Duration
	// reportsNow and peakReports: reports in flight, and the most at once.
	reportsNow, peakReports int
	// cache, when it has a pod's name, is what listPods shows for it.
	cache map[string]*corev1.Pod
	// drain: a deleted running pod gets a deletion timestamp and finishes
	// draining[name] steps later (advanceDrains), then goes.
	drain    bool
	draining map[string]int
	// Accounting of counted replica endings (replicas_test.go): when each
	// counted ending finished, whether a report of it was answered, and how
	// often its ending was recorded.
	counted  map[slotRef]time.Time
	answered map[slotRef]bool
	recorded map[slotRef]int
	truth    map[slotRef]bool // what the coordinator answers once it answers
}

func newSimWorld(t *testing.T, rng *rand.Rand, mode simMode) *simWorld {
	run := runningRun("a", "b")
	return &simWorld{t: t, rng: rng, mode: mode, now: sNow,
		spec: run.Spec, meta: run.ObjectMeta, history: []v1alpha1.RunStatus{run.Status},
		pods: map[string]*corev1.Pod{}, created: map[podRef]int{}, lastMade: map[string]int{},
		createdSlots: map[slotRef]int{}, lastSlotMade: map[string]int{}}
}

func (w *simWorld) latest() int                { return len(w.history) - 1 }
func (w *simWorld) status() v1alpha1.RunStatus { return w.history[w.latest()] }

func (w *simWorld) step() {
	w.calls++
	if w.calls == w.crash {
		panic(simCrash{})
	}
}

func (w *simWorld) listPods(context.Context) (map[string][]attemptPod, error) {
	w.step()
	var ps []*corev1.Pod
	for name, p := range w.pods {
		if w.mode.stalePods && name == w.newest && w.rng.IntN(2) == 0 {
			continue
		}
		if c, ok := w.cache[name]; ok {
			p = c
		}
		ps = append(ps, p.DeepCopy())
	}
	if w.mode.stalePods && len(w.gone) > 0 && w.rng.IntN(2) == 0 {
		ps = append(ps, w.gone[w.rng.IntN(len(w.gone))].DeepCopy())
	}
	return podsOf(ps...), nil
}

func (w *simWorld) getPod(_ context.Context, node string, attempt int) (*corev1.Pod, error) {
	w.step()
	if p, ok := w.pods[node+"-"+strconv.Itoa(attempt)]; ok {
		return p.DeepCopy(), nil
	}
	return nil, nil
}

func (w *simWorld) progressStatus(ctx context.Context) (coordapi.RunStatus, bool, error) {
	return w.coordStatus(ctx)
}

func (w *simWorld) coordStatus(context.Context) (coordapi.RunStatus, bool, error) {
	w.step()
	w.coordCalls++
	if w.coordErr != nil {
		return coordapi.RunStatus{}, false, w.coordErr
	}
	return coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"a": {Attempt: 1 << 20, Done: w.done, Parallel: w.parallel,
			Ports: []coord.PortStatus{{Name: "output", Released: w.progress}}},
	}}, true, nil
}

func (w *simWorld) updateStatus(_ context.Context, run *v1alpha1.Run) error {
	w.step()
	if run.ResourceVersion != strconv.Itoa(w.latest()) {
		return apierrors.NewConflict(schema.GroupResource{Resource: "runs"}, run.Name, errors.New("stale"))
	}
	w.history = append(w.history, *run.Status.DeepCopy())
	run.ResourceVersion = strconv.Itoa(w.latest())
	if w.recorded != nil {
		w.checkRecorded(w.history[w.latest()-1], w.history[w.latest()])
	}
	w.proof = w.latest()
	if w.terminal == 0 && terminal(run.Status.Phase) {
		w.terminal = w.latest()
	}
	return nil
}

func (w *simWorld) freshRun(context.Context) (*v1alpha1.Run, error) {
	w.step()
	run := w.runAt(w.latest())
	if w.windingDown || run.ResourceVersion == w.pass.ResourceVersion {
		w.proof = w.latest()
	}
	return run, nil
}

func (w *simWorld) scaleUps(context.Context, []*corev1.Pod, time.Time) map[types.UID]scaleUp {
	return nil
}

func (w *simWorld) missingConfigMap(context.Context) (string, error) { return "", nil }

func (w *simWorld) evict(_ context.Context, e *coord.Ended) error {
	require.NotNil(w.t, e, "a release says the run has ended")
	// The spec sets no afterEnd: the run is kept, on every try.
	require.False(w.t, e.Explicit, "kept: the spec sets no afterEnd")
	require.True(w.t, e.DeleteAfter.IsZero(), "kept: no deleteAfter")
	require.Nil(w.t, w.status().Retention, "kept: status records no deleteAfter")
	w.step()
	w.released++
	return nil
}

func (w *simWorld) runAt(version int) *v1alpha1.Run {
	run := &v1alpha1.Run{ObjectMeta: *w.meta.DeepCopy(), Spec: *w.spec.DeepCopy(), Status: *w.history[version].DeepCopy()}
	run.ResourceVersion = strconv.Itoa(version)
	return run
}

func (w *simWorld) createPod(_ context.Context, _ *v1alpha1.Run, ref podRef) error {
	w.step()
	w.created[ref]++
	require.Equal(w.t, 1, w.created[ref], "attempt %d of node %s created twice", ref.attempt, ref.node)
	require.Zero(w.t, w.terminal, "pod %v created after the terminal phase was stored", ref)
	require.Greater(w.t, ref.attempt, w.lastMade[ref.node], "attempt numbers of node %s go backwards", ref.node)
	w.lastMade[ref.node] = ref.attempt
	name := ref.node + "-" + strconv.Itoa(ref.attempt)
	w.pods[name] = uPod(ref.node, ref.attempt)
	w.newest = name
	if w.mode.lostCreates && !w.clean && w.rng.IntN(3) == 0 {
		return context.DeadlineExceeded
	}
	return nil
}

func (w *simWorld) getReplica(_ context.Context, ref slotRef) (*corev1.Pod, error) {
	w.step()
	if p, ok := w.pods[replicaName(ref)]; ok {
		return p.DeepCopy(), nil
	}
	return nil, nil
}

func (w *simWorld) createReplica(_ context.Context, _ *v1alpha1.Run, ref slotRef) error {
	w.step()
	w.createdSlots[ref]++
	require.Equal(w.t, 1, w.createdSlots[ref], "attempt %d of slot %d of node %s created twice", ref.attempt, ref.slot, ref.node)
	require.Zero(w.t, w.terminal, "pod %v created after the terminal phase was stored", ref)
	if w.counted != nil {
		prev := slotRef{ref.node, ref.slot, ref.attempt - 1}
		if fin, ok := w.counted[prev]; ok {
			require.True(w.t, w.answered[prev] || w.now.Sub(fin) > replicaConnectedBound,
				"slot attempt %v created before the counted ending of %v was answered; mode %+v; slot %+v; pod %+v",
				ref, prev, w.mode, nodeOf(w.status(), ref.node).Slots[ref.slot], w.pods[replicaName(prev)])
		}
	}
	key := ref.node + "/" + strconv.Itoa(ref.slot)
	require.Greater(w.t, ref.attempt, w.lastSlotMade[key], "attempt numbers of slot %s go backwards", key)
	w.lastSlotMade[key] = ref.attempt
	name := replicaName(ref)
	w.pods[name] = uReplica(ref.node, ref.slot, ref.attempt)
	w.newest = name
	if w.mode.lostCreates && !w.clean && w.rng.IntN(3) == 0 {
		return context.DeadlineExceeded
	}
	return nil
}

func (w *simWorld) deletePod(_ context.Context, p *corev1.Pod) error {
	w.step()
	require.Equal(w.t, w.latest(), w.proof, "pod %s deleted by a pass that has not proved its view current", p.Name)
	if cur, ok := w.pods[p.Name]; ok {
		if _, replica := cur.Labels[names.LabelReplica]; replica && !finished(cur) && cur.DeletionTimestamp == nil && !terminal(w.status().Phase) {
			w.stopped++
		}
		if w.drain && !finished(cur) {
			if cur.DeletionTimestamp == nil {
				cur.DeletionTimestamp = &metav1.Time{Time: w.now.Add(30 * time.Second)}
				cur.DeletionGracePeriodSeconds = ptr(int64(30))
				w.draining[p.Name] = 1 + w.rng.IntN(3)
			}
			return nil
		}
		delete(w.draining, p.Name)
		w.gone = append(w.gone, cur)
		delete(w.pods, p.Name)
	}
	return nil
}

func (w *simWorld) reportReplicaFailure(_ context.Context, node string, slot, attempt, exitCode int, message string, start bool) (bool, error) {
	ref := slotRef{node, slot, attempt}
	charged, err, delay := func() (bool, error, time.Duration) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.step()
		w.reports = append(w.reports, chargeRequest{ref: ref, exitCode: exitCode, message: message, start: start})
		charged, err := false, error(nil)
		if w.charge != nil {
			charged, err = w.charge(ref)
		}
		if err == nil && w.answered != nil {
			w.answered[ref] = true
		}
		w.reportsNow++
		w.peakReports = max(w.peakReports, w.reportsNow)
		return charged, err, w.reportDelay
	}()
	time.Sleep(delay)
	w.mu.Lock()
	w.reportsNow--
	w.mu.Unlock()
	return charged, err
}

// advanceDrains moves the draining pods on by one step.
func (w *simWorld) advanceDrains() {
	for _, name := range sortedKeys(w.draining) {
		w.draining[name]--
		if w.draining[name] > 0 {
			continue
		}
		p := w.pods[name]
		if p != nil && !finished(p) {
			attempt, _ := strconv.Atoi(p.Labels[names.LabelAttempt])
			done := uExited(p.Labels[names.LabelNode], attempt, shim.ExitTerminated, w.now)
			if label, ok := p.Labels[names.LabelReplica]; ok {
				slot, _ := strconv.Atoi(label)
				done = uReplicaExited(p.Labels[names.LabelNode], slot, attempt, shim.ExitTerminated, w.now)
			}
			done.DeletionTimestamp, done.DeletionGracePeriodSeconds = p.DeletionTimestamp, p.DeletionGracePeriodSeconds
			w.pods[name] = done
			w.draining[name] = 1
			continue
		}
		if p != nil {
			w.gone = append(w.gone, p)
			delete(w.pods, name)
		}
		delete(w.draining, name)
	}
}

func (w *simWorld) event(*v1alpha1.Run, runEvent) {}

func (w *simWorld) restarted(*v1alpha1.Run, []restartRecord) {}

func (w *simWorld) lastProgressRead() time.Time     { return w.progressRead }
func (w *simWorld) markProgressRead(at time.Time)   { w.progressRead = at }
func (w *simWorld) finalProgressDone() bool         { return w.finalRead }
func (w *simWorld) markFinalProgress()              { w.finalRead = true }
func (w *simWorld) progressBlockedUntil() time.Time { return w.breaker }
func (w *simWorld) finalReadGivenUp() time.Time     { return w.givenUp }
func (w *simWorld) markFinalReadGivenUp(at time.Time) {
	w.givenUp = at
}
func (w *simWorld) finalReadBlockedUntil() time.Time {
	return w.finalBreaker
}
func (w *simWorld) blockProgress(at time.Time, pause time.Duration) {
	if until := at.Add(pause); until.After(w.breaker) {
		w.breaker = until
	}
	if until := at.Add(min(pause, progressBase)); until.After(w.finalBreaker) {
		w.finalBreaker = until
	}
}
func (w *simWorld) jitter(time.Duration) time.Duration { return 0 }

// runPass runs one pass, maybe stale, maybe killed; a clean pass is
// neither.
func (w *simWorld) runPass(clean bool) {
	version := w.latest()
	if !clean && w.mode.staleRun {
		version = max(0, version-w.rng.IntN(3))
	}
	w.calls, w.crash, w.proof = 0, 0, -1
	if !clean && w.mode.crashes && w.rng.IntN(2) == 0 {
		w.crash = 1 + w.rng.IntN(8)
	}
	stalePods := w.mode.stalePods
	w.mode.stalePods = stalePods && !clean
	defer func() { w.mode.stalePods = stalePods }()
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(simCrash); !ok {
				panic(r)
			}
			w.progressRead, w.finalRead, w.givenUp = time.Time{}, false, time.Time{}
		}
	}()
	run := w.runAt(version)
	w.pass = run
	w.clean = clean
	w.windingDown = terminal(run.Status.Phase)
	if w.windingDown {
		_, _ = windDownPass(context.Background(), w, func() time.Time { return w.now }, testLimits)
		return
	}
	_, _ = supervisePass(context.Background(), w, run, func() time.Time { return w.now }, testLimits)
	if clean {
		w.checkNoSupersededPods()
	}
}

// checkNoSupersededPods: after a clean pass no pod runs for an attempt
// below its node's recorded attempt.
func (w *simWorld) checkNoSupersededPods() {
	st := w.status()
	for name, p := range w.pods {
		attempt, _ := strconv.Atoi(p.Labels[names.LabelAttempt])
		n := nodeOf(st, p.Labels[names.LabelNode])
		if slot, ok := p.Labels[names.LabelReplica]; ok {
			i, _ := strconv.Atoi(slot)
			if i < len(n.Slots) {
				require.False(w.t, !finished(p) && p.DeletionTimestamp == nil && attempt < int(n.Slots[i].Attempt),
					"pod %s still runs after attempt %d of its slot was recorded", name, n.Slots[i].Attempt)
			}
			continue
		}
		require.False(w.t, !finished(p) && p.DeletionTimestamp == nil && attempt < int(n.Attempt),
			"pod %s still runs after attempt %d was recorded", name, n.Attempt)
	}
}

// runningPod is node a's pod of its newest recorded attempt when it runs.
func (w *simWorld) runningPod() *corev1.Pod {
	st := w.status()
	n := nodeOf(st, "a")
	if st.Phase != v1alpha1.RunRunning || n.Phase != v1alpha1.NodeRunning {
		return nil
	}
	p := w.pods["a-"+strconv.Itoa(int(n.Attempt))]
	if p == nil || finished(p) {
		return nil
	}
	return p
}

// settle runs passes until node a's newest recorded attempt has a running
// pod (or the run ended), moving the clock past each backoff.
func (w *simWorld) settle() {
	for range 40 {
		for range 4 {
			w.runPass(false)
		}
		w.runPass(true)
		if w.runningPod() != nil || w.status().Phase != v1alpha1.RunRunning {
			return
		}
		w.now = w.now.Add(time.Minute)
	}
	w.t.Fatalf("node a never got a running pod; status %+v", w.status())
}

type simFailure struct {
	code     int32 // 0: deleted from outside
	progress uint64
}

// play drives node a through the failures; node b runs throughout.
func playSim(t *testing.T, rng *rand.Rand, mode simMode, script []simFailure) *simWorld {
	w := newSimWorld(t, rng, mode)
	for _, f := range script {
		w.settle()
		if w.status().Phase != v1alpha1.RunRunning {
			break
		}
		p := w.runningPod()
		w.progress = f.progress
		attempt, _ := strconv.Atoi(p.Labels[names.LabelAttempt])
		if f.code == 0 {
			w.gone = append(w.gone, p)
			delete(w.pods, p.Name)
		} else {
			w.pods[p.Name] = uExited("a", attempt, f.code, w.now)
		}
		// Record it: passes until node a's failure of attempt is stored.
		for range 40 {
			w.runPass(false)
			w.runPass(true)
			if n := nodeOf(w.status(), "a"); recorded(n, attempt) || n.Phase == v1alpha1.NodeFailed {
				break
			}
		}
		w.now = w.now.Add(time.Minute)
	}
	w.settle()
	for range 3 {
		w.runPass(true)
	}
	require.True(t, w.status().CoordinatorReleased)
	return w
}

var simScript = []simFailure{{3, 0}, {0, 0}, {3, 10}, {3, 10}, {0, 10}, {137, 20}, {3, 20}, {3, 20}}

var attemptNumbers = regexp.MustCompile(`(attempt|after) \d+`)

// comparableStatus is the final status with what a skipped attempt number
// changes taken out: attempt numbers, the uncounted "pod gone" failures it
// adds, and the times that shift with the backoffs those add (the
// completion time, and the time of the last progress change).
func comparableStatus(st v1alpha1.RunStatus) v1alpha1.RunStatus {
	st = withoutDue(st)
	st.Message = attemptNumbers.ReplaceAllString(st.Message, "$1 N")
	st.CompletionTime, st.ProgressTime = nil, nil
	for i := range st.Nodes {
		n := &st.Nodes[i]
		n.Attempt, n.UncountedStreak = 0, 0
		n.CompletionTime = nil // moves with the passes a mode adds, as the run's does
		n.Message = attemptNumbers.ReplaceAllString(n.Message, "$1 N")
		if f := n.LastFailure; f != nil {
			if !f.Counted && (f.Reason == ReasonPodGone || f.Reason == ReasonCreateFailed) {
				n.LastFailure = nil
				continue
			}
			f.Attempt, f.Time = 0, metav1.Time{}
		}
	}
	return st
}

// withoutDue is st without status.retention.deleteAfter, which follows
// the time of the first release (ruling P27) and so moves with the passes
// a mode adds; simWorld.evict checks it against its bounds instead.
func withoutDue(st v1alpha1.RunStatus) v1alpha1.RunStatus {
	st = *st.DeepCopy()
	if r := st.Retention; r != nil && r.DeleteAfter != nil {
		r.DeleteAfter = &metav1.Time{}
	}
	return st
}

func TestSuperviseSimulation(t *testing.T) {
	want := playSim(t, nil, simMode{}, simScript).status()
	require.Equal(t, v1alpha1.RunFailed, want.Phase)
	require.EqualValues(t, 8, nodeOf(want, "a").Attempt)
	require.Contains(t, want.Message, "gave up after 8 attempts (3 in a row without progress)")

	for _, mode := range []simMode{
		{staleRun: true}, {stalePods: true}, {staleRun: true, stalePods: true},
		{crashes: true}, {staleRun: true, stalePods: true, crashes: true},
		{lostCreates: true}, {staleRun: true, stalePods: true, crashes: true, lostCreates: true},
	} {
		for seed := range uint64(200) {
			w := playSim(t, rand.New(rand.NewPCG(seed, 7)), mode, simScript)
			got := w.status()
			if mode.crashes || mode.lostCreates {
				require.True(t, equality.Semantic.DeepEqual(comparableStatus(want), comparableStatus(got)),
					"mode %+v seed %d:\nwant %+v\ngot  %+v", mode, seed, comparableStatus(want), comparableStatus(got))
			} else {
				require.True(t, equality.Semantic.DeepEqual(withoutDue(want), withoutDue(got)),
					"mode %+v seed %d:\nwant %+v\ngot  %+v", mode, seed, want, got)
			}
			for _, p := range w.pods {
				require.True(t, finished(p), "pod %s still runs after the run ended (mode %+v seed %d)", p.Name, mode, seed)
			}
		}
	}
}
