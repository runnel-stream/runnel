package queue

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

// envChaosSeed pins the chaos RNG, as does -queue.chaos-seed.
const envChaosSeed = names.EnvPrefix + "QUEUE_CHAOS_SEED"

var chaosSeedFlag = flag.Uint64("queue.chaos-seed", 0, "seed of TestChaos (0: $"+envChaosSeed+" or the clock)")

// chaosSeed is the seed of TestChaos: the flag, else the environment,
// else the clock. Timing decides much of what happens, so a replay with
// the same seed makes the same choices but not the same interleaving.
func chaosSeed(t *testing.T) uint64 {
	t.Helper()
	seed := *chaosSeedFlag
	if seed == 0 {
		if s := os.Getenv(envChaosSeed); s != "" {
			var err error
			seed, err = strconv.ParseUint(s, 10, 64)
			require.NoError(t, err, envChaosSeed)
		}
	}
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}
	t.Logf("chaos seed %d (replay with -queue.chaos-seed=%d or %s=%d; timing makes a replay inexact)", seed, seed, envChaosSeed, seed)
	return seed
}

// chaos is the state of one TestChaos.
type chaos struct {
	t     *testing.T
	w     *world
	q     *v1alpha1.Queue
	start time.Time

	mu  sync.Mutex
	rng *rand.Rand
	log []string
	// vanished counts the Runs whose finalizer was stripped and that were
	// deleted while running; vanishedRuns are their names and UIDs.
	vanished     int
	vanishedRuns map[types.UID]string
	// restarts counts the dispatcher restarts; busyRestarts those made
	// while a Run of the queue held a slot.
	restarts, busyRestarts int
	// acked: id → key of every push answered created or exists.
	acked map[string]string
	// pushes counts the push requests and their item answers.
	pushes  int
	answers map[string]int
}

func (c *chaos) logf(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.log = append(c.log, fmt.Sprintf("%7.3fs ", time.Since(c.start).Seconds())+fmt.Sprintf(format, args...))
}

func (c *chaos) intn(n int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rng.IntN(n)
}

func (c *chaos) between(lo, hi time.Duration) time.Duration {
	return lo + time.Duration(c.intn(int(hi-lo)))
}

// TestChaos drains a queue while the dispatcher is restarted, switched
// between coordinators and loses answers, the store fails calls, and Runs
// vanish; then it checks both promises and that every kind of chaos took
// effect (the floors).
//
// What the chaos is not:
//   - the coordinators are stateless HTTP servers over one Mem; they are
//     switched between, never stopped or killed mid-request;
//   - the stores' stats memo is bypassed (TTLs of 1 ns);
//   - a dispatcher restart is a graceful stop of its manager at a call
//     boundary (the old one fully stopped before the new one starts), not
//     a process kill, and never two dispatchers at once;
//   - no sweep or expiry runs (keepFinished is 30 days);
//   - the real Run controller is not involved: a stand-in ends the Runs,
//     and its pods never run anything.
//
// Real pods and killed processes are what the kind tests cover.
func TestChaos(t *testing.T) {
	t.Parallel()
	n, window := 500, 60*time.Second
	if testing.Short() {
		n, window = 150, 15*time.Second
	}
	const limit = 10
	seed := chaosSeed(t)
	w := newWorld(t, 3)
	q := w.createQueue("chaos", maxConcurrent(limit), maxAttempts(3), backoff(20*time.Millisecond, 200*time.Millisecond))
	c := &chaos{t: t, w: w, q: q, start: time.Now(), rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		acked: map[string]string{}, answers: map[string]int{}, vanishedRuns: map[types.UID]string{}}
	// A third of the Runs leave their pod alive after they end: only the
	// dispatcher's overlap rule keeps a retry of their item from starting
	// beside it.
	w.stand.SetLingerShare(3)
	t.Cleanup(func() {
		if t.Failed() {
			c.mu.Lock()
			defer c.mu.Unlock()
			t.Logf("chaos seed %d; actions:\n%s", seed, strings.Join(c.log, "\n"))
			t.Logf("dispatcher events:\n%s", strings.Join(w.events.List(), "\n"))
		}
	})

	// Every fifth item fails its first try. Each works 50 ms to 1.5 s, not
	// the stand-in's 5–50 ms: so the queue is busy through the window
	// (some 500 × 0.8 s / 10 slots), and the chaos meets Runs in flight
	// rather than an idle queue.
	items := make([]queue.PushItem, n)
	for i := range items {
		rule := ruleOK
		if i%5 == 0 {
			rule = ruleFailOnce
		}
		work := 50 + c.intn(1450)
		items[i] = queue.PushItem{Key: fmt.Sprintf("chaos-%d", i), Params: json.RawMessage(fmt.Sprintf(`{"rule":%q,"n":%d,"work":%d}`, rule, i, work))}
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.push(items, c.start.Add(window*2/3))
	}()

	// The first occurrence of each kind of action is scheduled, so that
	// every kind happens in every run (the floors below check that it took
	// effect); the rest are random. A scheduled action whose moment has
	// come but that cannot act yet (a restart or a vanish needs a Run in
	// flight) is tried again at the next step, up to 10 s past the window;
	// one whose kind a random action already made happen is done.
	type step struct {
		at   time.Duration
		name string
		do   func() bool
	}
	arm := func(kind string) func() bool {
		return func() bool { w.faults.Arm(kind, 1); c.logf("store: armed 1 %s fault (scheduled)", kind); return true }
	}
	drop := func(call string) func() bool {
		return func() bool { w.router.DropNext(call, 1); c.logf("router: the next %s answer is lost (scheduled)", call); return true }
	}
	steps := []*step{
		{window / 10, "dispatcher restart with a Run in flight", func() bool { return c.busyRestarts > 0 || (w.rec.Live(q.UID) > 0 && c.restart()) }},
		{window * 3 / 20, "coordinator switch", func() bool { c.switchCoordinator(); return true }},
		{window / 5, "failed put", arm("put")},
		{window / 4, "put that landed and answered an error", arm("put_report")},
		{window * 3 / 10, "lost lease answer", drop("lease")},
		{window * 7 / 20, "lost finish answer", drop("finish")},
		{window * 2 / 5, "vanished Run", func() bool { return c.vanished > 0 || c.vanish() }},
	}
	for {
		now := time.Since(c.start)
		var due *step
		pending := false
		for _, st := range steps {
			if st.do != nil {
				pending = true
				if due == nil && st.at <= now {
					due = st
				}
			}
		}
		if now >= window && (!pending || now >= window+10*time.Second) {
			break
		}
		time.Sleep(c.between(100*time.Millisecond, 900*time.Millisecond))
		if due != nil && due.do() {
			due.do = nil
			continue
		}
		if now >= window {
			continue
		}
		switch k := c.intn(12); {
		case k < 2:
			c.restart()
		case k < 4:
			c.switchCoordinator()
		case k < 8:
			kind := faultKinds[c.intn(len(faultKinds))]
			m := 1 + c.intn(5)
			w.faults.Arm(kind, m)
			c.logf("store: armed %d %s faults", m, kind)
		case k < 11:
			call := []string{"lease", "finish", "running", "stats"}[c.intn(4)]
			w.router.DropNext(call, 1)
			c.logf("router: the next %s answer is lost", call)
		default:
			c.vanish()
		}
	}
	for _, st := range steps {
		if st.do != nil {
			t.Errorf("floor: the scheduled %s never happened", st.name)
		}
	}
	wg.Wait()
	w.faults.Disarm()
	w.router.Disarm()
	injected, overrun := w.faults.Injected()
	c.logf("chaos over: faults off; injected %v (overrun %d), answers lost %v", injected, overrun, w.router.Dropped())

	c.mu.Lock()
	acked := copyMap(c.acked)
	c.mu.Unlock()
	require.Len(t, acked, n, "every item was acknowledged")

	// Quiescence: every item done, every Run released.
	want := map[string]queue.State{}
	for id := range acked {
		want[id] = queue.StateDone
	}
	w.waitStates(q, want, 2*time.Minute)
	eventually(t, time.Minute, func() bool { return len(w.heldRuns(q)) == 0 }, "Runs still hold the finalizer: %v", w.heldRuns(q))
	w.rec.caughtUp(t)
	c.logf("quiescent")

	// P1: every acknowledged item done exactly once, one life per key.
	byItem := w.rec.Runs(q.UID)
	repeats := 0
	for id, key := range acked {
		v := w.view(q, id)
		require.Equal(t, key, v.Item.Key)
		require.Equal(t, queue.StateDone, v.State, "item %s", id)
		ends, last := finalEnds(v)
		require.Equal(t, 1, ends, "item %s: final ended events: %+v", id, v.Events)
		require.Equal(t, queue.OutcomeSucceeded, last.Outcome, "item %s", id)

		runs := byItem[id]
		succeeded := map[int][]types.UID{}
		uidsByName := map[string]map[types.UID]bool{}
		for _, r := range runs {
			require.Equal(t, v.Item.Life, r.Life, "run %s: one life per key", r.Name)
			if r.Phase == v1alpha1.RunSucceeded {
				succeeded[r.Attempt] = append(succeeded[r.Attempt], r.UID)
			}
			if uidsByName[r.Name] == nil {
				uidsByName[r.Name] = map[types.UID]bool{}
			}
			uidsByName[r.Name][r.UID] = true
		}
		require.Len(t, succeeded, 1, "item %s: exactly one attempt succeeded: %+v", id, runs)
		for a, uids := range succeeded {
			require.Len(t, uids, 1, "item %s: attempt %d has one succeeded Run", id, a)
			require.Equal(t, a, last.Attempt, "item %s: the store's succeeded attempt", id)
		}
		for _, uids := range uidsByName {
			repeats += len(uids) - 1
		}
	}
	require.Equal(t, c.vanished, repeats, "Runs made again under the same name, against Runs vanished")

	// Nothing in flight, nothing held.
	st, err := w.truth.Stats(w.ctx, ref(q))
	require.NoError(t, err)
	require.Equal(t, queue.Stats{Done: int64(n)}, st)
	running, _, err := w.truth.List(w.ctx, ref(q), queue.StateRunning, "", 100)
	require.NoError(t, err)
	require.Empty(t, running, "items running in the store")
	inFlight, _, err := w.truth.Running(w.ctx, ref(q), "", 100)
	require.NoError(t, err)
	require.Empty(t, inFlight, "attempts in flight in the store")
	require.Empty(t, w.heldRuns(q))

	// The bound: the store's one known over-run is a lease that died
	// between its started event and its running/ entry, which only an
	// injected fault on one of those two writes can cause, one attempt per
	// fault.
	most := w.rec.Most(q.UID)
	t.Logf("chaos: most Runs holding a slot at once %d; bound %d + allowance %d", most, limit, overrun)
	require.LessOrEqual(t, most, limit+overrun, "Runs holding a slot at once (allowance %d)", overrun)
	w.rec.requireClean(t)

	// The floors: the chaos took effect.
	_, waited := w.rec.crossCheck()
	lost, switches := w.router.Lost()
	reran := 0
	for uid, name := range c.vanishedRuns {
		for _, r := range byItem[w.rec.itemOf(uid)] {
			if r.Name == name && r.UID != uid && finalPhase(r.Phase) {
				reran++
				break
			}
		}
	}
	floors := []struct {
		what string
		got  int
	}{
		{"dispatcher restarts with a Run in flight", c.busyRestarts},
		{"coordinator switches", switches},
		{"failed puts", injected["put"]},
		{"puts that landed and answered an error", injected["put_report"]},
		{"lost lease answers that leased something", lost["lease"]},
		{"lost finish answers", lost["finish"]},
		{"vanished Runs", c.vanished},
		{"vanished Runs whose attempt ran again", reran},
		{"Runs created after a lingering pod of their item was retired", waited[string(q.UID)]},
	}
	var report []string
	for _, f := range floors {
		report = append(report, fmt.Sprintf("%s %d", f.what, f.got))
		if f.got < 1 {
			t.Errorf("floor: no %s", f.what)
		}
	}
	require.Equal(t, c.vanished, reran, "every vanished Run's attempt ran again")
	t.Logf("chaos floors: %s", strings.Join(report, "; "))

	c.mu.Lock()
	t.Logf("chaos: %d items in %s; %d dispatcher managers (%d restarts, %d with a Run in flight); %d Runs vanished; faults %v; answers lost %v; pushes %d, answers %v; %d actions",
		n, window, w.dispatchers, c.restarts, c.busyRestarts, c.vanished, injected, lost, c.pushes, c.answers, len(c.log))
	c.mu.Unlock()
}

// restart stops the dispatcher's manager, waiting for it to end, and
// starts a new one.
func (c *chaos) restart() bool {
	busy := c.w.rec.Live(c.q.UID) > 0
	c.logf("dispatcher: stopping manager %d (Runs holding a slot: %v)", c.w.dispatchers, busy)
	c.w.stopDispatcher()
	c.w.startDispatcher()
	c.restarts++
	if busy {
		c.busyRestarts++
	}
	c.logf("dispatcher: manager %d started", c.w.dispatchers)
	return true
}

// switchCoordinator points the dispatcher at another coordinator.
func (c *chaos) switchCoordinator() {
	i := c.intn(len(c.w.coords))
	c.w.router.Use(i)
	c.logf("dispatcher: now talks to coordinator %d", i)
}

func copyMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// push pushes items through the queue API of random coordinators, in
// random batches, until each was answered created or exists, spread until
// by; it sometimes pushes a batch already acknowledged again. Errors and
// items answered busy or error are pushed again.
func (c *chaos) push(items []queue.PushItem, by time.Time) {
	todo := slices.Clone(items)
	var done []queue.PushItem
	span := time.Until(by)
	for len(todo) > 0 {
		size := min(len(todo), 1+c.intn(20))
		batch := todo[:size]
		if len(done) > 0 && c.intn(6) == 0 {
			from := c.intn(len(done))
			batch = append(slices.Clone(batch), done[from:min(len(done), from+5)]...)
		}
		cl := c.w.client(c.q, c.intn(len(c.w.coords)))
		res, err := cl.Push(c.w.ctx, batch)
		c.mu.Lock()
		c.pushes++
		c.mu.Unlock()
		if err != nil {
			if c.w.ctx.Err() != nil {
				return
			}
			c.logf("push of %d items: %v", len(batch), err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		var again []queue.PushItem
		c.mu.Lock()
		for i, r := range res {
			c.answers[r.Result]++
			switch r.Result {
			case "created", "exists":
				c.acked[r.ID] = batch[i].Key
			}
		}
		c.mu.Unlock()
		for i, r := range res[:size] {
			if r.Result == "created" || r.Result == "exists" {
				done = append(done, batch[i])
			} else {
				again = append(again, batch[i])
			}
		}
		todo = append(todo[size:], again...)
		// Spread the pushes over the span.
		if left := len(todo); left > 0 {
			time.Sleep(min(time.Until(by)/time.Duration(left/size+1), span/10))
		}
	}
}

// vanish strips the dispatcher's finalizer from a random Run of the queue
// that is running and deletes it: the Run vanishes without the dispatcher
// seeing it end. At most a few times.
func (c *chaos) vanish() bool {
	if c.vanished >= chaosMaxVanish {
		return false
	}
	w := c.w
	var running []v1alpha1.Run
	for _, run := range w.queueRuns(c.q) {
		if run.DeletionTimestamp == nil && !finalPhase(run.Status.Phase) && controllerutil.ContainsFinalizer(&run, names.QueueFinalizer) {
			running = append(running, run)
		}
	}
	if len(running) == 0 {
		return false
	}
	sort.Slice(running, func(i, j int) bool { return running[i].Name < running[j].Name })
	run := running[c.intn(len(running))]
	orig := run.DeepCopy()
	controllerutil.RemoveFinalizer(&run, names.QueueFinalizer)
	if err := w.c.Patch(w.ctx, &run, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		c.logf("vanish %s: the finalizer stays: %v", run.Name, err)
		return false
	}
	uid, rv := run.UID, run.ResourceVersion
	if err := w.c.Delete(w.ctx, &run, client.Preconditions{UID: &uid, ResourceVersion: &rv}); err != nil {
		// Changed meanwhile (it ended): it stays, without the finalizer.
		c.logf("vanish %s: finalizer stripped, not deleted: %v (conflict %v)", run.Name, err, apierrors.IsConflict(err))
		return false
	}
	c.vanished++
	c.vanishedRuns[uid] = run.Name
	c.logf("vanish %s (uid %s): finalizer stripped and deleted while running", run.Name, uid)
	return true
}

// chaosMaxVanish is the most Runs TestChaos makes vanish.
var chaosMaxVanish = 4
