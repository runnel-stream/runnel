package trimchaos

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/harness"
)

// chaosScale is how much TestTrimUnderChaos moves.
type chaosScale struct {
	bytes, rate uint64
}

// chaosScaleOf is the default form, 1 GiB at 16 MiB/s (about a minute, in
// the whole suite), or with envFull set the long form, 4 GiB at 32 MiB/s.
func chaosScaleOf() chaosScale {
	if os.Getenv(envFull) != "" {
		return chaosScale{bytes: 4 << 30, rate: 32 << 20}
	}
	return chaosScale{bytes: 1 << 30, rate: 16 << 20}
}

const (
	// killEvery is the time between two kills.
	killEvery = 5 * time.Second
	// minFree is the free space the long form needs where the local MinIO
	// keeps its data (the rules: 50 GiB before a run writing more than
	// 4 GiB); it aborts below half of it.
	minFree = 50 << 30
	// obsEvery paces the trim watcher's looks.
	obsEvery = 250 * time.Millisecond
	// maxListErrors is how many samples in a row may fail before the test
	// is aborted (a store that cannot be listed cannot be watched).
	maxListErrors = 10
)

// envDataDir names the directory where the local MinIO keeps its data, for
// the long form's free-space check; by default bin/minio-data under the
// module root, where the controller's MinIO keeps it.
var envDataDir = names.EnvPrefix + "TRIMCHAOS_DATA_DIR"

func dataDir(t *testing.T) string {
	if d := os.Getenv(envDataDir); d != "" {
		return d
	}
	wd, err := os.Getwd()
	require.NoError(t, err)
	return filepath.Join(wd, "..", "..", "bin", "minio-data")
}

// span is a period in which the trim points could not move: from the
// run's start, or a coordinator's kill, until both trim points had moved
// again.
type span struct{ from, to time.Time }

// watch looks at the store while a run goes on: every second a full
// sample (stored bytes, the bucket), every obsEvery the trim points and
// what the product's rule lets them reach (trimObs). It aborts the test
// (deleting what it wrote: the bucket goes at cleanup) when the bucket
// passes abortAt, when the store cannot be listed, in the long form when
// the disk fills, and as soon as a trim point has not reached, within
// trimWithin, what the store allowed it (the progress check).
type watch struct {
	t       *testing.T
	c       *harness.Cluster
	r       *harness.Run
	abortAt int64
	diskDir string // "" without a disk check
	rate    uint64 // soaksrc's pace, bytes per second

	mu       sync.Mutex
	samples  []sample
	obs      []trimObs
	lost     map[string]string // final errors of kind lost seen, per node
	aborted  string
	spanSeq  int  // moves at every begin and end of a span
	inSpan   bool // a span is open: trimming may be held up
	checked  int  // obs before it have had their requirement decided
	required [2]int

	abort, stop chan struct{}
	wg          sync.WaitGroup
}

// startWatch starts watching; a span is open (the start) until endSpan.
func startWatch(t *testing.T, c *harness.Cluster, r *harness.Run, rate uint64, abortAt int64, diskDir string) *watch {
	w := &watch{t: t, c: c, r: r, rate: rate, abortAt: abortAt, diskDir: diskDir, lost: map[string]string{},
		spanSeq: 1, inSpan: true, abort: make(chan struct{}), stop: make(chan struct{})}
	w.wg.Add(2)
	go w.sampleLoop()
	go w.observeLoop()
	t.Cleanup(w.end)
	return w
}

func (w *watch) beginSpan() {
	w.mu.Lock()
	w.spanSeq++
	w.inSpan = true
	w.mu.Unlock()
}

func (w *watch) endSpan() {
	w.mu.Lock()
	w.spanSeq++
	w.inSpan = false
	w.mu.Unlock()
}

// failLocked aborts the test with why. The caller holds w.mu.
func (w *watch) failLocked(why string) {
	if w.aborted == "" {
		w.aborted = why
		close(w.abort)
		go w.r.Stop()
	}
}

func (w *watch) stopped() bool {
	select {
	case <-w.stop:
		return true
	case <-w.abort:
		return true
	default:
		return false
	}
}

func (w *watch) sampleLoop() {
	defer w.wg.Done()
	errs := 0
	for !w.stopped() {
		time.Sleep(time.Second)
		s, err := takeSample(w.c, w.r)
		lost := lostErrors(w.r)
		w.mu.Lock()
		for n, m := range lost {
			w.lost[n] = m
		}
		switch {
		case err != nil:
			if errs++; errs >= maxListErrors {
				w.failLocked(fmt.Sprintf("%d samples in a row failed; the last: %v", errs, err))
			}
		case s.bucket > w.abortAt:
			w.failLocked(fmt.Sprintf("the bucket holds %d bytes, more than four times the bound (%d)", s.bucket, w.abortAt))
		default:
			errs = 0
			w.samples = append(w.samples, s)
		}
		if w.diskDir != "" {
			if free, ok := freeSpace(w.diskDir); ok && free < minFree/2 {
				w.failLocked(fmt.Sprintf("%d bytes free on the disk, less than %d", free, minFree/2))
			}
		}
		w.mu.Unlock()
	}
}

func (w *watch) observeLoop() {
	defer w.wg.Done()
	for !w.stopped() {
		time.Sleep(obsEvery)
		w.mu.Lock()
		seq, in := w.spanSeq, w.inSpan
		w.mu.Unlock()
		o, err := observe(w.c, w.r)
		if err != nil {
			continue // the sampler aborts on a store that stays unlistable
		}
		w.mu.Lock()
		o.spanSeq, o.inSpan, o.spanSeqEnd = seq, in, w.spanSeq
		w.obs = append(w.obs, o)
		w.checkProgressLocked()
		w.mu.Unlock()
	}
}

// valid reports whether the requirement of look i applies at look j for
// soaksrc's stream (src) or par's records: no span opened or closed from
// the start of i to the end of j, none was open at i, and the node whose
// newest attempt decides the target (soaksrc, digest) has the same newest
// attempt (a new attempt holds the trim point until it has checkpointed:
// trimpoint.go, safeOffset and producerBound).
func valid(i, j trimObs, src bool) bool {
	if i.inSpan || i.spanSeq != j.spanSeqEnd {
		return false
	}
	if src {
		return i.srcOK && i.srcAttempt == j.srcAttempt
	}
	return i.parOK && i.digestAttempt == j.digestAttempt
}

// checkProgressLocked decides the requirements of the looks whose
// trimWithin has passed at the newest look: what the store allowed at a
// look's end must be trimmed (within the slack of trimObs) by the first
// look that starts trimWithin later. The caller holds w.mu.
func (w *watch) checkProgressLocked() {
	j := w.obs[len(w.obs)-1]
	for ; w.checked < len(w.obs)-1; w.checked++ {
		i := w.obs[w.checked]
		if j.at.Before(i.done.Add(trimWithin)) {
			return
		}
		if valid(i, j, true) {
			w.required[0]++
			if j.srcTrim+srcSlack < i.srcTarget {
				w.failLocked(fmt.Sprintf("trim progress: soaksrc's stream could be trimmed to %d at +%v but is trimmed to %d at +%v, %v later (allowed %v)",
					i.srcTarget, w.since(i.done), j.srcTrim, w.since(j.at), j.at.Sub(i.done).Round(time.Millisecond), trimWithin))
				return
			}
		}
		if valid(i, j, false) {
			w.required[1]++
			if j.parTrim+parSlack < i.parTarget {
				w.failLocked(fmt.Sprintf("trim progress: par's records could be trimmed to %d at +%v but are trimmed to %d at +%v, %v later (allowed %v)",
					i.parTarget, w.since(i.done), j.parTrim, w.since(j.at), j.at.Sub(i.done).Round(time.Millisecond), trimWithin))
				return
			}
		}
	}
}

func (w *watch) since(at time.Time) time.Duration {
	if len(w.obs) == 0 {
		return 0
	}
	return at.Sub(w.obs[0].at).Round(time.Millisecond)
}

// delays is, for soaksrc's stream and par's records, the longest time a
// valid requirement took to be met, as logged figures.
func (w *watch) delays() (src, par time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for a, i := range w.obs {
		for _, j := range w.obs[a+1:] {
			if !valid(i, j, true) {
				break
			}
			if j.srcTrim+srcSlack >= i.srcTarget {
				src = max(src, j.at.Sub(i.done))
				break
			}
		}
		for _, j := range w.obs[a+1:] {
			if !valid(i, j, false) {
				break
			}
			if j.parTrim+parSlack >= i.parTarget {
				par = max(par, j.at.Sub(i.done))
				break
			}
		}
	}
	return src, par
}

// end stops the watching and waits for it.
func (w *watch) end() {
	select {
	case <-w.stop:
	default:
		close(w.stop)
	}
	w.wg.Wait()
}

// check fails the test if the watch aborted it.
func (w *watch) check() {
	w.t.Helper()
	select {
	case <-w.abort:
		w.mu.Lock()
		why := w.aborted
		w.mu.Unlock()
		w.t.Fatalf("aborted: %s", why)
	default:
	}
}

// waitFor polls cond every pollEvery until it holds, failing after timeout
// or when the watch aborts.
func (w *watch) waitFor(timeout time.Duration, what string, cond func() bool) {
	w.t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		w.check()
		if time.Now().After(deadline) {
			w.t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(pollEvery)
	}
}

func (w *watch) all() []sample {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.samples)
}

// resumed is what awaitResume saw, as offsets from its start.
type resumed struct {
	gate                           time.Time // when the owner's trim gate is open at the latest
	srcCkpt, digestCkpt, parCommit time.Time // the first such event at the owner
	srcAllowed, parAllowed         time.Time // the first look allowing a trim past the baseline
	srcAllowDue, parAllowDue       time.Time // by when the store must allow it (allowWithin)
	srcMoved, parMoved             time.Time
	srcDue, parDue                 time.Time
	srcEnded                       bool // soaksrc ended before everything was seen
	late                           bool // a trim came after it was due, or not at all
}

// awaitResume waits, after the run's start or a coordinator's kill, until
// both trim points have passed their values src0 and par0 (read once the
// owner serves), and requires each to have done so in time: trimWithin
// after the last of the events from which the owner can make that trim.
//
//   - Its gate is open: at the latest gate (the owner's process started
//     serving at most then, and its settle period begins when it first
//     sees every member announce the capability).
//   - It holds the nodes whose state a decision reads: soaksrc (its Log,
//     for soaksrc's stream) and digest have stored a checkpoint there (the
//     owner's status, LastCheckpoint), and par has committed a batch there
//     (its Committed grows past what the owner first reports: par is
//     loaded and leasing there).
//   - The store allows the trim: a look (observe) shows what the rule lets
//     the trim point reach past its baseline by more than the slack. For
//     soaksrc's stream this is where par's in-order release matters: a
//     batch still leased by a replica of the old owner holds every later
//     release back (until the replica claims it again at the new owner or
//     its lease expires), however many later batches commit.
//
// soaksrc's stream waits for the gate, soaksrc and the store; par's records
// for the gate, digest, par and the store.
//
// The store's allowance is bounded too, from the owner's events (the gate,
// the consumer's or producer's first checkpoint there, par's first commit
// there): allowWithin later at the latest. Until then the span is open and
// the progress check suspended, so an allowance that never came, or came
// late, would pass unseen.
func (w *watch) awaitResume(owner int, gate time.Time, src0, par0 uint64, initial bool) resumed {
	w.t.Helper()
	res := resumed{gate: gate}
	committed := int64(-1)
	if initial {
		committed = 0
	}
	w.waitFor(60*time.Second, fmt.Sprintf("trimming at coordinator %d", owner), func() bool {
		now := time.Now()
		if st, ok, err := w.r.StatusAt(owner, "soaksrc"); err == nil && ok && res.srcCkpt.IsZero() && !st.LastCheckpoint.IsZero() {
			res.srcCkpt = now
		}
		if st, ok, err := w.r.StatusAt(owner, "digest"); err == nil && ok && res.digestCkpt.IsZero() && !st.LastCheckpoint.IsZero() {
			res.digestCkpt = now
		}
		if st, ok, err := w.r.StatusAt(owner, "par"); err == nil && ok && st.Parallel != nil && res.parCommit.IsZero() {
			switch {
			case committed < 0:
				committed = st.Parallel.Committed
			case st.Parallel.Committed > committed:
				res.parCommit = now
			}
		}
		if o, err := observe(w.c, w.r); err == nil {
			if res.srcMoved.IsZero() && o.srcTrim > src0 {
				res.srcMoved = o.at
			}
			if res.parMoved.IsZero() && o.parTrim > par0 {
				res.parMoved = o.at
			}
			if res.srcAllowed.IsZero() && o.srcOK && o.srcTarget > src0+srcSlack {
				res.srcAllowed = o.done
			}
			if res.parAllowed.IsZero() && o.parOK && o.parTarget > par0+parSlack {
				res.parAllowed = o.done
			}
		}
		now = time.Now()
		// The allowance is due allowWithin after the owner's events, unless
		// the data ended (nothing more is allowed then: see srcEnded).
		ended := w.r.NodeDone("soaksrc")
		if from := latest(gate, res.srcCkpt, res.parCommit); !from.IsZero() && !ended {
			res.srcAllowDue = from.Add(w.allowWithin(srcSlack))
			if (res.srcAllowed.IsZero() && now.After(res.srcAllowDue)) || res.srcAllowed.After(res.srcAllowDue) {
				res.late = true
			}
		}
		if from := latest(gate, res.digestCkpt, res.parCommit); !from.IsZero() && !ended {
			res.parAllowDue = from.Add(w.allowWithin(parSlack))
			if (res.parAllowed.IsZero() && now.After(res.parAllowDue)) || res.parAllowed.After(res.parAllowDue) {
				res.late = true
			}
		}
		// Due as soon as its events are seen. A miss is watched for a
		// while longer, so that the failure says when (or whether) the
		// trim came.
		if from := latest(gate, res.srcCkpt, res.srcAllowed); !from.IsZero() {
			res.srcDue = from.Add(trimWithin)
			if (res.srcMoved.IsZero() && now.After(res.srcDue)) || res.srcMoved.After(res.srcDue) {
				res.late = true
			}
		}
		if from := latest(gate, res.digestCkpt, res.parCommit, res.parAllowed); !from.IsZero() {
			res.parDue = from.Add(trimWithin)
			if (res.parMoved.IsZero() && now.After(res.parDue)) || res.parMoved.After(res.parDue) {
				res.late = true
			}
		}
		if res.late && (now.After(latestSeen(res.srcDue, res.parDue, res.srcAllowDue, res.parAllowDue).Add(lateWatch)) ||
			!res.srcMoved.IsZero() && !res.parMoved.IsZero()) {
			return true
		}
		seen := !res.srcDue.IsZero() && !res.parDue.IsZero()
		if !seen && ended {
			res.srcEnded = true // the data ended: nothing more may be allowed
			return true
		}
		return seen && !res.srcMoved.IsZero() && !res.parMoved.IsZero()
	})
	if res.late {
		for _, n := range soakNodeIDs {
			st, ok, err := w.r.StatusAt(owner, n)
			w.t.Logf("late trim: coordinator %d's status of %s: found %v, err %v: %+v", owner, n, ok, err, st)
		}
		o, err := observe(w.c, w.r)
		w.t.Fatalf("trimming at coordinator %d came late: %s (from the gate's latest opening %s); now trim points %d/%d, allowed %d/%d (%v)",
			owner, res.describe(gate.Add(-trimSettle)), gate.Format(time.StampMilli), o.srcTrim, o.parTrim, o.srcTarget, o.parTarget, err)
	}
	return res
}

// lateWatch is how long a late trim is still watched for.
const lateWatch = 5 * time.Second

// allowWithin is how long after the owner's events (its gate open, the
// checkpoint of the node whose position bounds the trim, par's first
// commit there) the store may take to allow a trim past the baseline by
// more than slack: par's in-order release waits for the batches the old
// owner's replicas held, claimed again or lapsed after the batch lease
// grace; the bounding node then checkpoints again after ckptBytes more,
// and slack beyond the baseline, at soaksrc's pace; and a look sees it
// within trimWithin (two trim intervals, a pass and a poll).
func (w *watch) allowWithin(slack uint64) time.Duration {
	return batchLeaseGrace + time.Duration(float64(ckptBytes+slack)/float64(w.rate)*float64(time.Second)) + trimWithin
}

// latestSeen is the latest of the ts that are seen (non-zero).
func latestSeen(ts ...time.Time) time.Time {
	var m time.Time
	for _, t := range ts {
		if t.After(m) {
			m = t
		}
	}
	return m
}

// latest is the latest of ts, or zero if any is zero (not seen yet).
func latest(ts ...time.Time) time.Time {
	var m time.Time
	for _, t := range ts {
		if t.IsZero() {
			return time.Time{}
		}
		if t.After(m) {
			m = t
		}
	}
	return m
}

// describe renders res relative to from.
func (res resumed) describe(from time.Time) string {
	d := func(t time.Time) string {
		if t.IsZero() {
			return "-"
		}
		return t.Sub(from).Round(time.Millisecond).String()
	}
	if res.srcEnded {
		return "the source ended first"
	}
	return fmt.Sprintf("gate %s, soaksrc ckpt %s, par commit %s, digest ckpt %s, allowed %s/%s (due %s/%s); trims moved %s/%s (due %s/%s)",
		d(res.gate), d(res.srcCkpt), d(res.parCommit), d(res.digestCkpt), d(res.srcAllowed), d(res.parAllowed),
		d(res.srcAllowDue), d(res.parAllowDue), d(res.srcMoved), d(res.parMoved), d(res.srcDue), d(res.parDue))
}

// requireTrimmedToTheEnd requires, once the run is done, each trimmed
// stream's trim point to reach (within its slack) what its producer's and
// consumers' last checkpoints allow, within trimWithin of the first look
// after the run: soaksrc's last checkpoint (every ckptBytes and a chunk of
// 64 KiB, so at least n minus that) bounds its stream, par having released
// everything; digest's last checkpoint (every ckptBytes and one read of
// 64 KiB) bounds par's records.
//
// The run is done: every checkpoint is stored and every batch released, so
// the last trims are due trimWithin after the first look, or after the
// owner's gate opened (gate) if that is later (a coordinator killed near
// the end).
func requireTrimmedToTheEnd(t *testing.T, c *harness.Cluster, r *harness.Run, n uint64, gate time.Time) trimObs {
	t.Helper()
	const lastCkpt = ckptBytes + 64<<10 // the most the last checkpoint is below the end
	var o trimObs
	var err error
	due := latestSeen(time.Now(), gate).Add(trimWithin)
	for {
		o, err = observe(c, r)
		require.NoError(t, err)
		if o.srcOK && o.parOK && o.srcTrim+srcSlack >= o.srcTarget && o.parTrim+parSlack >= o.parTarget {
			break
		}
		require.False(t, time.Now().After(due),
			"the end: trim points %d/%d, allowed %d (%v)/%d (%v)", o.srcTrim, o.parTrim, o.srcTarget, o.srcOK, o.parTarget, o.parOK)
		time.Sleep(pollEvery)
	}
	require.GreaterOrEqual(t, o.srcTarget+lastCkpt, n, "soaksrc's last checkpoint and par's release reach the end")
	require.GreaterOrEqual(t, o.parTarget+lastCkpt, n, "digest's last checkpoint reaches the end")
	return o
}

// victim kinds of the chaos.
const (
	killSource      = "soaksrc"
	killDigest      = "digest"
	killReplica     = "replica"
	killCoordinator = "coordinator"
)

// TestTrimUnderChaos (Task 11, design done criterion 6 scaled to a local
// run; rulings P19, P20): soaksrc, paced, → par (cat, 4 replicas) → digest,
// trimConsumed, a lag limit of 8 MiB on both edges, two coordinators. Every
// 5 s one of soaksrc, digest, a replica of par or the run's owner is
// killed (each kind once per round, in a random order). A killed owner is
// in turn restarted as the owner, or replaced: the membership drops it and
// the other coordinator takes the run over (a hand-over), the killed one
// restarting outside the membership.
//
// The run succeeds; the digest equals soak.Digest; no node ever ends with
// exit 89 or the final error lost; the nodes restarted after their input
// and output were trimmed; both an owner's restart and a hand-over
// happened, and after each, and at the start, both trim points move again
// by trimWithin after the events that allow it at the owner (awaitResume);
// in between, every trim point reaches what the store allows it within
// trimWithin (the watch's progress check) and at the end what the last
// checkpoints allow; the bytes stored under soaksrc's stream and under
// par's records, sampled every second, never exceed the bound of ruling
// P19 (with what flowed since a span began while it lasts); after the
// release with deleteAfter now and a sweep the run's prefix is empty.
func TestTrimUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("minutes of data flow")
	}
	sc := chaosScaleOf()
	t.Logf("%d bytes at %d bytes/s (set %s for the long form)", sc.bytes, sc.rate, envFull)
	diskDir := ""
	if os.Getenv(envFull) != "" {
		diskDir = dataDir(t)
		free, ok := freeSpace(diskDir)
		require.True(t, ok, "free space of %s (set %s)", diskDir, envDataDir)
		require.GreaterOrEqual(t, free, uint64(minFree), "free space before the long form")
	}
	c := startCluster(t)
	serving := [2]time.Time{time.Now(), time.Now()} // when each coordinator last started serving
	members := []int{0, 1}
	r := c.RunWith(soakNodes(c, sc.bytes, sc.rate), harness.RunOptions{TrimConsumed: true})
	started := time.Now()
	owner := c.OwnerOf(r, members...)
	base := bound(sc.rate, 0)
	w := startWatch(t, c, r, sc.rate, 4*2*base, diskDir)
	t.Logf("bound per stream without a span: %d bytes; owner coordinator %d; trims due %v after what allows them", base, owner, trimWithin)

	// trims lists the trim points, retrying a failed listing for as long
	// as the sampler tolerates failures (maxListErrors samples a second
	// apart): a zero read for a failed listing would make the baseline of
	// the next awaitResume 0, and its check pass at once.
	trims := func() (src, par uint64) {
		deadline := time.Now().Add(maxListErrors * time.Second)
		for {
			s, p, err := trimPoints(c, r)
			if err == nil {
				return s, p
			}
			require.False(t, time.Now().After(deadline), "listing the trim points: %v", err)
			time.Sleep(pollEvery)
		}
	}
	res := w.awaitResume(owner, serving[owner].Add(trimSettle), 0, 0, true)
	spans := []span{{started, time.Now()}}
	w.endSpan()
	t.Logf("the start: %s", res.describe(started))
	s0, p0 := trims()
	trimLog := []string{fmt.Sprintf("+%v %d/%d", time.Since(started).Round(time.Second), s0, p0)}

	rng := chaosRNG(t)
	kills := map[string]int{}
	afterTrim := map[string]int{} // node kills with both trim points non-zero at the time
	handovers, restarts := 0, 0
	var round, resumes []string
	next := time.Now().Add(killEvery)
	for !r.NodeDone("soaksrc") {
		w.check()
		select {
		case <-r.Done():
		case <-time.After(time.Until(next)):
		}
		if r.NodeDone("soaksrc") {
			break
		}
		select {
		case <-r.Done():
			w.check()
			require.NoError(t, r.Wait(0), "the run failed during the chaos")
		default:
		}
		next = time.Now().Add(killEvery)
		if len(round) == 0 {
			round = []string{killSource, killDigest, killReplica, killCoordinator}
			rng.Shuffle(len(round), func(i, j int) { round[i], round[j] = round[j], round[i] })
		}
		kind := round[0]
		round = round[1:]
		src, par := trims()
		trimLog = append(trimLog, fmt.Sprintf("+%v %d/%d", time.Since(started).Round(time.Second), src, par))
		switch kind {
		case killSource, killDigest:
			if r.Kill(kind) {
				kills[kind]++
				if src > 0 && par > 0 {
					afterTrim[kind]++
				}
				t.Logf("chaos: killed %s (attempt %d) at trim points %d/%d", kind, r.Attempts(kind), src, par)
			}
		case killReplica:
			slot := rng.IntN(replicas)
			if r.KillReplica("par", slot) {
				kills[kind]++
				if src > 0 && par > 0 {
					afterTrim[kind]++
				}
				t.Logf("chaos: killed par/r%d at trim points %d/%d", slot, src, par)
			}
		case killCoordinator:
			// Alternately the owner restarts as the owner, and the run is
			// handed over to the other coordinator.
			handover := kills[killCoordinator]%2 == 1
			kills[killCoordinator]++
			o := c.OwnerOf(r, members...)
			w.beginSpan()
			killed := time.Now()
			c.KillCoordinatorN(o)
			next := o
			if handover {
				next = 1 - o
				members = []int{next}
				c.SetMembersAll(next)
			}
			c.StartCoordinatorN(o)
			serving[o] = time.Now()
			// The baselines once nothing of the killed owner can land.
			src0, par0 := trims()
			res := w.awaitResume(next, serving[next].Add(trimSettle), src0, par0, false)
			// awaitResume saw the nodes checkpoint and par commit at next
			// (its own status); next alone holds the run.
			require.Equal(t, []int{next}, c.Holder(r), "the run's holder after %s", map[bool]string{true: "the hand-over", false: "the restart"}[handover])
			moved := res.srcMoved
			if res.parMoved.After(moved) {
				moved = res.parMoved
			}
			if res.srcEnded {
				moved = time.Now()
			}
			spans = append(spans, span{killed, moved})
			w.endSpan()
			what := fmt.Sprintf("restarted c%d as the owner", o)
			if handover {
				what = fmt.Sprintf("killed owner c%d, handed over to c%d", o, next)
			}
			if !res.srcEnded {
				if handover {
					handovers++
				} else {
					restarts++
				}
			}
			resumes = append(resumes, what+": "+res.describe(killed))
			t.Logf("chaos: %s", resumes[len(resumes)-1])
		}
	}
	t.Logf("chaos over after %v: kills %v, of them after trims %v", time.Since(started).Round(time.Second), kills, afterTrim)

	require.NoError(t, r.Wait(time.Duration(sc.bytes/sc.rate)*time.Second+3*time.Minute), "the run succeeds")
	took := time.Since(started)
	w.check()
	final := requireTrimmedToTheEnd(t, c, r, sc.bytes, serving[c.OwnerOf(r, members...)].Add(trimSettle))
	w.end()
	w.check()
	digestFrom := time.Now()
	want := wantLine(sc.bytes)
	t.Logf("soak.Digest of %d bytes took %v", sc.bytes, time.Since(digestFrom).Round(time.Millisecond))
	require.Equal(t, want, digestLine(r), "the digest is soaksrc's")
	requireNoFatalExit(t, r)
	w.mu.Lock()
	require.Empty(t, w.lost, "no node had the final error lost")
	required := w.required
	w.mu.Unlock()

	// Restarts after trims: every kind of node killed while its input and
	// output were trimmed, and restarted; the owner restarted and the run
	// handed over, each with trimming going on after it.
	for _, kind := range []string{killSource, killDigest, killReplica} {
		require.Positive(t, afterTrim[kind], "%s killed after the first trims", kind)
	}
	require.Positive(t, restarts, "the owner was restarted")
	require.Positive(t, handovers, "the run was handed over")
	require.GreaterOrEqual(t, r.Attempts("soaksrc"), 2)
	require.GreaterOrEqual(t, r.Attempts("digest"), 2)
	require.Greater(t, r.ReplicaStarts("par"), replicas)
	require.Positive(t, required[0], "soaksrc's trim progress was checked")
	require.Positive(t, required[1], "par's trim progress was checked")

	// Bounded throughout.
	samples := w.all()
	extra := func(at time.Time) time.Duration {
		for _, sp := range spans {
			if !at.Before(sp.from) && !at.After(sp.to) {
				return at.Sub(sp.from)
			}
		}
		return 0
	}
	var maxSrc, maxPar, maxBucket int64
	var worstSrc, worstPar float64 // highest share of its bound a sample reached
	for i, s := range samples {
		b := bound(sc.rate, extra(s.at))
		require.LessOrEqual(t, int64(s.srcStored), b, "sample %d (+%v): soaksrc's stream holds %d bytes, bound %d",
			i, s.at.Sub(started).Round(time.Millisecond), s.srcStored, b)
		require.LessOrEqual(t, int64(s.parStored), b, "sample %d (+%v): par's records hold %d bytes, bound %d",
			i, s.at.Sub(started).Round(time.Millisecond), s.parStored, b)
		maxSrc, maxPar, maxBucket = max(maxSrc, int64(s.srcStored)), max(maxPar, int64(s.parStored)), max(maxBucket, s.bucket)
		worstSrc = max(worstSrc, float64(s.srcStored)/float64(b))
		worstPar = max(worstPar, float64(s.parStored)/float64(b))
	}
	require.GreaterOrEqual(t, len(samples), int(took/time.Second)/2, "sampled about every second")
	require.Less(t, 8*maxSrc, int64(sc.bytes), "many times what is stored flowed")
	require.Less(t, 8*maxPar, int64(sc.bytes), "many times what is stored flowed")
	dSrc, dPar := w.delays()
	t.Logf("flowed %d bytes in %v; peak stored: soaksrc's stream %d (%.0f%% of its bound at worst), par's records %d (%.0f%%), bucket %d; bound without a span %d; %d samples",
		sc.bytes, took.Round(time.Second), maxSrc, 100*worstSrc, maxPar, 100*worstPar, maxBucket, base, len(samples))
	t.Logf("progress: %d/%d requirements checked, met at the latest %v/%v after the store allowed them (allowed %v)",
		required[0], required[1], dSrc.Round(time.Millisecond), dPar.Round(time.Millisecond), trimWithin)
	t.Logf("trim points (soaksrc's stream/par's records) at the kills: %s; at the end %d/%d (allowed %d/%d)",
		strings.Join(trimLog, ", "), final.srcTrim, final.parTrim, final.srcTarget, final.parTarget)
	t.Logf("coordinator kills (from the kill): %s", strings.Join(resumes, "; "))
	t.Logf("exit codes: soaksrc %v, digest %v, par %v", exitCounts(r.ExitCodes("soaksrc")), exitCounts(r.ExitCodes("digest")), exitCounts(r.ExitCodes("par")))

	// Released with deleteAfter now: one sweep later the run's prefix is
	// empty.
	c.Release(r, time.Now())
	prefix := coord.RunPrefix(c.Prefix(), harness.Namespace, r.Topology().RunUID)
	deadline := time.Now().Add(30 * time.Second)
	for {
		left, err := c.StoredBytes(prefix)
		if err == nil && left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run's prefix holds %d bytes 30 s after its release (%v)", left, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// exitCounts tallies exit codes, as "code×count".
func exitCounts(codes []int) string {
	n := map[int]int{}
	for _, c := range codes {
		n[c]++
	}
	keys := make([]int, 0, len(n))
	for k := range n {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, strconv.Itoa(k)+"×"+strconv.Itoa(n[k]))
	}
	return strings.Join(parts, " ")
}

// TestTrimEndless (Task 11 step 3, ruling P22): the same pipeline with an
// endless source for two minutes of wall time, undisturbed. Trimming
// starts in time and keeps up (the watch's progress check), the stored
// bytes stay within the bound, and they are flat: what is stored moves in
// steps of a checkpoint interval (the consumers' positions, and so the trim
// points, advance one checkpoint at a time) and of a segment (the trim
// point is rounded down to one), so single samples range over several
// steps; flat means no upward trend beyond one such step: for each of the
// two stores (soaksrc's stream, par's records), the median of the second
// half of the samples (from 30 s on) is at most the median of the first
// half plus one checkpoint interval and one segment. Then the run is
// stopped.
func TestTrimEndless(t *testing.T) {
	if testing.Short() {
		t.Skip("minutes of data flow")
	}
	const (
		rate = 16 << 20
		runs = 2 * time.Minute
	)
	c := startCluster(t)
	serving := time.Now()
	r := c.RunWith(soakNodes(c, 0, rate), harness.RunOptions{TrimConsumed: true})
	started := time.Now()
	base := bound(rate, 0)
	w := startWatch(t, c, r, rate, 4*2*base, "")
	res := w.awaitResume(c.OwnerOf(r, 0, 1), serving.Add(trimSettle), 0, 0, true)
	trimmedAt := time.Now()
	w.endSpan()
	t.Logf("the start: %s", res.describe(started))
	for time.Since(started) < runs {
		w.check()
		select {
		case <-r.Done():
			require.NoError(t, r.Wait(0), "the endless run failed")
			t.Fatal("the endless run ended")
		case <-time.After(time.Second):
		}
	}
	w.end()
	w.check()
	r.Stop()
	requireNoFatalExit(t, r)
	w.mu.Lock()
	required := w.required
	w.mu.Unlock()
	require.Positive(t, required[0], "soaksrc's trim progress was checked")
	require.Positive(t, required[1], "par's trim progress was checked")

	samples := w.all()
	var flat []sample
	for _, s := range samples {
		extra := time.Duration(0)
		if s.at.Before(trimmedAt) {
			extra = s.at.Sub(started)
		}
		b := bound(rate, extra)
		require.LessOrEqual(t, int64(s.srcStored), b, "soaksrc's stream at +%v", s.at.Sub(started))
		require.LessOrEqual(t, int64(s.parStored), b, "par's records at +%v", s.at.Sub(started))
		if s.at.Sub(started) >= 30*time.Second {
			flat = append(flat, s)
		}
	}
	require.GreaterOrEqual(t, len(flat), 60, "sampled every second from 30 s on")
	// Each store is its own staircase (soaksrc's stream, par's records),
	// so each is held to the rule on its own: their sum moves by up to two
	// steps.
	medianOf := func(ss []sample, of func(sample) uint64) float64 {
		vals := make([]float64, len(ss))
		for i, s := range ss {
			vals[i] = float64(of(s))
		}
		sort.Float64s(vals)
		return vals[len(vals)/2]
	}
	src := func(s sample) uint64 { return s.srcStored }
	par := func(s sample) uint64 { return s.parStored }
	half := len(flat) / 2
	step := float64(ckptBytes + segment)
	last := flat[len(flat)-1]
	dSrc, dPar := w.delays()
	var most float64
	for _, st := range []struct {
		name string
		of   func(sample) uint64
	}{{"soaksrc's stream", src}, {"par's records", par}} {
		first, second := medianOf(flat[:half], st.of), medianOf(flat[half:], st.of)
		lo, hi := float64(st.of(flat[0])), float64(st.of(flat[0]))
		for _, s := range flat {
			lo, hi = min(lo, float64(st.of(s))), max(hi, float64(st.of(s)))
		}
		most = max(most, first, second)
		t.Logf("endless: %s from 30 s on: median of the first half %.0f, of the second %.0f, min %.0f, max %.0f (step %.0f)",
			st.name, first, second, lo, hi, step)
		require.LessOrEqual(t, second, first+step, "%s flat: the second half's median within one checkpoint interval and one segment above the first's", st.name)
	}
	t.Logf("endless: %d bytes flowed in %v; bound per stream %d; trim points at the end %d/%d; progress %d/%d requirements, met at the latest %v/%v after allowed",
		last.srcEnd, runs, base, last.srcTrim, last.parTrim, required[0], required[1], dSrc.Round(time.Millisecond), dPar.Round(time.Millisecond))
	require.Greater(t, last.srcEnd, uint64(8*most), "many times what is stored flowed")
}
