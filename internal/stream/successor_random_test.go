package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
)

// faultStore is the in-memory store of the randomised test, failing calls
// at random while its faults are on: a PUT, GET or LIST fails with
// probability 1/12 without doing anything, and a PUT lands and still
// reports an error with probability 1/24. Every call whose ctx has ended
// fails with the ctx's error and does nothing, as a real store's does.
type faultStore struct {
	*objstore.Mem
	mu  sync.Mutex
	rng *rand.Rand
	on  bool
}

var (
	errInjected = errors.New("injected store failure")
	errLanded   = errors.New("injected: the put landed, its answer was lost")
)

// roll returns a number in [0, n) from the store's generator, or -1 while
// its faults are off (the generator is then not used).
func (s *faultStore) roll(n int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.on {
		return -1
	}
	return s.rng.Intn(n)
}

func (s *faultStore) setFaults(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.on = on
}

func (s *faultStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch s.roll(24) {
	case 0, 1:
		return fmt.Errorf("put %s: %w", key, errInjected)
	case 2:
		if err := s.Mem.PutIfAbsent(ctx, key, data, crc); err != nil {
			return err
		}
		return fmt.Errorf("put %s: %w", key, errLanded)
	}
	return s.Mem.PutIfAbsent(ctx, key, data, crc)
}

func (s *faultStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if s.roll(12) == 0 {
		return nil, 0, fmt.Errorf("get %s: %w", key, errInjected)
	}
	return s.Mem.Get(ctx, key)
}

func (s *faultStore) Head(ctx context.Context, key string) (int64, uint32, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	return s.Mem.Head(ctx, key)
}

func (s *faultStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.roll(12) == 0 {
		return nil, fmt.Errorf("list %s: %w", prefix, errInjected)
	}
	return s.Mem.List(ctx, prefix)
}

// randomActor is one writer of the randomised test: a Log of the stream,
// reopened at a restart, writing what the pod of its epoch sends.
type randomActor struct {
	id   int
	log  *Log
	hook *hookSlot

	mu     sync.Mutex
	sleeps int
	cancel context.CancelFunc

	// tried is the actor's last epoch start; while it is pending the
	// actor retries exactly it.
	tried epochStart
}

// sleep is the actor's Options.Sleep: it returns at once, and on its third
// call within a step it cancels the step's ctx, so that no step waits.
func (a *randomActor) sleep(ctx context.Context, _ time.Duration) error {
	a.mu.Lock()
	a.sleeps++
	n, cancel := a.sleeps, a.cancel
	a.mu.Unlock()
	if n >= 3 && cancel != nil {
		cancel()
	}
	return ctx.Err()
}

// step returns the ctx of the actor's next step.
func (a *randomActor) step() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	a.mu.Lock()
	a.sleeps, a.cancel = 0, cancel
	a.mu.Unlock()
	return ctx, cancel
}

func (a *randomActor) options() Options {
	clock := &fakeClock{t: time.Unix(1_000_000, 0)} // never advances: the flusher never flushes
	return Options{Now: clock.Now, Sleep: a.sleep, SuccessorHook: a.hook.call}
}

// open (re)opens the actor's Log; an open failed by an injected failure is
// tried again, up to 20 times, and any other failure is returned at once.
func (a *randomActor) open(t *testing.T, s objstore.Store, mode Mode) error {
	t.Helper()
	var err error
	for range 20 {
		var l *Log
		if l, err = Open(context.Background(), s, testPrefix, testKey, mode, a.options()); err == nil {
			a.log = l
			return nil
		}
		if !errors.Is(err, errInjected) {
			return err
		}
	}
	return err
}

// allowedStart returns an offset at which l's mode lets it start an epoch:
// 0 in atomic mode (an atomic attempt starts over); in checkpoint mode one
// between Released (and the trim point) and Durable.
func allowedStart(rng *rand.Rand, l *Log, mode Mode) uint64 {
	if mode == ModeAtomic {
		return 0
	}
	lo, hi := max(l.Released(), l.TrimPoint()), l.Durable()
	if hi <= lo {
		return lo
	}
	return lo + uint64(rng.Int63n(int64(hi-lo)+1))
}

// podBytes returns the bytes [from, to) that the pod of epoch sends: a
// function of the epoch and the offset, so that every Log writing the
// epoch writes the same bytes at the same offsets, resends included.
func podBytes(epoch int, from, to uint64) []byte {
	out := make([]byte, 0, to-from)
	for off := from; off < to; off++ {
		out = append(out, byte(uint64(epoch)*31+off*7+off/251))
	}
	return out
}

// pods is what the pod of each epoch has done: one epoch is one attempt is
// one pod, whichever Logs (coordinators) serve it.
type pods struct {
	sent  map[int]uint64 // the highest offset the epoch's pod sent to any Log
	ended map[int]bool   // the pod sent its end of stream
}

// sentOf returns sent[epoch], first set from l, a Log that writes the
// epoch: the pod has sent nothing past where the epoch starts.
func (p *pods) sentOf(epoch int, l *Log) uint64 {
	if s, ok := p.sent[epoch]; ok {
		return s
	}
	at, ok := l.EpochStart(epoch)
	if !ok {
		at = l.Durable()
	}
	p.sent[epoch] = at
	return at
}

// storeHoldsAll reports whether the store (read through m, without faults)
// holds all the pod of epoch sent: its view ends at sent and epoch is its
// newest. SealNewest (the coordinator's sealRemaining) runs only after
// another port of the node was sealed by the epoch, and that end of stream
// flushed every port first, so the store already holds the epoch's whole
// output; the sealing Log's own view may still be behind it.
func storeHoldsAll(t *testing.T, m *objstore.Mem, epoch int, sent uint64) bool {
	t.Helper()
	objs, err := m.List(context.Background(), PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	ix, _, err := readView(context.Background(), m, testPrefix, testKey, objs, nil)
	if err != nil {
		return false // invariant 1 reports a stream that does not build
	}
	return ix.MaxEpoch == epoch && ix.End == sent
}

// writing returns the epoch l writes (its last StartEpoch or ResumeEpoch),
// 0 if none.
func writing(l *Log) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.epoch
}

// TestSuccessorRandom runs three writers on one stream with injected store
// failures, writers that stop between two writes and writers that act in
// the middle of another's epoch start or seal, and checks what the
// design promises of the store whatever happened: it builds, a seal's
// length is its view's end, no epoch has two successors, a new writer can
// always go on or finds it sealed, and every writer that is not fenced
// finds what it released unchanged.
func TestSuccessorRandom(t *testing.T) {
	// floor is the fewest actors invariant 5 must compare over the run, so
	// that it cannot cover nothing silently: under half of what the run
	// compared when it was set (233 actors for 300 seeds, 31 for the 40 of
	// -short).
	seeds, steps, floor := 300, 80, 110
	if testing.Short() {
		seeds, floor = 40, 15
	}
	// ran counts the seeds that ran: -run may keep only some of them (as
	// when a failing seed is reproduced), and the floor holds for all.
	var c compared
	ran := 0
	for seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			ran++
			runSuccessorRandom(t, int64(seed), steps, &c)
		})
	}
	t.Logf("invariant 5 compared %d actors and %d bytes over %d of %d seeds; %d steps ran inside another's start or seal",
		c.actors, c.bytes, ran, seeds, c.nested)
	if ran == seeds && !t.Failed() {
		require.GreaterOrEqual(t, c.actors, floor, "invariant 5 compared too few actors")
	}
}

// compared counts what invariant 5 compared: actors not fenced at the end
// whose released range was not empty, and the bytes of those ranges. It
// also counts the steps that ran inside another actor's start or seal.
type compared struct {
	actors int
	bytes  int
	nested int
}

func runSuccessorRandom(t *testing.T, seed int64, steps int, c *compared) {
	rng := rand.New(rand.NewSource(seed))
	store := &faultStore{Mem: objstore.NewMem(), rng: rand.New(rand.NewSource(seed*7919 + 1)), on: true}
	mode := []Mode{ModeCheckpoint, ModeAtomic}[rng.Intn(2)]
	var trace []string
	logf := func(format string, args ...any) { trace = append(trace, fmt.Sprintf(format, args...)) }
	defer func() {
		if t.Failed() {
			t.Logf("seed %d, mode %s; steps:", seed, mode)
			for _, line := range trace {
				t.Log(line)
			}
		}
	}()

	actors := make([]*randomActor, 3)
	for i := range actors {
		actors[i] = &randomActor{id: i, hook: &hookSlot{}}
		require.NoError(t, actors[i].open(t, store, mode))
	}
	defer func() {
		for _, a := range actors {
			if a.log != nil {
				_ = a.log.Close()
			}
		}
	}()

	startPoints := []string{PointStartKey, PointStartMarker, PointStartList}
	sealPoints := []string{PointSealKey, PointSealMarker}
	// doStep runs one step of an actor; it is set below, as the hooks that
	// stopper arms call it.
	var doStep func(step string, a *randomActor, nested bool)
	// stopper arms a's hook for one start or seal. With probability 1/4 it
	// cancels the step's ctx at one of points: the writer stops between two
	// writes. Unless the step is itself nested, at every point the hook is
	// called at it runs, with probability 1/6, one step of another actor
	// before the operation goes on: another writer acts between this one's
	// listing and its key write, or between its key and its marker. That
	// actor uses its own Log, never a's, whose write token the operation
	// holds; its step does not nest again.
	stopper := func(step string, a *randomActor, cancel context.CancelFunc, points []string, nested bool) string {
		stopAt, what := "", ""
		if rng.Intn(4) == 0 {
			stopAt = points[rng.Intn(len(points))]
			what = ", stops at " + stopAt
		}
		if stopAt == "" && nested {
			a.hook.set(nil)
			return what
		}
		stopped := false
		a.hook.set(func(_ Key, point string) {
			if !nested && rng.Intn(6) == 0 {
				others := make([]*randomActor, 0, len(actors)-1)
				for _, o := range actors {
					if o != a {
						others = append(others, o)
					}
				}
				b := others[rng.Intn(len(others))]
				logf("%s: actor %d at %s: actor %d acts", step, a.id, point, b.id)
				doStep(step+"."+point, b, true)
			}
			if point == stopAt && !stopped {
				stopped = true
				cancel()
			}
		})
		return what
	}

	pod := &pods{sent: map[int]uint64{}, ended: map[int]bool{}}
	// send appends what the pod of the epoch a's Log writes sends from the
	// Log's Next, 1 to 200 bytes: a resend below sent[E], new bytes beyond
	// it only while the pod has not ended; then it flushes.
	send := func(step string, a *randomActor, ctx context.Context) {
		l := a.log
		e := writing(l)
		if e == 0 {
			logf("%s: actor %d writes no epoch: nothing to send", step, a.id)
			return
		}
		next := l.Next()
		end := next + uint64(1+rng.Intn(200))
		if sent := pod.sentOf(e, l); pod.ended[e] {
			end = min(end, sent)
		}
		var aerr error
		if end > next {
			if aerr = l.Append(next, podBytes(e, next, end)); aerr == nil && end > pod.sent[e] {
				pod.sent[e] = end
			}
		}
		ferr := l.Flush(ctx)
		logf("%s: actor %d (epoch %d, sent %d, ended %v) appends [%d,%d) (%v) and flushes: %v; durable %d",
			step, a.id, e, pod.sent[e], pod.ended[e], next, max(end, next), aerr, ferr, l.Durable())
	}

	doStep = func(step string, a *randomActor, nested bool) {
		if nested {
			c.nested++
		}
		ctx, cancel := a.step()
		defer cancel()
		l := a.log
		switch op := rng.Intn(20); {
		case op < 6:
			send(step, a, ctx)
		case op < 7:
			// A reconnect: a Log that writes no epoch resumes the newest it
			// knows.
			e := l.MaxEpoch()
			if writing(l) != 0 || e == 0 {
				logf("%s: actor %d: nothing to resume", step, a.id)
				break
			}
			err := l.ResumeEpoch(ctx, e)
			logf("%s: actor %d resumes epoch %d: %v; durable %d", step, a.id, e, err, l.Durable())
		case op < 9:
			if mode != ModeCheckpoint {
				logf("%s: actor %d: no release in atomic mode", step, a.id)
				break
			}
			off := uint64(rng.Int63n(int64(l.Durable()) + 1))
			l.Release(off)
			logf("%s: actor %d releases to %d: released %d", step, a.id, off, l.Released())
		case op < 13:
			p := epochStart{epoch: l.MaxEpoch() + 1}
			if l.StartPending() {
				p = a.tried
			} else {
				p.at = allowedStart(rng, l, mode)
			}
			a.tried = p
			stop := stopper(step, a, cancel, startPoints, nested)
			err := l.StartEpoch(ctx, p.epoch, p.at)
			a.hook.set(nil)
			logf("%s: actor %d starts epoch %d at %d%s: %v; pending %v", step, a.id, p.epoch, p.at, stop, err, l.StartPending())
		case op < 15:
			err := l.SettleStart(ctx, math.MaxInt)
			logf("%s: actor %d settles: %v; pending %v, max epoch %d", step, a.id, err, l.StartPending(), l.MaxEpoch())
		case op < 17:
			err := l.Refresh(ctx)
			logf("%s: actor %d refreshes: %v; durable %d, max epoch %d", step, a.id, err, l.Durable(), l.MaxEpoch())
		case op < 18:
			// A retried pending seal is always allowed. Seal is the end of
			// stream of the pod of the epoch the Log writes, which names
			// its whole length: only when the Log holds all the pod sent.
			// SealNewest, by a Log that writes no epoch, completes an epoch
			// whose pod has ended and whose whole output the store holds
			// (the coordinator's sealRemaining; see storeHoldsAll).
			seal, what := l.Seal, "seals"
			e := writing(l)
			switch {
			case l.SealPending():
				what = "retries its pending seal"
			case e != 0 && l.Next() == pod.sentOf(e, l):
				pod.ended[e] = true
			case e != 0:
				send(step, a, ctx)
				return
			case l.MaxEpoch() != 0 && pod.ended[l.MaxEpoch()] && storeHoldsAll(t, store.Mem, l.MaxEpoch(), pod.sent[l.MaxEpoch()]):
				seal, what = l.SealNewest, "seals the newest epoch"
			default:
				logf("%s: actor %d writes no epoch, and the newest epoch's pod has not ended or the store does not hold all it sent: no seal", step, a.id)
				return
			}
			stop := stopper(step, a, cancel, sealPoints, nested)
			err := seal(ctx)
			a.hook.set(nil)
			sealed, length := l.Sealed()
			logf("%s: actor %d (epoch %d) %s%s: %v; sealed %v at %d, pending %v", step, a.id, e, what, stop, err, sealed, length, l.SealPending())
		default:
			require.NoError(t, l.Close())
			err := a.open(t, store, mode)
			require.NoError(t, err, "step %s: actor %d reopens", step, a.id)
			logf("%s: actor %d restarts: durable %d, max epoch %d", step, a.id, a.log.Durable(), a.log.MaxEpoch())
		}
	}
	for step := range steps {
		doStep(strconv.Itoa(step), actors[rng.Intn(len(actors))], false)
	}

	// The end: no more faults. Every actor's readable bytes first, as its
	// readers would have been served them; then each actor looks at the
	// store (its writes in flight finished, its view refreshed), which
	// fences it when the store differs from what it released.
	store.setFaults(false)
	bg := context.Background()
	type served struct {
		from uint64
		data []byte
		err  error
	}
	got := make([]served, len(actors))
	for i, a := range actors {
		if a.log.Fenced() {
			continue
		}
		from, to := a.log.TrimPoint(), a.log.Released()
		rctx, rcancel := context.WithTimeout(bg, waitFor)
		got[i].from = from
		for off := from; off < to; {
			p, err := a.log.ReadAt(rctx, off, int(to-off))
			if err != nil {
				got[i].err = fmt.Errorf("read at %d of [%d,%d): %w", off, from, to, err)
				break
			}
			require.NotEmpty(t, p, "actor %d: ReadAt at %d of [%d,%d) returned nothing and no error", a.id, off, from, to)
			got[i].data = append(got[i].data, p...)
			off += uint64(len(p))
		}
		rcancel()
	}
	// Every write in flight is finished before any actor looks: a settle
	// may write a marker that cuts what another actor released.
	for _, a := range actors {
		ctx, cancel := a.step()
		ferr := a.log.Flush(ctx)
		serr := a.log.SettleStart(ctx, math.MaxInt)
		var sealErr error
		if a.log.SealPending() {
			sealErr = a.log.Seal(ctx)
		}
		cancel()
		logf("end: actor %d flushes (%v), settles (%v), seals if pending (%v)", a.id, ferr, serr, sealErr)
	}
	for _, a := range actors {
		ctx, cancel := a.step()
		err := a.log.Refresh(ctx)
		cancel()
		logf("end: actor %d refreshes (%v): fenced %v, released %d", a.id, err, a.log.Fenced(), a.log.Released())
	}

	// 1. The stream builds, and a fresh Log opens on it.
	port := PortPrefix(testPrefix, testKey)
	objs, err := store.List(bg, port)
	require.NoError(t, err)
	ix, _, err := readView(bg, store, testPrefix, testKey, objs, nil)
	require.NoError(t, err, "the stream builds")
	sealed, err := readSealed(bg, store, testPrefix, testKey, objs, ix)
	require.NoError(t, err)
	fresh, err := Open(bg, store, testPrefix, testKey, mode, Options{Sleep: func(ctx context.Context, _ time.Duration) error { return ctx.Err() }})
	require.NoError(t, err, "a fresh Log opens")
	_ = fresh.Close()
	final := validBytes(t, store, ix)

	// 2. A sealed stream's length is its view's end.
	next, found, err := readSuccessor(bg, store, testPrefix, testKey, objs, ix.MaxEpoch)
	require.NoError(t, err)
	if found && next.Sealed {
		require.True(t, sealed)
		require.Equal(t, ix.End, next.Length, "the key of the newest epoch seals at the view's end")
	}
	if has(objs, SealedKey(testPrefix, testKey)) {
		body, _, err := store.Get(bg, SealedKey(testPrefix, testKey))
		require.NoError(t, err)
		length, _, err := ParseSealedMarker(body)
		require.NoError(t, err)
		require.True(t, sealed, "sealed.json is listed")
		require.Equal(t, ix.End, length, "sealed.json seals at the view's end")
	}

	// 3. Nothing follows an epoch but what its successor key says.
	for _, o := range objs {
		pred, ok := ParseSuccessorKey(o.Key)
		if !ok {
			continue
		}
		body, _, err := store.Get(bg, o.Key)
		require.NoError(t, err)
		s, err := ParseSuccessor(body)
		require.NoError(t, err, o.Key)
		if s.Sealed {
			for e := range ix.EpochStart {
				require.LessOrEqual(t, e, pred, "%s says %s, and epoch %d has a marker", o.Key, s, e)
			}
			require.LessOrEqual(t, ix.MaxEpoch, pred, "%s says %s, and epoch %d is in the view", o.Key, s, ix.MaxEpoch)
			continue
		}
		lowest := 0
		for e := range ix.EpochStart {
			if e > pred && (lowest == 0 || e < lowest) {
				lowest = e
			}
		}
		if lowest != 0 {
			require.Equal(t, s.Epoch, lowest, "%s says %s, and the lowest epoch above %d is %d", o.Key, s, pred, lowest)
		}
		if at, ok := ix.EpochStart[s.Epoch]; ok {
			require.Equal(t, s.At, at, "%s says %s, and epoch %d's marker is at %d", o.Key, s, s.Epoch, at)
		}
	}

	// 5. Every actor that is not fenced finds what it released unchanged.
	for i, a := range actors {
		if a.log.Fenced() {
			continue
		}
		g := got[i]
		require.NoError(t, g.err, "actor %d reads what it released", a.id)
		to := g.from + uint64(len(g.data))
		require.LessOrEqual(t, to, ix.End, "actor %d released up to %d, the stream ends at %d", a.id, to, ix.End)
		require.True(t, bytes.Equal(final[g.from-ix.Start:to-ix.Start], g.data),
			"actor %d: what it released in [%d,%d) differs from the final stream", a.id, g.from, to)
		if len(g.data) > 0 {
			c.actors++
			c.bytes += len(g.data)
		}
	}

	// 4. A new Log either finds the stream sealed or starts a higher epoch,
	// in at most 3 tries.
	n := &randomActor{id: len(actors), hook: &hookSlot{}}
	require.NoError(t, n.open(t, store, mode))
	defer func() { _ = n.log.Close() }()
	ok := false
	for try := 0; try < 3 && !ok; try++ {
		if s, _ := n.log.Sealed(); s {
			ok = true
			break
		}
		ctx, cancel := n.step()
		serr := n.log.SettleStart(ctx, math.MaxInt)
		rerr := n.log.Refresh(ctx)
		if s, _ := n.log.Sealed(); s {
			cancel()
			ok = true
			break
		}
		epoch, at := n.log.MaxEpoch()+1, allowedStart(rng, n.log, mode)
		err := n.log.StartEpoch(ctx, epoch, at)
		cancel()
		logf("end: a new Log settles (%v), refreshes (%v), starts epoch %d at %d: %v", serr, rerr, epoch, at, err)
		ok = err == nil
	}
	if !ok {
		ok, _ = n.log.Sealed()
	}
	require.True(t, ok, "a new Log neither finds the stream sealed nor starts a higher epoch")
}

// has reports whether objs holds key.
func has(objs []objstore.ObjectInfo, key string) bool {
	for _, o := range objs {
		if o.Key == key {
			return true
		}
	}
	return false
}
