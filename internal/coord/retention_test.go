package coord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

func TestEndedKey(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339Nano, s)
		require.NoError(t, err)
		return v
	}
	for _, c := range []struct {
		due  string
		want string
	}{
		{"2026-11-20T10:00:00Z", "p/ns/ended/20261120T10/uid-1"},
		{"2026-11-20T10:00:00.000000001Z", "p/ns/ended/20261120T10/uid-1"},
		{"2026-11-20T10:59:59Z", "p/ns/ended/20261120T10/uid-1"},
		{"2026-12-31T23:30:00Z", "p/ns/ended/20261231T23/uid-1"},
		{"2027-01-01T00:59:59.999Z", "p/ns/ended/20270101T00/uid-1"},
		{"2026-11-20T12:30:00+02:00", "p/ns/ended/20261120T10/uid-1"}, // 10:30 UTC
	} {
		due := at(c.due)
		key := EndedKey("p", "ns", due, "uid-1")
		require.Equal(t, c.want, key, c.due)
		ns, hour, uid, ok := ParseEndedKey("p", key)
		require.True(t, ok, key)
		require.Equal(t, "ns", ns)
		require.Equal(t, "uid-1", uid)
		require.Equal(t, time.UTC, hour.Location())
		require.False(t, hour.After(due), "the hour %s holds the due time %s", hour, due)
		require.Less(t, due.Sub(hour), time.Hour)
		require.Equal(t, key, EndedKey("p", ns, hour, uid), "the parsed hour names the same object")
	}
	require.True(t, strings.HasPrefix(EndedKey("p", "ns", time.Now(), "u"), EndedPrefix("p", "ns")))
	for _, key := range []string{
		"p/ns/ended/20261120T10",
		"p/ns/ended/20261120T10/",
		"p/ns/ended/20261120T10/uid/x",
		"p/ns/runs/20261120T10/uid",
		"q/ns/ended/20261120T10/uid",
		"p/ns/ended/2026112010/uid",
		"p/ns/ended/20261120T1/uid",
		"p/ns/ended/20261320T10/uid",
		"p/../ended/20261120T10/uid",
		"p//ended/20261120T10/uid",
	} {
		_, _, _, ok := ParseEndedKey("p", key)
		require.False(t, ok, key)
	}
}

// endedRecorder wraps a store: when the ended object of the test run is
// written it calls check, and it counts the writes after that one.
type endedRecorder struct {
	objstore.Store
	check func()
	ended atomic.Bool
	after atomic.Int64 // writes and deletions once the ended object exists
}

func (s *endedRecorder) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.Contains(key, "/"+endedDir+"/") {
		if s.check != nil {
			s.check()
		}
		err := s.Store.PutIfAbsent(ctx, key, data, crc)
		s.ended.Store(true)
		return err
	}
	if s.ended.Load() {
		s.after.Add(1)
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

func (s *endedRecorder) Delete(ctx context.Context, key string) error {
	if s.ended.Load() {
		s.after.Add(1)
	}
	return s.Store.Delete(ctx, key)
}

func (s *endedRecorder) DeleteMany(ctx context.Context, keys []string) error {
	if s.ended.Load() {
		s.after.Add(1)
	}
	return s.Store.DeleteMany(ctx, keys)
}

func testEnded(deleteAfter time.Time) *Ended {
	return &Ended{Run: "my-run", Phase: "Succeeded", EndedAt: deleteAfter.Add(-time.Hour), DeleteAfter: deleteAfter, Explicit: true}
}

// The release drops the run (sessions told, logs closed, janitor stopped,
// the run no longer held) and only then writes the ended object, once:
// a repeated release names the same object and writes nothing new.
func TestReleaseWritesEndedAfterDrop(t *testing.T) {
	rec := &endedRecorder{}
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		rec.Store = c.Store
		c.Store = rec
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(3000, 1))
	c.waitAck(out, 3000)
	r := e.srv.lookupRun(testNS, testRun)
	require.NotNil(t, r)
	checked := false
	rec.check = func() {
		checked = true
		require.Nil(t, e.srv.lookupRun(testNS, testRun), "the run is no longer held")
		r.mu.Lock()
		dropped := r.dropped
		r.mu.Unlock()
		require.True(t, dropped)
		select {
		case <-r.janitor.done:
		default:
			t.Error("the janitor still runs when the ended object is written")
		}
		select {
		case <-r.evicted:
		default:
			t.Error("the eviction has not finished when the ended object is written")
		}
	}

	due := time.Date(2026, 11, 27, 9, 15, 0, 0, time.UTC)
	ended := testEnded(due)
	require.NoError(t, e.srv.Release(context.Background(), testNS, testRun, ended))
	require.True(t, checked)
	c.expectError(wire.KindNotOwner)

	key := EndedKey("p", testNS, due, testRun)
	require.Equal(t, "p/ns/ended/20261127T09/r1", key)
	data, _, err := e.mem.Get(context.Background(), key)
	require.NoError(t, err)
	var got Ended
	require.NoError(t, json.Unmarshal(data, &got))
	require.Equal(t, *ended, got)
	require.Equal(t, []string{key}, e.mem.Keys(EndedPrefix("p", testNS)))

	puts := e.mem.Calls(objstore.OpPut)
	rec.check = nil
	require.NoError(t, e.srv.Release(context.Background(), testNS, testRun, ended))
	require.Equal(t, puts+1, e.mem.Calls(objstore.OpPut), "the repeat tries the same object once")
	require.Equal(t, []string{key}, e.mem.Keys(EndedPrefix("p", testNS)))
	require.Zero(t, rec.after.Load(), "nothing of the run is written or deleted after the ended object")
}

// A release without a body is today's eviction: no ended object.
func TestReleaseWithoutEnded(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	require.NoError(t, e.srv.Release(context.Background(), testNS, testRun, nil))
	c.expectError(wire.KindNotOwner)
	_, held := e.srv.RunStatus(testNS, testRun)
	require.False(t, held)
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))
	// The run is loaded again by a later HELLO, as after an eviction.
	c = dial(t, e.addr)
	c.hello(token("src", 1), true)
}

// A release that is not finished within its context writes no ended
// object; once the teardown has finished, a repeat writes it.
func TestReleaseUnfinishedWritesNothing(t *testing.T) {
	hs := &holdingStore{held: make(chan struct{}), release: make(chan struct{})}
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint), func(c *Config) {
		hs.Store, hs.prefix = c.Store, c.Prefix
		c.Store = hs
	})
	feed(e, 1000)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	receiveAll(c)
	c.sendData(out, 0, payload(1000, 13))
	c.waitAck(out, 1000)
	hs.armed.Store(true)
	checkpointTo(c, 1, 500, 1000, `{"k":1}`)
	<-hs.held

	due := time.Now().Add(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, e.srv.Release(ctx, testNS, testRun, testEnded(due)), context.DeadlineExceeded)
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))

	hs.armed.Store(false)
	close(hs.release)
	require.NoError(t, e.srv.Release(context.Background(), testNS, testRun, testEnded(due)))
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 1)
}

func TestReleaseRefusesInvalid(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	ctx := context.Background()
	require.ErrorIs(t, e.srv.Release(ctx, testNS, testRun, &Ended{Run: "x"}), ErrInvalid)
	noDue := testEnded(time.Now())
	noDue.DeleteAfter = time.Time{}
	require.ErrorIs(t, e.srv.Release(ctx, testNS, testRun, noDue), ErrInvalid, "explicit without deleteAfter")
	require.ErrorIs(t, e.srv.Release(ctx, "..", testRun, testEnded(time.Now())), ErrInvalid)
	require.ErrorIs(t, e.srv.Release(ctx, testNS, "a/b", testEnded(time.Now())), ErrInvalid)
	for _, phase := range []string{"", "Running", "Pending", "succeeded", "Done"} {
		bad := testEnded(time.Now())
		bad.Phase = phase
		require.ErrorIs(t, e.srv.Release(ctx, testNS, testRun, bad), ErrInvalid, "phase %q", phase)
	}
	noName := testEnded(time.Now())
	noName.Run = ""
	require.ErrorIs(t, e.srv.Release(ctx, testNS, testRun, noName), ErrInvalid)
	_, held := e.srv.RunStatus(testNS, testRun)
	require.True(t, held, "a refused release drops nothing")
	require.Empty(t, e.mem.Keys(EndedPrefix("p", "")))
}

// endedAuth is testAuth whose identities say the run has ended while
// ended is set; a token listed in hold waits in Authenticate until its
// channel is closed, then answers with the RunEnded it read before
// waiting (a read that predates the run's end).
type endedAuth struct {
	ended atomic.Bool
	calls atomic.Int64
	mu    sync.Mutex
	hold  map[string]chan struct{}
	began chan string // told the token of each held call once it waits
}

func (a *endedAuth) Authenticate(ctx context.Context, tok string) (Identity, error) {
	a.calls.Add(1)
	id, err := testAuth{}.Authenticate(ctx, tok)
	if err != nil {
		return id, err
	}
	id.RunEnded = a.ended.Load()
	a.mu.Lock()
	ch := a.hold[tok]
	a.mu.Unlock()
	if ch != nil {
		a.began <- tok
		<-ch
	}
	return id, nil
}

// mutableTopology serves one run whose Ended can change, counting reads.
type mutableTopology struct {
	run   RunTopology
	ended atomic.Bool
	gets  atomic.Int64
}

func (m *mutableTopology) Get(_ context.Context, ns, run string) (RunTopology, error) {
	m.gets.Add(1)
	if ns != m.run.Namespace || run != m.run.RunUID {
		return RunTopology{}, errors.New("no such run")
	}
	rt := m.run
	rt.Ended = m.ended.Load()
	return rt, nil
}

// expectRefusal reads the answer to a HELLO and requires an ERROR of kind.
func expectRefusal(t *testing.T, c *testClient, kind, msg string) {
	t.Helper()
	m := c.recv()
	em, ok := m.(*wire.ErrorMsg)
	require.True(t, ok, "want ERROR{%s}, got %#v", kind, m)
	require.Equal(t, kind, em.Kind, em.Message)
	require.Contains(t, em.Message, msg)
}

// A HELLO whose authentication read the Run in a terminal phase is refused
// for good (ERROR{auth}) before the run is loaded: the topology is not
// read and nothing is read from or written to the store.
func TestHelloOfEndedRunRefused(t *testing.T) {
	auth := &endedAuth{}
	auth.ended.Store(true)
	topo := &mutableTopology{run: RunTopology{Namespace: testNS, RunUID: testRun, Nodes: pipeline(stream.ModeReplay)}}
	e := newTestEnv(t, nil, func(c *Config) { c.Auth, c.Topology = auth, topo })
	for _, tok := range []string{token("src", 1), token("sink", 3)} {
		c := dial(t, e.addr)
		c.send(&wire.Hello{Token: tok})
		expectRefusal(t, c, wire.KindAuth, "the run has ended")
		c.expectClosed()
	}
	require.Zero(t, topo.gets.Load(), "the run is not loaded")
	_, held := e.srv.RunStatus(testNS, testRun)
	require.False(t, held)
	for _, op := range []string{objstore.OpPut, objstore.OpGet, objstore.OpHead, objstore.OpList, objstore.OpDelete, objstore.OpDeleteMany} {
		require.Zero(t, e.mem.Calls(op), "store calls of %s", op)
	}
	require.Empty(t, e.mem.Keys(""))
}

// A topology that says the run has ended (the cached Run's phase, or the
// file topology's "ended") refuses the HELLO that would load it, and
// nothing is read from or written to the store.
func TestHelloOfEndedTopologyRefused(t *testing.T) {
	topo := &mutableTopology{run: RunTopology{Namespace: testNS, RunUID: testRun, Nodes: pipeline(stream.ModeReplay)}}
	topo.ended.Store(true)
	e := newTestEnv(t, nil, func(c *Config) { c.Topology = topo })
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 1)})
	expectRefusal(t, c, wire.KindAuth, "the run has ended")
	_, held := e.srv.RunStatus(testNS, testRun)
	require.False(t, held)
	for _, op := range []string{objstore.OpPut, objstore.OpGet, objstore.OpHead, objstore.OpList, objstore.OpDelete, objstore.OpDeleteMany} {
		require.Zero(t, e.mem.Calls(op), "store calls of %s", op)
	}
}

// The file-backed topology's "ended": true refuses the run at its load,
// and "trimConsumed" is read.
func TestFileTopologyEnded(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, testNS, testRun+".json"), `{"namespace": "ns", "runUID": "r1",
		"trimConsumed": true, "ended": true,
		"nodes": [{"id": "src", "outputs": ["output"]}, {"id": "sink", "input": {"node": "src", "port": "output"}}]}`,
		time.Now())
	rt, err := NewFileTopology(dir).Get(context.Background(), testNS, testRun)
	require.NoError(t, err)
	require.True(t, rt.TrimConsumed)
	require.True(t, rt.Ended)

	e := newTestEnv(t, nil, func(c *Config) { c.Topology = NewFileTopology(dir) })
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("sink", 1)})
	expectRefusal(t, c, wire.KindAuth, "the run has ended")
	require.Zero(t, e.mem.Calls(objstore.OpPut))
	require.Zero(t, e.mem.Calls(objstore.OpList))

	writeFile(t, filepath.Join(dir, testNS, testRun+".json"), `{"namespace": "ns", "runUID": "r1",
		"nodes": [{"id": "src", "outputs": ["output"]}]}`, time.Now())
	rt, err = NewFileTopology(dir).Get(context.Background(), testNS, testRun)
	require.NoError(t, err)
	require.False(t, rt.TrimConsumed)
	require.False(t, rt.Ended)
}

// The race the release must win: a HELLO whose authentication began before
// the release, and read the Run before its end, finishes only after the
// ended object exists, while the topology does not show the end yet (a
// cache that lags). It is refused, the run is not loaded again and nothing
// is written after the ended object; the shim's reconnect is authenticated
// afresh, sees the end and is refused for good.
func TestHelloAuthenticatedBeforeReleaseRefused(t *testing.T) {
	rec := &endedRecorder{}
	release := make(chan struct{})
	auth := &endedAuth{hold: map[string]chan struct{}{token("sink", 2): release}, began: make(chan string, 1)}
	topo := &mutableTopology{run: RunTopology{Namespace: testNS, RunUID: testRun, Nodes: pipeline(stream.ModeReplay)}}
	e := newTestEnv(t, nil, func(c *Config) {
		rec.Store = c.Store
		c.Store, c.Auth, c.Topology = rec, auth, topo
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, payload(2000, 3))
	src.waitAck(out, 2000)

	stale := dial(t, e.addr)
	stale.send(&wire.Hello{Token: token("sink", 2)})
	require.Equal(t, token("sink", 2), <-auth.began)

	// The operator stores the terminal phase, then releases the run.
	auth.ended.Store(true)
	require.NoError(t, e.srv.Release(context.Background(), testNS, testRun, testEnded(time.Now().Add(time.Hour))))
	src.expectError(wire.KindNotOwner)
	require.True(t, rec.ended.Load())
	gets := topo.gets.Load()

	close(release)
	expectRefusal(t, stale, wire.KindNotOwner, "released")
	_, held := e.srv.RunStatus(testNS, testRun)
	require.False(t, held, "the stale HELLO did not load the run again")
	require.Equal(t, gets, topo.gets.Load())

	again := dial(t, e.addr)
	again.send(&wire.Hello{Token: token("sink", 2), Reconnect: true})
	expectRefusal(t, again, wire.KindAuth, "the run has ended")
	require.Zero(t, rec.after.Load(), "nothing written after the ended object")
}

// HELLOs racing the release, as in the file-backed mode: the topology is
// marked ended first, then the run (held, with a live producer) is
// released while HELLOs of a new attempt arrive. Every answer is a refusal
// or an ACK of a session the release then ends; no ACK follows the ended
// object, and nothing is written after it. Once the release has returned,
// every HELLO is refused for good.
func TestHellosRaceRelease(t *testing.T) {
	for i := range 20 {
		rec := &endedRecorder{}
		topo := &mutableTopology{run: RunTopology{Namespace: testNS, RunUID: testRun, Nodes: pipeline(stream.ModeReplay)}}
		e := newTestEnv(t, nil, func(c *Config) {
			rec.Store = c.Store
			c.Store, c.Topology = rec, topo
		})
		src := dial(t, e.addr)
		src.hello(token("src", 1), false)
		src.sendData(out, 0, payload(1500, byte(i)))
		src.waitAck(out, 1500)

		topo.ended.Store(true)
		var wg sync.WaitGroup
		var acks, refusals atomic.Int64
		stop := make(chan struct{})
		for w := range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for attempt := 2 + w; ; attempt += 4 {
					select {
					case <-stop:
						return
					default:
					}
					conn, err := net.Dial("tcp", e.addr)
					if err != nil {
						t.Error(err)
						return
					}
					endedBefore := rec.ended.Load()
					f, _ := wire.Encode(&wire.Hello{Token: token("sink", attempt)})
					_ = wire.WriteFrame(conn, f)
					_ = conn.SetReadDeadline(time.Now().Add(waitFor))
					fr, err := wire.ReadFrame(conn)
					if err != nil {
						t.Errorf("no answer to a HELLO: %v", err)
						_ = conn.Close()
						return
					}
					m, _ := wire.Decode(fr)
					switch m := m.(type) {
					case *wire.HelloAck:
						acks.Add(1)
						if endedBefore {
							t.Errorf("HELLO sent after the ended object exists was ACKed")
						}
						// The release (or a newer attempt) ends the session.
						for {
							fr, err := wire.ReadFrame(conn)
							if err != nil {
								t.Errorf("an ACKed session was not ended by the release: %v", err)
								break
							}
							if m, _ := wire.Decode(fr); m != nil {
								if em, ok := m.(*wire.ErrorMsg); ok {
									// The release ends it, or a newer attempt
									// of the node already has.
									if em.Kind != wire.KindNotOwner && em.Kind != wire.KindSuperseded {
										t.Errorf("an ACKed session ended with %s: %s", em.Kind, em.Message)
									}
									break
								}
							}
						}
					case *wire.ErrorMsg:
						refusals.Add(1)
						if endedBefore && m.Kind != wire.KindAuth {
							t.Errorf("HELLO after the ended object answered %s: %s", m.Kind, m.Message)
						}
					default:
						t.Errorf("unexpected answer %#v", m)
					}
					_ = conn.Close()
				}
			}()
		}
		time.Sleep(time.Duration(i%5) * time.Millisecond)
		require.NoError(t, e.srv.Release(context.Background(), testNS, testRun, testEnded(time.Now().Add(time.Hour))))
		src.expectError(wire.KindNotOwner)
		time.Sleep(20 * time.Millisecond)
		close(stop)
		wg.Wait()
		require.Positive(t, refusals.Load())
		_, held := e.srv.RunStatus(testNS, testRun)
		require.False(t, held)
		require.Zero(t, rec.after.Load(), "nothing written after the ended object")
		t.Logf("round %d: %d ACKs, %d refusals", i, acks.Load(), refusals.Load())
		if t.Failed() {
			return
		}
	}
}

// fakeRuns is a Runs whose answers a test sets, by run UID; a UID it does
// not know has no Run. fail makes the next calls fail. ConfirmAbsent
// answers from the same runs (the API server and the cache agree) unless
// the test sets direct, its own view (a stale cache), or confirmErr.
type fakeRuns struct {
	mu    sync.Mutex
	runs  map[string]RunInfo
	fail  int // calls left to fail
	calls int
	// failUID fails every call for that UID.
	failUID string
	// direct, when set, is the API server's own set of UIDs; confirmErr
	// fails ConfirmAbsent; confirms counts its calls by UID.
	direct     map[string]bool
	confirmErr error
	confirms   map[string]int
}

func (f *fakeRuns) ConfirmAbsent(_ context.Context, _, uid string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.confirms == nil {
		f.confirms = map[string]int{}
	}
	f.confirms[uid]++
	if f.confirmErr != nil {
		return false, f.confirmErr
	}
	if f.direct != nil {
		return !f.direct[uid], nil
	}
	_, ok := f.runs[uid]
	return !ok, nil
}

// confirmed is how often ConfirmAbsent was asked about uid.
func (f *fakeRuns) confirmed(uid string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.confirms[uid]
}

// setDirect makes ConfirmAbsent see exactly uids (nil: the cache's view);
// setConfirmErr makes it fail (nil: not).
func (f *fakeRuns) setDirect(uids ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.direct = map[string]bool{}
	for _, u := range uids {
		f.direct[u] = true
	}
}

func (f *fakeRuns) setConfirmErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.confirmErr = err
}

func newFakeRuns() *fakeRuns { return &fakeRuns{runs: map[string]RunInfo{}} }

func (f *fakeRuns) set(uid string, info RunInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info.Exists = true
	f.runs[uid] = info
}

func (f *fakeRuns) remove(uid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.runs, uid)
}

func (f *fakeRuns) setFailUID(uid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failUID = uid
}

func (f *fakeRuns) failNext(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = n
}

func (f *fakeRuns) ByUID(_ context.Context, _, uid string) (RunInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.fail > 0 || uid == f.failUID {
		if f.fail > 0 {
			f.fail--
		}
		return RunInfo{}, errors.New("the Run cache has not synced")
	}
	return f.runs[uid], nil
}

// sweepStore wraps the store of a sweep test: it counts listing pages and
// GETs, records every DeleteMany in order, and calls the hooks a test sets.
type sweepStore struct {
	objstore.Store
	mu      sync.Mutex
	pages   int
	gets    int
	deletes [][]string
	// onGet runs before a GET; afterList after a listing of a prefix has
	// ended.
	onGet     func(key string)
	afterList func(prefix string)
	// afterDelete runs after each DeleteMany; failGet fails every GET of
	// that key.
	afterDelete func(keys []string)
	failGet     string
}

func (s *sweepStore) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	err := s.Store.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		s.mu.Lock()
		s.pages++
		s.mu.Unlock()
		return fn(page)
	})
	s.mu.Lock()
	hook := s.afterList
	s.mu.Unlock()
	if hook != nil {
		hook(prefix)
	}
	return err
}

func (s *sweepStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	s.mu.Lock()
	s.gets++
	hook, fail := s.onGet, s.failGet
	s.mu.Unlock()
	if hook != nil {
		hook(key)
	}
	if key == fail {
		return nil, 0, errors.New("the store refuses this object")
	}
	return s.Store.Get(ctx, key)
}

func (s *sweepStore) DeleteMany(ctx context.Context, keys []string) error {
	s.mu.Lock()
	s.deletes = append(s.deletes, append([]string(nil), keys...))
	hook := s.afterDelete
	s.mu.Unlock()
	err := s.Store.DeleteMany(ctx, keys)
	if hook != nil {
		hook(keys)
	}
	return err
}

func (s *sweepStore) counts() (pages, gets int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pages, s.gets
}

// logLines collects what a server logs.
type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

// count is how many lines hold every one of subs.
func (l *logLines) count(subs ...string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, line := range l.lines {
		all := true
		for _, s := range subs {
			all = all && strings.Contains(line, s)
		}
		if all {
			n++
		}
	}
	return n
}

// sweepEnv is a test env whose server has fakeRuns, a sweepStore, metrics
// and a log, with both sweep timers off: the test calls the passes.
type sweepEnv struct {
	*testEnv
	runs    *fakeRuns
	store   *sweepStore
	logs    *logLines
	collect func() metricdata.ResourceMetrics
}

// sweepNow is the clock of the sweep tests: 10:30 UTC.
var sweepNow = time.Date(2026, 11, 20, 10, 30, 0, 0, time.UTC)

func newSweepEnv(t *testing.T, tune ...func(*Config)) *sweepEnv {
	t.Helper()
	se := &sweepEnv{runs: newFakeRuns(), store: &sweepStore{}, logs: &logLines{}}
	m, collect := testMetrics(t)
	se.collect = collect
	tunes := append([]func(*Config){func(c *Config) {
		se.store.Store = c.Store
		c.Store = se.store
		c.Runs = se.runs
		c.retentionManual = true
		c.Metrics = m
		c.Logf = se.logs.logf
	}}, tune...)
	se.testEnv = newTestEnv(t, pipeline(stream.ModeReplay), tunes...)
	return se
}

// putRun stores n small objects of run uid in ns and returns their keys.
func (e *sweepEnv) putRun(ns, uid string, n int) []string {
	e.t.Helper()
	var keys []string
	for i := range n {
		key := fmt.Sprintf("%s%s/%020d.seg", RunPrefix("p", ns, uid), "nodes/src/ports/output/0000000001", i*10)
		data := payload(10, byte(i))
		require.NoError(e.t, e.mem.PutIfAbsent(context.Background(), key, data, wire.CRC32C(data)))
		keys = append(keys, key)
	}
	return keys
}

// putEnded stores the ended object of run uid in ns, due at deleteAfter,
// under its own hour, and returns its key.
func (e *sweepEnv) putEnded(ns, uid string, deleteAfter time.Time) string {
	e.t.Helper()
	return e.putEndedUnder(ns, uid, deleteAfter, &Ended{Run: "my-run", Phase: "Succeeded", EndedAt: deleteAfter.Add(-time.Hour), DeleteAfter: deleteAfter, Explicit: true})
}

// putEndedUnder stores body as the ended object of run uid in ns filed
// under the hour of at.
func (e *sweepEnv) putEndedUnder(ns, uid string, at time.Time, body *Ended) string {
	e.t.Helper()
	data, err := json.Marshal(body)
	require.NoError(e.t, err)
	key := EndedKey("p", ns, at, uid)
	require.NoError(e.t, e.mem.PutIfAbsent(context.Background(), key, data, wire.CRC32C(data)))
	return key
}

func (e *sweepEnv) retention(result string) int64 {
	n, _ := value(e.collect(), metricRetentionRuns, attrResult, result)
	return n
}

// A finished run with afterEnd 0 is gone after one pass: no object under
// its prefix, no ended object; counted as deleted, each object under the
// reason retention. Another run of the namespace is not touched.
func TestSweepDueDeletesRun(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	e.runs.set("old", RunInfo{Terminal: true, DeleteAfter: sweepNow})
	e.putRun(testNS, "old", 25)
	e.putEnded(testNS, "old", sweepNow) // completionTime + 0
	other := e.putRun(testNS, "other", 3)

	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "old")))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))
	require.Equal(t, other, e.mem.Keys(RunPrefix("p", testNS, "other")))
	require.Equal(t, int64(1), e.retention(retentionDeleted))
	n, _ := value(e.collect(), metricDeletedObjects, attrReason, reasonRetention)
	require.Equal(t, int64(26), n, "the run's objects and its ended object")

	// A second pass finds nothing to do.
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Equal(t, int64(1), e.retention(retentionDeleted))
}

// When a run is due: at the Run's recorded deleteAfter when a terminal Run
// of that UID has one (the operator's record wins over the store, both
// ways), never while a terminal Run records none (kept), otherwise (no Run)
// at the exact deleteAfter of the ended object; a key of the current hour
// that is not due yet is left.
func TestSweepDueTime(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	// Filed in the current hour, due in ten minutes, as its Run records.
	e.runs.set("soon", RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(10 * time.Minute)})
	e.putRun(testNS, "soon", 2)
	e.putEnded(testNS, "soon", sweepNow.Add(10*time.Minute))
	// A wrong ended object, due already; the Run says tomorrow.
	e.runs.set("record-later", RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(24 * time.Hour)})
	e.putRun(testNS, "record-later", 2)
	e.putEnded(testNS, "record-later", sweepNow.Add(-time.Hour))
	// The Run's record says due; the ended object (this hour) says later.
	e.runs.set("record-earlier", RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(-time.Minute)})
	e.putRun(testNS, "record-earlier", 2)
	e.putEnded(testNS, "record-earlier", sweepNow.Add(20*time.Minute))
	// A terminal Run without a record: kept, whatever the ended object says.
	e.runs.set("no-record", RunInfo{Terminal: true})
	e.putRun(testNS, "no-record", 2)
	e.putEnded(testNS, "no-record", sweepNow.Add(-2*time.Hour))
	// No Run of that UID: the ended object decides.
	e.putRun(testNS, "gone", 2)
	e.putEnded(testNS, "gone", sweepNow.Add(-30*time.Hour))

	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	for uid, kept := range map[string]int{"soon": 2, "record-later": 2, "record-earlier": 0, "no-record": 2, "gone": 2} {
		require.Len(t, e.mem.Keys(RunPrefix("p", testNS, uid)), kept, uid)
	}
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 4)

	// Ten minutes later "soon" is due, and "gone" (no Run) is found absent
	// a second time; "record-later" waits for its Run.
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(10*time.Minute)))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "soon")))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "gone")))
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "record-later")), 2)
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(24*time.Hour)))
	require.Len(t, e.mem.Keys("p/"+testNS+"/runs/"), 2, "only no-record's objects")
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "no-record")), 2)
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 1)
	require.Equal(t, int64(4), e.retention(retentionDeleted))
}

// doneRun is a terminal Run whose recorded deleteAfter has passed.
var doneRun = RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(-48 * time.Hour)}

// The listing of ended/ stops at the first key of a later hour: with 1 000
// retained runs and 2 due, a pass makes as many listing pages and GETs as
// with 10 retained.
func TestSweepDueCostDoesNotGrowWithRetained(t *testing.T) {
	cost := func(retained int) (pages, gets int) {
		e := newSweepEnv(t)
		e.mem.SetPageSize(100)
		for i := range retained {
			uid := fmt.Sprintf("kept-%04d", i)
			e.putEnded(testNS, uid, sweepNow.Add(time.Duration(2+i%100)*time.Hour))
		}
		for _, uid := range []string{"due-a", "due-b"} {
			e.runs.set(uid, doneRun)
			e.putRun(testNS, uid, 3)
			e.putEnded(testNS, uid, sweepNow.Add(-time.Hour))
		}
		require.NoError(t, e.srv.sweepDue(context.Background(), sweepNow))
		require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "due-a")))
		require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "due-b")))
		require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), retained)
		return e.store.counts()
	}
	p10, g10 := cost(10)
	p1000, g1000 := cost(1000)
	require.Equal(t, p10, p1000, "listing pages")
	require.Equal(t, g10, g1000, "GETs")
	require.Equal(t, 2, g1000, "one GET per due run")
}

// A forged or mistaken report of a run whose Run exists and is not
// terminal deletes nothing: the refusal is logged once per pass and
// counted. The body names another run: only the UID in the key counts.
func TestSweepDueRefusesLiveRun(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	e.runs.set("live", RunInfo{})
	keys := e.putRun(testNS, "live", 4)
	ended := e.putEndedUnder(testNS, "live", sweepNow.Add(-time.Hour), &Ended{Run: "no-such-run", Phase: "Succeeded", DeleteAfter: sweepNow.Add(-time.Hour), Explicit: true})

	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "live")))
	require.True(t, e.exists(ended))
	require.Equal(t, int64(1), e.retention(retentionRefused))
	require.Equal(t, 1, e.logs.count("live", "not in a terminal phase"))
	require.Zero(t, e.retention(retentionDeleted))

	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Equal(t, int64(2), e.retention(retentionRefused))
	require.Equal(t, 2, e.logs.count("live", "not in a terminal phase"), "once per pass")
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "live")))
}

// Runs.ByUID failing leaves everything and fails the pass.
func TestSweepDueRunsFailing(t *testing.T) {
	e := newSweepEnv(t)
	keys := e.putRun(testNS, "old", 3)
	ended := e.putEnded(testNS, "old", sweepNow.Add(-time.Hour))
	e.runs.failNext(100)
	require.Error(t, e.srv.sweepDue(context.Background(), sweepNow))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "old")))
	require.True(t, e.exists(ended))
	require.Zero(t, e.mem.Calls(objstore.OpDeleteMany))
}

// A deletion interrupted halfway leaves the ended object, and the next
// pass finishes; the ended object is deleted last, after every object of
// the run.
func TestSweepDueInterrupted(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	e.mem.SetPageSize(10)
	e.runs.set("old", doneRun)
	e.putRun(testNS, "old", 35)
	ended := e.putEnded(testNS, "old", sweepNow.Add(-time.Hour))

	// The first request deletes 4 keys of its page of 10, then fails.
	e.mem.FailDeleteManyAfter(4, errors.New("store down"))
	require.Error(t, e.srv.sweepDue(ctx, sweepNow))
	require.True(t, e.exists(ended), "the ended object outlives an unfinished deletion")
	left := len(e.mem.Keys(RunPrefix("p", testNS, "old")))
	require.Equal(t, 31, left)
	require.Zero(t, e.retention(retentionDeleted))

	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "old")))
	require.False(t, e.exists(ended))
	require.Equal(t, int64(1), e.retention(retentionDeleted))
	e.store.mu.Lock()
	deletes := e.store.deletes
	e.store.mu.Unlock()
	require.Equal(t, []string{ended}, deletes[len(deletes)-1], "the ended object is deleted alone, last")
	for _, d := range deletes[:len(deletes)-1] {
		require.NotContains(t, d, ended)
	}
}

// A namespace this replica does not own is not swept.
func TestSweepDueOwnsNamespace(t *testing.T) {
	e := newSweepEnv(t, func(c *Config) { c.OwnsNamespace = func(ns string) bool { return ns == "mine" } })
	e.runs.set("old", doneRun)
	for _, ns := range []string{"mine", "theirs"} {
		e.putRun(ns, "old", 2)
		e.putEnded(ns, "old", sweepNow.Add(-time.Hour))
	}
	require.NoError(t, e.srv.sweepDue(context.Background(), sweepNow))
	require.Empty(t, e.mem.Keys("p/mine/"))
	require.Len(t, e.mem.Keys("p/theirs/"), 3)
}

// Two replicas sweeping one namespace at once both end without error, and
// everything due is gone; so do the interleavings where one deletes the
// run, its ended object included, between the other's listing of ended/
// and its reading of the body, or of the run's prefix.
func TestSweepDueTwoReplicas(t *testing.T) {
	ctx := context.Background()
	e := newSweepEnv(t)
	e.mem.SetPageSize(7)
	other := New(Config{Store: e.mem, Prefix: "p", Auth: testAuth{}, Topology: e.cfg.Topology, Runs: e.runs,
		RetentionSweep: -1, RetentionAdopt: -1})
	t.Cleanup(func() { _ = other.Shutdown(context.Background()) })

	e.runs.set("old", doneRun)
	for i := range 6 {
		e.runs.set(fmt.Sprintf("old-%d", i), doneRun)
		e.putRun(testNS, fmt.Sprintf("old-%d", i), 20)
		e.putEnded(testNS, fmt.Sprintf("old-%d", i), sweepNow.Add(-time.Duration(i)*time.Hour))
	}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, srv := range []*Server{e.srv, other} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = srv.sweepDue(ctx, sweepNow)
		}()
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.Empty(t, e.mem.Keys("p/"+testNS+"/"))

	// The other replica finishes the run while this one is about to read
	// its ended object's body, and again while it lists the run's prefix.
	for _, at := range []string{"get", "list"} {
		e.putRun(testNS, "old", 20)
		ended := e.putEnded(testNS, "old", sweepNow.Add(-time.Hour))
		var once sync.Once
		hook := func() { once.Do(func() { require.NoError(t, other.sweepDue(ctx, sweepNow)) }) }
		e.store.mu.Lock()
		if at == "get" {
			e.store.onGet = func(key string) {
				if key == ended {
					hook()
				}
			}
		} else {
			e.store.afterList = func(prefix string) {
				if prefix == RunPrefix("p", testNS, "old") {
					hook()
				}
			}
		}
		e.store.mu.Unlock()
		require.NoError(t, e.srv.sweepDue(ctx, sweepNow), at)
		require.Empty(t, e.mem.Keys("p/"+testNS+"/"), at)
		e.store.mu.Lock()
		e.store.onGet, e.store.afterList = nil, nil
		e.store.mu.Unlock()
	}
}

// A Run deleted and created again under the same name has a new UID: when
// the old UID's data is due, only the old UID's prefix is deleted, even
// though the ended object names the run by that name; the new run's data
// is untouched.
func TestSweepDueReusedName(t *testing.T) {
	e := newSweepEnv(t)
	e.putRun(testNS, "uid-old", 3)
	e.putEnded(testNS, "uid-old", sweepNow.Add(-time.Hour)) // body names "my-run"
	e.runs.set("uid-new", RunInfo{})                        // "my-run" again, running
	fresh := e.putRun(testNS, "uid-new", 3)

	// The old UID's Run is absent: deleted at the second pass that finds
	// it so, a sweep interval later.
	require.NoError(t, e.srv.sweepDue(context.Background(), sweepNow))
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "uid-old")), 3)
	require.NoError(t, e.srv.sweepDue(context.Background(), sweepNow.Add(10*time.Minute)))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "uid-old")))
	require.Equal(t, fresh, e.mem.Keys(RunPrefix("p", testNS, "uid-new")))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))
}

// A run this process holds in memory is never swept, whatever the store
// and the Run say: skipped, logged and counted as refused.
func TestSweepDueSkipsHeldRun(t *testing.T) {
	e := newSweepEnv(t)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(3000, 1))
	c.waitAck(out, 3000)
	require.NotNil(t, e.srv.lookupRun(testNS, testRun))
	e.runs.set(testRun, RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(-time.Hour)}) // a lagging cache
	ended := e.putEnded(testNS, testRun, sweepNow.Add(-time.Hour))
	before := e.mem.Keys(RunPrefix("p", testNS, testRun))
	require.NotEmpty(t, before)

	require.NoError(t, e.srv.sweepDue(context.Background(), sweepNow))
	require.Equal(t, before, e.mem.Keys(RunPrefix("p", testNS, testRun)))
	require.True(t, e.exists(ended))
	require.Equal(t, int64(1), e.retention(retentionRefused))
	require.Equal(t, 1, e.logs.count(testRun, "holds the run in memory"))
}

// The net for objects written after the deletion: an object written under
// the run's prefix after the sweep listed it (a coordinator with an old
// view) stays behind without an ended object; one slow pass adopts it (the
// Run is terminal, due at its recorded time, past) and the following fast
// pass deletes it.
func TestSweepNetForLateWrites(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	e.runs.set("old", RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(-time.Hour), AfterEndSet: true})
	e.putRun(testNS, "old", 5)
	e.putEnded(testNS, "old", sweepNow.Add(-time.Hour))
	late := RunPrefix("p", testNS, "old") + "nodes/src/ports/output/0000000002/00000000000000000050.seg"
	var once sync.Once
	e.store.afterList = func(prefix string) {
		if prefix == RunPrefix("p", testNS, "old") {
			once.Do(func() {
				require.NoError(t, e.mem.PutIfAbsent(ctx, late, []byte("x"), wire.CRC32C([]byte("x"))))
			})
		}
	}
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Equal(t, []string{late}, e.mem.Keys(RunPrefix("p", testNS, "old")))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))

	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow))
	require.Equal(t, []string{EndedKey("p", testNS, sweepNow.Add(-time.Hour), "old")}, e.mem.Keys(EndedPrefix("p", testNS)))
	require.Equal(t, int64(1), e.retention(retentionAdopted))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Empty(t, e.mem.Keys("p/"+testNS+"/"))
}

// The slow sweep gives a run directory without an ended object one when
// its Run is terminal. When the Run's frozen spec set afterEnd: due at the
// Run's deleteAfter when recorded, at now + RetentionDefault otherwise;
// when it did not: kept (filed under KeptHour, whatever deleteAfter an
// earlier version recorded). A directory that has an ended object, a Run
// that is not terminal and a run held in memory get none.
func TestSweepAdoptTerminal(t *testing.T) {
	e := newSweepEnv(t, func(c *Config) { c.RetentionDefault = 48 * time.Hour })
	ctx := context.Background()
	recorded := sweepNow.Add(5 * time.Hour)
	e.runs.set("recorded", RunInfo{Terminal: true, DeleteAfter: recorded, AfterEndSet: true})
	e.putRun(testNS, "recorded", 2)
	e.runs.set("unrecorded", RunInfo{Terminal: true, AfterEndSet: true})
	e.putRun(testNS, "unrecorded", 2)
	e.runs.set("unset", RunInfo{Terminal: true, DeleteAfter: recorded})
	e.putRun(testNS, "unset", 2)
	e.runs.set("reported", RunInfo{Terminal: true, DeleteAfter: recorded})
	e.putRun(testNS, "reported", 2)
	reported := e.putEnded(testNS, "reported", sweepNow.Add(3*time.Hour))
	e.runs.set("live", RunInfo{})
	e.putRun(testNS, "live", 2)
	// The test run, held in memory, and terminal by a lagging cache.
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(3000, 1))
	c.waitAck(out, 3000)
	e.runs.set(testRun, RunInfo{Terminal: true})

	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow))
	want := []string{
		EndedKey("p", testNS, recorded, "recorded"),
		EndedKey("p", testNS, sweepNow.Add(48*time.Hour), "unrecorded"),
		KeptKey("p", testNS, "unset"),
		reported,
	}
	slices.Sort(want)
	require.Equal(t, want, e.mem.Keys(EndedPrefix("p", testNS)))
	require.Equal(t, int64(3), e.retention(retentionAdopted))
	data, _, err := e.mem.Get(ctx, EndedKey("p", testNS, recorded, "recorded"))
	require.NoError(t, err)
	var body Ended
	require.NoError(t, json.Unmarshal(data, &body))
	require.True(t, recorded.Equal(body.DeleteAfter))
	require.True(t, body.Explicit)

	// Again: nothing new.
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow.Add(time.Hour)))
	require.Equal(t, want, e.mem.Keys(EndedPrefix("p", testNS)))
}

// A run directory whose Run does not exist is adopted only on the second
// consecutive pass of this process that finds it absent, at least
// RetentionAdopt after the first, and kept (filed under KeptHour); a held
// run never is. The memory of absent runs is the process's: a restart starts
// again.
func TestSweepAdoptAbsentRun(t *testing.T) {
	adopt := 24 * time.Hour
	e := newSweepEnv(t, func(c *Config) { c.RetentionDefault = 168 * time.Hour; c.RetentionAdopt = adopt })
	ctx := context.Background()
	e.putRun(testNS, "gone", 2)
	// The test run is held and its Run is absent (deleted while running).
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(3000, 1))
	c.waitAck(out, 3000)

	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)), "absent once")
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow.Add(adopt/2)))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)), "absent twice, too soon")

	// A restart forgets: two passes of the new process are needed.
	e.restart()
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow.Add(adopt)))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)), "absent once since the restart")
	second := sweepNow.Add(2 * adopt)
	c = dial(t, e.addr)
	c.hello(token("src", 2), false)
	require.NoError(t, e.srv.sweepAdopt(ctx, second))
	require.Equal(t, []string{KeptKey("p", testNS, "gone")}, e.mem.Keys(EndedPrefix("p", testNS)),
		"adopted, kept; the held run is not")

	// A Run that appears between two passes breaks the chain.
	e.putRun(testNS, "late", 2)
	require.NoError(t, e.srv.sweepAdopt(ctx, second.Add(adopt)))
	e.runs.set("late", RunInfo{})
	require.NoError(t, e.srv.sweepAdopt(ctx, second.Add(2*adopt)))
	e.runs.remove("late")
	require.NoError(t, e.srv.sweepAdopt(ctx, second.Add(3*adopt)))
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 1, "absent, present, absent: not two in a row")
}

// A pass during which Runs.ByUID failed once marks nothing at all, not
// even what it learnt before the failure, and does not touch the memory of
// absent runs.
func TestSweepAdoptFailedLookupMarksNothing(t *testing.T) {
	adopt := time.Hour
	e := newSweepEnv(t, func(c *Config) { c.RetentionAdopt = adopt })
	ctx := context.Background()
	e.runs.set("a-terminal", RunInfo{Terminal: true, AfterEndSet: true})
	e.putRun(testNS, "a-terminal", 1)
	e.putRun(testNS, "b-gone", 1)
	e.runs.set("c-running", RunInfo{})
	e.putRun(testNS, "c-running", 1)

	// a would be adopted and b remembered absent, then c fails.
	e.runs.setFailUID("c-running")
	require.Error(t, e.srv.sweepAdopt(ctx, sweepNow))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))
	e.runs.setFailUID("")
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow.Add(adopt)))
	require.Equal(t, []string{EndedKey("p", testNS, sweepNow.Add(adopt+168*time.Hour), "a-terminal")},
		e.mem.Keys(EndedPrefix("p", testNS)), "b was not remembered by the failed pass")

	// b would be adopted now, then c fails: nothing, and b's memory stays.
	e.runs.setFailUID("c-running")
	require.Error(t, e.srv.sweepAdopt(ctx, sweepNow.Add(2*adopt)))
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 1)
	e.runs.setFailUID("")
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow.Add(2*adopt+time.Minute)))
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 2, "b: absent since the second pass")
	require.Equal(t, int64(2), e.retention(retentionAdopted))
}

// A failed listing of the store marks nothing either.
func TestSweepAdoptFailedListingMarksNothing(t *testing.T) {
	e := newSweepEnv(t)
	e.runs.set("done", RunInfo{Terminal: true})
	e.putRun(testNS, "done", 1)
	e.mem.FailNext(objstore.OpList, 1, errors.New("store down"))
	require.Error(t, e.srv.sweepAdopt(context.Background(), sweepNow))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))
	require.NoError(t, e.srv.sweepAdopt(context.Background(), sweepNow))
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 1)
}

// The timers: with short intervals both sweeps run on their own, and stop
// at Shutdown.
func TestRetentionTimers(t *testing.T) {
	runs := newFakeRuns()
	mem := objstore.NewMem()
	runs.set("old", RunInfo{Terminal: true, DeleteAfter: time.Now().Add(-time.Hour), AfterEndSet: true})
	srv := New(Config{Store: mem, Prefix: "p", Auth: testAuth{}, Topology: staticTopology{}, Runs: runs,
		RetentionSweep: 20 * time.Millisecond, RetentionAdopt: 20 * time.Millisecond})
	data := []byte("x")
	require.NoError(t, mem.PutIfAbsent(context.Background(), RunPrefix("p", testNS, "old")+"a", data, wire.CRC32C(data)))
	// No ended object: the slow sweep adopts, the fast one deletes.
	require.Eventually(t, func() bool { return len(mem.Keys("p/")) == 0 }, waitFor, 5*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(t, srv.Shutdown(ctx))
	lists := mem.Calls(objstore.OpList)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, lists, mem.Calls(objstore.OpList), "no pass after Shutdown")
}

// A due run whose Run is absent from the view is deleted only at the
// second fast pass of this process that finds it so, a sweep interval
// later: a brand-new live Run the view has not seen yet, named by a forged
// or mis-addressed release, shows up meanwhile and is refused, and the
// chain of absences starts again.
func TestSweepDueAbsentRunTwoPasses(t *testing.T) {
	e := newSweepEnv(t) // RetentionSweep: the default 10 minutes
	ctx := context.Background()
	keys := e.putRun(testNS, "new", 4)
	ended := e.putEnded(testNS, "new", sweepNow.Add(-time.Hour))

	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "new")), "absent once: nothing deleted")
	e.runs.set("new", RunInfo{}) // the view catches up: Running
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(10*time.Minute)))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "new")))
	require.Equal(t, int64(1), e.retention(retentionRefused))
	e.runs.remove("new")
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(20*time.Minute)))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "new")), "absent, present, absent: not two in a row")
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(30*time.Minute)))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "new")), "absent on two passes in a row, a sweep interval apart")
	require.False(t, e.exists(ended))
	require.Equal(t, int64(1), e.retention(retentionDeleted))
}

// The two passes must be at least the sweep interval apart, and never less
// than a minute, whatever the interval; a restart forgets the first pass
// (only a delay).
func TestSweepDueAbsentRunGap(t *testing.T) {
	e := newSweepEnv(t, func(c *Config) { c.RetentionSweep = 20 * time.Second })
	ctx := context.Background()
	keys := e.putRun(testNS, "gone", 2)
	e.putEnded(testNS, "gone", sweepNow.Add(-time.Hour))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(30*time.Second)))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "gone")), "30s: above the interval, below the floor")
	e.restart()
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(2*time.Minute)))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "gone")), "a restart forgets the earlier passes")
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(2*time.Minute+59*time.Second)))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "gone")))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(3*time.Minute)))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "gone")), "a minute after the first pass of this process")
}

// Shutdown stops the sweeps before it drops any run: a pass in progress
// never finds a held run "not held" because of the shutdown, and deletes
// nothing of it.
func TestSweepDueShutdownDuringPass(t *testing.T) {
	e := newSweepEnv(t, func(c *Config) {
		c.retentionManual = false
		c.RetentionSweep, c.RetentionAdopt = 20*time.Millisecond, -1
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(3000, 1))
	c.waitAck(out, 3000)
	before := e.mem.Keys(RunPrefix("p", testNS, testRun))
	e.runs.set(testRun, RunInfo{Terminal: true, DeleteAfter: time.Now().Add(-time.Hour)}) // a lagging view
	ended := e.putEnded(testNS, testRun, time.Now().Add(-time.Hour))

	blocked, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	e.store.mu.Lock()
	e.store.onGet = func(key string) {
		if key == ended {
			once.Do(func() {
				close(blocked)
				<-release
			})
		}
	}
	e.store.mu.Unlock()
	<-blocked // a pass is about to decide on the held run
	shut := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		shut <- e.srv.Shutdown(ctx)
	}()
	time.Sleep(100 * time.Millisecond)
	require.NotNil(t, e.srv.lookupRun(testNS, testRun), "the run is not dropped while a pass runs")
	close(release)
	require.NoError(t, <-shut)
	require.Equal(t, before, e.mem.Keys(RunPrefix("p", testNS, testRun)))
	require.True(t, e.exists(ended))
}

// The memory is checked again immediately before every delete request: a
// run loaded between two pages of its deletion stops the deletion there.
func TestSweepDueStopsWhenRunLoaded(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	e.mem.SetPageSize(5)
	e.runs.set(testRun, RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(-time.Hour)}) // a lagging view
	var keys []string
	for i := range 12 {
		key := fmt.Sprintf("%snodes/x/ports/output/0000000001/%020d.seg", RunPrefix("p", testNS, testRun), i*10)
		require.NoError(t, e.mem.PutIfAbsent(ctx, key, []byte("0123456789"), wire.CRC32C([]byte("0123456789"))))
		keys = append(keys, key)
	}
	ended := e.putEnded(testNS, testRun, sweepNow.Add(-time.Hour))
	var once sync.Once
	e.store.mu.Lock()
	e.store.afterDelete = func([]string) {
		once.Do(func() {
			c := dial(t, e.addr)
			c.hello(token("src", 1), false) // loads the run
		})
	}
	e.store.mu.Unlock()

	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.NotNil(t, e.srv.lookupRun(testNS, testRun))
	require.Equal(t, keys[5:], e.mem.Keys(RunPrefix("p", testNS, testRun)+"nodes/x/"), "the first page only")
	require.True(t, e.exists(ended))
	require.Equal(t, int64(1), e.retention(retentionRefused))
	require.Zero(t, e.retention(retentionDeleted))
}

// One run whose ended object cannot be read does not hold back the runs
// filed after it: logged, counted as an error, and the pass goes on.
func TestSweepDuePerRunErrorContinues(t *testing.T) {
	e := newSweepEnv(t)
	for _, uid := range []string{"a-stuck", "b-next"} {
		e.runs.set(uid, doneRun)
		e.putRun(testNS, uid, 2)
	}
	stuck := e.putEnded(testNS, "a-stuck", sweepNow.Add(-2*time.Hour))
	e.putEnded(testNS, "b-next", sweepNow.Add(-time.Hour))
	e.store.mu.Lock()
	e.store.failGet = stuck
	e.store.mu.Unlock()

	require.Error(t, e.srv.sweepDue(context.Background(), sweepNow))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "b-next")))
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "a-stuck")), 2)
	require.True(t, e.exists(stuck))
	require.Equal(t, int64(1), e.retention(retentionError))
	require.Equal(t, int64(1), e.retention(retentionDeleted))
	require.Equal(t, 1, e.logs.count("a-stuck", "the next pass tries again"))
}

// A replica cut off from the API server keeps a frozen cache that does
// not show a new Run another replica holds: however many passes find it
// absent, nothing is deleted while the uncached read fails (counted as an
// error, the chain kept); once the read answers that the Run exists and
// runs, the run is refused and the chain broken; truly absent, it is
// deleted after one uncached read, at the second pass. The read is never
// made at the first pass, nor for a Run the cache shows.
func TestSweepDueConfirmsAbsenceUncached(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	keys := e.putRun(testNS, "x", 3)
	ended := e.putEnded(testNS, "x", sweepNow.Add(-time.Hour)) // forged or mis-addressed
	e.runs.set("present", doneRun)
	e.putRun(testNS, "present", 1)
	e.putEnded(testNS, "present", sweepNow.Add(-time.Hour))

	e.runs.setConfirmErr(errors.New("the API server does not answer"))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Zero(t, e.runs.confirmed("x"), "no uncached read at the first pass")
	require.Zero(t, e.runs.confirmed("present"), "nor for a Run the cache shows")
	for i := 1; i <= 4; i++ {
		require.Error(t, e.srv.sweepDue(ctx, sweepNow.Add(time.Duration(i)*10*time.Minute)))
		require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "x")), "pass %d", i)
	}
	require.Equal(t, 4, e.runs.confirmed("x"))
	require.Equal(t, int64(4), e.retention(retentionError))
	require.True(t, e.exists(ended))

	// The API server answers: X exists (Running). Refused, chain broken.
	e.runs.setConfirmErr(nil)
	e.runs.setDirect("x")
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(50*time.Minute)))
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, "x")))
	require.Equal(t, int64(1), e.retention(retentionRefused))
	require.Equal(t, 1, e.logs.count("x", "shows its Run"))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(60*time.Minute)))
	require.Equal(t, 5, e.runs.confirmed("x"), "the chain starts again: no read at its first pass")

	// Truly absent: deleted at the second pass after one uncached read.
	e.runs.setDirect()
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(70*time.Minute)))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "x")))
	require.False(t, e.exists(ended))
	require.Equal(t, 6, e.runs.confirmed("x"))
	require.Zero(t, e.runs.confirmed("present"))
}

// A deletion of an absent Run's run that fails after the gap keeps the
// chain: the next pass retries without waiting another interval.
func TestSweepDueAbsentRunRetriedAfterFailure(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	e.putRun(testNS, "gone", 3)
	e.putEnded(testNS, "gone", sweepNow.Add(-time.Hour))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	e.mem.FailNext(objstore.OpDeleteMany, 1, errors.New("store down"))
	require.Error(t, e.srv.sweepDue(ctx, sweepNow.Add(10*time.Minute)))
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "gone")), 3)
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(10*time.Minute+time.Second)))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "gone")), "retried at the next pass")

	// A body that cannot be read keeps the chain too.
	e.putRun(testNS, "gone2", 1)
	ended := e.putEnded(testNS, "gone2", sweepNow.Add(-time.Hour))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(20*time.Minute)))
	e.store.mu.Lock()
	e.store.failGet = ended
	e.store.mu.Unlock()
	require.Error(t, e.srv.sweepDue(ctx, sweepNow.Add(30*time.Minute)))
	e.store.mu.Lock()
	e.store.failGet = ""
	e.store.mu.Unlock()
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(30*time.Minute+time.Second)))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "gone2")))
}

// A run whose frozen spec sets no afterEnd is released without a due time
// (Explicit false): its ended object is filed under KeptHour, which no
// sweep reaches, so the run's data stays however long the sweeps run, and
// the passes do not even read it. Its Run records no deleteAfter.
func TestUnsetAfterEndKeeps(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	e.runs.set(testRun, RunInfo{Terminal: true})
	keys := e.putRun(testNS, testRun, 3)
	ended := &Ended{Run: "my-run", Phase: "Succeeded", EndedAt: sweepNow.Add(-time.Hour)}
	require.NoError(t, e.srv.Release(ctx, testNS, testRun, ended))
	require.Equal(t, []string{KeptKey("p", testNS, testRun)}, e.mem.Keys(EndedPrefix("p", testNS)))
	require.Equal(t, "p/ns/ended/99991231T23/r1", KeptKey("p", testNS, testRun))
	data, _, err := e.mem.Get(ctx, KeptKey("p", testNS, testRun))
	require.NoError(t, err)
	var got Ended
	require.NoError(t, json.Unmarshal(data, &got))
	require.False(t, got.Explicit)
	require.True(t, got.DeleteAfter.IsZero())

	_, gets := e.store.counts()
	for _, at := range []time.Duration{0, time.Hour, 30 * 24 * time.Hour, 10 * 365 * 24 * time.Hour} {
		require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(at)))
	}
	// The Run is gone (deleted 24 h after its end): still kept.
	e.runs.remove(testRun)
	for _, at := range []time.Duration{time.Hour, 2 * time.Hour, 3 * time.Hour} {
		require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(at)))
	}
	require.Equal(t, keys, e.mem.Keys(RunPrefix("p", testNS, testRun)))
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 1)
	_, after := e.store.counts()
	require.Equal(t, gets, after, "a kept run's ended object is never read")
	require.Zero(t, e.retention(retentionDeleted))

	// Nor does the slow sweep give the run another one.
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow))
	require.Len(t, e.mem.Keys(EndedPrefix("p", testNS)), 1)
}

// An explicit afterEnd deletes as before: the release names the due time
// and the first sweep after it deletes the run. A terminal Run that records
// no deleteAfter, though, keeps its run whatever the ended object says.
func TestExplicitAfterEndDeletes(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	due := sweepNow.Add(2 * time.Hour)
	e.runs.set(testRun, RunInfo{Terminal: true, DeleteAfter: due})
	e.putRun(testNS, testRun, 3)
	ended := &Ended{Run: "my-run", Phase: "Succeeded", EndedAt: sweepNow, DeleteAfter: due, Explicit: true}
	require.NoError(t, e.srv.Release(ctx, testNS, testRun, ended))
	require.Equal(t, []string{EndedKey("p", testNS, due, testRun)}, e.mem.Keys(EndedPrefix("p", testNS)))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(time.Hour)))
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, testRun)), 3, "not due yet")
	require.NoError(t, e.srv.sweepDue(ctx, due))
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, testRun)))
	require.Empty(t, e.mem.Keys(EndedPrefix("p", testNS)))
	require.Equal(t, int64(1), e.retention(retentionDeleted))

	// Explicit, due, but the Run records no deleteAfter (a person took it
	// away to keep the run): kept, and counted as such.
	e.runs.set("unrecorded", RunInfo{Terminal: true})
	e.putRun(testNS, "unrecorded", 2)
	e.putEnded(testNS, "unrecorded", sweepNow.Add(-time.Hour))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow))
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "unrecorded")), 2)
	require.Equal(t, int64(1), e.retention(retentionKept))
	require.Equal(t, int64(1), e.retention(retentionDeleted))
}

// An ended object written before this version has no "explicit" (it cannot
// say whether the spec set afterEnd): the run is kept, whatever its due
// time and whether or not its Run exists, and the object is filed again
// under KeptHour so that later passes do not read it.
func TestPreUpgradeEndedKept(t *testing.T) {
	e := newSweepEnv(t)
	ctx := context.Background()
	old := func(uid string, due time.Time) string {
		body := fmt.Sprintf(`{"run":"my-run","phase":"Succeeded","endedAt":%q,"deleteAfter":%q}`,
			due.Add(-168*time.Hour).Format(time.RFC3339), due.Format(time.RFC3339))
		key := EndedKey("p", testNS, due, uid)
		require.NoError(t, e.mem.PutIfAbsent(ctx, key, []byte(body), wire.CRC32C([]byte(body))))
		return key
	}
	e.runs.set("terminal", RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(-2 * time.Hour)})
	e.putRun(testNS, "terminal", 2)
	oldTerminal := old("terminal", sweepNow.Add(-2*time.Hour))
	e.putRun(testNS, "gone", 2)
	oldGone := old("gone", sweepNow.Add(-30*time.Hour))
	// An unreadable body cannot say either.
	e.putRun(testNS, "garbled", 2)
	garbled := EndedKey("p", testNS, sweepNow.Add(-3*time.Hour), "garbled")
	require.NoError(t, e.mem.PutIfAbsent(ctx, garbled, []byte("{"), wire.CRC32C([]byte("{"))))

	for _, at := range []time.Duration{0, 10 * time.Minute, 24 * time.Hour} {
		require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(at)))
	}
	for _, uid := range []string{"terminal", "gone", "garbled"} {
		require.Len(t, e.mem.Keys(RunPrefix("p", testNS, uid)), 2, uid)
	}
	want := []string{KeptKey("p", testNS, "garbled"), KeptKey("p", testNS, "gone"), KeptKey("p", testNS, "terminal")}
	require.Equal(t, want, e.mem.Keys(EndedPrefix("p", testNS)), "filed again under the kept hour")
	for _, k := range []string{oldTerminal, oldGone} {
		_, _, err := e.mem.Get(ctx, k)
		require.ErrorIs(t, err, objstore.ErrNotFound)
	}
	// The body moves as it was.
	data, _, err := e.mem.Get(ctx, KeptKey("p", testNS, "garbled"))
	require.NoError(t, err)
	require.Equal(t, "{", string(data))
	require.Equal(t, int64(3), e.retention(retentionKept))
	require.Zero(t, e.retention(retentionDeleted))
	_, gets := e.store.counts()
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(48*time.Hour)))
	_, after := e.store.counts()
	require.Equal(t, gets, after, "not read again")
}

// The run history is always on, so every Run has history records, and an
// orphan run directory (its Run deleted while it ran, released without an ended
// object, or one whose Run never recorded an end) is kept: once its Run has
// been absent on two passes RetentionAdopt apart, the slow sweep files it
// under KeptHour, and a later pass leaves it alone. A terminal Run whose
// spec set no afterEnd is kept too; one whose spec set it is due at its
// deleteAfter.
func TestAdoptKeepsOrphanWithHistory(t *testing.T) {
	adopt := 24 * time.Hour
	e := newSweepEnv(t, func(c *Config) { c.RetentionAdopt = adopt })
	ctx := context.Background()
	e.putRun(testNS, "orphan", 2)
	e.runs.set("kept", RunInfo{Terminal: true, DeleteAfter: sweepNow.Add(time.Hour)}) // pre-upgrade deleteAfter, no afterEnd
	e.putRun(testNS, "kept", 2)
	due := sweepNow.Add(5 * time.Hour)
	e.runs.set("explicit", RunInfo{Terminal: true, DeleteAfter: due, AfterEndSet: true})
	e.putRun(testNS, "explicit", 2)

	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow))
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow.Add(adopt)))
	want := []string{EndedKey("p", testNS, due, "explicit"), KeptKey("p", testNS, "kept"), KeptKey("p", testNS, "orphan")}
	require.Equal(t, want, e.mem.Keys(EndedPrefix("p", testNS)))
	for _, uid := range []string{"orphan", "kept"} {
		data, _, err := e.mem.Get(ctx, KeptKey("p", testNS, uid))
		require.NoError(t, err)
		var body Ended
		require.NoError(t, json.Unmarshal(data, &body))
		require.False(t, body.Explicit, uid)
	}
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(100*24*time.Hour)))
	require.NoError(t, e.srv.sweepDue(ctx, sweepNow.Add(200*24*time.Hour)))
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "orphan")), 2)
	require.Len(t, e.mem.Keys(RunPrefix("p", testNS, "kept")), 2)
	require.Empty(t, e.mem.Keys(RunPrefix("p", testNS, "explicit")))
	require.NoError(t, e.srv.sweepAdopt(ctx, sweepNow.Add(2*adopt)))
	require.Equal(t, int64(3), e.retention(retentionAdopted), "each adopted once")
}
