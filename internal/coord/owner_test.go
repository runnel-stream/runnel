package coord

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// runToken returns a token of multiAuth for node's attempt in run.
func runToken(run, node string, attempt int) string {
	return run + ":" + node + "#" + strconv.Itoa(attempt)
}

// multiAuth accepts tokens "<run>:<node>#<attempt>" for runs of testNS.
type multiAuth struct{}

func (multiAuth) Authenticate(_ context.Context, tok string) (Identity, error) {
	run, rest, ok1 := strings.Cut(tok, ":")
	node, n, ok2 := strings.Cut(rest, "#")
	attempt, err := strconv.Atoi(n)
	if !ok1 || !ok2 || err != nil {
		return Identity{}, errors.New("unknown token")
	}
	return Identity{Namespace: testNS, RunUID: run, Node: node, Attempt: attempt}, nil
}

// multiTopology serves the pipeline for any run of testNS and counts the
// lookups; gate, if set, is waited on before each answer.
type multiTopology struct {
	calls atomic.Int32
	gate  chan struct{}
}

func (m *multiTopology) Get(_ context.Context, ns, run string) (RunTopology, error) {
	m.calls.Add(1)
	if m.gate != nil {
		<-m.gate
	}
	if ns != testNS {
		return RunTopology{}, errors.New("no such run")
	}
	return RunTopology{Namespace: ns, RunUID: run, Nodes: pipeline(stream.ModeReplay)}, nil
}

// fakeOwnership owns every run except those given another owner; known
// false makes the membership unknown.
type fakeOwnership struct {
	mu     sync.Mutex
	known  bool
	others map[string]string // run UID → owner's shim address
	asked  []string          // namespace/run of every question
}

func newFakeOwnership() *fakeOwnership {
	return &fakeOwnership{known: true, others: map[string]string{}}
}

func (o *fakeOwnership) Owner(ns, run string) (string, bool, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.asked = append(o.asked, ns+"/"+run)
	if !o.known {
		return "", false, false
	}
	if addr, ok := o.others[run]; ok {
		return addr, false, true
	}
	return "self:1", true, true
}

func (o *fakeOwnership) move(run, addr string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.others[run] = addr
}

// ownerEnv is a test env over multiAuth and a multiTopology, with own as
// its Ownership (none when nil).
func ownerEnv(t *testing.T, own Ownership, topo *multiTopology) *testEnv {
	return newTestEnv(t, nil, func(c *Config) {
		c.Auth = multiAuth{}
		c.Topology = topo
		c.Ownership = own
	})
}

func (e *testEnv) heldRun(run string) bool {
	_, ok := e.srv.RunStatus(testNS, run)
	return ok
}

func reassign(t *testing.T, srv *Server) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	moved := srv.Reassign(ctx)
	require.NoError(t, ctx.Err(), "Reassign did not finish")
	return moved
}

func TestHelloToNonOwnerIsRedirected(t *testing.T) {
	own := newFakeOwnership()
	own.move("r1", "10.9.8.7:8044")
	topo := &multiTopology{}
	e := ownerEnv(t, own, topo)

	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: runToken("r1", "src", 1)})
	m := c.recv()
	r, ok := m.(*wire.Redirect)
	require.True(t, ok, "want REDIRECT, got %#v", m)
	require.Equal(t, "10.9.8.7:8044", r.Addr)
	c.expectClosed()

	require.False(t, e.heldRun("r1"), "run loaded")
	require.Zero(t, topo.calls.Load(), "topology asked")
	own.mu.Lock()
	require.Equal(t, []string{testNS + "/r1"}, own.asked, "asked by the authenticated identity")
	own.mu.Unlock()
}

func TestHelloBeforeMembershipIsTemporary(t *testing.T) {
	own := newFakeOwnership()
	own.known = false
	topo := &multiTopology{}
	e := ownerEnv(t, own, topo)

	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: runToken("r1", "src", 1)})
	emsg := c.expectError(wire.KindStore)
	require.Contains(t, emsg.Message, "membership not known yet")
	require.False(t, e.heldRun("r1"))
	require.Zero(t, topo.calls.Load())
}

func TestReassignEvictsOnlyMovedRuns(t *testing.T) {
	own := newFakeOwnership()
	e := ownerEnv(t, own, &multiTopology{})

	c1, c2 := dial(t, e.addr), dial(t, e.addr)
	c1.hello(runToken("r1", "src", 1), false)
	c2.hello(runToken("r2", "src", 1), false)
	data := payload(4096, 3)
	c1.sendData(out, 0, data[:1024])
	c2.sendData(out, 0, data[:1024])
	c1.waitAck(out, 1024)
	c2.waitAck(out, 1024)

	own.move("r1", "10.9.8.7:8044")
	require.Equal(t, 1, reassign(t, e.srv))
	c1.expectError(wire.KindNotOwner)
	require.False(t, e.heldRun("r1"), "moved run still held")

	// The run still owned keeps its session and its data flows.
	require.True(t, e.heldRun("r2"))
	c2.sendData(out, 1024, data[1024:])
	c2.waitAck(out, 4096)
	st, ok := e.srv.NodeStatus(testNS, "r2", "src")
	require.True(t, ok)
	require.True(t, st.Connected)

	// A new HELLO for the moved run is redirected.
	c3 := dial(t, e.addr)
	c3.send(&wire.Hello{Token: runToken("r1", "src", 1), Reconnect: true})
	_, ok = c3.recv().(*wire.Redirect)
	require.True(t, ok)
}

func TestReassignIsIdempotent(t *testing.T) {
	own := newFakeOwnership()
	e := ownerEnv(t, own, &multiTopology{})
	c := dial(t, e.addr)
	c.hello(runToken("r1", "src", 1), false)

	require.Zero(t, reassign(t, e.srv), "nothing moved")
	c.ping()
	require.True(t, e.heldRun("r1"))

	own.move("r1", "10.9.8.7:8044")
	require.Equal(t, 1, reassign(t, e.srv))
	require.Zero(t, reassign(t, e.srv))
	c.expectError(wire.KindNotOwner)
	require.False(t, e.heldRun("r1"))
}

func TestNilOwnershipOwnsEverything(t *testing.T) {
	topo := &multiTopology{}
	e := ownerEnv(t, nil, topo)
	c := dial(t, e.addr)
	c.hello(runToken("r1", "src", 1), false)
	c.sendData(out, 0, payload(1024, 5))
	c.waitAck(out, 1024)
	require.Zero(t, reassign(t, e.srv))
	c.ping()
	require.True(t, e.heldRun("r1"))
	require.Equal(t, int32(1), topo.calls.Load())
}

// A run whose load began while this process owned it, and which moved
// before the load ended, is not taken into memory once Reassign has
// returned: the HELLO is answered not_owner.
func TestReassignDuringLoadRefusesRun(t *testing.T) {
	own := newFakeOwnership()
	topo := &multiTopology{gate: make(chan struct{})}
	e := ownerEnv(t, own, topo)

	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: runToken("r1", "src", 1)})
	e.eventually(func() bool { return topo.calls.Load() == 1 }, "topology asked")

	own.move("r1", "10.9.8.7:8044")
	require.Zero(t, reassign(t, e.srv), "nothing held yet")
	close(topo.gate)
	c.expectError(wire.KindNotOwner)
	require.False(t, e.heldRun("r1"))
}

// TestEvictAllEvictsEveryRun: on shutdown every run held is evicted, each
// session getting ERROR{not_owner}, whatever the membership says.
func TestEvictAllEvictsEveryRun(t *testing.T) {
	e := ownerEnv(t, newFakeOwnership(), &multiTopology{})
	c1, c2 := dial(t, e.addr), dial(t, e.addr)
	c1.hello(runToken("r1", "src", 1), false)
	c2.hello(runToken("r2", "src", 1), false)

	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.Equal(t, 2, e.srv.EvictAll(ctx))
	require.NoError(t, ctx.Err(), "EvictAll did not finish")
	c1.expectError(wire.KindNotOwner)
	c2.expectError(wire.KindNotOwner)
	require.False(t, e.heldRun("r1"))
	require.False(t, e.heldRun("r2"))
}

// setOwnership is the Ownership of a member view, as the coordinator
// command adapts it.
type setOwnership struct{ v member.View }

func (o setOwnership) Owner(ns, run string) (string, bool, bool) {
	m, self, ok := o.v.Owner(member.RunKey(ns, run))
	return m.ShimAddr, self, ok
}

// TestLeavingReplicaRedirectsHeldRuns: once a leaving replica's view no
// longer holds itself (kube.LeaseMembers leaves so when Run returns),
// EvictAll hands its runs over: a shim reconnecting to it is redirected to
// the peer, and the run is not loaded again.
func TestLeavingReplicaRedirectsHeldRuns(t *testing.T) {
	self := member.Member{ID: "a", ShimAddr: "10.0.0.1:8044", APIAddr: "10.0.0.1:8045"}
	peer := member.Member{ID: "b", ShimAddr: "10.0.0.2:8044", APIAddr: "10.0.0.2:8045"}
	set := member.NewSet("a")
	set.Replace([]member.Member{self, peer})
	run := ""
	for i := 0; run == ""; i++ {
		if _, isSelf, _ := set.Owner(member.RunKey(testNS, "r"+strconv.Itoa(i))); isSelf {
			run = "r" + strconv.Itoa(i)
		}
	}
	topo := &multiTopology{}
	e := ownerEnv(t, setOwnership{set}, topo)
	c1 := dial(t, e.addr)
	c1.hello(runToken(run, "src", 1), false)
	loads := topo.calls.Load()

	set.Replace([]member.Member{peer}) // the lease loop has left
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.Equal(t, 1, e.srv.EvictAll(ctx))
	c1.expectError(wire.KindNotOwner)

	c2 := dial(t, e.addr)
	c2.send(&wire.Hello{Token: runToken(run, "src", 1), Reconnect: true})
	m := c2.recv()
	r, ok := m.(*wire.Redirect)
	require.True(t, ok, "want REDIRECT, got %#v", m)
	require.Equal(t, peer.ShimAddr, r.Addr)
	require.False(t, e.heldRun(run), "run loaded again")
	require.Equal(t, loads, topo.calls.Load(), "topology asked again")
}
