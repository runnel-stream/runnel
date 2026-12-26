package harness

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
)

func TestMain(m *testing.M) { Main(m) }

// fakeTB records fatal failures and cleanups instead of acting on the real
// test, so a harness failure path can be observed from outside. Logging
// goes to the real test.
type fakeTB struct {
	testing.TB
	mu       sync.Mutex
	fatal    []string
	cleanups []func()
}

func (f *fakeTB) Helper() {}

func (f *fakeTB) Fatal(args ...any) { f.fail(fmt.Sprint(args...)) }

func (f *fakeTB) Fatalf(format string, args ...any) { f.fail(fmt.Sprintf(format, args...)) }

func (f *fakeTB) FailNow() { f.fail("FailNow") }

func (f *fakeTB) fail(msg string) {
	f.mu.Lock()
	f.fatal = append(f.fatal, msg)
	f.mu.Unlock()
	runtime.Goexit()
}

func (f *fakeTB) Cleanup(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleanups = append(f.cleanups, fn)
}

// blackhole accepts connections and never answers them.
func blackhole(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var (
		mu    sync.Mutex
		conns []net.Conn
	)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return l.Addr().String()
}

// running reports whether a process whose command line contains path runs.
func running(t *testing.T, path string) bool {
	err := exec.Command("pgrep", "-f", path).Run()
	if err == nil {
		return true
	}
	var ee *exec.ExitError
	require.ErrorAs(t, err, &ee, "pgrep")
	return false
}

// TestCoordinatorStartupTimeoutLeavesNoProcess: a coordinator that never
// serves (its store never answers the startup probe) is killed and waited
// for before StartCoordinator fails the test.
func TestCoordinatorStartupTimeoutLeavesNoProcess(t *testing.T) {
	bin, err := buildBinaries()
	require.NoError(t, err)
	coordPath := filepath.Join(bin, coordinatorBin)
	dir := t.TempDir()
	ft := &fakeTB{TB: t}
	c := &Cluster{
		t: ft, bin: bin, prefix: "p", dir: dir,
		s3: objstore.S3Config{Endpoint: "http://" + blackhole(t), Region: "us-east-1", Bucket: "b",
			AccessKey: "k", SecretKey: "s", PathStyle: true},
		auth: filepath.Join(dir, "auth.json"), topo: dir,
		coords: []*coordinator{{addr: freeAddr(t), debug: freeAddr(t)}},
		http:   &http.Client{Timeout: time.Second}, tokens: map[string]identity{},
		startTimeout: 500 * time.Millisecond,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.StartCoordinator()
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("StartCoordinator did not return")
	}
	require.Len(t, ft.fatal, 1)
	require.Contains(t, ft.fatal[0], "coordinator not serving after 500ms")
	require.False(t, running(t, coordPath), "coordinator survived its failed startup")
	require.Nil(t, c.coords[0].proc)
}

// fakeCoordinators returns coordinators whose debug status addresses serve
// the given handlers; a nil handler is a coordinator that does not run.
func fakeCoordinators(t *testing.T, handlers ...http.HandlerFunc) []*coordinator {
	var out []*coordinator
	for i, h := range handlers {
		co := &coordinator{id: "c" + strconv.Itoa(i), debug: freeAddr(t)}
		if h != nil {
			srv := httptest.NewServer(h)
			t.Cleanup(srv.Close)
			co.debug, co.proc = strings.TrimPrefix(srv.URL, "http://"), &process{}
		}
		out = append(out, co)
	}
	return out
}

// serveStatus answers every node of run "u" with st, anything else 404.
func serveStatus(st coord.NodeStatus) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("run") != "u" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(st)
	}
}

func notFound(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }

// TestStatusAsksTheHolders: with several coordinators, status asks those
// that run; of several holders the newest attempt wins, then the connected
// one; a holder answers even when another coordinator is unreachable.
func TestStatusAsksTheHolders(t *testing.T) {
	unreachable := func(w http.ResponseWriter, r *http.Request) {
		hj, _ := w.(http.Hijacker)
		conn, _, _ := hj.Hijack()
		_ = conn.Close()
	}
	cases := []struct {
		name     string
		handlers []http.HandlerFunc
		want     coord.NodeStatus
		found    bool
		err      bool
	}{
		{"one holder of three", []http.HandlerFunc{notFound, nil, serveStatus(coord.NodeStatus{Attempt: 1})},
			coord.NodeStatus{Attempt: 1}, true, false},
		{"newest attempt", []http.HandlerFunc{serveStatus(coord.NodeStatus{Attempt: 2}), serveStatus(coord.NodeStatus{Attempt: 1, Connected: true})},
			coord.NodeStatus{Attempt: 2}, true, false},
		{"connected of one attempt", []http.HandlerFunc{serveStatus(coord.NodeStatus{Attempt: 1}), serveStatus(coord.NodeStatus{Attempt: 1, Connected: true})},
			coord.NodeStatus{Attempt: 1, Connected: true}, true, false},
		{"holder beside an unreachable one", []http.HandlerFunc{unreachable, serveStatus(coord.NodeStatus{Attempt: 3})},
			coord.NodeStatus{Attempt: 3}, true, false},
		{"none holds it: a hand-over", []http.HandlerFunc{notFound, nil, notFound}, coord.NodeStatus{}, false, false},
		{"none holds it, one unreachable", []http.HandlerFunc{notFound, unreachable}, coord.NodeStatus{}, false, true},
		{"none runs", []http.HandlerFunc{nil, nil}, coord.NodeStatus{}, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Cluster{t: t, coords: fakeCoordinators(t, tc.handlers...), http: &http.Client{Timeout: time.Second}}
			st, found, err := c.status("u", "n")
			require.Equal(t, tc.err, err != nil, "err %v", err)
			require.Equal(t, tc.found, found)
			require.Equal(t, tc.want, st)
		})
	}
}

// TestHolderAsksEveryNode: a coordinator holds a run when it holds any of
// its nodes; one that does not run holds nothing.
func TestHolderAsksEveryNode(t *testing.T) {
	onlyLast := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("node") != "c" {
			http.NotFound(w, r)
			return
		}
		serveStatus(coord.NodeStatus{Attempt: 1})(w, r)
	}
	c := &Cluster{t: t, http: &http.Client{Timeout: time.Second},
		coords: fakeCoordinators(t, notFound, onlyLast, nil, serveStatus(coord.NodeStatus{Attempt: 1}))}
	require.Equal(t, []int{1, 3}, c.Holder(&Run{c: c, uid: "u", order: []string{"a", "b", "c"}}))
	require.Empty(t, c.Holder(&Run{c: c, uid: "other", order: []string{"a", "b", "c"}}))
}

// TestSeveralCoordinators: every coordinator has its own addresses and
// members file, starting with all of them; SetMembers rewrites one file,
// SetMembersAll every one; a run lands on its owner by rendezvous hashing,
// which Holder shows; a killed coordinator holds nothing and starts again.
func TestSeveralCoordinators(t *testing.T) {
	c := Start(t, Options{Coordinators: 3})
	require.Len(t, c.coords, 3)
	seen := map[string]bool{}
	for _, co := range c.coords {
		for _, a := range []string{co.addr, co.debug, co.members} {
			require.False(t, seen[a], "%s shared", a)
			seen[a] = true
		}
	}
	readMembers := func(i int) []member.Member {
		data, err := os.ReadFile(c.coords[i].members)
		require.NoError(t, err)
		var ms []member.Member
		require.NoError(t, json.Unmarshal(data, &ms))
		return ms
	}
	trim := []string{names.CapTrim} // every coordinator the harness starts is of this version
	all := []member.Member{{ID: "c0", ShimAddr: c.coords[0].addr, Caps: trim}, {ID: "c1", ShimAddr: c.coords[1].addr, Caps: trim},
		{ID: "c2", ShimAddr: c.coords[2].addr, Caps: trim}}
	for i := range 3 {
		require.Equal(t, all, readMembers(i))
	}
	c.SetMembers(1, 2, 0)
	require.Equal(t, []member.Member{all[2], all[0]}, readMembers(1))
	require.Equal(t, all, readMembers(0))
	c.SetMembersAll()
	for i := range 3 {
		require.Equal(t, []member.Member{}, readMembers(i))
	}
	c.SetMembersAll(0, 1, 2)

	r := c.Run([]Node{
		{ID: "gen", Cmd: []string{c.Prog("gen"), "-bytes", "100000", "-seed", "3"}},
		{ID: "sink", Cmd: []string{"cat"}, Input: &coord.EdgeRef{Node: "gen", Port: "output"}},
	})
	require.NoError(t, r.Wait(time.Minute))
	owner := c.OwnerOf(r, 0, 1, 2)
	m, _ := member.Rendezvous(all, member.RunKey(Namespace, r.uid))
	require.Equal(t, m.ID, c.coords[owner].id)
	require.Equal(t, []int{owner}, c.Holder(r))
	require.EqualValues(t, 100000, r.StreamDigest("sink", "output").Len)

	c.KillCoordinatorN(owner)
	require.Empty(t, c.Holder(r))
	c.StartCoordinatorN(owner)
	require.Equal(t, 1, c.CoordinatorRestarts())
	require.Empty(t, c.Holder(r), "a new process holds nothing yet")
}

// TestDelayedWriteIsDeliveredLate: a delayed write is forwarded on release
// with its body, although its sender gave up long before; the store's
// refusal of a conditional create is recorded; other writes pass at once.
func TestDelayedWriteIsDeliveredLate(t *testing.T) {
	var (
		mu     sync.Mutex
		stored = map[string]string{}
	)
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		if _, ok := stored[r.URL.Path]; ok && r.Header.Get("If-None-Match") == "*" {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		stored[r.URL.Path] = string(body)
	}))
	t.Cleanup(store.Close)
	g, err := startStoreGate(store.URL)
	require.NoError(t, err)
	t.Cleanup(g.close)
	put := func(key, body string, timeout time.Duration) error {
		req, err := http.NewRequest(http.MethodPut, "http://"+g.addr+"/bucket/"+key, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("If-None-Match", "*")
		resp, err := (&http.Client{Timeout: timeout}).Do(req)
		if err == nil {
			resp.Body.Close()
		}
		return err
	}
	get := func(key string) (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		v, ok := stored["/bucket/"+key]
		return v, ok
	}

	d := g.delay("run/a/")
	require.Error(t, put("run/a/1.seg", "late", 200*time.Millisecond), "the sender gives up")
	require.Error(t, put("run/a/2.seg", "late2", 200*time.Millisecond), "the sender gives up")
	require.NoError(t, put("run/b/1.seg", "other", time.Second), "not delayed")
	require.Equal(t, []string{"run/a/1.seg", "run/a/2.seg"}, d.keys())
	_, ok := get("run/a/1.seg")
	require.False(t, ok, "forwarded before release")

	require.NoError(t, put("run/b/1.seg", "again", time.Second))
	require.Equal(t, []string{"run/b/1.seg"}, g.refusedKeys())
	// Someone else creates run/a/1.seg first.
	mu.Lock()
	stored["/bucket/run/a/1.seg"] = "first"
	mu.Unlock()

	g.undelay(d)
	v, _ := get("run/a/1.seg")
	require.Equal(t, "first", v, "the late conditional create was refused")
	v, _ = get("run/a/2.seg")
	require.Equal(t, "late2", v, "the late write landed")
	require.Equal(t, []string{"run/b/1.seg", "run/a/1.seg"}, g.refusedKeys())
	require.NoError(t, put("run/a/3.seg", "now", time.Second), "no longer delayed")
}
