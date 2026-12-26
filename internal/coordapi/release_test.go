package coordapi

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// oneRun authenticates every token as attempt 1 of node src of ns/r1 and
// serves that run's topology: src, one output.
type oneRun struct{}

func (oneRun) Authenticate(context.Context, string) (coord.Identity, error) {
	return coord.Identity{Namespace: "ns", RunUID: "r1", Node: "src", Attempt: 1, Slot: -1}, nil
}

func (oneRun) Get(context.Context, string, string) (coord.RunTopology, error) {
	return coord.RunTopology{Namespace: "ns", RunUID: "r1",
		Nodes: []coord.NodeSpec{{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}}}}, nil
}

// coordServer starts a coordinator over a fresh Mem, its API served
// without an owner.
func coordServer(t *testing.T) (*coord.Server, *objstore.Mem, string, *httptest.Server) {
	t.Helper()
	mem := objstore.NewMem()
	srv := coord.New(coord.Config{Store: mem, Prefix: "p", Auth: oneRun{}, Topology: oneRun{},
		Sleep: func(time.Duration) {}})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	api := httptest.NewServer(NewHandler(srv, staticAuthz(testToken), nil))
	t.Cleanup(api.Close)
	return srv, mem, l.Addr().String(), api
}

// helloSrc connects as src and returns the connection once it is ACKed.
func helloSrc(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	f, err := wire.Encode(&wire.Hello{Token: "t"})
	require.NoError(t, err)
	require.NoError(t, wire.WriteFrame(conn, f))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	fr, err := wire.ReadFrame(conn)
	require.NoError(t, err)
	m, err := wire.Decode(fr)
	require.NoError(t, err)
	require.IsType(t, &wire.HelloAck{}, m)
	return conn
}

// errorOf reads frames until an ERROR and returns its kind.
func errorOf(t *testing.T, conn net.Conn) string {
	t.Helper()
	for {
		fr, err := wire.ReadFrame(conn)
		require.NoError(t, err)
		m, err := wire.Decode(fr)
		require.NoError(t, err)
		if em, ok := m.(*wire.ErrorMsg); ok {
			return em.Kind
		}
	}
}

// A DELETE with a body drops the run, then creates exactly
// …/ended/<due>/<uid>; a repeat is a 204 that creates nothing new.
func TestDeleteWithBodyWritesEnded(t *testing.T) {
	srv, mem, addr, api := coordServer(t)
	conn := helloSrc(t, addr)
	_, held := srv.RunStatus("ns", "r1")
	require.True(t, held)

	c := NewClient(api.URL, func() (string, error) { return testToken, nil }, nil)
	due := time.Date(2026, 11, 27, 9, 0, 1, 0, time.UTC)
	e := &coord.Ended{Run: "my-run", Phase: "Failed", EndedAt: due.Add(-time.Hour), DeleteAfter: due, Explicit: true}
	require.NoError(t, c.Evict(context.Background(), "ns", "r1", e))
	require.Equal(t, wire.KindNotOwner, errorOf(t, conn))
	_, held = srv.RunStatus("ns", "r1")
	require.False(t, held, "dropped")
	want := []string{"p/ns/ended/20261127T09/r1"}
	require.Equal(t, want, mem.Keys(coord.EndedPrefix("p", "ns")))
	data, _, err := mem.Get(context.Background(), want[0])
	require.NoError(t, err)
	require.JSONEq(t, `{"run":"my-run","phase":"Failed","endedAt":"2026-11-27T08:00:01Z","deleteAfter":"2026-11-27T09:00:01Z","explicit":true}`, string(data))

	before := len(mem.Keys(""))
	require.NoError(t, c.Evict(context.Background(), "ns", "r1", e))
	require.Equal(t, want, mem.Keys(coord.EndedPrefix("p", "ns")))
	require.Len(t, mem.Keys(""), before, "nothing new")

	// A body the coordinator refuses (no terminal phase) is a 400, which the
	// client reports as rejected, not as an unwell coordinator.
	err = c.Evict(context.Background(), "ns", "r1", &coord.Ended{Run: "my-run"})
	require.ErrorIs(t, err, ErrRejected)
	require.ErrorContains(t, err, "400")
	require.Len(t, mem.Keys(""), before)
}

// A DELETE without a body behaves as before: the run is dropped and no
// ended object is written (an operator of the previous version).
func TestDeleteWithoutBodyWritesNothing(t *testing.T) {
	srv, mem, addr, api := coordServer(t)
	conn := helloSrc(t, addr)
	resp, _ := do(t, http.MethodDelete, api.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Equal(t, wire.KindNotOwner, errorOf(t, conn))
	_, held := srv.RunStatus("ns", "r1")
	require.False(t, held)
	require.Empty(t, mem.Keys(coord.EndedPrefix("p", "ns")))
}

// deleteBody sends a DELETE with body, without following redirects.
func deleteBody(t *testing.T, url, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodDelete, url, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Content-Type", "application/json")
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := hc.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp
}

// The body is decoded leniently (a newer operator's fields are ignored);
// one that does not decode is a 400 and nothing is released.
func TestDeleteBodyDecoding(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	resp := deleteBody(t, srv.URL+"/v1/namespaces/ns/runs/r1",
		`{"run":"x","phase":"Succeeded","endedAt":"2026-11-20T10:00:00Z","deleteAfter":"2026-11-27T10:00:00Z","later":1}`)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Len(t, b.ended, 1)
	require.Equal(t, &coord.Ended{Run: "x", Phase: "Succeeded", EndedAt: time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC),
		DeleteAfter: time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)}, b.ended[0])

	for _, body := range []string{`{"run":`, `[1]`, `{"deleteAfter":"tomorrow"}`, strings.Repeat(" ", maxReleaseBody+1) + "{}"} {
		resp = deleteBody(t, srv.URL+"/v1/namespaces/ns/runs/r1", body)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, body[:min(len(body), 30)])
	}
	require.Len(t, b.evicted, 1)

	resp = deleteBody(t, srv.URL+"/v1/namespaces/ns/runs/r1", "  \n")
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Equal(t, []*coord.Ended{b.ended[0], nil}, b.ended, "a blank body is no body")
}

// A release for a run another replica owns is redirected, body and all,
// and the owner receives it.
func TestDeleteWithBodyRedirected(t *testing.T) {
	st := newPKI(t)
	ob := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	ownerSrv := serveTLS(t, st, NewHandler(ob, staticAuthz(testToken), nil))
	first := &fakeBackend{}
	firstSrv := serveTLS(t, st, NewHandler(first, staticAuthz(testToken), ownedBy(hostOf(ownerSrv))))

	e := &coord.Ended{Run: "x", Phase: "Cancelled", DeleteAfter: time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)}
	c := NewClient(firstSrv.URL, func() (string, error) { return testToken, nil }, trusting(t, st.Bundle()))
	require.NoError(t, c.Evict(context.Background(), "ns", "r1", e))
	require.Empty(t, first.evicted)
	require.Equal(t, []string{"ns/r1"}, ob.evicted)
	require.Equal(t, []*coord.Ended{e}, ob.ended)
}

// A coordinator of the previous version never reads the DELETE's body: the
// new operator's release still gets its 204.
func TestReleaseToPreviousCoordinator(t *testing.T) {
	var released []string
	mux := http.NewServeMux()
	// As plan 5's handler: the run is dropped, the body is left unread.
	mux.HandleFunc("DELETE "+runPath("{ns}", "{uid}"), func(w http.ResponseWriter, r *http.Request) {
		released = append(released, r.PathValue("ns")+"/"+r.PathValue("uid"))
		w.WriteHeader(http.StatusNoContent)
	})
	old := httptest.NewServer(mux)
	t.Cleanup(old.Close)
	c := NewClient(old.URL, func() (string, error) { return testToken, nil }, nil)
	e := &coord.Ended{Run: "x", Phase: "Succeeded", DeleteAfter: time.Now()}
	require.NoError(t, c.Evict(context.Background(), "ns", "r1", e))
	require.NoError(t, c.Evict(context.Background(), "ns", "r1", e))
	require.Equal(t, []string{"ns/r1", "ns/r1"}, released)
}
