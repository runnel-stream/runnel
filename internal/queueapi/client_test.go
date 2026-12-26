package queueapi_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

func fixedToken(tok string) func() (string, error) {
	return func() (string, error) { return tok, nil }
}

// TestClientRoundTrip: every method of the client against the handler,
// and the errors it maps the answers to.
func TestClientRoundTrip(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	c := queueapi.NewClient(e.srv.URL+"/", "team-a", "q1", fixedToken(token), nil)

	res, err := c.Push(ctx, []queue.PushItem{
		{Key: "a", Params: json.RawMessage(`{"x":1}`)},
		{Key: "b"},
		{Key: "c", Params: json.RawMessage(`[1]`)},
	})
	require.NoError(t, err)
	require.Len(t, res, 3)
	require.Equal(t, queue.PushResult{ID: queue.ItemID("a"), Result: "created"}, res[0])
	require.Equal(t, queue.PushResult{ID: queue.ItemID("b"), Result: "created"}, res[1], "no params: {}")
	require.Equal(t, "error", res[2].Result)

	_, err = c.Push(ctx, make([]queue.PushItem, queue.MaxPushItems+1))
	require.Error(t, err)

	items, next, err := c.List(ctx, queue.StateWaiting, "", 1)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.NotEmpty(t, next)
	more, next, err := c.List(ctx, queue.StateWaiting, next, 0)
	require.NoError(t, err)
	require.Len(t, more, 1)
	require.Empty(t, next)
	require.ElementsMatch(t, []string{queue.ItemID("a"), queue.ItemID("b")}, []string{items[0].ID, more[0].ID})

	s, err := c.Stats(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, s.Waiting)

	require.ErrorIs(t, c.Requeue(ctx, queue.ItemID("a")), queue.ErrWrongState)
	require.NoError(t, c.Drop(ctx, queue.ItemID("a")))
	require.NoError(t, c.Drop(ctx, queue.ItemID("a")), "a repeat is fine")
	v, err := c.Get(ctx, queue.ItemID("a"))
	require.NoError(t, err)
	require.Equal(t, queue.StateDropped, v.State)
	require.Equal(t, "a", v.Key)
	require.JSONEq(t, `{"x":1}`, string(v.Params))
	require.Len(t, v.History, 1)
	require.NoError(t, c.Requeue(ctx, queue.ItemID("a")))
	v, err = c.Get(ctx, queue.ItemID("a"))
	require.NoError(t, err)
	require.Equal(t, queue.StateWaiting, v.State)

	_, err = c.Get(ctx, queue.ItemID("zz"))
	require.ErrorIs(t, err, queue.ErrNoItem)
	_, err = c.Get(ctx, "not-an-id")
	require.ErrorIs(t, err, queue.ErrNoItem)
	require.ErrorIs(t, c.Drop(ctx, queue.ItemID("zz")), queue.ErrNoItem)

	_, err = queueapi.NewClient(e.srv.URL, "team-a", "nope", fixedToken(token), nil).Stats(ctx)
	require.ErrorIs(t, err, queueapi.ErrNoQueue)
	_, err = queueapi.NewClient(e.srv.URL, "team-a", "nope", fixedToken(token), nil).Get(ctx, queue.ItemID("a"))
	require.ErrorIs(t, err, queueapi.ErrNoQueue, "an item route of a missing queue")
	_, err = queueapi.NewClient(e.srv.URL, "team-a", "q1", fixedToken(""), nil).Stats(ctx)
	require.ErrorIs(t, err, queueapi.ErrUnauthenticated)
	_, err = queueapi.NewClient(e.srv.URL, "team-a", "q1", func() (string, error) { return "", errors.New("no file") }, nil).Stats(ctx)
	require.ErrorContains(t, err, "no file")

	e.setAuth(func(string, string, string) error { return queueapi.ErrForbidden })
	_, err = c.Stats(ctx)
	require.ErrorIs(t, err, queueapi.ErrForbidden)

	e.setAuth(func(string, string, string) error { return queueapi.ErrBusy })
	_, err = c.Push(ctx, []queue.PushItem{{Key: "d"}})
	require.ErrorIs(t, err, queueapi.ErrBusy)
	var be *queueapi.BusyError
	require.ErrorAs(t, err, &be)
	require.Equal(t, time.Second, be.RetryAfter)
}

// TestClientBusyAndRedirects: any 503 is a BusyError with the server's
// Retry-After; a redirect is not followed.
func TestClientBusyAndRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("state") {
		case "waiting":
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			http.Redirect(w, r, "http://elsewhere.invalid/", http.StatusTemporaryRedirect)
		}
	}))
	t.Cleanup(srv.Close)
	c := queueapi.NewClient(srv.URL, "ns", "q", fixedToken(token), nil)
	_, _, err := c.List(t.Context(), queue.StateWaiting, "", 0)
	var be *queueapi.BusyError
	require.ErrorAs(t, err, &be)
	require.Equal(t, 7*time.Second, be.RetryAfter)
	_, _, err = c.List(t.Context(), queue.StateDone, "", 0)
	require.Error(t, err)
	require.ErrorContains(t, err, "307")
}

// TestClientTLS: the TLS config is asked for at each new connection.
func TestClientTLS(t *testing.T) {
	e := newEnv(t)
	srv := httptest.NewTLSServer(e.h)
	t.Cleanup(srv.Close)
	calls := 0
	cfg := func() (*tls.Config, error) {
		calls++
		return &tls.Config{RootCAs: srvPool(srv), MinVersion: tls.VersionTLS12}, nil
	}
	c := queueapi.NewClient(srv.URL, "team-a", "q1", fixedToken(token), cfg)
	_, err := c.Stats(t.Context())
	require.NoError(t, err)
	require.Positive(t, calls)

	_, err = queueapi.NewClient(srv.URL, "team-a", "q1", fixedToken(token),
		func() (*tls.Config, error) { return nil, nil }).Stats(t.Context())
	require.Error(t, err, "a nil config: the system's roots, which do not hold the test CA")
}

// srvPool holds the test server's certificate.
func srvPool(srv *httptest.Server) *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(srv.Certificate())
	return p
}

// TestClientAnswers: what the client makes of the other answers, and a
// nil token func, which sends no Authorization header.
func TestClientAnswers(t *testing.T) {
	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = append(auth, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("state") {
		case "running":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"list failed"}`))
		case "done":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"bad limit"}`))
		case "failed":
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(`{"error":"too large"}`))
		default:
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"the item changed meanwhile; retry","reason":"conflict"}`))
		}
	}))
	t.Cleanup(srv.Close)
	c := queueapi.NewClient(srv.URL, "ns", "q", nil, nil)
	ctx := t.Context()
	require.ErrorIs(t, c.Requeue(ctx, queue.ItemID("a")), queue.ErrConflict)
	require.ErrorIs(t, c.Drop(ctx, queue.ItemID("a")), queue.ErrConflict)
	for st, want := range map[queue.State]string{queue.StateRunning: "500", queue.StateDone: "400", queue.StateFailed: "413"} {
		_, _, err := c.List(ctx, st, "", 0)
		require.ErrorContains(t, err, want)
		require.NotErrorIs(t, err, queueapi.ErrBusy)
		require.NotErrorIs(t, err, queue.ErrConflict)
	}
	for _, a := range auth {
		require.Empty(t, a, "a nil token func sends no Authorization header")
	}
}
