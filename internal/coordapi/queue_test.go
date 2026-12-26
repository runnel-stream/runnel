package coordapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
)

// *coord.Metrics is the QueueRecorder the coordinator gives the handler.
var _ QueueRecorder = (*coord.Metrics)(nil)

const (
	qNS  = "team-a"
	qQ   = "q1"
	qUID = "uid-1"
	// aLife has the form of a life, of no item.
	aLife = "0123456789abcdef"
)

// stubQueues knows the queues of its map, by namespace/name.
type stubQueues map[string]queueapi.QueueInfo

func (q stubQueues) Lookup(_ context.Context, namespace, name string) (queueapi.QueueInfo, error) {
	if info, ok := q[namespace+"/"+name]; ok {
		return info, nil
	}
	return queueapi.QueueInfo{}, queueapi.ErrNoQueue
}

// queueRec records what the handler tells its QueueRecorder.
type queueRec struct {
	mu       sync.Mutex
	attempts map[string]int // namespace/queue/outcome
	started  []time.Duration
	items    []queue.Stats
}

func (r *queueRec) QueueAttempt(namespace, q string, o queue.Outcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.attempts == nil {
		r.attempts = map[string]int{}
	}
	r.attempts[namespace+"/"+q+"/"+string(o)]++
}

func (r *queueRec) QueueStarted(namespace, q string, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.started = append(r.started, d)
}

func (r *queueRec) QueueItems(namespace, q string, s queue.Stats) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, s)
}

// countingStorage counts the calls that reach the storage it wraps; err,
// when set, is answered instead of calling it.
type countingStorage struct {
	queue.Storage
	calls atomic.Int64
	err   atomic.Pointer[error]
}

func (s *countingStorage) fail(err error) { s.err.Store(&err) }

func (s *countingStorage) failure() error {
	s.calls.Add(1)
	if p := s.err.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *countingStorage) Lease(ctx context.Context, q queue.Ref, maxConcurrent, limit int) ([]queue.Attempt, int, error) {
	if err := s.failure(); err != nil {
		return nil, 0, err
	}
	return s.Storage.Lease(ctx, q, maxConcurrent, limit)
}

func (s *countingStorage) Finish(ctx context.Context, q queue.Ref, f queue.Finish) error {
	if err := s.failure(); err != nil {
		return err
	}
	return s.Storage.Finish(ctx, q, f)
}

func (s *countingStorage) Running(ctx context.Context, q queue.Ref, after string, limit int) ([]queue.Attempt, string, error) {
	if err := s.failure(); err != nil {
		return nil, "", err
	}
	return s.Storage.Running(ctx, q, after, limit)
}

func (s *countingStorage) Stats(ctx context.Context, q queue.Ref) (queue.Stats, error) {
	if err := s.failure(); err != nil {
		return queue.Stats{}, err
	}
	return s.Storage.Stats(ctx, q)
}

// dispatchEnv is the dispatch handler on a bucket.Store on Mem, behind
// Authenticated, served by httptest.
type dispatchEnv struct {
	st    *countingStorage
	ref   queue.Ref
	rec   *queueRec
	srv   *httptest.Server
	calls []string // observed "call outcome"
	logs  []string // what the handler logged
	mu    sync.Mutex
	// lookupErr and lookupUID, when set, replace what Lookup answers.
	lookupErr atomic.Pointer[error]
	lookupUID atomic.Pointer[string]
}

// Lookup knows qNS/qQ, unless lookupErr or lookupUID say otherwise.
func (e *dispatchEnv) Lookup(ctx context.Context, namespace, name string) (queueapi.QueueInfo, error) {
	if p := e.lookupErr.Load(); p != nil {
		return queueapi.QueueInfo{}, *p
	}
	info, err := stubQueues{qNS + "/" + qQ: {UID: qUID, KeepFinished: time.Hour}}.Lookup(ctx, namespace, name)
	if p := e.lookupUID.Load(); p != nil && err == nil {
		info.UID = *p
	}
	return info, err
}

func (e *dispatchEnv) logged() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return strings.Join(e.logs, "\n")
}

func newDispatchEnv(t *testing.T, authz func(context.Context, string) error) *dispatchEnv {
	t.Helper()
	bs, err := bucket.New(objstore.NewMem(), "root", bucket.Options{})
	require.NoError(t, err)
	e := &dispatchEnv{st: &countingStorage{Storage: bs}, ref: queue.Ref{Namespace: qNS, UID: qUID, Name: qQ}, rec: &queueRec{}}
	h := NewDispatchHandler(e.st, e, e.rec, func(format string, args ...any) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.logs = append(e.logs, fmt.Sprintf(format, args...))
	})
	e.srv = httptest.NewServer(Authenticated(authz, h))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *dispatchEnv) client() QueueClient {
	return NewQueueClient(e.srv.URL, func() (string, error) { return testToken, nil }, nil,
		WithObserver(func(call, outcome string, _ time.Duration) {
			e.mu.Lock()
			defer e.mu.Unlock()
			e.calls = append(e.calls, call+" "+outcome)
		}))
}

func (e *dispatchEnv) observed() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.calls...)
}

func (e *dispatchEnv) push(t *testing.T, keys ...string) {
	t.Helper()
	var items []queue.PushItem
	for _, k := range keys {
		items = append(items, queue.PushItem{Key: k, Params: json.RawMessage(`{"k":"` + k + `"}`)})
	}
	res, err := e.st.Storage.Push(t.Context(), e.ref, items)
	require.NoError(t, err)
	for _, r := range res {
		require.Equal(t, "created", r.Result)
	}
}

func dispatchPath(ns, q, rest string) string {
	return names.DispatchAPIPrefix + "/namespaces/" + ns + "/queues/" + q + rest
}

func TestDispatchLeaseAndFinish(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	e.push(t, "a", "b")
	c := e.client()
	ctx := t.Context()

	ans, err := c.Lease(ctx, qNS, qQ, qUID, 10, 10)
	require.NoError(t, err)
	require.Len(t, ans.Leased, 2)
	require.Equal(t, 2, ans.Running)
	byID := map[string]queue.Attempt{}
	for _, a := range ans.Leased {
		require.Equal(t, 1, a.Attempt)
		require.Equal(t, 1, a.Try)
		require.Equal(t, queue.RunName(qQ, a.ID, 1), a.Run, "Lease got the queue's name")
		require.NotEmpty(t, a.Params)
		require.True(t, queue.ValidLife(a.Life), "the life arrives: %q", a.Life)
		byID[a.ID] = a
	}
	idA, idB := queue.ItemID("a"), queue.ItemID("b")
	require.Contains(t, byID, idA)
	require.Contains(t, byID, idB)

	// Nothing more is due.
	ans, err = c.Lease(ctx, qNS, qQ, qUID, 10, 10)
	require.NoError(t, err)
	require.Empty(t, ans.Leased)
	require.Equal(t, 2, ans.Running)

	run, err := c.Running(ctx, qNS, qQ, qUID, "")
	require.NoError(t, err)
	require.Len(t, run.Attempts, 2)
	require.Empty(t, run.Next)
	for _, a := range run.Attempts {
		require.Equal(t, byID[a.ID].Life, a.Life, "Running carries the life")
	}
	lifeA, lifeB := byID[idA].Life, byID[idB].Life

	// a succeeds; the repeat is answered nil.
	done := queue.Finish{ID: idA, Life: lifeA, Attempt: 1, Outcome: queue.OutcomeSucceeded, Message: "ok", Final: true, Keep: time.Hour}
	require.NoError(t, c.Finish(ctx, qNS, qQ, qUID, done))
	require.NoError(t, c.Finish(ctx, qNS, qQ, qUID, done), "a repeat")

	// Another attempt than the current one: nothing to report.
	err = c.Finish(ctx, qNS, qQ, qUID, queue.Finish{ID: idB, Life: lifeB, Attempt: 2, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrConflict)

	// Another life than the item's: the attempt is not this item's.
	err = c.Finish(ctx, qNS, qQ, qUID, queue.Finish{ID: idB, Life: aLife, Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrConflict)
	v, err := e.st.Storage.Get(ctx, e.ref, idB)
	require.NoError(t, err)
	require.Equal(t, queue.StateRunning, v.State, "the attempt stays open")
	require.Equal(t, 1, v.Attempt)

	// An item that does not exist.
	err = c.Finish(ctx, qNS, qQ, qUID, queue.Finish{ID: queue.ItemID("nope"), Life: aLife, Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrNoItem)
	require.NotErrorIs(t, err, queueapi.ErrNoQueue)

	// b fails and is retried in 40 s: the duration crosses the wire.
	require.NoError(t, c.Finish(ctx, qNS, qQ, qUID,
		queue.Finish{ID: idB, Life: lifeB, Attempt: 1, Outcome: queue.OutcomeFailed, Message: "boom", RetryAfter: 40 * time.Second}))
	v, err = e.st.Storage.Get(ctx, e.ref, idB)
	require.NoError(t, err)
	require.Equal(t, queue.StateRetrying, v.State)
	last := v.Events[len(v.Events)-1]
	require.NotNil(t, last.RetryAt)
	require.WithinDuration(t, last.At.Add(40*time.Second), *last.RetryAt, time.Second)
	require.Equal(t, "boom", last.Message)

	v, err = e.st.Storage.Get(ctx, e.ref, idA)
	require.NoError(t, err)
	require.Equal(t, queue.StateDone, v.State)
	last = v.Events[len(v.Events)-1]
	require.NotNil(t, last.DeleteAfter)
	require.WithinDuration(t, last.At.Add(time.Hour), *last.DeleteAfter, time.Second, "keep crossed the wire")

	st, err := c.Stats(ctx, qNS, qQ, qUID)
	require.NoError(t, err)
	require.Equal(t, int64(1), st.Done)
	require.Equal(t, int64(1), st.Retrying)
	require.Equal(t, int64(0), st.Running)

	run, err = c.Running(ctx, qNS, qQ, qUID, "")
	require.NoError(t, err)
	require.Empty(t, run.Attempts)
}

func TestDispatchRunningPages(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	var keys []string
	for i := range 103 {
		keys = append(keys, fmt.Sprintf("k%03d", i))
	}
	e.push(t, keys...)
	c := e.client()
	leased := 0
	for leased < len(keys) {
		ans, err := c.Lease(t.Context(), qNS, qQ, qUID, 1000, 100)
		require.NoError(t, err)
		require.NotEmpty(t, ans.Leased)
		leased += len(ans.Leased)
	}
	var seen []string
	after := ""
	for {
		page, err := c.Running(t.Context(), qNS, qQ, qUID, after)
		require.NoError(t, err)
		require.LessOrEqual(t, len(page.Attempts), 100)
		for _, a := range page.Attempts {
			seen = append(seen, a.ID)
		}
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	sort.Strings(seen)
	var want []string
	for _, k := range keys {
		want = append(want, queue.ItemID(k))
	}
	sort.Strings(want)
	require.Equal(t, want, seen, "every attempt once, over pages of at most 100")
}

func TestDispatchRefusesAnotherUID(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	e.push(t, "a")
	c := e.client()
	ctx := t.Context()
	_, err := c.Lease(ctx, qNS, qQ, "uid-0", 10, 10)
	require.ErrorIs(t, err, ErrQueueChanged)
	err = c.Finish(ctx, qNS, qQ, "uid-0", queue.Finish{ID: queue.ItemID("a"), Life: aLife, Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, ErrQueueChanged)
	_, err = c.Running(ctx, qNS, qQ, "uid-0", "")
	require.ErrorIs(t, err, ErrQueueChanged)
	_, err = c.Stats(ctx, qNS, qQ, "uid-0")
	require.ErrorIs(t, err, ErrQueueChanged)
	require.Zero(t, e.st.calls.Load(), "nothing reached the store")
}

func TestDispatchUnknownQueue(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	c := e.client()
	ctx := t.Context()
	_, err := c.Lease(ctx, qNS, "other", qUID, 10, 10)
	require.ErrorIs(t, err, queueapi.ErrNoQueue)
	err = c.Finish(ctx, qNS, "other", qUID, queue.Finish{ID: queue.ItemID("a"), Life: aLife, Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queueapi.ErrNoQueue)
	require.NotErrorIs(t, err, queue.ErrNoItem)
	_, err = c.Running(ctx, qNS, "other", qUID, "")
	require.ErrorIs(t, err, queueapi.ErrNoQueue)
	_, err = c.Stats(ctx, "team-b", qQ, qUID)
	require.ErrorIs(t, err, queueapi.ErrNoQueue)
	require.NotErrorIs(t, err, ErrNotServed)
	require.Zero(t, e.st.calls.Load())
}

// TestQueueClientNotServed: a coordinator without the dispatch routes (one
// older than queues) answers its mux's plain 404, without a reason: the
// error wraps ErrNotServed and ErrRejected, and no other sentinel.
func TestQueueClientNotServed(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	c := NewQueueClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	_, err := c.Lease(t.Context(), qNS, qQ, qUID, 5, 10)
	require.ErrorIs(t, err, ErrNotServed)
	require.ErrorIs(t, err, ErrRejected)
	require.NotErrorIs(t, err, queueapi.ErrNoQueue)
	require.NotErrorIs(t, err, queue.ErrNoItem)
	_, err = c.Stats(t.Context(), qNS, qQ, qUID)
	require.ErrorIs(t, err, ErrNotServed)
}

func TestDispatchNeedsTheOperator(t *testing.T) {
	refuse := func(context.Context, string) error { return errors.New("not the operator") }
	e := newDispatchEnv(t, refuse)
	e.push(t, "a")
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, dispatchPath(qNS, qQ, "/lease")},
		{http.MethodPost, dispatchPath(qNS, qQ, "/finish")},
		{http.MethodGet, dispatchPath(qNS, qQ, "/running?uid="+qUID)},
		{http.MethodGet, dispatchPath(qNS, qQ, "/stats?uid="+qUID)},
	} {
		resp, _ := do(t, tc.method, e.srv.URL+tc.path, testToken)
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode, tc.path)
		require.Equal(t, "Bearer", resp.Header.Get("WWW-Authenticate"))
	}
	_, err := e.client().Lease(t.Context(), qNS, qQ, qUID, 10, 10)
	require.ErrorIs(t, err, ErrRejected)
	require.Zero(t, e.st.calls.Load(), "nothing reached the store")

	// Authorization unavailable: 503, which the client reports as the
	// coordinator unavailable.
	e = newDispatchEnv(t, func(context.Context, string) error { return fmt.Errorf("review: %w", coord.ErrUnavailable) })
	_, err = e.client().Stats(t.Context(), qNS, qQ, qUID)
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.Zero(t, e.st.calls.Load())
}

func TestDispatchCallsAreObserved(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	e.push(t, "a")
	c := e.client()
	ctx := t.Context()
	ans, err := c.Lease(ctx, qNS, qQ, qUID, 10, 10)
	require.NoError(t, err)
	require.Len(t, ans.Leased, 1)
	_, err = c.Running(ctx, qNS, qQ, qUID, "")
	require.NoError(t, err)
	require.NoError(t, c.Finish(ctx, qNS, qQ, qUID,
		queue.Finish{ID: ans.Leased[0].ID, Life: ans.Leased[0].Life, Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour}))
	_, err = c.Stats(ctx, qNS, qQ, qUID)
	require.NoError(t, err)
	require.Equal(t, []string{
		CallQueueLease + " " + OutcomeOK,
		CallQueueRunning + " " + OutcomeOK,
		CallQueueFinish + " " + OutcomeOK,
		CallQueueStats + " " + OutcomeOK,
	}, e.observed())

	// Errors are observed with the client's error classes.
	err = c.Finish(ctx, qNS, qQ, qUID, queue.Finish{ID: ans.Leased[0].ID, Life: ans.Leased[0].Life, Attempt: 2, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrConflict)
	e.st.fail(queue.ErrBusy)
	_, err = c.Stats(ctx, qNS, qQ, qUID)
	require.ErrorIs(t, err, coord.ErrUnavailable)
	got := e.observed()
	require.Equal(t, []string{CallQueueFinish + " " + OutcomeConflict, CallQueueStats + " " + OutcomeUnavailable}, got[4:])
}

func TestDispatchRecordsMetrics(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	e.push(t, "a", "b")
	c := e.client()
	ctx := t.Context()
	ans, err := c.Lease(ctx, qNS, qQ, qUID, 10, 10)
	require.NoError(t, err)
	require.Len(t, ans.Leased, 2)
	e.rec.mu.Lock()
	require.Len(t, e.rec.started, 2, "a first start records its delay")
	for _, d := range e.rec.started {
		require.GreaterOrEqual(t, d, time.Duration(0))
	}
	e.rec.mu.Unlock()

	idA, idB := queue.ItemID("a"), queue.ItemID("b")
	lives := map[string]string{}
	for _, a := range ans.Leased {
		lives[a.ID] = a.Life
	}
	require.NoError(t, c.Finish(ctx, qNS, qQ, qUID, queue.Finish{ID: idA, Life: lives[idA], Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour}))
	require.NoError(t, c.Finish(ctx, qNS, qQ, qUID, queue.Finish{ID: idB, Life: lives[idB], Attempt: 1, Outcome: queue.OutcomeFailed}))
	require.ErrorIs(t, c.Finish(ctx, qNS, qQ, qUID, queue.Finish{ID: idB, Life: lives[idB], Attempt: 3, Outcome: queue.OutcomeFailed}), queue.ErrConflict)

	// The retry of b is not a first start.
	ans, err = c.Lease(ctx, qNS, qQ, qUID, 10, 10)
	require.NoError(t, err)
	require.Len(t, ans.Leased, 1)
	require.Equal(t, 2, ans.Leased[0].Attempt)

	st, err := c.Stats(ctx, qNS, qQ, qUID)
	require.NoError(t, err)

	e.rec.mu.Lock()
	defer e.rec.mu.Unlock()
	require.Len(t, e.rec.started, 2)
	require.Equal(t, map[string]int{
		qNS + "/" + qQ + "/succeeded": 1,
		qNS + "/" + qQ + "/failed":    1,
	}, e.rec.attempts, "a refused finish is not counted")
	require.Equal(t, []queue.Stats{st}, e.rec.items)
}

func TestDispatchWithoutRecorder(t *testing.T) {
	bs, err := bucket.New(objstore.NewMem(), "root", bucket.Options{})
	require.NoError(t, err)
	ref := queue.Ref{Namespace: qNS, UID: qUID, Name: qQ}
	_, err = bs.Push(t.Context(), ref, []queue.PushItem{{Key: "a", Params: json.RawMessage(`{}`)}})
	require.NoError(t, err)
	srv := httptest.NewServer(NewDispatchHandler(bs, stubQueues{qNS + "/" + qQ: {UID: qUID}}, nil, nil))
	t.Cleanup(srv.Close)
	c := NewQueueClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	ans, err := c.Lease(t.Context(), qNS, qQ, qUID, 10, 10)
	require.NoError(t, err)
	require.Len(t, ans.Leased, 1)
	require.NoError(t, c.Finish(t.Context(), qNS, qQ, qUID, queue.Finish{ID: ans.Leased[0].ID, Life: ans.Leased[0].Life, Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour}))
	_, err = c.Stats(t.Context(), qNS, qQ, qUID)
	require.NoError(t, err)
}

// send sends body to the dispatch handler with the token and returns the
// status and the error body's reason.
func (e *dispatchEnv) send(t *testing.T, method, path, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, e.srv.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var eb errorBody
	_ = json.NewDecoder(resp.Body).Decode(&eb)
	return resp.StatusCode, eb.Reason
}

// sendBody is send, returning the whole body.
func (e *dispatchEnv) sendBody(t *testing.T, method, path, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, e.srv.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	_, err = buf.ReadFrom(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, buf.String()
}

func TestDispatchIgnoresUnknownFields(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	e.push(t, "a")
	code, body := e.sendBody(t, http.MethodPost, dispatchPath(qNS, qQ, "/lease"),
		`{"uid":"uid-1","maxConcurrent":1,"limit":1,"life":"x","more":{"a":1}}`)
	require.Equal(t, http.StatusOK, code, body)
	var ans LeaseAnswer
	require.NoError(t, json.Unmarshal([]byte(body), &ans))
	require.Len(t, ans.Leased, 1)
	code, body = e.sendBody(t, http.MethodPost, dispatchPath(qNS, qQ, "/finish"),
		`{"uid":"uid-1","id":"`+ans.Leased[0].ID+`","life":"`+ans.Leased[0].Life+`","attempt":1,"outcome":"succeeded","final":true,"keep":"1h","lives":7}`)
	require.Equal(t, http.StatusNoContent, code, body)
	v, err := e.st.Storage.Get(t.Context(), e.ref, ans.Leased[0].ID)
	require.NoError(t, err)
	require.Equal(t, queue.StateDone, v.State)
}

func TestDispatchLookupErrors(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	c := e.client()

	// Lookup cannot tell: 503, its cause logged and not sent.
	cause := errors.New("informer cache torn: secret-detail")
	e.lookupErr.Store(&cause)
	code, body := e.sendBody(t, http.MethodGet, dispatchPath(qNS, qQ, "/stats?uid=uid-1"), "")
	require.Equal(t, http.StatusServiceUnavailable, code)
	require.NotContains(t, body, "secret-detail")
	require.Contains(t, e.logged(), "secret-detail")
	require.Contains(t, e.logged(), qNS+"/"+qQ)
	_, err := c.Stats(t.Context(), qNS, qQ, qUID)
	require.ErrorIs(t, err, coord.ErrUnavailable)
	e.lookupErr.Store(nil)

	// A looked-up UID that cannot be part of a key: 500.
	bad := "../uid"
	e.lookupUID.Store(&bad)
	code, body = e.sendBody(t, http.MethodGet, dispatchPath(qNS, qQ, "/stats?uid=uid-1"), "")
	require.Equal(t, http.StatusInternalServerError, code)
	require.NotContains(t, body, bad)
	_, err = c.Stats(t.Context(), qNS, qQ, "../uid")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrRejected)
	require.NotErrorIs(t, err, ErrQueueChanged)
	require.Zero(t, e.st.calls.Load(), "nothing reached the store")
}

func TestDispatchRefusesBadRequests(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	e.push(t, "a")
	lease := dispatchPath(qNS, qQ, "/lease")
	finish := dispatchPath(qNS, qQ, "/finish")
	id := queue.ItemID("a")
	for _, tc := range []struct {
		name, method, path, body string
		code                     int
	}{
		{"lease no uid", http.MethodPost, lease, `{"maxConcurrent":1,"limit":1}`, http.StatusBadRequest},
		{"lease negative max", http.MethodPost, lease, `{"uid":"uid-1","maxConcurrent":-1,"limit":1}`, http.StatusBadRequest},
		{"lease max over 1000", http.MethodPost, lease, `{"uid":"uid-1","maxConcurrent":1001,"limit":1}`, http.StatusBadRequest},
		{"lease limit 0", http.MethodPost, lease, `{"uid":"uid-1","maxConcurrent":1,"limit":0}`, http.StatusBadRequest},
		{"lease limit over 100", http.MethodPost, lease, `{"uid":"uid-1","maxConcurrent":1,"limit":101}`, http.StatusBadRequest},
		{"lease malformed", http.MethodPost, lease, `{"uid":`, http.StatusBadRequest},
		{"lease two values", http.MethodPost, lease, `{"uid":"uid-1","maxConcurrent":1,"limit":1}{}`, http.StatusBadRequest},
		{"finish unknown outcome", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","attempt":1,"outcome":"exploded"}`, http.StatusBadRequest},
		{"finish bad retryAfter", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","attempt":1,"outcome":"failed","retryAfter":"soon"}`, http.StatusBadRequest},
		{"finish negative retryAfter", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","attempt":1,"outcome":"failed","retryAfter":"-1s"}`, http.StatusBadRequest},
		{"finish bad keep", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","attempt":1,"outcome":"failed","final":true,"keep":"1 day"}`, http.StatusBadRequest},
		{"finish negative keep", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","attempt":1,"outcome":"failed","final":true,"keep":"-1h"}`, http.StatusBadRequest},
		{"finish attempt 0", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","attempt":0,"outcome":"failed"}`, http.StatusBadRequest},
		{"finish no attempt", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","outcome":"failed"}`, http.StatusBadRequest},
		{"finish no life", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","attempt":1,"outcome":"failed"}`, http.StatusBadRequest},
		{"finish empty life", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"","attempt":1,"outcome":"failed"}`, http.StatusBadRequest},
		{"finish upper-case life", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789ABCDEF","attempt":1,"outcome":"failed"}`, http.StatusBadRequest},
		{"finish short life", http.MethodPost, finish, `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcde","attempt":1,"outcome":"failed"}`, http.StatusBadRequest},
		{"finish invalid id", http.MethodPost, finish, `{"uid":"uid-1","id":"not-an-id","life":"0123456789abcdef","attempt":1,"outcome":"failed"}`, http.StatusBadRequest},
		{"finish no id", http.MethodPost, finish, `{"uid":"uid-1","life":"0123456789abcdef","attempt":1,"outcome":"failed"}`, http.StatusBadRequest},
		{"finish no uid", http.MethodPost, finish, `{"id":"` + id + `","life":"0123456789abcdef","attempt":1,"outcome":"failed"}`, http.StatusBadRequest},
		{"running no uid", http.MethodGet, dispatchPath(qNS, qQ, "/running"), "", http.StatusBadRequest},
		{"stats no uid", http.MethodGet, dispatchPath(qNS, qQ, "/stats"), "", http.StatusBadRequest},
		{"namespace not a label", http.MethodGet, dispatchPath("Team_A", qQ, "/stats?uid=uid-1"), "", http.StatusNotFound},
		{"queue not a label", http.MethodGet, dispatchPath(qNS, "q.1", "/stats?uid=uid-1"), "", http.StatusNotFound},
		{"queue too long", http.MethodGet, dispatchPath(qNS, strings.Repeat("q", 64), "/stats?uid=uid-1"), "", http.StatusNotFound},
		{"queue escaped slash", http.MethodGet, dispatchPath(qNS, "a%2Fb", "/stats?uid=uid-1"), "", http.StatusNotFound},
		{"unknown route", http.MethodGet, dispatchPath(qNS, qQ, "/items"), "", http.StatusNotFound},
		{"wrong method", http.MethodGet, lease, "", http.StatusMethodNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, _ := e.send(t, tc.method, tc.path, tc.body)
			require.Equal(t, tc.code, code)
		})
	}
	big := `{"uid":"uid-1","id":"` + id + `","life":"0123456789abcdef","attempt":1,"outcome":"failed","message":"` + strings.Repeat("x", 1<<20) + `"}`
	code, _ := e.send(t, http.MethodPost, finish, big)
	require.Equal(t, http.StatusRequestEntityTooLarge, code)
	require.Zero(t, e.st.calls.Load(), "nothing reached the store")

	// The client refuses out-of-range arguments as the server does.
	_, err := e.client().Lease(t.Context(), qNS, qQ, qUID, 1, 0)
	require.ErrorIs(t, err, ErrRejected)

	// 404 reasons tell a missing item from a missing queue.
	code, reason := e.send(t, http.MethodPost, finish, `{"uid":"uid-1","id":"`+queue.ItemID("zz")+`","life":"0123456789abcdef","attempt":1,"outcome":"failed"}`)
	require.Equal(t, http.StatusNotFound, code)
	require.Equal(t, "no_item", reason)
	code, reason = e.send(t, http.MethodGet, dispatchPath(qNS, "other", "/stats?uid=uid-1"), "")
	require.Equal(t, http.StatusNotFound, code)
	require.Equal(t, "no_queue", reason)
}

func TestDispatchStorageErrors(t *testing.T) {
	e := newDispatchEnv(t, staticAuthz(testToken))
	c := e.client()
	ctx := t.Context()
	f := queue.Finish{ID: queue.ItemID("a"), Life: aLife, Attempt: 1, Outcome: queue.OutcomeFailed}

	for _, cause := range []error{queue.ErrBusy, fmt.Errorf("store-detail: %w", coord.ErrUnavailable)} {
		e.st.fail(cause)
		code, body := e.sendBody(t, http.MethodGet, dispatchPath(qNS, qQ, "/stats?uid=uid-1"), "")
		require.Equal(t, http.StatusServiceUnavailable, code)
		require.NotContains(t, body, cause.Error())
		_, err := c.Lease(ctx, qNS, qQ, qUID, 10, 10)
		require.ErrorIs(t, err, coord.ErrUnavailable, "%v", cause)
		require.ErrorIs(t, c.Finish(ctx, qNS, qQ, qUID, f), coord.ErrUnavailable)
		_, err = c.Running(ctx, qNS, qQ, qUID, "")
		require.ErrorIs(t, err, coord.ErrUnavailable)
		_, err = c.Stats(ctx, qNS, qQ, qUID)
		require.ErrorIs(t, err, coord.ErrUnavailable)
	}

	// A finish whose index work failed: 500, an error the dispatcher
	// repeats on, not a refusal.
	e.st.fail(errors.New("index entry not written: bucket-internal-detail"))
	code, body := e.sendBody(t, http.MethodPost, dispatchPath(qNS, qQ, "/finish"),
		`{"uid":"uid-1","id":"`+f.ID+`","life":"0123456789abcdef","attempt":1,"outcome":"failed"}`)
	require.Equal(t, http.StatusInternalServerError, code)
	require.NotContains(t, body, "bucket-internal-detail", "the cause is not sent")
	require.Contains(t, body, "finish: internal error")
	require.Contains(t, e.logged(), "bucket-internal-detail", "the cause is logged")
	require.Contains(t, e.logged(), "/finish")
	require.NotContains(t, e.logged(), testToken)
	err := c.Finish(ctx, qNS, qQ, qUID, f)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrRejected)
	require.NotErrorIs(t, err, coord.ErrUnavailable)
	require.NotErrorIs(t, err, queue.ErrConflict)
	e.rec.mu.Lock()
	require.Empty(t, e.rec.attempts, "a failed finish is not counted")
	e.rec.mu.Unlock()
}

func TestQueueClientFollowsNoRedirect(t *testing.T) {
	st := newPKI(t)
	var reached atomic.Int64
	target := serveTLS(t, st, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)
		_, _ = w.Write([]byte(`{"waiting":1}`))
	}))
	redirector := serveTLS(t, st, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	c := NewQueueClient(redirector.URL, func() (string, error) { return testToken, nil }, trusting(t, st.Bundle()))
	_, err := c.Stats(t.Context(), qNS, qQ, qUID)
	require.Error(t, err)
	_, err = c.Lease(t.Context(), qNS, qQ, qUID, 1, 1)
	require.Error(t, err)
	require.Zero(t, reached.Load(), "the redirect was not followed")

	// The run client, built the same way, does follow it: the test would
	// otherwise prove nothing.
	_, _, err = NewClient(redirector.URL, func() (string, error) { return testToken, nil }, trusting(t, st.Bundle())).
		RunStatus(t.Context(), "ns", "r1")
	require.NoError(t, err)
	require.Equal(t, int64(1), reached.Load())
}

func TestQueueClientEscapesAndSends(t *testing.T) {
	var got struct {
		path, query string
		body        []byte
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.path, got.query = r.URL.EscapedPath(), r.URL.RawQuery
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		got.body = buf.Bytes()
		if strings.HasSuffix(r.URL.Path, "/finish") {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	c := NewQueueClient(srv.URL+"/", func() (string, error) { return testToken, nil }, nil)
	_, err := c.Running(t.Context(), qNS, qQ, "u&1", "x y")
	require.NoError(t, err)
	require.Equal(t, dispatchPath(qNS, qQ, "/running"), got.path)
	require.Equal(t, "after=x+y&uid=u%261", got.query)

	require.NoError(t, c.Finish(t.Context(), qNS, qQ, qUID, queue.Finish{
		ID: "i", Life: aLife, Attempt: 2, Outcome: queue.OutcomeTimeout, Message: "m", RetryAfter: 40 * time.Second, Final: true, Keep: 2 * time.Hour,
	}))
	var wire map[string]any
	require.NoError(t, json.Unmarshal(got.body, &wire))
	require.Equal(t, map[string]any{
		"uid": qUID, "id": "i", "life": "0123456789abcdef", "attempt": float64(2), "outcome": "timeout", "message": "m",
		"retryAfter": "40s", "final": true, "keep": "2h0m0s",
	}, wire)
}

func TestNewHandlerStillChecksTheOperator(t *testing.T) {
	// NewHandler and Authenticated answer alike: 401 with
	// WWW-Authenticate for a missing, malformed or refused token, 503 for
	// an unavailable check, and the inner handler only for a good token.
	var inner atomic.Int64
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { inner.Add(1); w.WriteHeader(http.StatusTeapot) })
	authz := func(_ context.Context, tok string) error {
		if tok == "down" {
			return fmt.Errorf("review: %w", coord.ErrUnavailable)
		}
		return staticAuthz(testToken)(context.Background(), tok)
	}
	wrapped := httptest.NewServer(Authenticated(authz, ok))
	t.Cleanup(wrapped.Close)
	b := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	runs := httptest.NewServer(NewHandler(b, authz, nil))
	t.Cleanup(runs.Close)

	for _, tc := range []struct {
		header string
		code   int
	}{
		{"", http.StatusUnauthorized},
		{"Basic " + testToken, http.StatusUnauthorized},
		{"Bearer ", http.StatusUnauthorized},
		{"Bearer nope", http.StatusUnauthorized},
		{"Bearer down", http.StatusServiceUnavailable},
	} {
		for _, url := range []string{wrapped.URL + "/x", runs.URL + "/v1/namespaces/ns/runs/r1"} {
			req, err := http.NewRequest(http.MethodGet, url, nil)
			require.NoError(t, err)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			_ = resp.Body.Close()
			require.Equal(t, tc.code, resp.StatusCode, "%s %q", url, tc.header)
			if tc.code == http.StatusUnauthorized {
				require.Equal(t, "Bearer", resp.Header.Get("WWW-Authenticate"))
			}
		}
	}
	require.Zero(t, inner.Load())

	resp, _ := do(t, http.MethodGet, wrapped.URL+"/x", testToken)
	require.Equal(t, http.StatusTeapot, resp.StatusCode)
	resp, _ = do(t, http.MethodGet, runs.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

// TestLeaseHasItsOwnBound: a lease is bounded by leaseTimeout (60 s), the
// other calls, of the queue client and the run client, by requestTimeout
// (10 s). Here both are shortened and the server answers between them.
func TestLeaseHasItsOwnBound(t *testing.T) {
	require.Equal(t, 60*time.Second, leaseTimeout)
	require.Equal(t, 10*time.Second, requestTimeout)
	oldReq, oldLease := requestTimeout, leaseTimeout
	requestTimeout, leaseTimeout = 100*time.Millisecond, 5*time.Second
	t.Cleanup(func() { requestTimeout, leaseTimeout = oldReq, oldLease })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(400 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	token := func() (string, error) { return testToken, nil }
	q := NewQueueClient(srv.URL, token, nil)
	_, err := q.Lease(t.Context(), qNS, qQ, qUID, 5, 10)
	require.NoError(t, err, "the lease outlives requestTimeout")

	_, err = q.Stats(t.Context(), qNS, qQ, qUID)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = q.Running(t.Context(), qNS, qQ, qUID, "")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, _, err = NewClient(srv.URL, token, nil).RunStatus(t.Context(), "ns", "r1")
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
