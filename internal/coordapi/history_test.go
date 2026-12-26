package coordapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history"
)

const (
	operatorUser = "system:serviceaccount:runnel-system:runnel-operator"
	brokerUser   = "system:serviceaccount:runnel-system:runnel-broker"
)

var testCallers = HistoryCallers{Runs: operatorUser, Mints: brokerUser}

// tokenUsers identifies tokens by a fixed map; "down" is unavailable.
func tokenUsers(users map[string]string) Identify {
	return func(_ context.Context, tok string) (string, error) {
		if tok == "down" {
			return "", fmt.Errorf("review: %w", coord.ErrUnavailable)
		}
		u, ok := users[tok]
		if !ok {
			return "", errors.New("not authenticated")
		}
		return u, nil
	}
}

var testUsers = map[string]string{
	"op":     operatorUser,
	"broker": brokerUser,
	"other":  "system:serviceaccount:runnel-system:other",
}

// fakeHistory records what it is asked to write.
type fakeHistory struct {
	mu    sync.Mutex
	runs  []history.Record
	mints []history.Mint
	cost  []history.CostPoint
	err   error
}

func (f *fakeHistory) PutRun(_ context.Context, r history.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if r.UID == "" {
		return fmt.Errorf("uid: %w", history.ErrInvalid)
	}
	f.runs = append(f.runs, r)
	return nil
}

func (f *fakeHistory) PutMints(_ context.Context, m []history.Mint) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.mints = append(f.mints, m...)
	return nil
}

func (f *fakeHistory) PutCost(_ context.Context, points []history.CostPoint) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	for _, p := range points {
		if p.TS.IsZero() {
			return fmt.Errorf("ts: %w", history.ErrInvalid)
		}
	}
	f.cost = append(f.cost, points...)
	return nil
}

// fakeSpans records the spans it is given.
type fakeSpans struct {
	mu      sync.Mutex
	spans   []history.Span
	dropped int
}

func (f *fakeSpans) Dropped(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropped += n
}

func (f *fakeSpans) droppedN() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dropped
}

func (f *fakeSpans) Put(spans []history.Span) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spans = append(f.spans, spans...)
}

func (f *fakeSpans) got() []history.Span {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]history.Span(nil), f.spans...)
}

func historyServer(t *testing.T, f *fakeHistory) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(NewHistoryHandler(f, tokenUsers(testUsers), testCallers, nil))
	t.Cleanup(srv.Close)
	return srv
}

func postHistory(t *testing.T, url, token, body string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestHistoryRoutesAuthz(t *testing.T) {
	f := &fakeHistory{}
	srv := historyServer(t, f)
	runs, mints := srv.URL+HistoryRunsPath, srv.URL+HistoryMintsPath
	rec := `{"v":1,"uid":"u-1","phase":"running","recordedAt":"2026-12-10T08:00:00Z"}`
	mint := `[{"ts":"2026-12-10T08:00:00Z","run":"r","outcome":"ok"}]`

	require.Equal(t, http.StatusNoContent, postHistory(t, runs, "op", rec))
	require.Equal(t, http.StatusForbidden, postHistory(t, mints, "op", mint))
	require.Equal(t, http.StatusNoContent, postHistory(t, mints, "broker", mint))
	require.Equal(t, http.StatusForbidden, postHistory(t, runs, "broker", rec))
	require.Equal(t, http.StatusForbidden, postHistory(t, runs, "other", rec))
	require.Equal(t, http.StatusForbidden, postHistory(t, mints, "other", mint))
	require.Equal(t, http.StatusUnauthorized, postHistory(t, runs, "garbage", rec))
	require.Equal(t, http.StatusUnauthorized, postHistory(t, mints, "", mint))
	require.Equal(t, http.StatusServiceUnavailable, postHistory(t, runs, "down", rec))

	require.Len(t, f.runs, 1)
	require.Equal(t, "u-1", f.runs[0].UID)
	require.Len(t, f.mints, 1)
}

func TestHistoryRoutesBodies(t *testing.T) {
	f := &fakeHistory{}
	srv := historyServer(t, f)
	runs := srv.URL + HistoryRunsPath
	// A newer operator's field is ignored.
	require.Equal(t, http.StatusNoContent, postHistory(t, runs, "op", `{"uid":"u","recordedAt":"2026-12-10T08:00:00Z","future":1}`))
	require.Equal(t, http.StatusBadRequest, postHistory(t, runs, "op", `{"uid":`))
	require.Equal(t, http.StatusBadRequest, postHistory(t, runs, "op", `{"uid":"u"} {}`))
	require.Equal(t, http.StatusBadRequest, postHistory(t, runs, "op", `{"uid":""}`), "invalid record")
	require.Equal(t, http.StatusBadRequest, postHistory(t, runs, "op", `{"uid":"`+strings.Repeat("x", maxRunRecordBody)+`"}`))
	require.Equal(t, http.StatusMethodNotAllowed, get405(t, runs))

	f.err = errors.New("bucket down")
	require.Equal(t, http.StatusServiceUnavailable, postHistory(t, runs, "op", `{"uid":"u","recordedAt":"2026-12-10T08:00:00Z"}`))
}

func get405(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// TestHistoryClient: RecordRun and RecordMints post to the history routes
// with the token; a refusal wraps ErrRejected, a failed write
// coord.ErrUnavailable.
func TestHistoryClient(t *testing.T) {
	f := &fakeHistory{}
	srv := historyServer(t, f)
	at := time.Date(2026, 12, 10, 8, 0, 0, 7, time.UTC)
	var calls []string
	obs := WithObserver(func(call, outcome string, _ time.Duration) { calls = append(calls, call+":"+outcome) })

	op := NewClient(srv.URL, func() (string, error) { return "op", nil }, nil, obs)
	require.NoError(t, op.RecordRun(t.Context(), history.Record{V: 1, UID: "u-1", Phase: "running", RecordedAt: at}))
	require.ErrorIs(t, op.RecordMints(t.Context(), []history.Mint{{TS: at, Run: "r"}}), ErrRejected)

	broker := NewClient(srv.URL, func() (string, error) { return "broker", nil }, nil)
	require.NoError(t, broker.RecordMints(t.Context(), []history.Mint{{TS: at, Run: "r", Outcome: "ok"}}))

	require.Len(t, f.runs, 1)
	require.True(t, f.runs[0].RecordedAt.Equal(at), "nanoseconds survive the wire")
	require.Len(t, f.mints, 1)
	require.Equal(t, []string{CallRecordRun + ":" + OutcomeOK, CallRecordMints + ":" + OutcomeError}, calls)

	f.err = errors.New("bucket down")
	require.ErrorIs(t, op.RecordRun(t.Context(), history.Record{UID: "u-1", RecordedAt: at}), coord.ErrUnavailable)
}

// TestCostRouteCallers: only the operator (callers.Runs) posts cost
// points; the client's RecordCost posts them with its token.
func TestCostRouteCallers(t *testing.T) {
	f := &fakeHistory{}
	srv := historyServer(t, f)
	route := srv.URL + HistoryCostPath
	point := `[{"v":1,"ts":"2026-12-10T08:00:00Z","line":"tick"}]`

	require.Equal(t, http.StatusNoContent, postHistory(t, route, "op", point))
	require.Equal(t, http.StatusForbidden, postHistory(t, route, "broker", point))
	require.Equal(t, http.StatusForbidden, postHistory(t, route, "other", point))
	require.Equal(t, http.StatusUnauthorized, postHistory(t, route, "", point))
	require.Equal(t, http.StatusUnauthorized, postHistory(t, route, "garbage", point))
	require.Equal(t, http.StatusServiceUnavailable, postHistory(t, route, "down", point))
	require.Len(t, f.cost, 1)

	at := time.Date(2026, 12, 10, 8, 1, 0, 0, time.UTC)
	amount := int64(7)
	var calls []string
	obs := WithObserver(func(call, outcome string, _ time.Duration) { calls = append(calls, call+":"+outcome) })
	op := NewClient(srv.URL, func() (string, error) { return "op", nil }, nil, obs)
	require.NoError(t, op.RecordCost(t.Context(), []history.CostPoint{
		{V: 1, TS: at, Line: "project", Project: "p", Run: "u-1", MachineSeconds: 1.25, AmountMicros: &amount, Currency: "USD"}}))
	broker := NewClient(srv.URL, func() (string, error) { return "broker", nil }, nil, obs)
	require.ErrorIs(t, broker.RecordCost(t.Context(), []history.CostPoint{{V: 1, TS: at, Line: "tick"}}), ErrRejected)
	require.Equal(t, []string{CallRecordCost + ":" + OutcomeOK, CallRecordCost + ":" + OutcomeError}, calls)
	require.Len(t, f.cost, 2)
	require.Equal(t, 1.25, f.cost[1].MachineSeconds)
	require.Equal(t, int64(7), *f.cost[1].AmountMicros)

	f.err = errors.New("bucket down")
	require.ErrorIs(t, op.RecordCost(t.Context(), []history.CostPoint{{V: 1, TS: at, Line: "tick"}}), coord.ErrUnavailable)
}

// TestCostRouteBodyCap: a body over 4 MiB, one that does not decode and an
// invalid point are 400; an unknown field is ignored.
func TestCostRouteBodyCap(t *testing.T) {
	f := &fakeHistory{}
	srv := historyServer(t, f)
	route := srv.URL + HistoryCostPath
	require.Equal(t, 4<<20, maxCostBody)

	// Just under the cap: one point with a long machine name.
	pad := strings.Repeat("x", maxCostBody-200)
	require.Equal(t, http.StatusNoContent, postHistory(t, route, "op", `[{"v":1,"ts":"2026-12-10T08:00:00Z","line":"idle","machine":"`+pad+`"}]`))
	require.Equal(t, http.StatusBadRequest, postHistory(t, route, "op", `[{"v":1,"ts":"2026-12-10T08:00:00Z","line":"idle","machine":"`+pad+strings.Repeat("x", 400)+`"}]`))
	require.Equal(t, http.StatusBadRequest, postHistory(t, route, "op", `[{"v":1,`))
	require.Equal(t, http.StatusBadRequest, postHistory(t, route, "op", `[] []`))
	require.Equal(t, http.StatusBadRequest, postHistory(t, route, "op", `[{"v":1,"line":"tick"}]`), "invalid point")
	require.Equal(t, http.StatusNoContent, postHistory(t, route, "op", `[{"v":1,"ts":"2026-12-10T08:00:00Z","line":"tick","future":1}]`))
	require.Equal(t, http.StatusMethodNotAllowed, get405(t, route))
	require.Len(t, f.cost, 2)
}
