package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
)

// postBody sends POST path to addr with token and body and returns the
// status code.
func postBody(t *testing.T, addr, path, token, body string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+path, strings.NewReader(body))
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

const testRecord = `{"v":1,"uid":"u-1","phase":"running","recordedAt":"2026-12-10T08:00:00.000000005Z"}`

// TestHistoryRouteNotRedirected: a run another replica owns is redirected
// on the run routes, never on the history routes, which any replica
// writes.
func TestHistoryRouteNotRedirected(t *testing.T) {
	elsewhere := func(string, string) (string, bool, bool) { return "10.0.0.9:8045", false, true }
	unknown := func(string, string) (string, bool, bool) { return "", false, false }
	allow := func(context.Context, string) error { return nil }
	sw := history.NewSpanWriter(history.NewWriter(objstore.NewMem(), names.Product, "c1"), history.SpanOptions{})
	hist := coordapi.NewHistoryHandler(writerFunc{}, func(context.Context, string) (string, error) { return "op", nil },
		coordapi.HistoryCallers{Runs: "op"}, sw)
	for name, owner := range map[string]coordapi.Owner{"elsewhere": elsewhere, "unknown": unknown} {
		srv := httptest.NewServer(apiHandler(nil, allow, owner, func() bool { return true }, nil, nil, hist, nil))
		addr := strings.TrimPrefix(srv.URL, "http://")
		client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		req, err := http.NewRequest(http.MethodGet, srv.URL+runPath, nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer t")
		resp, err := client.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		require.Contains(t, []int{http.StatusTemporaryRedirect, http.StatusServiceUnavailable}, resp.StatusCode, name)

		require.Equal(t, http.StatusNoContent, postBody(t, addr, coordapi.HistoryRunsPath, "t", testRecord), name)
		srv.Close()
	}
}

// TestSpansRouteKeepsTheOperatorsSpans: an OTLP request of the operator
// posted to apiHandler's spans route goes through the real span writer
// into the bucket, under history/spans/<ns>/<uid>/, as the operator's.
func TestSpansRouteKeepsTheOperatorsSpans(t *testing.T) {
	const ns = "team-a"
	store := objstore.NewMem()
	sw := history.NewSpanWriter(history.NewWriter(store, names.Product, "c1"), history.SpanOptions{FlushEvery: time.Hour})
	hist := coordapi.NewHistoryHandler(writerFunc{}, func(_ context.Context, tok string) (string, error) { return tok, nil },
		coordapi.HistoryCallers{Runs: "op"}, sw)
	unknown := func(string, string) (string, bool, bool) { return "", false, false }
	allow := func(context.Context, string) error { return nil }
	srv := httptest.NewServer(apiHandler(nil, allow, unknown, func() bool { return true }, nil, nil, hist, nil))
	t.Cleanup(srv.Close)

	tid := []byte{0x6f, 0x1d, 0x2b, 0x9e, 0x3c, 0x4a, 0x4e, 0x8f, 0x9a, 0x7b, 0x1d, 0x2c, 0x3e, 0x4f, 0x5a, 0x6b}
	const uid = "6f1d2b9e-3c4a-4e8f-9a7b-1d2c3e4f5a6b"
	body, err := proto.Marshal(&colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
			TraceId: tid, SpanId: []byte{1, 2, 3, 4, 5, 6, 7, 8}, Name: names.SpanRun,
			StartTimeUnixNano: 1, EndTimeUnixNano: 2,
			Attributes: []*commonpb.KeyValue{{Key: names.TraceAttrNamespace, Value: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{StringValue: ns}}}},
		}}}}}}})
	require.NoError(t, err)
	post := func(token string) int {
		req, err := http.NewRequest(http.MethodPost, srv.URL+coordapi.HistorySpansPath, bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/x-protobuf")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	require.Equal(t, http.StatusForbidden, post("console"))
	require.Equal(t, http.StatusOK, post("op"))
	require.NoError(t, sw.Close(context.Background()))

	dir := history.SpanRunDir(names.Product, ns, uid)
	require.Contains(t, dir, "history/spans/"+ns+"/"+uid+"/")
	objs, err := store.List(context.Background(), dir)
	require.NoError(t, err)
	require.Len(t, objs, 1)
	spans, _, err := history.ReadSpans(context.Background(), store, names.Product, ns, uid, 0)
	require.NoError(t, err)
	require.Len(t, spans, 1)
	require.Equal(t, names.SpanRun, spans[0].Name)
	require.Equal(t, history.SpanFromOperator, spans[0].From)
}

// TestProgressRoute: apiHandler serves the progress route to the console
// as well as the operator, while the run's status route still refuses the
// console's token; without a progress handler the route is absent.
func TestProgressRoute(t *testing.T) {
	const progressPath = runPath + "/progress"
	onlyOp := func(_ context.Context, tok string) error {
		if tok != "op" {
			return errors.New("not the operator")
		}
		return nil
	}
	identify := func(_ context.Context, tok string) (string, error) { return tok, nil }
	b := heldRun{}
	progress := coordapi.NewProgressHandler(b, identify, []string{"op", "console"}, nil)
	srv := httptest.NewServer(apiHandler(b, onlyOp, nil, func() bool { return true }, nil, nil, nil, progress))
	t.Cleanup(srv.Close)
	addr := strings.TrimPrefix(srv.URL, "http://")

	require.Equal(t, http.StatusOK, get(t, addr, progressPath, "console"))
	require.Equal(t, http.StatusOK, get(t, addr, progressPath, "op"))
	require.Equal(t, http.StatusForbidden, get(t, addr, progressPath, "other"))
	require.Equal(t, http.StatusOK, get(t, addr, runPath, "op"))
	require.Equal(t, http.StatusUnauthorized, get(t, addr, runPath, "console"), "the status route stays the operator's")

	absent := httptest.NewServer(apiHandler(b, onlyOp, nil, func() bool { return true }, nil, nil, nil, nil))
	t.Cleanup(absent.Close)
	require.Equal(t, http.StatusNotFound, get(t, strings.TrimPrefix(absent.URL, "http://"), progressPath, "op"))
}

// heldRun holds every run, with no node yet.
type heldRun struct{ coordapi.Backend }

func (heldRun) RunStatus(string, string) (map[string]coord.NodeStatus, bool) {
	return map[string]coord.NodeStatus{}, true
}

// writerFunc accepts every write.
type writerFunc struct{}

func (writerFunc) PutRun(context.Context, history.Record) error       { return nil }
func (writerFunc) PutMints(context.Context, []history.Mint) error     { return nil }
func (writerFunc) PutCost(context.Context, []history.CostPoint) error { return nil }

// TestHistoryCompactSettle: --history-compact-settle (test-only)
// defaults to history.CompactSettle and may not be below -1h; at -1h the
// current hour is compacted at once.
func TestHistoryCompactSettle(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, history.CompactSettle, c.historyCompactSettle)
	var stderr syncBuffer
	code := run(context.Background(), with(baseArgs, "--history-compact-settle", "-61m"), noEnv, &stderr, storeOf(objstore.NewMem()))
	require.Equal(t, exitUsage, code)
	require.Contains(t, stderr.String(), "--history-compact-settle")

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok"), 0o600))
	api := with(baseArgs, "--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile)
	store := objstore.NewMem()
	now := history.Record{V: history.SchemaVersion, UID: "u-1", Phase: history.PhaseRunning, RecordedAt: time.Now().UTC()}
	require.NoError(t, history.NewWriter(store, "runnel", "c").PutRun(t.Context(), now))
	startCoordinatorWith(t, with(api, "--history-compact-settle", "-1h"), noEnv, store)
	require.Eventually(t, func() bool {
		objs, err := store.List(t.Context(), "runnel/history/runs/compact/")
		require.NoError(t, err)
		return len(objs) > 0
	}, 10*time.Second, 20*time.Millisecond)
}

// TestStaticTokenHistory: without --kube the static token's holder is the
// operator: it writes run records into the bucket, and nobody posts mints.
func TestStaticTokenHistory(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok"), 0o600))
	store := objstore.NewMem()
	addr, _ := startCoordinatorWith(t, append(baseArgs, "--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile), noEnv, store)

	require.Equal(t, http.StatusNoContent, postBody(t, addr, coordapi.HistoryRunsPath, "tok", testRecord))
	require.Equal(t, http.StatusUnauthorized, postBody(t, addr, coordapi.HistoryRunsPath, "wrong", testRecord))
	require.Equal(t, http.StatusForbidden, postBody(t, addr, coordapi.HistoryMintsPath, "tok", `[]`))
	objs, err := store.List(t.Context(), "runnel/history/runs/")
	require.NoError(t, err)
	require.Len(t, objs, 1)
	require.Equal(t, "runnel/history/runs/day=2026-12-10/u-1/01796889600000000005.json", objs[0].Key)
}

// TestHistoryCompactInterval: --history-compact-interval defaults to 1h
// and must not be negative; without --kube the coordinator compacts the
// closed hours at once, then every interval; 0 never compacts.
func TestHistoryCompactInterval(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, time.Hour, c.historyCompact)
	var stderr syncBuffer
	code := run(context.Background(), with(baseArgs, "--history-compact-interval", "-1s"), noEnv, &stderr, storeOf(objstore.NewMem()))
	require.Equal(t, exitUsage, code)
	require.Contains(t, stderr.String(), "--history-compact-interval")

	past := history.Record{V: history.SchemaVersion, UID: "u-1", Phase: history.PhaseRunning,
		RecordedAt: time.Date(2026, 12, 9, 7, 0, 0, 5, time.UTC)}
	compacted := func(store objstore.Store) bool {
		objs, err := store.List(t.Context(), "runnel/history/runs/compact/")
		require.NoError(t, err)
		return len(objs) > 0
	}

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok"), 0o600))
	api := with(baseArgs, "--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile)

	never := objstore.NewMem()
	require.NoError(t, history.NewWriter(never, "runnel", "c").PutRun(t.Context(), past))
	startCoordinatorWith(t, with(api, "--history-compact-interval", "0"), noEnv, never)

	store := objstore.NewMem()
	require.NoError(t, history.NewWriter(store, "runnel", "c").PutRun(t.Context(), past))
	startCoordinatorWith(t, api, noEnv, store)
	require.Eventually(t, func() bool { return compacted(store) }, 10*time.Second, 20*time.Millisecond)
	objs, err := store.List(t.Context(), "runnel/history/runs/day=")
	require.NoError(t, err)
	require.Empty(t, objs, "the JSON is deleted")
	require.False(t, compacted(never))
}

// A --history-compact-settle below the default is logged at start as for
// tests only.
func TestHistoryCompactSettleBelowDefaultLogged(t *testing.T) {
	var stderr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = run(ctx, with(baseArgs, "--history-compact-settle", "-1h"), noEnv, &stderr, storeOf(objstore.NewMem()))
	require.Contains(t, stderr.String(), "--history-compact-settle -1h0m0s is below the default 5m0s")
	stderr = syncBuffer{}
	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	_ = run(ctx, baseArgs, noEnv, &stderr, storeOf(objstore.NewMem()))
	require.NotContains(t, stderr.String(), "--history-compact-settle")
}
