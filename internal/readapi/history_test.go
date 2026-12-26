package readapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/wire"
)

// The history authorizer's tokens: tokGood is the console's service
// account, tokForbidden another authenticated user.
func historyAuthz(_ context.Context, token string) error {
	switch token {
	case tokGood:
		return nil
	case tokForbidden:
		return readapi.ErrForbidden
	case tokDown:
		return fmt.Errorf("review: %w", coord.ErrUnavailable)
	}
	return readapi.ErrUnauthenticated
}

// historyFixture is a handler over a store of its own (the namespace
// check of TestMain is for the stream routes), with the history routes.
type historyFixture struct {
	mem *objstore.Mem
	h   http.Handler
}

func newHistoryFixture(t *testing.T) *historyFixture {
	t.Helper()
	mem := objstore.NewMem()
	return &historyFixture{mem: mem, h: readapi.NewHandlerWithHistory(mem, nil, prefix, &fakeRuns{}, (&fakeAuthz{}).authorize,
		historyAuthz, t.Logf)}
}

func (f *historyFixture) put(t *testing.T, key, body string) {
	t.Helper()
	require.NoError(t, f.mem.PutIfAbsent(context.Background(), prefix+"/"+key, []byte(body), wire.CRC32C([]byte(body))))
}

func (f *historyFixture) get(t *testing.T, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	f.h.ServeHTTP(w, req)
	return w
}

func historyPath(route string, q url.Values) string {
	p := names.ReadAPIPrefix + "/history/" + route
	if len(q) > 0 {
		p += "?" + q.Encode()
	}
	return p
}

type listAnswer struct {
	Objects []struct {
		Key  string `json:"key"`
		Size int64  `json:"size"`
	} `json:"objects"`
	Next string `json:"next"`
}

func (f *historyFixture) list(t *testing.T, prefixParam, after string) listAnswer {
	t.Helper()
	q := url.Values{"prefix": {prefixParam}}
	if after != "" {
		q.Set("after", after)
	}
	w := f.get(t, historyPath("list", q), tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var got listAnswer
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	return got
}

// TestHistoryListAndObject: list pages of 1000 keys under history/, each
// key relative to the store prefix, with the key to go on after; object
// returns an object's bytes.
func TestHistoryListAndObject(t *testing.T) {
	f := newHistoryFixture(t)
	for i := range 1005 {
		f.put(t, fmt.Sprintf("history/runs/day=2026-12-10/u%04d/%020d.json", i, i), fmt.Sprintf(`{"i":%d}`, i))
	}
	f.put(t, "history/mints/day=2026-12-10/c-1.ndjson", "mint\n")
	f.put(t, "history/cost/day=2026-12-10/c-1.ndjson", "cost\n")
	f.put(t, "a/runs/uid-a/secret", "not history")

	first := f.list(t, "history/runs/", "")
	require.Len(t, first.Objects, 1000)
	require.Equal(t, "history/runs/day=2026-12-10/u0000/00000000000000000000.json", first.Objects[0].Key)
	require.EqualValues(t, len(`{"i":0}`), first.Objects[0].Size)
	require.Equal(t, first.Objects[999].Key, first.Next)
	second := f.list(t, "history/runs/", first.Next)
	require.Len(t, second.Objects, 5)
	require.Equal(t, "history/runs/day=2026-12-10/u1004/00000000000000001004.json", second.Objects[4].Key)
	require.Empty(t, second.Next)

	all := f.list(t, "history/", "history/runs/day=2026-12-10/u1003/00000000000000001003.json")
	require.Len(t, all.Objects, 1, "keys after the last run record: none but it")
	require.Equal(t, "history/runs/day=2026-12-10/u1004/00000000000000001004.json", all.Objects[0].Key)
	mints := f.list(t, "history/mints/", "")
	require.Len(t, mints.Objects, 1)
	require.Equal(t, "history/mints/day=2026-12-10/c-1.ndjson", mints.Objects[0].Key)
	// The query sidecar mirrors the cost points as it does the mints.
	costs := f.list(t, "history/cost/", "")
	require.Len(t, costs.Objects, 1)
	require.Equal(t, "history/cost/day=2026-12-10/c-1.ndjson", costs.Objects[0].Key)
	w := f.get(t, historyPath("object", url.Values{"key": {"history/cost/day=2026-12-10/c-1.ndjson"}}), tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "cost\n", w.Body.String())
	require.Empty(t, f.list(t, "history/logs/", "").Objects)

	w = f.get(t, historyPath("object", url.Values{"key": {"history/runs/day=2026-12-10/u0007/00000000000000000007.json"}}), tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/octet-stream", w.Header().Get("Content-Type"))
	require.Equal(t, `{"i":7}`, w.Body.String())
	w = f.get(t, historyPath("object", url.Values{"key": {"history/runs/nope.json"}}), tokGood)
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}

// TestHistoryRoutesConsoleOnly: every history route needs a token of the
// console's service account: none or an unknown one is 401, another user
// 403, an unavailable review 503.
func TestHistoryRoutesConsoleOnly(t *testing.T) {
	f := newHistoryFixture(t)
	f.put(t, "history/runs/day=2026-12-10/u1/00000000000000000001.json", "{}")
	paths := []string{
		historyPath("list", url.Values{"prefix": {"history/"}}),
		historyPath("object", url.Values{"key": {"history/runs/day=2026-12-10/u1/00000000000000000001.json"}}),
		historyPath("logs/a/uid-a/src", nil),
		historyPath("samples/a/uid-a/src", nil),
		historyPath("spans/a/uid-a", nil),
	}
	for _, p := range paths {
		require.Equal(t, http.StatusOK, f.get(t, p, tokGood).Code, p)
		w := f.get(t, p, "")
		require.Equal(t, http.StatusUnauthorized, w.Code, p)
		require.Equal(t, "Bearer", w.Header().Get("WWW-Authenticate"), p)
		require.Equal(t, http.StatusUnauthorized, f.get(t, p, tokBad).Code, p)
		require.Equal(t, http.StatusForbidden, f.get(t, p, tokForbidden).Code, p)
		w = f.get(t, p, tokDown)
		require.Equal(t, http.StatusServiceUnavailable, w.Code, p)
		require.Equal(t, "1", w.Header().Get("Retry-After"), p)
	}
	// A handler without a history authorizer has no history routes.
	plain := readapi.NewHandler(f.mem, nil, prefix, &fakeRuns{}, (&fakeAuthz{}).authorize, t.Logf)
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, paths[0], nil)
	req.Header.Set("Authorization", "Bearer "+tokGood)
	plain.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound, w.Code)
	// Only GET.
	req = httptest.NewRequest(http.MethodPost, paths[0], nil)
	req.Header.Set("Authorization", "Bearer "+tokGood)
	w = httptest.NewRecorder()
	f.h.ServeHTTP(w, req)
	require.Equal(t, http.StatusMethodNotAllowed, w.Code)
}

// TestHistoryKeyEscape: a key or prefix must lie under history/ of the
// store prefix; ".." and "." elements, empty elements and anything else
// are refused with 400 before the store is asked.
func TestHistoryKeyEscape(t *testing.T) {
	f := newHistoryFixture(t)
	f.put(t, "a/runs/uid-a/secret", "not history")
	f.put(t, "history/x", "x")
	for _, key := range []string{
		"history/../a/runs/uid-a/secret", "history/runs/../../a/runs/uid-a/secret", "a/runs/uid-a/secret",
		"history", "history/", "/history/x", "history//x", "history/./x", "history/x/..", "", "historyx",
		"history/x\x00",
	} {
		w := f.get(t, historyPath("object", url.Values{"key": {key}}), tokGood)
		require.Equal(t, http.StatusBadRequest, w.Code, "key %q: %s", key, w.Body.String())
		if key == "history" {
			continue // "history/" is the prefix of all history
		}
		w = f.get(t, historyPath("list", url.Values{"prefix": {key + "/"}}), tokGood)
		require.Equal(t, http.StatusBadRequest, w.Code, "prefix %q: %s", key+"/", w.Body.String())
	}
	for _, p := range []string{"history/../", "", "a/", "history/runs/../../"} {
		w := f.get(t, historyPath("list", url.Values{"prefix": {p}}), tokGood)
		require.Equal(t, http.StatusBadRequest, w.Code, "prefix %q", p)
	}
	w := f.get(t, historyPath("list", url.Values{"prefix": {"history/"}, "after": {"a/runs/"}}), tokGood)
	require.Equal(t, http.StatusBadRequest, w.Code, "after outside history/")
	w = f.get(t, historyPath("object", url.Values{"key": {"history/x"}}), tokGood)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "x", w.Body.String())
	// A name of the logs route is checked too.
	for p, code := range map[string]int{
		"logs/../uid/src":   http.StatusBadRequest,
		"logs/a/%2E%2E/src": http.StatusBadRequest,
		"samples/a/uid/%2F": http.StatusBadRequest,
		"logs/a/uid":        http.StatusNotFound,
		"logs/a/uid/src/x":  http.StatusNotFound,
		"nope":              http.StatusNotFound,
	} {
		w := f.get(t, historyPath(p, nil), tokGood)
		require.Equal(t, code, w.Code, p)
	}
}

// TestHistoryLogsPaging: log lines of one node attempt and slot, paged
// forward by sequence with after and limit; samples alike.
func TestHistoryLogsPaging(t *testing.T) {
	f := newHistoryFixture(t)
	ctx := context.Background()
	hw := history.NewWriter(f.mem, prefix, "c1")
	ts := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var lines []history.LogLine
	for i := 1; i <= 5; i++ {
		lines = append(lines, history.LogLine{Seq: int64(i), TS: ts, Msg: fmt.Sprintf("line %d", i)})
	}
	require.NoError(t, hw.PutLogChunk(ctx, "a", "uid-a", "src", 2, history.PlainSlot, lines[:3]))
	require.NoError(t, hw.PutLogChunk(ctx, "a", "uid-a", "src", 2, history.PlainSlot, lines[3:]))
	require.NoError(t, hw.PutLogChunk(ctx, "a", "uid-a", "src", 1, history.PlainSlot, lines[:1]))
	require.NoError(t, hw.PutSamples(ctx, "a", "uid-a", "src", 2, "3", []history.Sample{{Seq: 1, TS: ts}, {Seq: 2, TS: ts}}))

	type logsAnswer struct {
		Lines []history.LogLine `json:"lines"`
		Next  int64             `json:"next"`
	}
	logs := func(q url.Values) logsAnswer {
		t.Helper()
		w := f.get(t, historyPath("logs/a/uid-a/src", q), tokGood)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got logsAnswer
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		return got
	}
	seqs := func(ls []history.LogLine) []int64 {
		var out []int64
		for _, l := range ls {
			out = append(out, l.Seq)
		}
		return out
	}
	got := logs(url.Values{"attempt": {"2"}, "limit": {"2"}})
	require.Equal(t, []int64{1, 2}, seqs(got.Lines))
	require.EqualValues(t, 2, got.Next)
	require.Equal(t, "line 1", got.Lines[0].Msg)
	got = logs(url.Values{"attempt": {"2"}, "limit": {"2"}, "after": {"2"}})
	require.Equal(t, []int64{3, 4}, seqs(got.Lines))
	got = logs(url.Values{"attempt": {"2"}, "after": {"4"}})
	require.Equal(t, []int64{5}, seqs(got.Lines))
	require.EqualValues(t, 5, got.Next)
	got = logs(url.Values{"attempt": {"2"}, "after": {"5"}})
	require.Empty(t, got.Lines)
	require.EqualValues(t, 5, got.Next)
	require.NotNil(t, got.Lines, "an empty page is [] not null")
	got = logs(url.Values{"attempt": {"1"}})
	require.Equal(t, []int64{1}, seqs(got.Lines))
	got = logs(nil) // attempt 0, slot 0: nothing
	require.Empty(t, got.Lines)

	w := f.get(t, historyPath("samples/a/uid-a/src", url.Values{"attempt": {"2"}, "slot": {"3"}}), tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var samples struct {
		Samples []history.Sample `json:"samples"`
		Next    int64            `json:"next"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &samples))
	require.Len(t, samples.Samples, 2)
	require.EqualValues(t, 2, samples.Next)

	for _, q := range []url.Values{{"attempt": {"-1"}}, {"attempt": {"x"}}, {"after": {"-1"}}, {"limit": {"x"}},
		{"slot": {".."}}, {"attempt": {"1", "2"}}} {
		w := f.get(t, historyPath("logs/a/uid-a/src", q), tokGood)
		require.Equal(t, http.StatusBadRequest, w.Code, "%v: %s", q, w.Body.String())
	}
}

// historyRuns is fakeRuns that also finds runs in "history".
type historyRuns struct {
	fakeRuns
	history map[string]coord.RunTopology
	calls   int
}

func (h *historyRuns) LookupHistory(_ context.Context, namespace, name string) (coord.RunTopology, error) {
	h.calls++
	rt, ok := h.history[namespace+"/"+name]
	if !ok {
		return coord.RunTopology{}, readapi.ErrNoRun
	}
	return rt, nil
}

// TestHistoryLookupForTheConsoleOnly: a run Lookup does not find is
// looked for in the history only for a caller the history authorizer
// allows; a reader the stream authorizer allows gets 404 without the
// history being asked; an unavailable history review is 503.
func TestHistoryLookupForTheConsoleOnly(t *testing.T) {
	mem := objstore.NewMem()
	f := &fakeAuthz{}
	runs := &historyRuns{fakeRuns: fakeRuns{runs: map[string]coord.RunTopology{}},
		history: map[string]coord.RunTopology{"a/gone": {Namespace: "a", RunUID: "uid-gone", Ended: true}}}
	require.NoError(t, mem.PutIfAbsent(context.Background(), prefix+"/a/runs/uid-gone/x", []byte("x"), wire.CRC32C([]byte("x"))))
	// tokForbidden may read streams here (a namespace reader), but is not
	// the console.
	streams := func(ctx context.Context, token, ns, run string) error {
		if token == tokForbidden || token == tokDown {
			return nil
		}
		return f.authorize(ctx, token, ns, run)
	}
	h := readapi.NewHandlerWithHistory(mem, nil, prefix, runs, streams, historyAuthz, t.Logf)
	get := func(token string) int {
		req := httptest.NewRequest(http.MethodGet, runPath("a", "gone")+"/streams", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	require.Equal(t, http.StatusNotFound, get(tokForbidden))
	require.Zero(t, runs.calls, "the history is not asked for a reader that is not the console")
	require.Equal(t, http.StatusServiceUnavailable, get(tokDown))
	require.Equal(t, http.StatusOK, get(tokGood))
	require.Equal(t, 1, runs.calls)
}

// TestHistoryObjectTooLong: an object longer than the route serves is
// refused with 422 before it is read.
func TestHistoryObjectTooLong(t *testing.T) {
	f := newHistoryFixture(t)
	big := make([]byte, history.MergeMaxBytes+history.MergeMaxChunk+1)
	require.NoError(t, f.mem.PutIfAbsent(t.Context(), prefix+"/history/big", big, wire.CRC32C(big)))
	w := f.get(t, historyPath("object", url.Values{"key": {"history/big"}}), tokGood)
	require.Equal(t, http.StatusUnprocessableEntity, w.Code)
}

// TestHistorySpans: the spans of a run, written with a SpanWriter, are
// answered in ReadSpans order; a run without spans is [] not null; the
// route is the console's only, takes exactly ns and uid, and checks them.
func TestHistorySpans(t *testing.T) {
	f := newHistoryFixture(t)
	ctx := context.Background()
	const trace = "0123456789abcdef0123456789abcdef"
	const uid = "01234567-89ab-cdef-0123-456789abcdef"
	ts := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	span := func(id, parent, name string, start time.Duration) history.Span {
		return history.Span{TraceID: trace, SpanID: id, ParentSpanID: parent, Name: name,
			Start: ts.Add(start), End: ts.Add(start + time.Second), Status: history.SpanStatus{Code: "ok"},
			Attrs: map[string]any{"namespace": "a"}, From: history.SpanFromCoordinator}
	}
	sw := history.NewSpanWriter(history.NewWriter(f.mem, prefix, "c1"), history.SpanOptions{})
	sw.Put([]history.Span{
		span("00000000000000a3", "00000000000000a1", "session", 1*time.Second),
		span("00000000000000a2", "00000000000000a1", "node attempt", 2*time.Second),
		span("00000000000000a1", "", "run", 0),
		span("00000000000000a4", "00000000000000a2", "session", 0),
	})
	require.NoError(t, sw.Close(ctx))
	want, wantTrunc, err := history.ReadSpans(ctx, f.mem, prefix, "a", uid, history.MaxReadSpans)
	require.NoError(t, err)
	require.Len(t, want, 4)

	type spansAnswer struct {
		Spans     []history.Span `json:"spans"`
		Truncated bool           `json:"truncated"`
	}
	w := f.get(t, historyPath("spans/a/"+uid, nil), tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var got spansAnswer
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Equal(t, wantTrunc, got.Truncated)
	var ids, wantIDs []string
	for i := range got.Spans {
		ids = append(ids, got.Spans[i].SpanID)
		wantIDs = append(wantIDs, want[i].SpanID)
	}
	require.Equal(t, wantIDs, ids)
	require.Equal(t, []string{"00000000000000a1", "00000000000000a2", "00000000000000a4", "00000000000000a3"}, ids)

	w = f.get(t, historyPath("spans/a/uid-none", nil), tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"spans":[],"truncated":false}`, w.Body.String())

	require.Equal(t, http.StatusForbidden, f.get(t, historyPath("spans/a/"+uid, nil), tokForbidden).Code)
	require.Equal(t, http.StatusUnauthorized, f.get(t, historyPath("spans/a/"+uid, nil), "").Code)
	for p, code := range map[string]int{
		"spans/a":             http.StatusNotFound,
		"spans/a/u/x":         http.StatusNotFound,
		"spans/../" + uid:     http.StatusBadRequest,
		"spans/a/%2E%2E":      http.StatusBadRequest,
		"spans/a/%2Fetc":      http.StatusBadRequest,
		"spans/%2E%2E/" + uid: http.StatusBadRequest,
	} {
		w := f.get(t, historyPath(p, nil), tokGood)
		require.Equal(t, code, w.Code, "%s: %s", p, w.Body.String())
	}
}

// TestHistorySpansBounded: spans of more than 8 MiB of JSON are answered
// as the leading ones within 8 MiB, the run span first, truncated.
func TestHistorySpansBounded(t *testing.T) {
	f := newHistoryFixture(t)
	ctx := context.Background()
	const trace = "fedcba9876543210fedcba9876543210"
	const uid = "fedcba98-7654-3210-fedc-ba9876543210"
	ts := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	pad := strings.Repeat("x", history.MaxSpanValueBytes)
	spans := []history.Span{{TraceID: trace, SpanID: "0000000000000001", Name: "run", Start: ts, End: ts.Add(time.Hour),
		Attrs: map[string]any{"namespace": "a"}, From: history.SpanFromOperator}}
	for i := range 40 { // 40 × 63 × 4 KiB ≈ 10 MiB
		attrs := map[string]any{"namespace": "a"}
		for k := range history.MaxSpanAttrs - 1 {
			attrs[fmt.Sprintf("pad%02d", k)] = pad
		}
		spans = append(spans, history.Span{TraceID: trace, SpanID: fmt.Sprintf("%016x", i+2), ParentSpanID: "0000000000000001",
			Name: "session", Start: ts.Add(time.Duration(i) * time.Second), End: ts.Add(time.Hour), Attrs: attrs,
			From: history.SpanFromCoordinator})
	}
	sw := history.NewSpanWriter(history.NewWriter(f.mem, prefix, "c1"), history.SpanOptions{})
	sw.Put(spans)
	require.NoError(t, sw.Close(ctx))

	w := f.get(t, historyPath("spans/a/"+uid, nil), tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Less(t, w.Body.Len(), 8<<20+64, "8 MiB of spans and the envelope")
	var got struct {
		Spans []struct {
			SpanID string `json:"spanId"`
			Name   string `json:"name"`
		} `json:"spans"`
		Truncated bool `json:"truncated"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.True(t, got.Truncated)
	require.Greater(t, len(got.Spans), 20)
	require.Less(t, len(got.Spans), len(spans))
	require.Equal(t, "run", got.Spans[0].Name)
	require.Equal(t, "0000000000000002", got.Spans[1].SpanID, "the leading spans")
}
