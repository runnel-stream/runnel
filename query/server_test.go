package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type answer struct {
	Columns   []Column `json:"columns"`
	Rows      [][]any  `json:"rows"`
	Truncated bool     `json:"truncated"`
	Error     string   `json:"error"`
}

func testServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	dir, keys := cacheFrom(t, "compact")
	db := openTestDB(t, dir, keys)
	s := &Server{DB: db, Ready: func() bool { return true }}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return s, srv
}

func post(t *testing.T, srv *httptest.Server, sql string) (int, answer) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"sql": sql})
	resp, err := http.Post(srv.URL+"/query", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var a answer
	if err := json.NewDecoder(resp.Body).Decode(&a); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, a
}

func TestQueryAnswers(t *testing.T) {
	_, srv := testServer(t)
	code, a := post(t, srv, `SELECT uid, phase, recordedAt, "full", pipelineGeneration FROM runs ORDER BY uid`)
	if code != http.StatusOK || a.Error != "" {
		t.Fatalf("%d %s", code, a.Error)
	}
	if len(a.Columns) != 5 || a.Columns[0].Name != "uid" || a.Columns[2].Type != "TIMESTAMP_NS" {
		t.Fatalf("columns %+v", a.Columns)
	}
	if len(a.Rows) != 2 || a.Rows[0][0] != "u1" || a.Rows[0][2] != "2026-12-09T07:20:00.987654321Z" || a.Rows[0][3] != false {
		t.Fatalf("rows %v", a.Rows)
	}
	// WITH, a trailing semicolon, comments.
	code, a = post(t, srv, "-- runs\nWITH x AS (SELECT 1 AS n) /* c */ SELECT n FROM x;  ")
	if code != http.StatusOK || len(a.Rows) != 1 {
		t.Fatalf("%d %+v", code, a)
	}
	// A statement inside a string literal is only text.
	code, a = post(t, srv, "SELECT 'COPY; DELETE' AS s")
	if code != http.StatusOK || a.Rows[0][0] != "COPY; DELETE" {
		t.Fatalf("%d %+v", code, a)
	}
	code, a = post(t, srv, "SELECT 'x; DROP VIEW runs; SELECT 1' AS s")
	if code != http.StatusOK || a.Rows[0][0] != "x; DROP VIEW runs; SELECT 1" {
		t.Fatalf("%d %+v", code, a)
	}
	code, a = post(t, srv, `SELECT $€$it's; DROP VIEW runs$€$ AS s`)
	if code != http.StatusOK || a.Rows[0][0] != "it's; DROP VIEW runs" {
		t.Fatalf("%d %+v", code, a)
	}
}

func TestQueryReadOnly(t *testing.T) {
	_, srv := testServer(t)
	for _, q := range []string{
		"COPY (SELECT 1) TO '/tmp/x.csv'",
		"ATTACH '/tmp/x.db' AS x",
		"INSERT INTO t VALUES (1)",
		"UPDATE t SET a = 1",
		"DELETE FROM t",
		"INSTALL httpfs",
		"LOAD httpfs",
		"SET enable_external_access = true",
		"PRAGMA version",
		"CREATE TABLE t (a INT)",
		"DROP VIEW runs",
		"CALL pragma_version()",
		"SELECT 1; SELECT 2",
		"SELECT 1; DROP VIEW runs",
		"WITH x AS (SELECT 1) DELETE FROM t",
		// DuckDB reads éE as one identifier and '\' as a plain string
		// ending at its second quote; not an E'…' string.
		`SELECT éE'\'; DROP VIEW runs; SELECT 1 --'`,
		// Inputs that fooled the hand lexer this check replaced: dollar
		// quotes with non-letter tags, nested block comments.
		`SELECT $€$'$€$; DROP VIEW runs; SELECT 1 --'`,
		`SELECT $🙂$'$🙂$; DROP VIEW runs; SELECT 1 --'`,
		`SELECT 1 /* /* */ ' */ ; DROP VIEW runs; SELECT 1 --'`,
		"CREATE TABLE refused_t (a INT); SELECT 1",
		"EXPLAIN SELECT 1",
		"-- only a comment",
		"",
		"   ",
	} {
		code, a := post(t, srv, q)
		if code != http.StatusBadRequest || a.Error == "" {
			t.Errorf("%q: %d %+v", q, code, a)
		}
	}
	// Queries that pass the check still reach no file outside the cache,
	// and no URL: external access is off.
	for _, q := range []string{
		"SELECT * FROM read_csv('/etc/passwd')",
		"SELECT * FROM read_text('/etc/hosts')",
		"SELECT * FROM glob('/*')",
		"SELECT * FROM read_json('https://example.com/x.json')",
	} {
		code, a := post(t, srv, q)
		if code != http.StatusBadRequest || a.Error == "" {
			t.Errorf("%q: %d %+v", q, code, a)
		}
	}
	// Nothing of a refused input ran: no table, the views still there.
	if code, a := post(t, srv, "SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = 'refused_t'"); code != http.StatusOK || a.Rows[0][0] != float64(0) {
		t.Fatalf("%d %+v", code, a)
	}
	// The views are still there.
	if code, a := post(t, srv, "SELECT count(*) AS n FROM runs"); code != http.StatusOK || a.Rows[0][0] != float64(2) {
		t.Fatalf("%d %+v", code, a)
	}
}

func TestQueryRowCap(t *testing.T) {
	_, srv := testServer(t)
	code, a := post(t, srv, "SELECT range AS n FROM range(25000)")
	if code != http.StatusOK || len(a.Rows) != 10000 || !a.Truncated {
		t.Fatalf("%d rows %d truncated %v %s", code, len(a.Rows), a.Truncated, a.Error)
	}
	code, a = post(t, srv, "SELECT range AS n FROM range(10000)")
	if code != http.StatusOK || len(a.Rows) != 10000 || a.Truncated {
		t.Fatalf("%d rows %d truncated %v", code, len(a.Rows), a.Truncated)
	}
}

func TestQueryTimeout(t *testing.T) {
	s, srv := testServer(t)
	s.Timeout = 300 * time.Millisecond
	start := time.Now()
	code, a := post(t, srv, "SELECT sum(a.range * b.range) FROM range(100000000) a, range(100000000) b")
	if code != http.StatusGatewayTimeout || !strings.Contains(a.Error, "timed out") {
		t.Fatalf("%d %+v", code, a)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("interrupted after %v", d)
	}
	// The database still answers.
	if code, _ := post(t, srv, "SELECT 1 AS n"); code != http.StatusOK {
		t.Fatalf("after a timeout: %d", code)
	}
}

// busyServer is a testServer whose slots are all held: free frees one.
func busyServer(t *testing.T, wait time.Duration) (s *Server, srv *httptest.Server, free func()) {
	t.Helper()
	s, srv = testServer(t)
	s.SlotWait = wait
	for range maxQueries {
		s.slots <- struct{}{}
	}
	return s, srv, func() { <-s.slots }
}

// waitWaiting waits until n queries wait for a slot.
func waitWaiting(t *testing.T, s *Server, n int) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); len(s.waiting) != n; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%d queries wait, not %d", len(s.waiting), n)
		}
	}
}

// A query that finds every slot taken waits for one, and its timeout
// starts only when it runs.
func TestQueryWaitsForSlot(t *testing.T) {
	s, srv, free := busyServer(t, time.Minute)
	s.Timeout = 2 * time.Second
	codes := make(chan int, 1)
	go func() {
		resp, err := http.Post(srv.URL+"/query", "application/json", strings.NewReader(`{"sql":"SELECT 1"}`))
		if err != nil {
			codes <- 0
			return
		}
		resp.Body.Close()
		codes <- resp.StatusCode
	}()
	waitWaiting(t, s, 1)
	time.Sleep(s.Timeout + 100*time.Millisecond) // longer than a query may run
	select {
	case code := <-codes:
		t.Fatalf("answered %d with no slot free", code)
	default:
	}
	free()
	if code := <-codes; code != http.StatusOK {
		t.Fatalf("after a slot was freed: %d", code)
	}
	waitWaiting(t, s, 0)
}

func TestQueryRefusedAfterSlotWait(t *testing.T) {
	const wait = 100 * time.Millisecond
	s, srv, free := busyServer(t, wait)
	start := time.Now()
	resp, err := http.Post(srv.URL+"/query", "application/json", strings.NewReader(`{"sql":"SELECT 1"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("%d, Retry-After %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if d := time.Since(start); d < wait {
		t.Fatalf("refused after %v, before the wait of %v", d, wait)
	}
	waitWaiting(t, s, 0)
	free()
	if code, _ := post(t, srv, "SELECT 1"); code != http.StatusOK {
		t.Fatalf("with a slot free again: %d", code)
	}
}

func TestQueryRefusedWhenLineFull(t *testing.T) {
	s, srv, _ := busyServer(t, time.Minute)
	for range maxWaiting {
		s.waiting <- struct{}{}
	}
	start := time.Now()
	code, a := post(t, srv, "SELECT 1")
	if code != http.StatusServiceUnavailable || !strings.Contains(a.Error, "too many queries") {
		t.Fatalf("%d %+v", code, a)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("refused only after %v", d)
	}
}

// A client that goes away while its query waits leaves the line, and
// takes no slot.
func TestQueryCancelledLeavesLine(t *testing.T) {
	s, srv, free := busyServer(t, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/query", strings.NewReader(`{"sql":"SELECT 1"}`))
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		done <- err
	}()
	waitWaiting(t, s, 1)
	cancel()
	if err := <-done; err == nil {
		t.Fatal("a cancelled request was answered")
	}
	waitWaiting(t, s, 0)
	free()
	if n := len(s.slots); n != maxQueries-1 {
		t.Fatalf("%d slots held, not %d", n, maxQueries-1)
	}
}

func TestHealthz(t *testing.T) {
	ready := false
	s := &Server{Ready: func() bool { return ready }}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	get := func() int {
		resp, err := http.Get(srv.URL + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := get(); got != http.StatusServiceUnavailable {
		t.Fatalf("before the first sync: %d", got)
	}
	ready = true
	if got := get(); got != http.StatusOK {
		t.Fatalf("after the first sync: %d", got)
	}
	// /query before the first sync: 503 too.
	body := strings.NewReader(`{"sql":"SELECT 1"}`)
	ready = false
	resp, err := http.Post(srv.URL+"/query", "application/json", body)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("query before sync: %d", resp.StatusCode)
	}
}

// The rows of an answer are bounded in bytes too: past the budget the
// answer stops, truncated.
func TestQueryByteBudget(t *testing.T) {
	s, srv := testServer(t)
	s.MaxBytes = 10_000
	code, a := post(t, srv, "SELECT repeat('x', 1000) AS s FROM range(100)")
	if code != http.StatusOK || !a.Truncated || len(a.Rows) == 0 || len(a.Rows) >= 10 {
		t.Fatalf("%d rows %d truncated %v %s", code, len(a.Rows), a.Truncated, a.Error)
	}
	enc, _ := json.Marshal(a.Rows)
	if len(enc) > s.MaxBytes {
		t.Fatalf("rows of %d bytes past a budget of %d", len(enc), s.MaxBytes)
	}
	code, a = post(t, srv, "SELECT repeat('x', 10) AS s FROM range(100)")
	if code != http.StatusOK || a.Truncated || len(a.Rows) != 100 {
		t.Fatalf("%d rows %d truncated %v", code, len(a.Rows), a.Truncated)
	}
	if DefaultMaxBytes != 32<<20 {
		t.Fatalf("DefaultMaxBytes %d", DefaultMaxBytes)
	}
}

// DuckDB's own barrier holds without the statement check: the configuration
// is locked and external access off, for a statement run straight on the
// database and for one run through query().
func TestDuckDBBarrierWithoutWordCheck(t *testing.T) {
	dir, keys := cacheFrom(t, "compact")
	db := openTestDB(t, dir, keys)
	for stmt, option := range map[string]string{
		"SET enable_external_access = true": "enable_external_access",
		"SET allowed_directories = ['/']":   "allowed_directories",
		"SET lock_configuration = false":    "lock_configuration",
		"RESET enable_external_access":      "enable_external_access",
	} {
		_, err := db.db.Exec(stmt)
		want := `Cannot change configuration option "` + option + `" - the configuration has been locked`
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", stmt, err, want)
		}
	}
	// query() runs only a SELECT, so a SET inside it is refused by
	// DuckDB's parser; a read inside it by external access being off.
	const fsOff = `Cannot access file "/etc/passwd" - file system operations are disabled by configuration`
	for stmt, want := range map[string]string{
		"SELECT * FROM query('SET enable_external_access = true')":       "Parser Error: Expected a single SELECT statement",
		"SELECT * FROM query('SELECT * FROM read_csv(''/etc/passwd'')')": fsOff,
	} {
		if _, err := db.db.Exec(stmt); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", stmt, err, want)
		}
		if _, err := db.Query(context.Background(), stmt); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s through Query: %v, want %q", stmt, err, want)
		}
	}
	var on bool
	if err := db.db.QueryRow("SELECT current_setting('enable_external_access')").Scan(&on); err != nil || on {
		t.Fatalf("enable_external_access %v %v", on, err)
	}
	if _, err := db.db.Exec("SELECT * FROM read_csv('/etc/passwd')"); err == nil || !strings.Contains(err.Error(), fsOff) {
		t.Fatalf("read /etc/passwd: %v", err)
	}
}

func TestQueryMapAndEscapeStrings(t *testing.T) {
	_, srv := testServer(t)
	code, a := post(t, srv, "SELECT MAP {'a': 1, 'b': 2} AS m")
	if code != http.StatusOK || a.Columns[0].Type != "MAP(VARCHAR, INTEGER)" {
		t.Fatalf("%d %+v", code, a)
	}
	m, ok := a.Rows[0][0].(map[string]any)
	if !ok || m["a"] != float64(1) || m["b"] != float64(2) {
		t.Fatalf("map encoded as %#v", a.Rows[0][0])
	}
	// A backslash escapes the quote of an E'…' string: the scanner does
	// not end the string there.
	code, a = post(t, srv, `SELECT E'\'' AS a`)
	if code != http.StatusOK || a.Rows[0][0] != "'" {
		t.Fatalf("%d %+v", code, a)
	}
	code, a = post(t, srv, `SELECT e'\\' AS a, 'x' AS b`)
	if code != http.StatusOK || a.Rows[0][0] != `\` || a.Rows[0][1] != "x" {
		t.Fatalf("%d %+v", code, a)
	}
	// Words after a backslash-escaped quote are inside the string.
	code, a = post(t, srv, `SELECT E'it\'s; DROP VIEW runs' AS a`)
	if code != http.StatusOK || a.Rows[0][0] != "it's; DROP VIEW runs" {
		t.Fatalf("%d %+v", code, a)
	}
	// Without E, a backslash escapes nothing: the string ends at the
	// second quote and what follows is more statements.
	if code, a := post(t, srv, `SELECT '\' AS a; DROP VIEW runs; SELECT '\'`); code != http.StatusBadRequest {
		t.Fatalf("%d %+v", code, a)
	}
}

func postArgs(t *testing.T, srv *httptest.Server, sql string, args ...any) (int, answer) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"sql": sql, "args": args})
	resp, err := http.Post(srv.URL+"/query", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var a answer
	if err := json.NewDecoder(resp.Body).Decode(&a); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, a
}

// TestQueryArgs: positional ? parameters are bound, as data: a quote in an
// argument is never SQL.
func TestQueryArgs(t *testing.T) {
	_, srv := testServer(t)
	code, a := postArgs(t, srv, "SELECT uid FROM runs WHERE uid = ?", "u1")
	if code != http.StatusOK || len(a.Rows) != 1 || a.Rows[0][0] != "u1" {
		t.Fatalf("%d %+v", code, a)
	}
	for _, evil := range []string{"u1' OR 1=1 --", "' OR '1'='1", "u1'; DROP VIEW runs; --"} {
		code, a = postArgs(t, srv, "SELECT uid FROM runs WHERE uid = ?", evil)
		if code != http.StatusOK || len(a.Rows) != 0 {
			t.Fatalf("%q: %d %+v", evil, code, a)
		}
	}
	code, a = postArgs(t, srv, "SELECT ? AS s, ? AS n, ? AS b, ? IS NULL AS z", "it's", 42, true, nil)
	if code != http.StatusOK || a.Rows[0][0] != "it's" || a.Rows[0][1] != float64(42) || a.Rows[0][2] != true || a.Rows[0][3] != true {
		t.Fatalf("%d %+v", code, a)
	}
	// Timestamps as text, cast; a JSON path as an argument.
	code, a = postArgs(t, srv, "SELECT count(*) FROM runs WHERE createdAt >= CAST(? AS TIMESTAMP_NS) AND json_extract_string(startedBy, ?) IS NOT NULL",
		"2000-01-01 00:00:00.000000001", "$.via")
	if code != http.StatusOK || a.Rows[0][0] != float64(2) {
		t.Fatalf("%d %+v", code, a)
	}
	// The views are still there; a statement in an argument never ran.
	if code, a := post(t, srv, "SELECT count(*) AS n FROM runs"); code != http.StatusOK || a.Rows[0][0] != float64(2) {
		t.Fatalf("%d %+v", code, a)
	}
	// Too few arguments, or one of a kind JSON has but SQL does not take,
	// is refused.
	if code, a := postArgs(t, srv, "SELECT ? AS a, ? AS b", "x"); code != http.StatusBadRequest || a.Error == "" {
		t.Fatalf("%d %+v", code, a)
	}
	if code, a := postArgs(t, srv, "SELECT ? AS a", map[string]any{"x": 1}); code != http.StatusBadRequest || a.Error == "" {
		t.Fatalf("%d %+v", code, a)
	}
	// Arguments do not let a second statement through.
	if code, a := postArgs(t, srv, "SELECT ? AS a; DROP VIEW runs", "x"); code != http.StatusBadRequest || a.Error == "" {
		t.Fatalf("%d %+v", code, a)
	}
}

// TestQuerySchemaListing pins the query the console's History tab runs
// to list the views and their columns: it must pass the read-only check
// and name the columns the tab reads.
func TestQuerySchemaListing(t *testing.T) {
	_, srv := testServer(t)
	const schemaSQL = "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_name IN ('runs','run_records','mints','cost') ORDER BY table_name, ordinal_position"
	code, a := post(t, srv, schemaSQL)
	if code != http.StatusOK || a.Error != "" {
		t.Fatalf("%d %s", code, a.Error)
	}
	var names []string
	for _, c := range a.Columns {
		names = append(names, c.Name)
	}
	if strings.Join(names, ",") != "table_name,column_name,data_type" {
		t.Fatalf("columns %v", names)
	}
	got := map[string]bool{}
	for _, r := range a.Rows {
		if len(r) != 3 {
			t.Fatalf("row %v", r)
		}
		got[fmt.Sprintf("%v.%v %v", r[0], r[1], r[2])] = true
	}
	for _, want := range []string{"runs.uid VARCHAR", "run_records.recordedAt TIMESTAMP_NS", "mints.credential VARCHAR", "cost.amountMicros BIGINT"} {
		if !got[want] {
			t.Errorf("no %q in %v", want, a.Rows)
		}
	}
}

// TestDescribeCost: the cost view is there through the server, for
// DESCRIBE as for SELECT.
func TestDescribeCost(t *testing.T) {
	_, srv := testServer(t)
	for _, sql := range []string{"DESCRIBE cost", "SELECT count(*) FROM cost"} {
		if code, a := post(t, srv, sql); code != http.StatusOK || a.Error != "" {
			t.Fatalf("%s: %d %s", sql, code, a.Error)
		}
	}
}
