//go:build cgo

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
	clocktesting "k8s.io/utils/clock/testing"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// writeParquet makes a parquet file with DuckDB itself, so that no binary
// is checked in.
func writeParquet(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "people.parquet")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	q := `COPY (SELECT * FROM (VALUES
		(1, 'ada', DATE '1815-12-10', 3.5::DECIMAL(4,1), [1, 2], NULL::VARCHAR),
		(2, 'bob, jr', DATE '2000-01-02', 0.25::DECIMAL(4,1), [], 'x"y')
	) AS t(id, name, born, score, tags, note)) TO '` + p + `' (FORMAT parquet)`
	if _, err := db.Exec(q); err != nil {
		t.Fatal(err)
	}
	return p
}

// testEnv is an environment without credentials and with an empty
// extension directory (no httpfs), so that nothing is downloaded.
func testEnv(t *testing.T, vars map[string]string) env {
	t.Helper()
	return env{
		getenv:    func(k string) string { return vars[k] },
		tokensDir: t.TempDir(),
		extDir:    t.TempDir(),
		tempDir:   t.TempDir(),
		clk:       clocktesting.NewFakeClock(time.Now()),
	}
}

func runQuery(t *testing.T, e env, cfg string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := runWith(context.Background(), rilltest.Config(t, cfg), &out, &errb, e)
	return code, out.String(), errb.String()
}

func configJSON(t *testing.T, v map[string]any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestQueryParquetNDJSON(t *testing.T) {
	p := writeParquet(t)
	code, out, errb := runQuery(t, testEnv(t, nil), configJSON(t, map[string]any{
		"sql": "SELECT * FROM '" + p + "' ORDER BY id",
	}))
	want := `{"id":1,"name":"ada","born":"1815-12-10","score":3.5,"tags":[1,2],"note":null}` + "\n" +
		`{"id":2,"name":"bob, jr","born":"2000-01-02","score":0.3,"tags":[],"note":"x\"y"}` + "\n"
	if code != 0 || out != want {
		t.Fatalf("exit %d, stderr %s\nstdout %s\nwant   %s", code, errb, out, want)
	}
}

func TestQueryParquetCSV(t *testing.T) {
	p := writeParquet(t)
	code, out, errb := runQuery(t, testEnv(t, nil), configJSON(t, map[string]any{
		"sql": "SELECT id, name, note FROM read_parquet('" + p + "') ORDER BY id;", "format": "csv",
	}))
	want := "id,name,note\n1,ada,\n2,\"bob, jr\",\"x\"\"y\"\n"
	if code != 0 || out != want {
		t.Fatalf("exit %d, stderr %s\nstdout %q\nwant   %q", code, errb, out, want)
	}
}

func TestBadConfigAndQuery(t *testing.T) {
	for name, cfg := range map[string]string{
		"no sql":      `{"format":"csv"}`,
		"format":      `{"sql":"SELECT 1","format":"xml"}`,
		"unknown key": `{"sql":"SELECT 1","query":"x"}`,
		"bad sql":     `{"sql":"SELEC 1"}`,
		"locked":      `{"sql":"SET autoinstall_known_extensions = true; SELECT 1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			code, _, errb := runQuery(t, testEnv(t, nil), cfg)
			if code != 1 || !strings.HasPrefix(errb, "duckdb: ") {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
		})
	}
}

// fakeShim is the shim's AWS container-credentials endpoint, whose
// credentials a test changes.
type fakeShim struct {
	mu     sync.Mutex
	bearer string
	cur    awsCredentials
	calls  int
}

func (f *fakeShim) set(id, secret, token string, exp time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cur = awsCredentials{AccessKeyID: id, SecretAccessKey: secret, Token: token, Expiration: exp.UTC().Format(time.RFC3339)}
}

func (f *fakeShim) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if r.Header.Get("Authorization") != f.bearer {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "Unauthorized", "message": "wrong bearer"})
		return
	}
	_ = json.NewEncoder(w).Encode(f.cur)
}

// recorder stands in for DuckDB: it records the secret statements.
type recorder struct {
	mu    sync.Mutex
	stmts []string
}

func (r *recorder) exec(_ context.Context, stmt string, _ []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stmts = append(r.stmts, stmt)
	return nil
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.stmts...)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSecretRecreatedWhenCredentialsChange(t *testing.T) {
	start := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fc := clocktesting.NewFakeClock(start)
	shim := &fakeShim{bearer: "pod-bearer"}
	shim.set("AKIA1", "secret-one", "token-one", start.Add(time.Hour))
	srv := httptest.NewServer(shim)
	defer srv.Close()

	e := testEnv(t, map[string]string{
		"AWS_CONTAINER_CREDENTIALS_FULL_URI": srv.URL + "/aws",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN":  "pod-bearer",
		"AWS_REGION":                         "eu-west-1",
	})
	e.clk = fc
	var log rilltest.Buffer
	rec := &recorder{}
	r := newRefresher(e, "", &log, rec.exec)
	if len(r.sources) != 1 {
		t.Fatalf("sources %d, want 1 (aws)", len(r.sources))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	next := r.refresh(ctx) // before the query
	if got := rec.all(); len(got) != 1 ||
		got[0] != `CREATE OR REPLACE SECRET runnel_aws (TYPE s3, KEY_ID 'AKIA1', SECRET 'secret-one', SESSION_TOKEN 'token-one', REGION 'eu-west-1')` {
		t.Fatalf("statements %q", got)
	}
	if want := start.Add(55 * time.Minute); !next.Equal(want) {
		t.Fatalf("next refresh %v, want %v (expiry-5m)", next, want)
	}
	done := make(chan struct{})
	go func() { defer close(done); r.loop(ctx, next) }()

	// The shim still serves the same credential at expiry-5m: nothing is
	// recreated, and it is asked again shortly.
	waitFor(t, "the timer", fc.HasWaiters)
	fc.Step(55 * time.Minute)
	waitFor(t, "the second fetch", func() bool { shim.mu.Lock(); defer shim.mu.Unlock(); return shim.calls == 2 })
	waitFor(t, "the retry timer", fc.HasWaiters)
	if got := rec.all(); len(got) != 1 {
		t.Fatalf("an unchanged credential recreated the secret: %q", got)
	}

	// The shim has refreshed: the secret is recreated with the new values.
	shim.set("AKIA2", "secret-'two", "token-two", start.Add(2*time.Hour))
	fc.Step(retryInterval)
	waitFor(t, "the new secret", func() bool { return len(rec.all()) == 2 })
	if got := rec.all()[1]; got != `CREATE OR REPLACE SECRET runnel_aws (TYPE s3, KEY_ID 'AKIA2', SECRET 'secret-''two', SESSION_TOKEN 'token-two', REGION 'eu-west-1')` {
		t.Fatalf("second statement %q", got)
	}
	// And again before the next expiry.
	waitFor(t, "the timer", fc.HasWaiters)
	shim.set("AKIA3", "secret-three", "token-three", start.Add(3*time.Hour))
	fc.SetTime(start.Add(2*time.Hour - 5*time.Minute))
	waitFor(t, "the third secret", func() bool { return len(rec.all()) == 3 })

	cancel()
	<-done
	for _, v := range []string{"secret-one", "secret-'two", "secret-three", "token-one", "token-two", "AKIA"} {
		if strings.Contains(log.String(), v) {
			t.Fatalf("the log holds a credential value %q:\n%s", v, log.String())
		}
	}
}

func TestGCPTokenFileSecret(t *testing.T) {
	start := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fc := clocktesting.NewFakeClock(start)
	e := testEnv(t, map[string]string{"GCE_METADATA_HOST": "127.0.0.1:1"})
	e.clk = fc
	tok := filepath.Join(e.tokensDir, "gcp")
	if err := os.WriteFile(tok, []byte("ya29.one\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	var log rilltest.Buffer
	rec := &recorder{}
	r := newRefresher(e, "", &log, rec.exec)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	next := r.refresh(ctx)
	if got := rec.all(); len(got) != 1 || got[0] != `CREATE OR REPLACE SECRET runnel_gcp (TYPE gcs, BEARER_TOKEN 'ya29.one')` {
		t.Fatalf("statements %q", got)
	}
	done := make(chan struct{})
	go func() { defer close(done); r.loop(ctx, next) }()
	_ = os.Remove(tok)
	if err := os.WriteFile(tok, []byte("ya29.two"), 0o400); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the timer", fc.HasWaiters)
	fc.Step(gcpPollInterval)
	waitFor(t, "the new secret", func() bool { return len(rec.all()) == 2 })
	if got := rec.all()[1]; got != `CREATE OR REPLACE SECRET runnel_gcp (TYPE gcs, BEARER_TOKEN 'ya29.two')` {
		t.Fatalf("second statement %q", got)
	}
	cancel()
	<-done
	if strings.Contains(log.String(), "ya29") {
		t.Fatalf("the log holds the token:\n%s", log.String())
	}
}

// Without httpfs (the test's extension directory is empty) the secrets
// cannot be made: the node logs why without values, and a local query
// still runs.
func TestCredentialFailureLogsNoValues(t *testing.T) {
	shim := &fakeShim{bearer: "b"}
	shim.set("AKIASECRETID", "very-secret", "sess-token", time.Now().Add(time.Hour))
	srv := httptest.NewServer(shim)
	defer srv.Close()
	e := testEnv(t, map[string]string{
		"AWS_CONTAINER_CREDENTIALS_FULL_URI": srv.URL + "/aws",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN":  "b",
	})
	code, out, errb := runQuery(t, e, `{"sql":"SELECT 42 AS answer"}`)
	if code != 0 || out != "{\"answer\":42}\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
	if !strings.Contains(errb, "credential aws: ") {
		t.Fatalf("stderr %q lacks a credential aws: line", errb)
	}
	for _, v := range []string{"AKIASECRETID", "very-secret", "sess-token"} {
		if strings.Contains(errb, v) {
			t.Fatalf("stderr holds %q: %s", v, errb)
		}
	}

	// A shim that refuses: logged, no values.
	e.getenv = func(k string) string {
		return map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": srv.URL + "/aws", "AWS_CONTAINER_AUTHORIZATION_TOKEN": "wrong"}[k]
	}
	var log rilltest.Buffer
	r := newRefresher(e, "", &log, (&recorder{}).exec)
	r.refresh(context.Background())
	if !strings.Contains(log.String(), "credential aws: the shim answered 401: wrong bearer") {
		t.Fatalf("log %q", log.String())
	}
}

func TestRedact(t *testing.T) {
	got := redact(`Parser Error: syntax error at or near "abc'def"`, []string{"abc'def", ""})
	if strings.Contains(got, "abc") || !strings.Contains(got, "***") {
		t.Fatalf("redact %q", got)
	}
}

// TestSecretsInDuckDB makes the secrets in a real DuckDB with httpfs. It
// needs a directory with httpfs installed (as the image has it), named by
// RUNNEL_TEST_DUCKDB_EXTENSIONS; the tests above need none.
func TestSecretsInDuckDB(t *testing.T) {
	ext := os.Getenv("RUNNEL_TEST_DUCKDB_EXTENSIONS")
	if ext == "" {
		t.Skip("RUNNEL_TEST_DUCKDB_EXTENSIONS is not set")
	}
	shim := &fakeShim{bearer: "b"}
	shim.set("AKIAREAL", "real-secret", "real-token", time.Now().Add(time.Hour))
	srv := httptest.NewServer(shim)
	defer srv.Close()
	e := testEnv(t, map[string]string{
		"AWS_CONTAINER_CREDENTIALS_FULL_URI": srv.URL + "/aws",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN":  "b",
		"GCE_METADATA_HOST":                  "127.0.0.1:1",
	})
	e.extDir = ext
	if err := os.WriteFile(filepath.Join(e.tokensDir, "gcp"), []byte("ya29.real"), 0o400); err != nil {
		t.Fatal(err)
	}
	code, out, errb := runQuery(t, e, `{"sql":"SELECT name, type FROM duckdb_secrets() ORDER BY name","format":"csv"}`)
	want := "name,type\nrunnel_aws,s3\nrunnel_gcp,gcs\n"
	if code != 0 || out != want {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
	for _, v := range []string{"real-secret", "real-token", "ya29.real"} {
		if strings.Contains(errb, v) {
			t.Fatalf("stderr holds %q", v)
		}
	}
	t.Log(errb)
}

// TestSecretReplacedAfterLock shows, in a real DuckDB with httpfs, that
// the secret is still replaced once the configuration is locked, and that
// the lock refuses the query's attempts to change settings. Opt-in as
// TestSecretsInDuckDB.
func TestSecretReplacedAfterLock(t *testing.T) {
	ext := os.Getenv("RUNNEL_TEST_DUCKDB_EXTENSIONS")
	if ext == "" {
		t.Skip("RUNNEL_TEST_DUCKDB_EXTENSIONS is not set")
	}
	shim := &fakeShim{bearer: "b"}
	shim.set("AKIAFIRST", "s1", "t1", time.Now().Add(time.Hour))
	srv := httptest.NewServer(shim)
	defer srv.Close()
	e := testEnv(t, map[string]string{
		"AWS_CONTAINER_CREDENTIALS_FULL_URI": srv.URL + "/aws",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN":  "b",
	})
	e.extDir = ext
	db, err := open(e)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var log rilltest.Buffer
	r, _, err := setup(context.Background(), db, e, "", &log)
	if err != nil {
		t.Fatal(err)
	}
	keyID := func() string {
		var s string
		if err := db.QueryRow(`SELECT secret_string FROM duckdb_secrets() WHERE name = 'runnel_aws'`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	if !strings.Contains(keyID(), "key_id=AKIAFIRST") {
		t.Fatalf("secret %s", keyID())
	}
	if _, err := db.Exec("SET autoinstall_known_extensions = true"); err == nil || !strings.Contains(err.Error(), "locked") {
		t.Fatalf("a setting changed after the lock: %v", err)
	}
	shim.set("AKIASECOND", "s2", "t2", time.Now().Add(2*time.Hour))
	r.refresh(context.Background())
	if !strings.Contains(keyID(), "key_id=AKIASECOND") {
		t.Fatalf("secret not replaced after the lock: %s (log %s)", keyID(), log.String())
	}
}

// The query cannot change DuckDB's settings, such as turning extension
// downloads on: the configuration is locked before it runs.
func TestConfigurationLocked(t *testing.T) {
	code, _, errb := runQuery(t, testEnv(t, nil), `{"sql":"SET autoinstall_known_extensions = true; SELECT 1"}`)
	if code != 1 || !strings.Contains(errb, "the configuration has been locked") {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
}
