package recipecli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/recipes"
)

// console is a console API that keeps what a test needs of its state.
type console struct {
	mu        sync.Mutex
	envReady  bool
	envExists bool
	projects  []string
	rills     map[string]bool // name@version installed
	creds     string          // the JSON of GET /api/credentials
	secrets   []string
	invalid   string // the operator's message for a Pipeline, "" for valid
	calls     []string
	puts      map[string]map[string]any // kind/name -> the object written
}

func newConsole(t *testing.T) (*console, connectFunc) {
	t.Helper()
	c := &console{rills: map[string]bool{}, creds: "[]", puts: map[string]map[string]any{}}
	mux := http.NewServeMux()
	answer := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("GET /api/envs/{p}/{e}", func(w http.ResponseWriter, r *http.Request) {
		if !c.envExists {
			answer(w, 404, map[string]string{"error": "project " + r.PathValue("p") + " does not exist"})
			return
		}
		phase := "Pending"
		if c.envReady {
			phase = "Ready"
		}
		c.envReady = true // Ready at the next look
		answer(w, 200, map[string]string{"phase": phase})
	})
	mux.HandleFunc("GET /api/projects", func(w http.ResponseWriter, _ *http.Request) {
		out := []map[string]string{}
		for _, p := range c.projects {
			out = append(out, map[string]string{"name": p})
		}
		answer(w, 200, out)
	})
	mux.HandleFunc("POST /api/projects", func(w http.ResponseWriter, _ *http.Request) {
		c.envExists = true
		answer(w, 201, map[string]string{})
	})
	mux.HandleFunc("POST /api/projects/{p}/environments", func(w http.ResponseWriter, _ *http.Request) {
		c.envExists = true
		answer(w, 200, map[string]string{})
	})
	mux.HandleFunc("GET /api/rills/{n}/{v}", func(w http.ResponseWriter, r *http.Request) {
		if c.rills[r.PathValue("n")+"@"+r.PathValue("v")] {
			answer(w, 200, map[string]string{})
			return
		}
		answer(w, 404, map[string]string{"error": "no such rill"})
	})
	mux.HandleFunc("POST /api/rills/install", func(w http.ResponseWriter, r *http.Request) {
		var b struct{ Registry, Repository, Tag string }
		_ = json.NewDecoder(r.Body).Decode(&b)
		if b.Registry != "starter" {
			answer(w, 400, map[string]string{"error": "registry " + b.Registry})
			return
		}
		c.rills[b.Repository+"@"+b.Tag] = true
		answer(w, 201, map[string]string{})
	})
	mux.HandleFunc("PUT /api/envs/{p}/{e}/bundle/{kind}/{name}", func(w http.ResponseWriter, r *http.Request) {
		var obj map[string]any
		_ = json.NewDecoder(r.Body).Decode(&obj)
		if r.PathValue("kind") == "notifier" && len(c.secrets) == 0 {
			answer(w, 400, map[string]string{"error": "spec.secretRef.name names a Secret which was not set in the console"})
			return
		}
		c.puts[r.PathValue("kind")+"/"+r.PathValue("name")] = obj
		res := map[string]any{"applied": true, "message": ""}
		if r.PathValue("kind") == "pipeline" {
			res["valid"], res["validMessage"] = c.invalid == "", c.invalid
		}
		answer(w, 200, res)
	})
	mux.HandleFunc("GET /api/credentials", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, c.creds)
	})
	mux.HandleFunc("GET /api/envs/{p}/{e}/secrets", func(w http.ResponseWriter, _ *http.Request) {
		answer(w, 200, map[string][]string{"secrets": c.secrets})
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.calls = append(c.calls, r.Method+" "+r.URL.Path)
		if r.Header.Get("Authorization") != "Bearer tok" {
			answer(w, 401, map[string]string{"error": "unauthorized"})
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return c, func(context.Context, *options, io.Writer) (*Client, func(), error) {
		return &Client{Base: srv.URL, Token: "tok", HTTP: srv.Client()}, func() {}, nil
	}
}

// noConsole fails the test when a command reaches for the console.
func noConsole(t *testing.T) connectFunc {
	return func(context.Context, *options, io.Writer) (*Client, func(), error) {
		t.Fatal("the command reached for the console")
		return nil, nil, nil
	}
}

func fast(t *testing.T) {
	t.Helper()
	old := pollEvery
	pollEvery = time.Millisecond
	t.Cleanup(func() { pollEvery = old })
}

func do(t *testing.T, conn connectFunc, args ...string) (code int, out, errOut string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code = exitCode(run(context.Background(), args, conn, &stdout, &stderr), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestListShowsEveryRecipe(t *testing.T) {
	code, out, _ := do(t, noConsole(t), "list")
	require.Equal(t, exitOK, code)
	for _, r := range recipes.All() {
		require.Contains(t, out, r.Name)
	}
	code, out, _ = do(t, noConsole(t), "list", "-o", "json")
	require.Equal(t, exitOK, code)
	var heads []struct {
		Name    string
		Objects []string
	}
	require.NoError(t, json.Unmarshal([]byte(out), &heads))
	require.Len(t, heads, len(recipes.All()))
	require.Equal(t, "Pipeline", heads[0].Objects[0])
}

func TestShow(t *testing.T) {
	code, out, _ := do(t, noConsole(t), "show", "api-to-postgres")
	require.Equal(t, exitOK, code)
	require.Contains(t, out, "## Tested")
	require.Contains(t, out, "# pipeline.yaml")
	require.Contains(t, out, "# schedule.yaml")

	code, out, _ = do(t, noConsole(t), "show", "api-to-postgres", "--yaml")
	require.Equal(t, exitOK, code)
	require.NotContains(t, out, "## Tested")
	require.True(t, strings.HasPrefix(out, "# pipeline.yaml\n"), out)

	code, _, errOut := do(t, noConsole(t), "show", "nope")
	require.Equal(t, exitUsage, code)
	require.Contains(t, errOut, "api-to-postgres")
}

func TestSaveThenApplyTheFolder(t *testing.T) {
	fast(t)
	dir := filepath.Join(t.TempDir(), "mine")
	code, out, _ := do(t, noConsole(t), "save", "api-to-postgres", "--dir", dir)
	require.Equal(t, exitOK, code)
	require.Contains(t, out, "runnel recipe apply "+filepath.ToSlash(dir))
	for _, f := range []string{"README.md", "pipeline.yaml", "schedule.yaml"} {
		require.FileExists(t, filepath.Join(dir, f))
	}
	// A second save overwrites nothing.
	code, _, errOut := do(t, noConsole(t), "save", "api-to-postgres", "--dir", dir)
	require.Equal(t, exitFailed, code)
	require.Contains(t, errOut, "exists already")

	// The person changes a host; apply of the folder writes the change.
	p := filepath.Join(dir, "pipeline.yaml")
	b, err := os.ReadFile(p)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(p, bytes.ReplaceAll(b, []byte("shop-db.example.com"), []byte("db.internal")), 0o644))

	c, conn := newConsole(t)
	c.envExists, c.envReady = true, true
	for _, r := range mustRecipe(t, "api-to-postgres").Rills {
		c.rills[r] = true
	}
	code, _, errOut = do(t, conn, "apply", dir, "--project", "shop", "--env", "dev")
	require.Equal(t, exitOK, code, errOut)
	written, _ := json.Marshal(c.puts["pipeline/api-to-postgres"])
	require.Contains(t, string(written), "db.internal")
	require.NotContains(t, string(written), "shop-db.example.com")
}

func mustRecipe(t *testing.T, name string) recipes.Recipe {
	t.Helper()
	r, ok := recipes.Get(name)
	require.True(t, ok)
	return r
}

func TestApplyWritesObjectsInOrderAndSaysWhatIsMissing(t *testing.T) {
	fast(t)
	c, conn := newConsole(t)
	c.envExists, c.envReady = true, true
	for _, r := range mustRecipe(t, "dbt-then-slack").Rills {
		c.rills[r] = true
	}
	code, out, errOut := do(t, conn, "apply", "dbt-then-slack", "--project", "shop", "--env", "dev")
	require.Equal(t, exitOK, code, errOut)

	var puts []string
	for _, call := range c.calls {
		if strings.HasPrefix(call, "PUT ") {
			puts = append(puts, call[strings.Index(call, "/bundle/"):])
		}
	}
	// The Notifier's Secret is not set: the console would refuse it, so it
	// is left out.
	require.Len(t, puts, 2)
	require.True(t, strings.HasPrefix(puts[0], "/bundle/pipeline/"), puts)
	require.True(t, strings.HasPrefix(puts[1], "/bundle/schedule/"), puts)

	// The Schedule is written suspended.
	var sched map[string]any
	for k, v := range c.puts {
		if strings.HasPrefix(k, "schedule/") {
			sched = v
		}
	}
	require.Equal(t, true, sched["spec"].(map[string]any)["suspend"])
	require.Contains(t, out, "(suspended)")
	require.Contains(t, out, "--start-schedule")

	// No Credential and no Secret exists: each is named.
	creds, secrets := needs(mustObjects(t, "dbt-then-slack"))
	require.NotEmpty(t, creds)
	require.Equal(t, []string{"data-alerts-webhook"}, secrets)
	for _, n := range creds {
		require.Contains(t, out, "Make the Credential "+n+" ")
	}
	require.Contains(t, out, "The Notifier dbt-failed is not applied: set the Secret data-alerts-webhook")

	// With the Secret set, a second apply writes all three, in order.
	c.secrets, c.calls = []string{"data-alerts-webhook"}, nil
	code, out, errOut = do(t, conn, "apply", "dbt-then-slack", "--project", "shop", "--env", "dev")
	require.Equal(t, exitOK, code, errOut)
	puts = nil
	for _, call := range c.calls {
		if strings.HasPrefix(call, "PUT ") {
			puts = append(puts, call[strings.Index(call, "/bundle/"):])
		}
	}
	require.Len(t, puts, 3)
	require.True(t, strings.HasPrefix(puts[2], "/bundle/notifier/"), puts)
	require.Contains(t, out, "Notifier dbt-failed applied")
	require.NotContains(t, out, "is not applied")
}

func mustObjects(t *testing.T, name string) []object {
	t.Helper()
	objs, err := objects(mustRecipe(t, name), false)
	require.NoError(t, err)
	return objs
}

func TestApplyNamesOnlyWhatIsMissing(t *testing.T) {
	fast(t)
	c, conn := newConsole(t)
	c.envExists, c.envReady = true, true
	for _, r := range mustRecipe(t, "api-to-postgres").Rills {
		c.rills[r] = true
	}
	// shop-db is granted to the project, orders-api to another one.
	c.creds = `[{"name":"shop-db","projects":["shop"]},{"name":"orders-api","projects":["other"]}]`
	c.invalid = "node fetch: credential orders-api is not granted"
	code, out, errOut := do(t, conn, "apply", "api-to-postgres", "--project", "shop", "--env", "dev", "--start-schedule")
	require.Equal(t, exitOK, code, errOut)
	require.NotContains(t, out, "Make the Credential shop-db")
	require.Contains(t, out, "Make the Credential orders-api")
	require.Contains(t, out, "not valid yet: node fetch")
	require.NotContains(t, out, "suspended")
	var sched map[string]any
	for k, v := range c.puts {
		if strings.HasPrefix(k, "schedule/") {
			sched = v
		}
	}
	require.NotContains(t, sched["spec"], "suspend")
}

func TestApplyStopsOnMissingRillsUnlessAsked(t *testing.T) {
	fast(t)
	c, conn := newConsole(t)
	c.envExists, c.envReady = true, true
	code, _, errOut := do(t, conn, "apply", "s3-csv-to-postgres", "--project", "shop", "--env", "dev")
	require.Equal(t, exitFailed, code)
	require.Contains(t, errOut, "--install-rills")
	require.Empty(t, c.puts, "nothing is written before the rills are there")

	code, out, errOut := do(t, conn, "apply", "s3-csv-to-postgres", "--project", "shop", "--env", "dev", "--install-rills")
	require.Equal(t, exitOK, code, errOut)
	for _, r := range mustRecipe(t, "s3-csv-to-postgres").Rills {
		require.True(t, c.rills[r], r)
		require.Contains(t, out, "Rill "+r+" installed")
	}
	require.Len(t, c.puts, 1)
}

func TestApplyCreatesTheEnvironmentOnlyWhenAsked(t *testing.T) {
	fast(t)
	c, conn := newConsole(t)
	args := []string{"apply", "s3-csv-to-postgres", "--project", "shop", "--env", "dev", "--install-rills"}
	code, _, errOut := do(t, conn, args...)
	require.Equal(t, exitFailed, code)
	require.Contains(t, errOut, "--create")
	require.NotContains(t, strings.Join(c.calls, "\n"), "POST")

	code, out, errOut := do(t, conn, append(args, "--create")...)
	require.Equal(t, exitOK, code, errOut)
	require.Contains(t, strings.Join(c.calls, "\n"), "POST /api/projects\n")
	require.Contains(t, out, "waiting until it is Ready")

	// A project that exists gets the environment added.
	c2, conn2 := newConsole(t)
	c2.projects = []string{"shop"}
	code, _, errOut = do(t, conn2, append(args, "--create")...)
	require.Equal(t, exitOK, code, errOut)
	require.Contains(t, strings.Join(c2.calls, "\n"), "POST /api/projects/shop/environments")
}

func TestDryRunChangesNothing(t *testing.T) {
	code, out, _ := do(t, noConsole(t), "apply", "queue-pytorch-inference", "--dry-run")
	require.Equal(t, exitOK, code)
	var objs []map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &objs))
	require.Len(t, objs, 2)
	require.Equal(t, "Queue", objs[1]["kind"])
}

func TestUsage(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "give a command"},
		{[]string{"frob"}, "unknown command"},
		{[]string{"apply"}, "needs a recipe's name"},
		{[]string{"apply", "api-to-postgres"}, "--project and --env"},
		{[]string{"apply", "api-to-postgres", "--project", "p", "--env", "e", "--local", "--context", "x"}, "--local cannot"},
		{[]string{"list", "-o", "xml"}, "table or json"},
	} {
		code, _, errOut := do(t, noConsole(t), tc.args...)
		require.Equal(t, exitUsage, code, tc.args)
		require.Contains(t, errOut, tc.want)
	}
	code, out, _ := do(t, noConsole(t), "--help")
	require.Equal(t, exitOK, code)
	require.Contains(t, out, "runnel recipe apply")
}
