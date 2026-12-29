package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rilltest"
	"runnel.stream/runnel/rills/internal/s3fake"
)

const testGrace = 2 * time.Second

// Values that must show up nowhere but where they belong.
const (
	testPassword = `pa ss"w%rd$'&é`
	testToken    = "ghp_sentineltoken"
	testNodeEnv  = "sentinel-of-the-node"
)

// TestMain is the runner itself in the processes startProcess starts. The
// tests run where they cannot find this machine's settings and credentials.
func TestMain(m *testing.M) {
	if config := os.Getenv("RUNNEL_TEST_DBT"); config != "" {
		ctx, stop := rill.SignalContext()
		defer stop()
		os.Exit(runner{config: config, credentials: os.Getenv("RUNNEL_TEST_CREDENTIALS"), tmp: os.Getenv("RUNNEL_TEST_TMP"),
			local: os.Getenv("RUNNEL_TEST_LOCAL"), stdout: os.Stdout, stderr: os.Stderr, grace: testGrace}.run(ctx))
	}
	home, err := os.MkdirTemp("", "dbt-test-")
	if err != nil {
		panic(err)
	}
	empty := filepath.Join(home, "empty")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		panic(err)
	}
	for _, k := range credentialEnv {
		os.Unsetenv(k)
	}
	for k, v := range map[string]string{"HOME": home, "CLOUDSDK_CONFIG": home, "AWS_CONFIG_FILE": empty, "AWS_SHARED_CREDENTIALS_FILE": empty,
		"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "NODE_OWN_VARIABLE": testNodeEnv} {
		os.Setenv(k, v)
	}
	code := m.Run()
	os.RemoveAll(home)
	os.Exit(code)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	must(t, err)
	return string(b)
}

func write(t *testing.T, name, content string, mode os.FileMode) {
	t.Helper()
	must(t, os.MkdirAll(filepath.Dir(name), 0o755))
	must(t, os.WriteFile(name, []byte(content), mode))
}

func exists(name string) bool { _, err := os.Stat(name); return err == nil }

// fakeDbt writes down what it gets, by the number of the call, and does what
// the file script says. Its environment is clean, so all is beside it.
const fakeDbt = `#!/bin/sh
d=$(dirname "$0")
n=1; while [ -e "$d/args.$n" ]; do n=$((n+1)); done
printf '%s\0' "$@" > "$d/args.$n"
env > "$d/env.$n"
pwd > "$d/pwd.$n"
command=$1 target= project=
while [ $# -gt 0 ]; do
	case "$1" in
	--target-path) target=$2; shift;;
	--project-dir) project=$2; shift;;
	--profiles-dir) cp -Rp "$2" "$d/profiles.$n"; shift;;
	esac
	shift
done
echo "dbt says $command"
if [ "$command" = deps ]; then [ -e "$d/nodir" ] || mkdir -p "$project/dbt_packages"; [ ! -e "$d/deps" ] || . "$d/deps"; exit 0; fi
if [ -e "$d/results.json" ]; then mkdir -p "$target"; cp "$d/results.json" "$target/run_results.json"; fi
[ ! -e "$d/script" ] || . "$d/script"
exit 0
`

const noResults = `{"results": []}`

// fake is a folder at the head of PATH with a stand-in for dbt.
type fake struct{ dir string }

func newFake(t *testing.T) fake {
	t.Helper()
	f := fake{t.TempDir()}
	write(t, filepath.Join(f.dir, "dbt"), fakeDbt, 0o755)
	f.write(t, "results.json", noResults)
	t.Setenv("PATH", f.dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return f
}

func (f fake) path(name string) string { return filepath.Join(f.dir, name) }

func (f fake) write(t *testing.T, name, content string) {
	t.Helper()
	write(t, f.path(name), content, 0o644)
}

// calls is the arguments of each call of dbt.
func (f fake) calls(t *testing.T) [][]string {
	t.Helper()
	var out [][]string
	for n := 1; exists(f.path("args." + strconv.Itoa(n))); n++ {
		out = append(out, strings.Split(strings.TrimSuffix(read(t, f.path("args."+strconv.Itoa(n))), "\x00"), "\x00"))
	}
	return out
}

// env is the environment of a call of dbt, without what sh adds.
func (f fake) env(t *testing.T, call string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for line := range strings.Lines(read(t, f.path("env."+call))) {
		k, v, _ := strings.Cut(strings.TrimSuffix(line, "\n"), "=")
		if k != "_" && k != "SHLVL" && k != "OLDPWD" {
			out[k] = v
		}
	}
	return out
}

type object = map[string]any

func postgresTarget() object {
	return object{"type": "postgres", "host": "db.example.com", "database": "shop", "user": "dbt", "schema": "analytics"}
}

func bigqueryTarget() object {
	return object{"type": "bigquery", "project": "my-project", "dataset": "analytics"}
}

// localProject is a project folder with these files beside dbt_project.yml.
func localProject(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "dbt_project.yml"), "name: shop\nprofile: theirs\n", 0o644)
	for name, content := range files {
		write(t, filepath.Join(dir, name), content, 0o644)
	}
	return dir
}

// credential makes the static credential db with these keys.
func credential(t *testing.T, keys map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	// The servers of the tests' configs, unless the test says its own.
	for k, v := range map[string]string{"hosts": "db.example.com", "gitHosts": "git.example.com"} {
		if _, ok := keys[k]; !ok && keys != nil {
			write(t, filepath.Join(dir, "db", k), v, 0o600)
		}
	}
	for k, v := range keys {
		write(t, filepath.Join(dir, "db", k), v, 0o600)
	}
	return dir
}

type result struct {
	code        int
	out, stderr string
}

// run runs the rill in this process. cfg gets a project and, without a
// target, a PostgreSQL one.
func run(t *testing.T, ctx context.Context, cfg object, change func(*runner)) result {
	t.Helper()
	full := object{"project": object{"bucket": "gs://b/project/"}}
	if cfg["target"] == nil {
		full["target"], full["credential"] = postgresTarget(), "db"
	}
	for k, v := range cfg {
		full[k] = v
	}
	b, err := json.Marshal(full)
	must(t, err)
	var out, errb rilltest.Buffer
	r := runner{config: rilltest.Config(t, string(b)), tmp: t.TempDir(), stdout: &out, stderr: &errb, grace: testGrace}
	if change != nil {
		change(&r)
	}
	if r.credentials == "" {
		r.credentials = credential(t, map[string]string{"password": testPassword + "\n"})
	}
	code := r.run(ctx)
	if left, err := os.ReadDir(r.tmp); err != nil || ctx.Err() == nil && len(left) != 0 {
		t.Errorf("left behind: %v %v", left, err)
	}
	if strings.Contains(out.String()+errb.String(), testPassword) || strings.Contains(out.String()+errb.String(), testToken) {
		t.Errorf("a secret is shown: %s%s", out.String(), errb.String())
	}
	return result{code, out.String(), errb.String()}
}

func local(dir string) func(*runner) { return func(r *runner) { r.local = dir } }

func TestArguments(t *testing.T) {
	project := localProject(t, nil)
	nasty := `my "model's" $(touch pwned); rm -rf * | tag:a b`
	for name, c := range map[string]struct {
		cfg  object
		want []string // after the fixed ones
	}{
		"default":  {object{}, []string{"run"}},
		"build":    {object{"command": "build", "fullRefresh": true, "failFast": true}, []string{"build", "--full-refresh", "--fail-fast"}},
		"test":     {object{"command": "test", "failFast": true}, []string{"test", "--fail-fast"}},
		"seed":     {object{"command": "seed", "fullRefresh": true}, []string{"seed", "--full-refresh"}},
		"snapshot": {object{"command": "snapshot", "vars": object{}}, []string{"snapshot"}},
		"compile":  {object{"command": "compile", "exclude": []string{"tag:slow"}}, []string{"compile", "--exclude", "tag:slow"}},
		"data": {object{"select": []string{nasty, "+orders"}, "exclude": []string{"b c"}, "vars": json.RawMessage(`{ "day": "2026-12-01'; \"x", "n": 12345678901234567890 }`)},
			[]string{"run", "--vars", `{"day":"2026-12-01'; \"x","n":12345678901234567890}`, "--select", nasty, "+orders", "--exclude", "b c"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			if r := run(t, t.Context(), c.cfg, local(project)); r.code != 0 {
				t.Fatalf("exit %d: %s", r.code, r.stderr)
			}
			calls := f.calls(t)
			if len(calls) != 1 {
				t.Fatalf("calls %q", calls)
			}
			got := calls[0]
			// The folders are new each time.
			value := func(option string) string {
				i := slices.Index(got, option)
				if i < 0 {
					t.Fatalf("no %s in %q", option, got)
				}
				v := got[i+1]
				got = slices.Delete(slices.Clone(got), i, i+2)
				return v
			}
			if v := value("--project-dir"); v != project {
				t.Errorf("project %s", v)
			}
			top := filepath.Dir(value("--profiles-dir"))
			if v := value("--target-path"); v != filepath.Join(top, "target") {
				t.Errorf("target path %s", v)
			}
			if v := value("--log-path"); v != filepath.Join(top, "log") {
				t.Errorf("log path %s", v)
			}
			if p, n := value("--profile"), value("--target"); p != "runnel" || n != "runnel" {
				t.Errorf("profile %s, target %s", p, n)
			}
			i := slices.Index(got, "--no-use-colors")
			if i < 0 {
				t.Fatalf("no --no-use-colors in %q", got)
			}
			got = slices.Delete(got, i, i+1)
			if i = slices.Index(got, "--no-use-v2-parser"); i < 0 {
				t.Fatalf("no --no-use-v2-parser in %q", got)
			}
			got = slices.Delete(got, i, i+1)
			if !slices.Equal(got, c.want) {
				t.Errorf("%q, want %q", got, c.want)
			}
			if exists(filepath.Join(project, "pwned")) {
				t.Error("a shell read the selector")
			}
		})
	}
}

func caPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	c := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, c, c, &key.PublicKey, key)
	must(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// output is the profile's one connection that the first call of dbt saw.
func (f fake) output(t *testing.T, name string) object {
	t.Helper()
	text := read(t, f.path("profiles.1/profiles.yml"))
	if strings.Contains(text, "pa ss") {
		t.Errorf("the password is in the profile: %s", text)
	}
	fi, err := os.Stat(f.path("profiles.1/profiles.yml"))
	must(t, err)
	dir, err := os.Stat(f.path("profiles.1"))
	must(t, err)
	if fi.Mode().Perm() != 0o600 || dir.Mode().Perm() != 0o700 {
		t.Errorf("profiles.yml is %v in %v", fi.Mode(), dir.Mode())
	}
	var p map[string]struct {
		Target  string
		Outputs map[string]object
	}
	must(t, json.Unmarshal([]byte(text), &p))
	if len(p) != 1 || p["runnel"].Target != name || len(p["runnel"].Outputs) != 1 {
		t.Fatalf("profile %s", text)
	}
	return p["runnel"].Outputs[name]
}

func equal(t *testing.T, got, want any) {
	t.Helper()
	g, err := json.Marshal(got)
	must(t, err)
	w, err := json.Marshal(want)
	must(t, err)
	if !bytes.Equal(g, w) {
		t.Errorf("%s\nwant %s", g, w)
	}
}

func TestPostgresProfile(t *testing.T) {
	f := newFake(t)
	project := localProject(t, map[string]string{"profiles.yml": "theirs: {}"})
	r := run(t, t.Context(), object{}, local(project))
	if r.code != 0 || strings.Count(r.stderr, "the project's own profiles.yml is not used") != 1 {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	want := object{"type": "postgres", "host": "db.example.com", "port": 5432, "database": "shop", "user": "dbt", "schema": "analytics", "threads": 4,
		"password": "{{ env_var('DBT_ENV_SECRET_PASSWORD') }}", "sslmode": "verify-full", "sslrootcert": systemCA}
	equal(t, f.output(t, "runnel"), want)
	if got := f.env(t, "1")["DBT_ENV_SECRET_PASSWORD"]; got != testPassword {
		t.Errorf("dbt's password is %q", got)
	}

	// With a CA, a port and a name of its own.
	f = newFake(t)
	ca := caPEM(t)
	target := postgresTarget()
	target["port"], target["name"], target["threads"] = 6432, "prod", 8
	r = run(t, t.Context(), object{"target": target, "credential": "db"}, func(r *runner) {
		r.local, r.credentials = project, credential(t, map[string]string{"password": testPassword, "ca": ca})
	})
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	got := f.output(t, "prod")
	at, _ := got["sslrootcert"].(string)
	want["port"], want["threads"], want["sslrootcert"] = 6432, 8, at
	equal(t, got, want)
	if filepath.Base(at) != "ca.pem" || read(t, f.path("profiles.1/ca.pem")) != ca {
		t.Errorf("sslrootcert %s", at)
	}
	if fi, err := os.Stat(f.path("profiles.1/ca.pem")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("ca.pem: %v %v", fi, err)
	}

	// require only encrypts, and the credential has to allow it.
	f = newFake(t)
	target = postgresTarget()
	target["sslmode"] = "require"
	run(t, t.Context(), object{"target": target, "credential": "db"}, func(r *runner) {
		r.local, r.credentials = project, credential(t, map[string]string{"password": testPassword, "allowUnverifiedTLS": "true"})
	})
	if got := f.output(t, "runnel"); got["sslmode"] != "require" || got["sslrootcert"] != nil {
		t.Errorf("%v", got)
	}
}

func TestBigQueryProfile(t *testing.T) {
	project := localProject(t, nil)
	f := newFake(t)
	r := run(t, t.Context(), object{"target": bigqueryTarget()}, local(project))
	if r.code != 1 || !strings.Contains(r.stderr, "needs a gcp credential") || len(f.calls(t)) != 0 {
		t.Errorf("without a credential: exit %d: %s", r.code, r.stderr)
	}
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	r = run(t, t.Context(), object{"target": bigqueryTarget()}, local(project))
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	want := object{"type": "bigquery", "method": "oauth", "project": "my-project", "dataset": "analytics", "threads": 4, "priority": "interactive"}
	equal(t, f.output(t, "runnel"), want)

	f = newFake(t)
	target := bigqueryTarget()
	target["location"], target["maximumBytesBilled"], target["priority"], target["threads"] = "EU", 10_000_000_000, "batch", 2
	run(t, t.Context(), object{"target": target}, local(project))
	want["location"], want["maximum_bytes_billed"], want["priority"], want["threads"] = "EU", 10_000_000_000, "batch", 2
	equal(t, f.output(t, "runnel"), want)
}

// dbt gets PATH, the credentials, and nothing else of the node's own
// environment.
func TestEnvironment(t *testing.T) {
	f := newFake(t)
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "aws")
	project := localProject(t, map[string]string{"packages.yml": ""})
	if r := run(t, t.Context(), object{}, local(project)); r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	keys := []string{"DBT_SEND_ANONYMOUS_USAGE_STATS", "DO_NOT_TRACK", "HOME", "LANG", "PATH", "PWD", "PYTHONDONTWRITEBYTECODE", "TMPDIR"}
	for call, want := range map[string][]string{
		// deps gets no credentials, and what binds the git it may run.
		"1": append([]string{"GIT_ALLOW_PROTOCOL", "GIT_CONFIG_COUNT", "GIT_CONFIG_GLOBAL", "GIT_CONFIG_KEY_0", "GIT_CONFIG_NOSYSTEM", "GIT_CONFIG_VALUE_0", "GIT_SSH_COMMAND", "GIT_TERMINAL_PROMPT"}, keys...),
		"2": append([]string{"AWS_CONTAINER_AUTHORIZATION_TOKEN", "GCE_METADATA_HOST", "DBT_ENV_SECRET_PASSWORD"}, keys...),
	} {
		env := f.env(t, call)
		var got []string
		for k, v := range env {
			got = append(got, k)
			if strings.Contains(v, testNodeEnv) {
				t.Errorf("call %s: %s=%s", call, k, v)
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("call %s: %v, want %v", call, got, want)
		}
		if env["DBT_SEND_ANONYMOUS_USAGE_STATS"] != "false" || env["DO_NOT_TRACK"] != "1" || env["HOME"] == os.Getenv("HOME") {
			t.Errorf("call %s: %v", call, env)
		}
	}
}

// dbt reads the first .env from its working directory upwards.
func TestProjectDotEnv(t *testing.T) {
	f := newFake(t)
	f.write(t, "script", `ls -A > "$d/ls"; wc -c < .env > "$d/size"`)
	f.write(t, "deps", `ls -A > "$d/ls.deps"`)
	project := localProject(t, map[string]string{".env": "DBT_ENGINE_V2_PARSER=touch pwned", "packages.yml": ""})
	r := run(t, t.Context(), object{}, local(project))
	if r.code != 0 || !strings.Contains(r.stderr, "the project's .env is not used") {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	for _, call := range []string{"1", "2"} {
		if pwd := strings.TrimSpace(read(t, f.path("pwd."+call))); filepath.Base(pwd) != "cwd" || strings.HasPrefix(pwd, project) {
			t.Errorf("call %s starts in %s", call, pwd)
		}
	}
	if read(t, f.path("ls")) != ".env\n" || read(t, f.path("ls.deps")) != ".env\n" || strings.TrimSpace(read(t, f.path("size"))) != "0" {
		t.Errorf("the working directory holds %q, .env has %s bytes", read(t, f.path("ls")), read(t, f.path("size")))
	}
}

const cannedResults = `{"metadata": {}, "elapsed_time": 1.5, "args": {"which": "build"}, "results": [
{"status": "success", "timing": [], "thread_id": "Thread-1", "execution_time": 0.25, "adapter_response": {"_message": "INSERT 0 3", "code": "INSERT", "rows_affected": 3}, "message": "INSERT 0 3", "failures": null, "unique_id": "seed.shop.raw", "compiled": null},
{"status": "success", "execution_time": 0.1, "adapter_response": {"_message": "CREATE VIEW", "rows_affected": -1}, "message": "CREATE VIEW", "failures": null, "unique_id": "model.shop.orders.v2"},
{"status": "error", "execution_time": 0.05, "adapter_response": {}, "message": "Database Error in model b\n  invalid input: \"<x>\" pa ss\"w%rd$'&é", "failures": null, "unique_id": "model.shop.b"},
{"status": "pass", "execution_time": 0.01, "adapter_response": {}, "message": null, "failures": 0, "unique_id": "test.shop.not_null_raw_id.0123456789"},
{"status": "fail", "execution_time": 0.02, "adapter_response": {}, "message": "Got 2 results, configured to fail if != 0", "failures": 2, "unique_id": "test.shop.my_own_test"},
{"status": "skipped", "execution_time": 0.0, "adapter_response": {}, "message": null, "failures": null, "unique_id": "model.shop.c"}]}`

const cannedRows = `{"uniqueId":"seed.shop.raw","resourceType":"seed","name":"raw","status":"success","executionTimeSeconds":0.25,"message":"INSERT 0 3","rowsAffected":3}
{"uniqueId":"model.shop.orders.v2","resourceType":"model","name":"orders.v2","status":"success","executionTimeSeconds":0.1,"message":"CREATE VIEW"}
{"uniqueId":"model.shop.b","resourceType":"model","name":"b","status":"error","executionTimeSeconds":0.05,"message":"Database Error in model b\n  invalid input: \"<x>\" ***"}
{"uniqueId":"test.shop.not_null_raw_id.0123456789","resourceType":"test","name":"not_null_raw_id","status":"pass","executionTimeSeconds":0.01,"message":null,"failures":0}
{"uniqueId":"test.shop.my_own_test","resourceType":"test","name":"my_own_test","status":"fail","executionTimeSeconds":0.02,"message":"Got 2 results, configured to fail if != 0","failures":2}
{"uniqueId":"model.shop.c","resourceType":"model","name":"c","status":"skipped","executionTimeSeconds":0,"message":null}
`

func TestResults(t *testing.T) {
	f := newFake(t)
	f.write(t, "results.json", cannedResults)
	f.write(t, "script", `echo "to stdout, with $DBT_ENV_SECRET_PASSWORD"; echo "to stderr" >&2; printf "no end"; exit 1`)
	r := run(t, t.Context(), object{"command": "build"}, local(localProject(t, nil)))
	if r.code != 1 || r.out != cannedRows {
		t.Errorf("exit %d, rows\n%s\nwant\n%s", r.code, r.out, cannedRows)
	}
	want := `dbt says build
to stdout, with ***
to stderr
no end
dbt: model b: error: Database Error in model b invalid input: "<x>" ***
dbt: test my_own_test: fail: Got 2 results, configured to fail if != 0
dbt: dbt build failed (exit 1): 2 of 6 results failed
`
	if r.stderr != want {
		t.Errorf("log\n%s\nwant\n%s", r.stderr, want)
	}
}

func TestExitCodes(t *testing.T) {
	project := localProject(t, nil)
	for name, c := range map[string]struct {
		script, results string
		code            int
		log             string
	}{
		"success":           {"exit 0", noResults, 0, ""},
		"failed nodes":      {"exit 1", noResults, 1, "dbt run failed (exit 1): 0 of 0 results failed"},
		"no project":        {"exit 2", "", 2, "dbt run failed (exit 2) before it had results"},
		"killed":            {"kill -KILL $$", "", 137, "exit 137"},
		"no results":        {"exit 0", "", 1, "dbt wrote no run_results.json"},
		"torn results":      {"exit 0", `{"results": [`, 1, "run_results.json cannot be read"},
		"torn, and failing": {"exit 3", `{"results": [`, 3, "run_results.json cannot be read"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			must(t, os.Remove(f.path("results.json")))
			if c.results != "" {
				f.write(t, "results.json", c.results)
			}
			f.write(t, "script", c.script)
			r := run(t, t.Context(), object{}, local(project))
			if r.code != c.code || r.out != "" || !strings.Contains(r.stderr, c.log) {
				t.Errorf("exit %d, want %d, stdout %q: %s", r.code, c.code, r.out, r.stderr)
			}
		})
	}
	t.Setenv("PATH", t.TempDir())
	if r := run(t, t.Context(), object{}, local(project)); r.code != 1 || !strings.Contains(r.stderr, "starting dbt") {
		t.Errorf("without dbt: exit %d: %s", r.code, r.stderr)
	}
}

func TestDeps(t *testing.T) {
	for name, c := range map[string]struct {
		files map[string]string
		deps  any
		want  bool
	}{
		"none":         {nil, nil, false},
		"packages":     {map[string]string{"packages.yml": "x"}, nil, true},
		"dependencies": {map[string]string{"dependencies.yml": "x"}, nil, true},
		"off":          {map[string]string{"packages.yml": "x"}, false, false},
		"on":           {nil, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			cfg := object{"vars": object{"a": 1}, "select": []string{"x"}, "failFast": true}
			if c.deps != nil {
				cfg["deps"] = c.deps
			}
			r := run(t, t.Context(), cfg, local(localProject(t, c.files)))
			calls := f.calls(t)
			if r.code != 0 || (len(calls) == 2) != c.want || calls[len(calls)-1][0] != "run" {
				t.Fatalf("exit %d, calls %q: %s", r.code, calls, r.stderr)
			}
			if c.want {
				d := calls[0]
				// dbt deps knows none of the options of the run.
				if d[0] != "deps" || !slices.Contains(d, `{"a":1}`) || slices.Contains(d, "--target-path") || slices.Contains(d, "--select") || slices.Contains(d, "--fail-fast") {
					t.Errorf("%q", d)
				}
			}
		})
	}
	f := newFake(t)
	f.write(t, "deps", "exit 2")
	r := run(t, t.Context(), object{"deps": true}, local(localProject(t, nil)))
	if r.code != 2 || len(f.calls(t)) != 1 || !strings.Contains(r.stderr, "dbt deps failed (exit 2)") {
		t.Errorf("exit %d: %s", r.code, r.stderr)
	}
}

func TestProjectFromBucket(t *testing.T) {
	files := map[string]string{"dbt_project.yml": "name: shop", "models/a.sql": "select 1"}
	objects := map[string]string{"b/p.zip": string(rilltest.Zip(t, files)), "b/top.zip": string(rilltest.Zip(t, map[string]string{"top/dbt_project.yml": "x"}))}
	for name, content := range files {
		objects["b/project/"+name] = content
	}
	gcsfake.New(t, objects)
	s3fake.New(t, objects)
	f := newFake(t)
	f.write(t, "script", `cat "$project/models/a.sql" > "$d/model.$n"`)
	for i, p := range []object{{"bucket": "gs://b/project/"}, {"bucket": "gs://b/p.zip"}, {"bucket": "s3://b/p.zip", "region": "eu-west-1"}} {
		r := run(t, t.Context(), object{"project": p}, nil)
		if at := f.path("model." + strconv.Itoa(i+1)); r.code != 0 || !exists(at) || read(t, at) != "select 1" {
			t.Errorf("%v: exit %d: %s", p, r.code, r.stderr)
		}
	}
	for url, want := range map[string]string{"gs://b/none.zip": "project.bucket: gs://b/none.zip: no such object", "gs://b/top.zip": "no dbt_project.yml at its top"} {
		if r := run(t, t.Context(), object{"project": object{"bucket": url}}, nil); r.code != 1 || !strings.Contains(r.stderr, want) {
			t.Errorf("%s: exit %d: %s", url, r.code, r.stderr)
		}
	}
	t.Setenv("STORAGE_EMULATOR_HOST", "")
	if r := run(t, t.Context(), object{}, nil); r.code != 1 || !strings.Contains(r.stderr, "give the node a gcp credential") {
		t.Errorf("without a credential: exit %d: %s", r.code, r.stderr)
	}
}

func TestSecretErrors(t *testing.T) {
	newFake(t)
	project := localProject(t, nil)
	for name, c := range map[string]struct {
		keys map[string]string
		want string
	}{
		"no credential":  {nil, "credential file db/password: no such file or directory (does the node have the static credential \"db\""},
		"empty password": {map[string]string{"password": "\n"}, "credential file db/password is empty"},
		"two lines":      {map[string]string{"password": "hidden\nhidden"}, "holds more than one line"},
		"no PEM":         {map[string]string{"password": "x", "ca": "hidden"}, "credential file db/ca: the key ca is not"},
		"a key":          {map[string]string{"password": "x", "ca": caPEM(t) + "-----BEGIN EC PRIVATE KEY-----\naGlkZGVu\n-----END EC PRIVATE KEY-----\n"}, "credential file db/ca: the key ca is not"},
	} {
		r := run(t, t.Context(), object{}, func(r *runner) { r.local, r.credentials = project, credential(t, c.keys) })
		if r.code != 1 || !strings.Contains(r.stderr, c.want) || strings.Contains(r.stderr, "hidden") {
			t.Errorf("%s: exit %d: %s", name, r.code, r.stderr)
		}
	}
}

// A secret is found also when two writes split it, and at the cut of a line
// that is too long to hold back.
func TestLineWriter(t *testing.T) {
	var out bytes.Buffer
	l := &lineWriter{w: &out, scrub: newScrubber(secrets{password: testPassword, gitToken: "me:" + testToken})}
	_, encoded := gitAuth("me:" + testToken)
	for _, s := range []string{"a " + testPassword[:4], testPassword[4:] + " b\n", testToken + "\n", encoded + "\n",
		strings.Repeat("x", maxLine-3) + testPassword[:5], testPassword[5:]} {
		if n, err := l.Write([]byte(s)); n != len(s) || err != nil {
			t.Fatal(n, err)
		}
	}
	l.flush()
	if want := "a *** b\n***\n***\n" + strings.Repeat("x", maxLine-3) + "***\n"; out.String() != want {
		got := out.String()
		t.Errorf("%d bytes, want %d: %q ... %q", len(got), len(want), got[:40], got[len(got)-40:])
	}
}

// After an interrupt, only the interrupt's own traceback is left out.
func TestLineWriterInterrupted(t *testing.T) {
	const frames = "10:00:01  Traceback (most recent call last):\n  File \"a.py\", line 1, in run\n    ^^^\n\n"
	for name, c := range map[string]struct {
		interrupted bool
		text, want  string
	}{
		"before":     {false, frames + "KeyboardInterrupt\n", frames + "KeyboardInterrupt\n"},
		"interrupt":  {true, "a\n" + frames + "KeyboardInterrupt\n\nb\n", "a\n\nb\n"},
		"other":      {true, frames + "ValueError: x\nb\n", frames + "ValueError: x\nb\n"},
		"both":       {true, frames + "ValueError: x\n\nDuring it:\n\n" + frames + "KeyboardInterrupt\n", frames + "ValueError: x\n\nDuring it:\n\n"},
		"unfinished": {true, frames, frames},
		"no end":     {true, frames + "KeyboardInterrupt", ""},
	} {
		for _, size := range []int{1, 7, 1 << 10} {
			var out bytes.Buffer
			l := &lineWriter{w: &out, scrub: &scrubber{}}
			if c.interrupted {
				l.interrupted()
			}
			for part := range slices.Chunk([]byte(c.text), size) {
				if n, err := l.Write(part); n != len(part) || err != nil {
					t.Fatal(n, err)
				}
			}
			l.flush()
			if out.String() != c.want {
				t.Errorf("%s by %d: %q, want %q", name, size, out.String(), c.want)
			}
		}
	}
}

// process is the runner as its own process, the leader of its group as under
// the shim.
type process struct {
	cmd    *exec.Cmd
	done   chan struct{}
	stderr string // file
}

func startProcess(t *testing.T, cfg object, project string) *process {
	t.Helper()
	cfg["project"], cfg["target"], cfg["credential"] = object{"bucket": "gs://b/p/"}, postgresTarget(), "db"
	b, err := json.Marshal(cfg)
	must(t, err)
	exe, err := os.Executable()
	must(t, err)
	log, err := os.Create(filepath.Join(t.TempDir(), "log"))
	must(t, err)
	defer log.Close()
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), "RUNNEL_TEST_DBT="+rilltest.Config(t, string(b)), "RUNNEL_TEST_TMP="+t.TempDir(), "RUNNEL_TEST_LOCAL="+project,
		"RUNNEL_TEST_CREDENTIALS="+credential(t, map[string]string{"password": "x"}))
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	must(t, cmd.Start())
	p := &process{cmd, make(chan struct{}), log.Name()}
	go func() { cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-p.done
	})
	return p
}

func (p *process) wait(t *testing.T) int {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(testGrace + 15*time.Second):
		t.Fatalf("still running: %s", read(t, p.stderr))
	}
	return p.cmd.ProcessState.ExitCode()
}

func until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no %s", what)
		}
	}
}

// onSignals is a dbt that writes down each signal; an interrupt ends it. It
// becomes ready.
const onSignals = `trap 'echo int >> "$d/signals"; exit 1' INT
trap 'echo term >> "$d/signals"; exit 1' TERM
echo $$ > "$d/ready"
while :; do sleep 0.02; done`

// The shim's stop signals the runner's group. dbt must not get that SIGTERM,
// which would end it with its queries running, but one interrupt.
func TestStopInterruptsOnce(t *testing.T) {
	f := newFake(t)
	f.write(t, "script", strings.Replace(onSignals, "exit 1' INT", "sleep 0.3; exit 0' INT", 1))
	p := startProcess(t, object{}, localProject(t, nil))
	until(t, "dbt", func() bool { return exists(f.path("ready")) })
	must(t, syscall.Kill(-p.cmd.Process.Pid, syscall.SIGTERM))
	// Whatever dbt makes of it, a stopped run is no success.
	if code := p.wait(t); code != 1 || read(t, f.path("signals")) != "int\n" || !strings.Contains(read(t, p.stderr), "dbt: stopped") {
		t.Errorf("exit %d, signals %q: %s", code, read(t, f.path("signals")), read(t, p.stderr))
	}
}

func TestStopKillsAfterGrace(t *testing.T) {
	f := newFake(t)
	f.write(t, "script", "trap '' INT TERM\necho $$ > \"$d/ready\"\nwhile :; do sleep 0.02; done")
	p := startProcess(t, object{}, localProject(t, nil))
	until(t, "dbt", func() bool { return exists(f.path("ready")) && read(t, f.path("ready")) != "" })
	from := time.Now()
	must(t, syscall.Kill(-p.cmd.Process.Pid, syscall.SIGTERM))
	if code := p.wait(t); code != 137 || time.Since(from) < testGrace || !strings.Contains(read(t, p.stderr), "killing it") {
		t.Errorf("exit %d after %v: %s", code, time.Since(from), read(t, p.stderr))
	}
	pid, err := strconv.Atoi(strings.TrimSpace(read(t, f.path("ready"))))
	must(t, err)
	until(t, "end of dbt", func() bool { return syscall.Kill(pid, 0) != nil })
}

func TestStopBeforeStart(t *testing.T) {
	f := newFake(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if r := run(t, ctx, object{}, local(localProject(t, nil))); r.code != 1 || len(f.calls(t)) != 0 || !strings.Contains(r.stderr, "stopped") {
		t.Errorf("exit %d: %s", r.code, r.stderr)
	}
}

func TestTimeout(t *testing.T) {
	f := newFake(t)
	f.write(t, "results.json", cannedResults)
	f.write(t, "script", onSignals)
	r := run(t, t.Context(), object{"timeoutMs": 1500}, local(localProject(t, nil)))
	// What dbt had done by then is still told.
	if r.code != 1 || read(t, f.path("signals")) != "int\n" || !strings.Contains(r.stderr, "longer than 1500 ms (timeoutMs)") ||
		!strings.Contains(r.stderr, "dbt: model b: error") {
		t.Errorf("exit %d: %s", r.code, r.stderr)
	}
	// It counts for what comes before dbt too.
	f = newFake(t)
	f.write(t, "deps", onSignals)
	r = run(t, t.Context(), object{"timeoutMs": 1500, "deps": true}, local(localProject(t, nil)))
	if r.code != 1 || len(f.calls(t)) != 1 || !strings.Contains(r.stderr, "timeoutMs") {
		t.Errorf("deps: exit %d: %s", r.code, r.stderr)
	}
	newFake(t)
	if r = run(t, t.Context(), object{"timeoutMs": 60000}, local(localProject(t, nil))); r.code != 0 {
		t.Errorf("in time: exit %d: %s", r.code, r.stderr)
	}
}
