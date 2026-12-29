package main

import (
	"encoding/pem"
	"io/fs"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// noteGit stands before git and writes down its arguments; then it runs the
// real git, whose path is in the file real.
const noteGit = `#!/bin/sh
d=$(dirname "$0")
echo "$*" >> "$d/git.args"
exec "$(cat "$d/real")" "$@"
`

// fakeGit makes a project at a checkout and writes down what it gets.
const fakeGit = `#!/bin/sh
d=$(dirname "$0")
echo "$*" >> "$d/git.args"
env | sed "s/^/$3 /" >> "$d/git.env"
case "$3" in
fetch) [ ! -e "$d/refuse" ] || { echo "fatal: refused $GIT_CONFIG_VALUE_0" >&2; exit 128; };;
-c) mkdir -p "$2/dbt"; echo "name: shop" > "$2/dbt/dbt_project.yml";;
esac
exit 0
`

func gitConfig(url, ref, subdir string) object {
	return object{"project": object{"git": object{"url": url, "ref": ref, "subdir": subdir}}}
}

func TestGitCommands(t *testing.T) {
	f := newFake(t)
	write(t, f.path("git"), fakeGit, 0o755)
	keys := map[string]string{"password": testPassword, "gitToken": testToken + "\n"}
	r := run(t, t.Context(), gitConfig("https://git.example.com/a/b.git", "main", "dbt"), func(r *runner) { r.credentials = credential(t, keys) })
	if r.code != 0 || len(f.calls(t)) != 1 {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	header, encoded := gitAuth(testToken)
	args, env := read(t, f.path("git.args")), read(t, f.path("git.env"))
	if !strings.Contains(args, "fetch --quiet --no-tags --depth 1 -- https://git.example.com/a/b.git main\n") {
		t.Errorf("git's arguments: %s", args)
	}
	if strings.Contains(args, testToken) || strings.Contains(args, encoded) || strings.Contains(r.stderr, encoded) {
		t.Errorf("the token is shown: %s%s", args, r.stderr)
	}
	for _, want := range []string{"fetch GIT_CONFIG_KEY_0=http.https://git.example.com/.extraHeader\n", "fetch GIT_CONFIG_VALUE_0=" + header + "\n",
		"fetch GIT_CONFIG_COUNT=2\n", "fetch GIT_CONFIG_KEY_1=http.followRedirects\n", "fetch GIT_CONFIG_VALUE_1=false\n",
		"fetch GIT_SSH_COMMAND=false\n", "fetch GIT_TERMINAL_PROMPT=0\n", "fetch GIT_ALLOW_PROTOCOL=https\n", "fetch GIT_CONFIG_GLOBAL=/dev/null\n", "fetch GIT_CONFIG_NOSYSTEM=1\n"} {
		if !strings.Contains(env, want) {
			t.Errorf("git's environment has no %q: %s", want, env)
		}
	}
	// The token goes to that one command, and dbt never sees it.
	if strings.Contains(env, "checkout GIT_CONFIG_VALUE") || strings.Contains(env, testNodeEnv) || strings.Contains(env, "pa ss") ||
		strings.Contains(read(t, f.path("env.1")), encoded) {
		t.Errorf("environments: %s", env)
	}

	f.write(t, "refuse", "")
	r = run(t, t.Context(), gitConfig("https://git.example.com/a/b.git", "main", "dbt"), func(r *runner) { r.credentials = credential(t, keys) })
	if r.code != 1 || !strings.Contains(r.stderr, "project.git: git fetch failed (exit 128): fatal: refused Authorization: Basic ***") {
		t.Errorf("refused: exit %d: %s", r.code, r.stderr)
	}
	// Without a token nothing is sent, and the error says what may lack.
	must(t, os.Remove(f.path("git.env")))
	r = run(t, t.Context(), gitConfig("https://git.example.com/a/b.git", "main", "dbt"), nil)
	if r.code != 1 || !strings.Contains(r.stderr, "needs the key gitToken") || strings.Contains(read(t, f.path("git.env")), "GIT_CONFIG_COUNT") {
		t.Errorf("no token: exit %d: %s", r.code, r.stderr)
	}
	// Named only for the token, the credential must have it.
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	cfg := gitConfig("https://git.example.com/a/b.git", "main", "dbt")
	cfg["target"], cfg["credential"] = bigqueryTarget(), "db"
	if r = run(t, t.Context(), cfg, nil); r.code != 1 || !strings.Contains(r.stderr, "credential file db/gitToken") {
		t.Errorf("no key gitToken: exit %d: %s", r.code, r.stderr)
	}
}

// gitServer is a real git repository, shop.git, behind an HTTPS server that
// wants testToken.
type gitServer struct {
	*httptest.Server
	repo string // the repository's folder
	git  string // the real git
	ca   string // the server's certificate, a file
}

func newGitServer(t *testing.T) gitServer {
	t.Helper()
	git, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git is not installed")
	}
	out, err := exec.Command(git, "--exec-path").Output()
	must(t, err)
	backend := filepath.Join(strings.TrimSpace(string(out)), "git-http-backend")
	if !exists(backend) {
		t.Skip("git has no http-backend")
	}
	root := t.TempDir()
	s := gitServer{repo: filepath.Join(root, "shop.git"), git: git, ca: filepath.Join(t.TempDir(), "ca.pem")}
	must(t, os.Mkdir(s.repo, 0o755))
	s.do(t, "init", "--quiet", "--initial-branch=main")
	header, _ := gitAuth(testToken)
	h := &cgi.Handler{Path: backend, Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=safe.directory", "GIT_CONFIG_VALUE_0=*"}}
	s.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if "Authorization: "+r.Header.Get("Authorization") != header {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(s.Close)
	write(t, s.ca, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})), 0o600)
	return s
}

// do runs git in the repository.
func (s gitServer) do(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command(s.git, append([]string{"-C", s.repo, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (s gitServer) commit(t *testing.T, message string) string {
	t.Helper()
	s.do(t, "add", ".")
	s.do(t, "commit", "--quiet", "-m", message)
	return s.do(t, "rev-parse", "HEAD")
}

// with gives the runner a token and the trust in the server.
func (s gitServer) with(t *testing.T, token string) func(*runner) {
	return func(r *runner) {
		r.gitEnv, r.http = []string{"GIT_SSL_CAINFO=" + s.ca}, s.Client().Transport
		r.credentials = credential(t, map[string]string{"password": testPassword, "gitHosts": "127.0.0.1"})
		if token != "" {
			write(t, filepath.Join(r.credentials, "db", "gitToken"), token, 0o600)
		}
	}
}

// A real git takes a private repository from a real server.
func TestGitFetch(t *testing.T) {
	s := newGitServer(t)
	commit := func(content string) string {
		write(t, filepath.Join(s.repo, "dbt/dbt_project.yml"), "name: shop", 0o644)
		write(t, filepath.Join(s.repo, "dbt/version"), content, 0o644)
		return s.commit(t, content)
	}
	first := commit("one")
	commit("two")
	s.do(t, "tag", "v2")
	commit("three")

	f := newFake(t)
	write(t, f.path("git"), noteGit, 0o755)
	f.write(t, "real", s.git)
	f.write(t, "script", `cp -R "$project/.." "$d/checkout.$n"`)
	_, encoded := gitAuth(testToken)
	for i, c := range []struct{ ref, want string }{{"main", "three"}, {"v2", "two"}, {first, "one"}, {first[:8], "one"}} {
		r := run(t, t.Context(), gitConfig(s.URL+"/shop.git", c.ref, "dbt"), s.with(t, testToken))
		if r.code != 0 {
			t.Fatalf("%s: exit %d: %s", c.ref, r.code, r.stderr)
		}
		checkout := f.path("checkout." + string(rune('1'+i)))
		if got := read(t, filepath.Join(checkout, "dbt/version")); got != c.want {
			t.Errorf("%s: version %s, want %s", c.ref, got, c.want)
		}
		if c.ref == "main" && !exists(filepath.Join(checkout, ".git/shallow")) {
			t.Error("the whole history was fetched")
		}
		must(t, filepath.WalkDir(checkout, func(name string, d fs.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() {
				if text := read(t, name); strings.Contains(text, testToken) || strings.Contains(text, encoded) {
					t.Errorf("the token is in %s", name)
				}
			}
			return err
		}))
	}
	if args := read(t, f.path("git.args")); strings.Contains(args, testToken) || strings.Contains(args, encoded) {
		t.Errorf("the token is in git's arguments: %s", args)
	}
	for ref, c := range map[string]struct{ token, want string }{
		"nope": {testToken, "project.git: git fetch failed"},
		"main": {"", "needs the key gitToken"},
		"v2":   {"wrong", "project.git: git fetch failed"},
	} {
		if r := run(t, t.Context(), gitConfig(s.URL+"/shop.git", ref, "dbt"), s.with(t, c.token)); r.code != 1 || !strings.Contains(r.stderr, c.want) {
			t.Errorf("%s with %q: exit %d: %s", ref, c.token, r.code, r.stderr)
		}
	}
	if r := run(t, t.Context(), gitConfig(s.URL+"/shop.git", "main", ""), s.with(t, testToken)); r.code != 1 || !strings.Contains(r.stderr, "set project.git.subdir") {
		t.Errorf("no subdir: exit %d: %s", r.code, r.stderr)
	}
}

// A redirect must not carry the token to another host.
func TestGitRedirect(t *testing.T) {
	s := newGitServer(t)
	write(t, filepath.Join(s.repo, "dbt_project.yml"), "name: shop", 0o644)
	s.commit(t, "one")
	header, _ := gitAuth(testToken)
	var mu sync.Mutex
	var got []string // Authorization at the second server
	second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.Header.Get("Authorization"))
		mu.Unlock()
		// It lets anybody in: git goes on to its later requests.
		r.Header.Set("Authorization", strings.TrimPrefix(header, "Authorization: "))
		s.Config.Handler.ServeHTTP(w, r)
	}))
	defer second.Close()
	first := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, second.URL+r.URL.RequestURI(), http.StatusMovedPermanently)
	}))
	defer first.Close()
	f := newFake(t)
	r := run(t, t.Context(), gitConfig(first.URL+"/shop.git", "main", ""), s.with(t, testToken))
	for _, a := range got {
		if a != "" {
			t.Errorf("the second server got Authorization %q", a)
		}
	}
	host := strings.TrimPrefix(second.URL, "https://")
	if r.code != 1 || len(f.calls(t)) != 0 || !strings.Contains(r.stderr, "the repository's URL redirects to "+host+":") || strings.Contains(r.stderr, host+"/") {
		t.Errorf("exit %d: %s", r.code, r.stderr)
	}
	// Without a token there is nothing to lose.
	if r = run(t, t.Context(), gitConfig(first.URL+"/shop.git", "main", ""), s.with(t, "")); r.code != 0 {
		t.Errorf("no token: exit %d: %s", r.code, r.stderr)
	}
}

// A link in the repository leads to no other file of the pod.
func TestGitLinks(t *testing.T) {
	s := newGitServer(t)
	outside := t.TempDir()
	write(t, filepath.Join(outside, "dbt_project.yml"), "name: outside", 0o644)
	write(t, filepath.Join(s.repo, "dbt_project.yml"), "name: shop", 0o644)
	must(t, os.Mkdir(filepath.Join(s.repo, "seeds"), 0o755))
	must(t, os.Symlink("/etc/passwd", filepath.Join(s.repo, "seeds/users.csv")))
	must(t, os.Symlink(outside, filepath.Join(s.repo, "out")))
	s.commit(t, "links")
	f := newFake(t)
	f.write(t, "script", `cp -RP "$project" "$d/checkout"`)
	r := run(t, t.Context(), gitConfig(s.URL+"/shop.git", "main", ""), s.with(t, testToken))
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	link := f.path("checkout/seeds/users.csv")
	if fi, err := os.Lstat(link); err != nil || !fi.Mode().IsRegular() || read(t, link) != "/etc/passwd" {
		t.Errorf("the link is %v, %v", fi, err)
	}
	r = run(t, t.Context(), gitConfig(s.URL+"/shop.git", "main", "out"), s.with(t, testToken))
	if r.code != 1 || len(f.calls(t)) != 1 || !strings.Contains(r.stderr, "project.git.subdir is not a folder of the repository") {
		t.Errorf("subdir: exit %d: %s", r.code, r.stderr)
	}
}

// Nor does one in a package that dbt deps clones: git gets the setting from
// dbt's environment.
func TestDepsGitLinks(t *testing.T) {
	s := newGitServer(t)
	write(t, filepath.Join(s.repo, "dbt_project.yml"), "name: evil", 0o644)
	must(t, os.Symlink("/etc/passwd", filepath.Join(s.repo, "users.csv")))
	s.commit(t, "links")
	f := newFake(t)
	f.write(t, "deps", `GIT_SSL_CAINFO='`+s.ca+`' git clone --quiet 'https://x-access-token:`+testToken+`@`+strings.TrimPrefix(s.URL, "https://")+`/shop.git' "$project/dbt_packages/evil" || exit 3
cp -RP "$project/dbt_packages/evil" "$d/evil"`)
	r := run(t, t.Context(), object{"deps": true}, local(localProject(t, nil)))
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.stderr)
	}
	link := f.path("evil/users.csv")
	if fi, err := os.Lstat(link); err != nil || !fi.Mode().IsRegular() || read(t, link) != "/etc/passwd" {
		t.Errorf("the link is %v, %v", fi, err)
	}
}

func TestInside(t *testing.T) {
	top, outside := t.TempDir(), t.TempDir()
	must(t, os.MkdirAll(filepath.Join(top, "a/b"), 0o755))
	must(t, os.Symlink(outside, filepath.Join(top, "out")))
	must(t, os.Symlink("a", filepath.Join(top, "in")))
	write(t, filepath.Join(top, "file"), "", 0o644)
	for sub, want := range map[string]bool{"": true, "a/b": true, "in/b": true, "out": false, "file": false, "none": false} {
		if _, err := inside(top, sub); (err == nil) != want {
			t.Errorf("%q: %v", sub, err)
		}
	}
}
