package main

import (
	"strings"
	"testing"
)

// The password goes only to a server the credential names, over a connection
// it allows; before that dbt is not started.
func TestPasswordNeedsHosts(t *testing.T) {
	project := localProject(t, nil)
	for name, c := range map[string]struct {
		keys   map[string]string
		target object
		want   string // "" when the node runs
	}{
		"named":             {map[string]string{}, nil, ""},
		"named with port":   {map[string]string{"hosts": "other.example.com, DB.example.com.:5432\n"}, nil, ""},
		"any":               {map[string]string{"hosts": "*"}, nil, ""},
		"empty":             {map[string]string{"hosts": ""}, nil, "credential file db/hosts is empty"},
		"not a list":        {map[string]string{"hosts": "https://db.example.com"}, nil, "credential file db/hosts is not a list of host or host:port"},
		"another server":    {map[string]string{"hosts": "other.example.com"}, nil, "the server db.example.com:5432 is not one of those the credential db is for"},
		"another port":      {map[string]string{"hosts": "db.example.com:6432"}, nil, "the server db.example.com:5432 is not one of those the credential db is for"},
		"disable":           {map[string]string{}, object{"sslmode": "disable"}, "target.sslmode disable sends the password over a connection anyone"},
		"disable, allowed":  {map[string]string{"allowPlaintext": "true\n"}, object{"sslmode": "disable"}, ""},
		"disable, not true": {map[string]string{"allowPlaintext": "yes"}, object{"sslmode": "disable"}, "target.sslmode disable"},
		"require":           {map[string]string{}, object{"sslmode": "require"}, "target.sslmode require does not check who the server is, so whoever"},
		"require, allowed":  {map[string]string{"allowUnverifiedTLS": "true"}, object{"sslmode": "require"}, ""},
		"require, with ca":  {map[string]string{"allowUnverifiedTLS": "true", "ca": caPEM(t)}, object{"sslmode": "require"}, "has the key ca to check it with"},
	} {
		f := newFake(t)
		c.keys["password"] = testPassword
		target := postgresTarget()
		for k, v := range c.target {
			target[k] = v
		}
		r := run(t, t.Context(), object{"target": target, "credential": "db"}, func(r *runner) { r.local, r.credentials = project, credential(t, c.keys) })
		switch {
		case c.want == "" && (r.code != 0 || len(f.calls(t)) != 1):
			t.Errorf("%s: exit %d: %s", name, r.code, r.stderr)
		case c.want != "" && (r.code != 1 || len(f.calls(t)) != 0 || !strings.Contains(r.stderr, c.want)):
			t.Errorf("%s: exit %d, %d dbt calls: %s", name, r.code, len(f.calls(t)), r.stderr)
		}
		if got := strings.Contains(r.stderr, "WARNING: the key hosts of the credential db has *"); got != (name == "any") {
			t.Errorf("%s: warning %v: %s", name, got, r.stderr)
		}
	}
}

func TestCredentialWithoutHosts(t *testing.T) {
	f := newFake(t)
	dir := t.TempDir()
	write(t, dir+"/db/password", testPassword, 0o600)
	r := run(t, t.Context(), object{}, func(r *runner) { r.local, r.credentials = localProject(t, nil), dir })
	if r.code != 1 || len(f.calls(t)) != 0 || !strings.Contains(r.stderr, "the credential db has a password and no key hosts, so nothing was sent") ||
		!strings.Contains(r.stderr, "db.example.com:5432") {
		t.Errorf("exit %d: %s", r.code, r.stderr)
	}
}

// The git token goes only to a server of the key gitHosts: git is not run
// for another.
func TestGitTokenNeedsGitHosts(t *testing.T) {
	for name, c := range map[string]struct {
		url      string
		gitHosts string // "-": no key
		want     string
	}{
		"named":          {"https://git.example.com/a/b.git", "github.com,git.example.com", ""},
		"named port":     {"https://git.example.com:8443/a/b.git", "git.example.com:8443", ""},
		"any":            {"https://git.example.com/a/b.git", "*", ""},
		"no key":         {"https://git.example.com/a/b.git", "-", "the credential db has a gitToken and no key gitHosts, so nothing was sent"},
		"another server": {"https://evil.example.net/a/b.git", "git.example.com", "evil.example.net, is not one of those the token of the credential db is for"},
		"another port":   {"https://git.example.com:8443/a/b.git", "git.example.com:443", "git.example.com:8443, is not one of those"},
		"the database's": {"https://db.example.com/a/b.git", "git.example.com", "db.example.com, is not one of those"},
	} {
		f := newFake(t)
		write(t, f.path("git"), fakeGit, 0o755)
		dir := t.TempDir()
		for k, v := range map[string]string{"password": testPassword, "hosts": "db.example.com", "gitToken": testToken, "gitHosts": c.gitHosts} {
			if v != "-" {
				write(t, dir+"/db/"+k, v, 0o600)
			}
		}
		r := run(t, t.Context(), gitConfig(c.url, "main", "dbt"), func(r *runner) { r.credentials = dir })
		ran := exists(f.path("git.args"))
		switch {
		case c.want == "" && (r.code != 0 || !ran):
			t.Errorf("%s: exit %d: %s", name, r.code, r.stderr)
		case c.want != "" && (r.code != 1 || ran || !strings.Contains(r.stderr, c.want)):
			t.Errorf("%s: exit %d, git ran %v: %s", name, r.code, ran, r.stderr)
		}
	}
}

// A public repository has no token to keep: the key gitHosts is not asked
// for.
func TestNoTokenNeedsNoGitHosts(t *testing.T) {
	f := newFake(t)
	write(t, f.path("git"), fakeGit, 0o755)
	dir := t.TempDir()
	write(t, dir+"/db/password", testPassword, 0o600)
	write(t, dir+"/db/hosts", "db.example.com", 0o600)
	if r := run(t, t.Context(), gitConfig("https://anywhere.example.net/a/b.git", "main", "dbt"), func(r *runner) { r.credentials = dir }); r.code != 0 {
		t.Errorf("exit %d: %s", r.code, r.stderr)
	}
}
