package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/bucket"
	"runnel.stream/runnel/rills/internal/fetch"
)

// agent names the rill in the User-Agent of its requests to a bucket.
const agent = "runnel-dbt"

// pipeWait is how long the output of a program that ended may stay open,
// held by a process it left behind.
const pipeWait = 2 * time.Second

// fetchProject brings the dbt project and returns its folder, and the folder
// of all that was fetched, which holds it. Neither has a link in it: git
// writes none, a bucket's objects are files, and an archive with one is
// refused.
func (n *node) fetchProject(ctx context.Context) (project, top string, err error) {
	p, work := n.cfg.Project, filepath.Join(n.dir, "project")
	top = work
	switch {
	case n.r.local != "":
		work, top = n.r.local, n.r.local
	case p.Git != nil:
		if err := n.fetchGit(ctx, *p.Git, work); err != nil {
			return "", "", fmt.Errorf("project.git: %w", err)
		}
		folder, err := inside(work, p.Git.Subdir)
		if err != nil {
			return "", "", err
		}
		work = folder
	default:
		u, err := bucket.Parse(p.Bucket)
		if err == nil {
			err = fetch.Package(ctx, u, p.Region, agent, n.dir, work)
		}
		if err != nil {
			return "", "", fmt.Errorf("project.bucket: %w", err)
		}
	}
	if !isFile(filepath.Join(work, "dbt_project.yml")) {
		return "", "", errors.New("the project has no dbt_project.yml at its top (for a folder of a git repository set project.git.subdir)")
	}
	return work, top, nil
}

func isFile(name string) bool {
	fi, err := os.Stat(name)
	return err == nil && fi.Mode().IsRegular()
}

var commitRE = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)

// fetchGit makes dir a checkout of the repository at its ref, with no more
// history than needed. The URL is not in the errors: git's own words, which
// name it, are.
func (n *node) fetchGit(ctx context.Context, g gitRepo, dir string) error {
	if err := n.git(ctx, nil, "init", "--quiet", "--", dir); err != nil {
		return err
	}
	auth, err := gitAuthEnv(g.URL, n.secrets.gitToken)
	if err != nil {
		return err
	}
	at := "FETCH_HEAD"
	err = n.git(ctx, auth, "-C", dir, "fetch", "--quiet", "--no-tags", "--depth", "1", "--", g.URL, g.Ref)
	if err != nil && ctx.Err() == nil && commitRE.MatchString(g.Ref) {
		// A short commit, or a server that gives no single commits: take all
		// branches and tags.
		at = g.Ref
		err = n.git(ctx, auth, "-C", dir, "fetch", "--quiet", "--", g.URL, "+refs/heads/*:refs/remotes/origin/*", "+refs/tags/*:refs/tags/*")
	}
	if err != nil {
		if host := n.redirect(ctx, g.URL); host != "" {
			return fmt.Errorf("the repository's URL redirects to %s: give the URL it leads to (on GitLab it ends in .git), as the token is not sent on by a redirect", host)
		}
		if n.secrets.gitToken == "" {
			err = fmt.Errorf("%w (a private repository needs the key gitToken in the static credential that credential names)", err)
		}
		return err
	}
	// A link becomes a small file that holds its target: none leads to other
	// files of the pod.
	return n.git(ctx, nil, "-C", dir, "-c", "core.symlinks=false", "checkout", "--quiet", "--detach", at, "--")
}

// redirect asks, after a fetch with a token failed, whether the repository's
// URL redirects, and returns the host it leads to; "" when it does not, or no
// answer tells. The question goes to the repository's own host only.
func (n *node) redirect(ctx context.Context, repo string) string {
	if n.secrets.gitToken == "" || ctx.Err() != nil {
		return ""
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(repo, "/")+"/info/refs?service=git-upload-pack", nil)
	if err != nil {
		return ""
	}
	_, encoded := gitAuth(n.secrets.gitToken)
	req.Header.Set("Authorization", "Basic "+encoded)
	req.Header.Set("User-Agent", "git/"+agent) // some servers answer git alone
	client := http.Client{Transport: n.r.http, Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return ""
	}
	resp.Body.Close()
	to, err := resp.Location()
	if err != nil || resp.StatusCode/100 != 3 {
		return ""
	}
	return to.Host
}

// gitAuthEnv gives the token to one git command, for the repository's host
// only, in the environment: it is in no argument, URL or file. git would keep
// sending the header after a redirect to another host, so it follows none.
func gitAuthEnv(repo, token string) ([]string, error) {
	if token == "" {
		return nil, nil
	}
	u, err := url.Parse(repo)
	if err != nil {
		return nil, errors.New("the URL cannot be read")
	}
	header, _ := gitAuth(token)
	return gitSettings("http.https://"+u.Host+"/.extraHeader", header, "http.followRedirects", "false"), nil
}

// gitSettings gives git these settings, each a key and its value, in the
// environment. git reads one such list: an environment takes one call's.
func gitSettings(pairs ...string) []string {
	env := []string{fmt.Sprintf("GIT_CONFIG_COUNT=%d", len(pairs)/2)}
	for i := 0; i+1 < len(pairs); i += 2 {
		env = append(env, fmt.Sprintf("GIT_CONFIG_KEY_%d=%s", i/2, pairs[i]), fmt.Sprintf("GIT_CONFIG_VALUE_%d=%s", i/2, pairs[i+1]))
	}
	return env
}

// gitEnv keeps any git from the settings of the machine, from prompts, and
// from every protocol but https.
var gitEnv = []string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0",
	"GIT_ALLOW_PROTOCOL=https", "GIT_SSH_COMMAND=false"}

// git runs git without the settings of the machine and without a prompt.
func (n *node) git(ctx context.Context, env []string, args ...string) error {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.WaitDelay = pipeWait
	cmd.Dir = n.dir
	cmd.Env = slices.Concat(n.baseEnv(), gitEnv, n.r.gitEnv, env)
	var said bytes.Buffer
	cmd.Stdout, cmd.Stderr = &said, &said
	err := cmd.Run()
	if err == nil {
		return nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		err = fmt.Errorf("exit %d", exitCode(exit.ProcessState))
	}
	verb := args[0]
	for verb == "-C" || verb == "-c" {
		args = args[2:]
		verb = args[0]
	}
	return fmt.Errorf("git %s failed (%w): %s", verb, err, oneLine(said.String()))
}

// inside is the folder sub of top, whatever links lead to it. It must be one
// that top holds.
func inside(top, sub string) (string, error) {
	bad := errors.New("project.git.subdir is not a folder of the repository")
	top, err := filepath.EvalSymlinks(top)
	if err != nil {
		return "", err
	}
	at, err := filepath.EvalSymlinks(filepath.Join(top, sub))
	if err != nil {
		return "", bad
	}
	rel, err := filepath.Rel(top, at)
	if fi, serr := os.Stat(at); err != nil || serr != nil || !filepath.IsLocal(rel) || !fi.IsDir() {
		return "", bad
	}
	return at, nil
}
