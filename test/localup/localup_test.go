//go:build localup

// Package localup is the end-to-end test of `runnel up`, `runnel down` and
// `runnel status`. It makes the local cluster runnel-local in this machine's
// Docker, with the published images of tag RUNNEL_LOCALUP_TAG, and deletes
// it. It refuses to start when a container of the cluster's name exists, and
// reaches the cluster only through the kubeconfig of runnel up, which the
// guard checks; it reads no kubeconfig of the user's.
//
//	RUNNEL_LOCALUP_TAG=0.1.0 go test -tags localup ./test/localup/ -count=1 -v -timeout 45m
package localup

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/democli"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/internal/localcli"
	pl "runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/recipecli"
)

const (
	tagEnv = "RUNNEL_LOCALUP_TAG"

	project     = "localup"
	environment = "dev"
	pipeline    = "random-devnull"
	envPath     = "/api/envs/" + project + "/" + environment

	// testLimit bounds the test; goTimeout is what go test must allow, so
	// that the cluster is deleted before go test ends the process.
	testLimit = 40 * time.Minute
	goTimeout = 45 * time.Minute
	// upWait is up's --wait: the node pulls every image in it.
	upWait = "10m"

	consoleWait = 2 * time.Minute
	envWait     = 3 * time.Minute
	applyWait   = 2 * time.Minute
	runWait     = 5 * time.Minute // with the pull of two small images
	historyWait = 3 * time.Minute // the query sidecar mirrors every few seconds
	pollEvery   = 2 * time.Second
)

// TestUpDownUp: up makes a Runnel in which a run of random → devnull,
// started through the console's API, succeeds; after down and up the run is
// still in the history; down --delete-data leaves no node container.
func TestUpDownUp(t *testing.T) {
	tag := os.Getenv(tagEnv)
	if tag == "" {
		t.Fatalf("set %s to the tag of published images, for example 0.1.0", tagEnv)
	}
	if d, ok := t.Deadline(); ok && time.Until(d) < goTimeout-time.Minute {
		t.Fatalf("run with -timeout %v: go test's own limit would leave the cluster behind", goTimeout)
	}
	// Ctrl-C ends the test in order too, with its cleanup.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// After the cleanup below: until then a second Ctrl-C does not end the
	// process and leave the cluster.
	t.Cleanup(stop)
	ctx, cancel := context.WithTimeout(ctx, testLimit)
	defer cancel()

	if nodeExists(ctx, t) {
		t.Fatalf("a container %s exists already; this test makes and deletes that cluster and does not touch one it did not make", local.NodeContainer)
	}
	t.Cleanup(func() {
		// Not ctx, which may have ended.
		if code := runnel(context.Background(), t, "down", "--delete-data"); code != 0 {
			t.Errorf("runnel down --delete-data: exit %d; the local cluster may be left: run it by hand", code)
		}
	})

	up := []string{"up", "--tag", tag, "--no-console", "--no-sample", "--wait", upWait}
	require.Zero(t, runnel(ctx, t, up...), "the first runnel up")
	require.Zero(t, runnel(ctx, t, "status"))

	c, closeConsole := openConsole(ctx, t)
	run := succeededRun(ctx, t, c)
	before := historyOf(ctx, t, c, run)
	closeConsole()

	require.Zero(t, runnel(ctx, t, "down"))
	state, err := local.CLI().Run(ctx, "inspect", "--format", "{{.State.Running}}", local.NodeContainer)
	require.NoError(t, err, "the node container after runnel down")
	require.Equal(t, "false", strings.TrimSpace(state), "the node container runs after runnel down")

	require.Zero(t, runnel(ctx, t, up...), "runnel up after runnel down")
	c, closeConsole = openConsole(ctx, t)
	// SQL answers from the bucket alone, not from the Run object, and the
	// query sidecar empties its mirror when it starts: so this row was read
	// from MinIO after the restart.
	require.Equal(t, before, historyOf(ctx, t, c, run), "the UID of run %s after the restart", run)
	closeConsole()

	require.Zero(t, runnel(ctx, t, "down", "--delete-data"))
	require.False(t, nodeExists(ctx, t), "container %s after runnel down --delete-data", local.NodeContainer)
}

// runnel runs the command as the binary would and returns its exit code; its
// output goes to the test's log.
func runnel(ctx context.Context, t *testing.T, args ...string) int {
	t.Helper()
	var out bytes.Buffer
	code := localcli.Main(ctx, args, &out, &out)
	t.Logf("$ runnel %s (exit %d)\n%s", strings.Join(args, " "), code, out.String())
	return code
}

// nodeExists reports whether Docker has a container, running or not, with
// the name of the local cluster's node.
func nodeExists(ctx context.Context, t *testing.T) bool {
	t.Helper()
	out, err := local.CLI().Run(ctx, "ps", "--all", "--format", "{{.Names}}")
	require.NoError(t, err, "docker ps")
	return slices.Contains(strings.Fields(out), local.NodeContainer)
}

// succeededRun makes a project with the pipeline random → devnull, runs it
// and waits until the run has succeeded. It returns the run's name.
func succeededRun(ctx context.Context, t *testing.T, c *client) string {
	t.Helper()
	// up installs both rills.
	var rills []struct {
		Name     string   `json:"name"`
		Versions []string `json:"versions"` // the newest last
	}
	c.want(ctx, http.StatusOK, http.MethodGet, "/api/rills", nil, &rills)
	refs := map[string]string{}
	for _, r := range rills {
		if n := len(r.Versions); n > 0 {
			refs[r.Name] = r.Name + "@" + r.Versions[n-1]
		}
	}
	require.NotEmpty(t, refs["random"], "the rill random is not installed; see the output of runnel up")
	require.NotEmpty(t, refs["devnull"], "the rill devnull is not installed; see the output of runnel up")

	c.want(ctx, http.StatusCreated, http.MethodPost, "/api/projects", map[string]any{
		"name":         project,
		"environments": []map[string]string{{"name": environment}},
	}, nil)
	waitFor(ctx, t, envWait, "the environment to be Ready", func() (bool, string) {
		code, body := c.call(ctx, http.MethodGet, envPath, nil)
		var env struct {
			Phase string `json:"phase"`
		}
		return code == http.StatusOK && json.Unmarshal(body, &env) == nil && env.Phase == "Ready", answer(code, body)
	})

	spec := map[string]any{
		"apiVersion": "runnel.stream/v1alpha1",
		"kind":       "Pipeline",
		"metadata":   map[string]any{"name": pipeline},
		"spec": map[string]any{
			"nodes": []map[string]any{
				{"id": "gen", "rill": refs["random"], "config": map[string]any{"mode": "lines", "count": 1000}},
				{"id": "sink", "rill": refs["devnull"]},
			},
			"edges": []map[string]any{{"from": "gen", "port": pl.DefaultPort, "to": "sink"}},
		},
	}
	waitFor(ctx, t, applyWait, "the pipeline to be applied and valid", func() (bool, string) {
		code, body := c.call(ctx, http.MethodPut, envPath+"/bundle/pipeline/"+pipeline+"?wait=20", spec)
		var res struct {
			Applied bool  `json:"applied"`
			Valid   *bool `json:"valid"`
		}
		ok := code == http.StatusOK && json.Unmarshal(body, &res) == nil && res.Applied && res.Valid != nil && *res.Valid
		return ok, answer(code, body)
	})

	var started struct {
		Name string `json:"name"`
	}
	c.want(ctx, http.StatusCreated, http.MethodPost, envPath+"/runs", map[string]string{"pipeline": pipeline}, &started)
	require.NotEmpty(t, started.Name)
	waitFor(ctx, t, runWait, "run "+started.Name+" to succeed", func() (bool, string) {
		code, body := c.call(ctx, http.MethodGet, envPath+"/runs/"+started.Name, nil)
		var r struct {
			Phase   string `json:"phase"`
			Message string `json:"message"`
		}
		if code != http.StatusOK || json.Unmarshal(body, &r) != nil {
			return false, answer(code, body)
		}
		if r.Phase == "failed" || r.Phase == "cancelled" {
			t.Fatalf("run %s: %s: %s", started.Name, r.Phase, r.Message)
		}
		return r.Phase == "succeeded", r.Phase + " " + r.Message
	})
	return started.Name
}

// historyOf waits until the run history has the final record of a succeeded
// run named run, and returns the run's UID.
func historyOf(ctx context.Context, t *testing.T, c *client, run string) string {
	t.Helper()
	sql := fmt.Sprintf(`SELECT uid FROM runs WHERE project = '%s' AND environment = '%s' AND name = '%s' AND phase = 'succeeded' AND "final"`,
		project, environment, run)
	var uid string
	waitFor(ctx, t, historyWait, "run "+run+" in the history", func() (bool, string) {
		code, body := c.call(ctx, http.MethodPost, "/api/history/query", map[string]string{"sql": sql})
		var res struct {
			Rows [][]string `json:"rows"`
		}
		if code != http.StatusOK || json.Unmarshal(body, &res) != nil || len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
			return false, answer(code, body)
		}
		uid = res.Rows[0][0]
		return uid != "", answer(code, body)
	})
	return uid
}

// waitFor polls ok until it reports true; what it says otherwise is in the
// failure.
func waitFor(ctx context.Context, t *testing.T, limit time.Duration, what string, ok func() (bool, string)) {
	t.Helper()
	end := time.Now().Add(limit)
	for {
		done, last := ok()
		if done {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("waiting for %s: %v; last: %s", what, ctx.Err(), last)
		}
		if time.Now().After(end) {
			t.Fatalf("waited %v for %s; last: %s", limit, what, last)
		}
		select {
		case <-ctx.Done():
		case <-time.After(pollEvery):
		}
	}
}

func answer(code int, body []byte) string { return fmt.Sprintf("%d %s", code, body) }

// client talks to the local server of `runnel console` as a browser does:
// with the session cookie and the headers of a page of the same origin.
type client struct {
	t      *testing.T
	origin string
	hc     *http.Client
}

// call sends one request. An error of the connection is code 0 with the
// error as the body.
func (c *client) call(ctx context.Context, method, path string, body any) (int, []byte) {
	c.t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(c.t, err)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.origin+path, rd)
	require.NoError(c.t, err)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	if method != http.MethodGet {
		req.Header.Set("Origin", c.origin)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, []byte(err.Error())
	}
	return resp.StatusCode, b
}

// want is call that needs the status code and decodes the answer into v,
// unless v is nil.
func (c *client) want(ctx context.Context, code int, method, path string, body, v any) {
	c.t.Helper()
	got, b := c.call(ctx, method, path, body)
	require.Equal(c.t, code, got, "%s %s: %s", method, path, b)
	if v != nil {
		require.NoError(c.t, json.Unmarshal(b, v), "%s %s: %s", method, path, b)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

var linkRE = regexp.MustCompile(`Console: (http://127\.0\.0\.1:\d+)(/\?key=[0-9A-Za-z_-]+)`)

// openConsole serves the console of the local cluster, as `runnel console
// --local` does, and signs in with the link it prints. closeConsole stops
// it; the test's end does too.
func openConsole(ctx context.Context, t *testing.T) (c *client, closeConsole func()) {
	t.Helper()
	path, err := local.KubeconfigPath()
	require.NoError(t, err)
	target, err := local.Target(path)
	require.NoError(t, err)

	cctx, cancel := context.WithCancel(ctx)
	out := &syncBuffer{}
	done := make(chan error, 1)
	go func() {
		done <- consolecli.Run(cctx, consolecli.Options{Target: target, Wait: consoleWait}, out)
	}()
	closeConsole = sync.OnceFunc(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("the console still runs 15 s after it was told to stop")
		}
	})
	t.Cleanup(closeConsole)

	var link []string
	for end := time.Now().Add(consoleWait + 10*time.Second); link == nil; {
		if link = linkRE.FindStringSubmatch(out.String()); link != nil {
			break
		}
		select {
		case err := <-done:
			done <- err // for closeConsole
			t.Fatalf("the console ended: %v\n%s", err, out.String())
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(end) {
			t.Fatalf("the console printed no link:\n%s", out.String())
		}
	}

	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	hc := &http.Client{
		Jar:           jar,
		Timeout:       time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link[1]+link[2], nil)
	require.NoError(t, err)
	req.Header.Set("Sec-Fetch-Site", "none")
	resp, err := hc.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusSeeOther, resp.StatusCode, "opening the console's link")
	return &client{t: t, origin: link[1], hc: hc}, closeConsole
}

// TestSampleAndDemo: runnel up on a new cluster starts the sample Run, which
// succeeds; runnel demo then deletes a pod of its Run and finds every row.
func TestSampleAndDemo(t *testing.T) {
	tag := os.Getenv(tagEnv)
	if tag == "" {
		t.Fatalf("set %s to the tag of published images, for example 0.1.0", tagEnv)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	t.Cleanup(stop)
	ctx, cancel := context.WithTimeout(ctx, testLimit)
	defer cancel()
	if nodeExists(ctx, t) {
		t.Fatalf("a container %s exists already; this test makes and deletes that cluster and does not touch one it did not make", local.NodeContainer)
	}
	t.Cleanup(func() {
		if code := runnel(context.Background(), t, "down", "--delete-data"); code != 0 {
			t.Errorf("runnel down --delete-data: exit %d; the local cluster may be left: run it by hand", code)
		}
	})
	var out bytes.Buffer
	code := localcli.Main(ctx, []string{"up", "--tag", tag, "--no-console", "--wait", upWait}, &out, &out)
	t.Logf("$ runnel up (exit %d)\n%s", code, out.String())
	require.Zero(t, code)
	m := regexp.MustCompile(`Run (first-pipeline-\S+) started`).FindStringSubmatch(out.String())
	require.NotNil(t, m, "runnel up names the sample Run it started")

	s, err := recipecli.Open(ctx, local.ClusterFlags{Local: true}, io.Discard)
	require.NoError(t, err)
	defer s.Close()
	require.Eventually(t, func() bool {
		r, found, err := s.Run(ctx, "demo", "dev", m[1])
		require.NoError(t, err)
		if found && r.Ended() {
			require.Equal(t, "succeeded", r.Phase, r.Message)
			return true
		}
		return false
	}, runWait, pollEvery, "the sample Run to end")

	out.Reset()
	code = democli.Main(ctx, nil, &out, &out)
	t.Logf("$ runnel demo (exit %d)\n%s", code, out.String())
	require.Zero(t, code)
	require.Contains(t, out.String(), "None lost, none twice.")
	require.Contains(t, out.String(), "attempt 2", "the node was started again")
}
