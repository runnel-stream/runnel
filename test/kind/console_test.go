//go:build kind

package kind

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/names"
)

// The Project TestConsoleOnKind makes through the console's API, and what
// it runs there.
const (
	consoleProject     = "console-e2e"
	consoleEnvironment = "dev"
	consoleNamespace   = consoleProject + "-" + consoleEnvironment
	consolePipeline    = "seq-log"
	consoleSecret      = "e2e-secret"
	// consoleLogMarker is what the pipeline's log node writes to stderr,
	// so that its logs are known not to be empty.
	consoleLogMarker = "console-e2e-log-marker"
)

const (
	// consoleStartWait bounds runnel console printing its link: reading
	// the token, the port-forward and the ping through it.
	consoleStartWait = time.Minute
	// consoleRunWait bounds the run reaching Succeeded on the event
	// stream.
	consoleRunWait = 5 * time.Minute
	// consoleStopWait bounds Run returning once its context ends.
	consoleStopWait = 15 * time.Second
	// installWait is the --wait of runnel install.
	installWait = 3 * time.Minute
)

// syncBuffer is an io.Writer safe for one writer and concurrent readers:
// runnel console prints its link from its own goroutine.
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

var consoleLinkRE = regexp.MustCompile(`Console: (http://127\.0\.0\.1:(\d+)/\?key=[0-9A-Za-z_-]+)`)

// consoleClient talks to runnel console's local server as the browser
// would: with the session cookie and the headers a same-origin page sends.
type consoleClient struct {
	t      *testing.T
	base   *url.URL // http://127.0.0.1:<port>/
	origin string
	hc     *http.Client
}

// do sends method path (relative, "api/...") with body JSON-encoded when
// not nil, and returns the response; the caller closes its body.
func (c *consoleClient) do(ctx context.Context, method, path string, body any) *http.Response {
	c.t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(c.t, err)
		rd = bytes.NewReader(b)
	}
	u := c.base.ResolveReference(&url.URL{Path: path})
	if i := strings.IndexByte(path, '?'); i >= 0 {
		u = c.base.ResolveReference(&url.URL{Path: path[:i], RawQuery: path[i+1:]})
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), rd)
	require.NoError(c.t, err)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	if method != http.MethodGet && method != http.MethodHead {
		// The local server checks it; the proxy must strip it before the
		// in-pod guard, which refuses any Origin.
		req.Header.Set("Origin", c.origin)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	require.NoError(c.t, err, "%s %s", method, path)
	return resp
}

// call sends the request and returns the status and the body read whole.
func (c *consoleClient) call(method, path string, body any) (int, []byte) {
	c.t.Helper()
	cctx, cancel := context.WithTimeout(ctx(c.t), 30*time.Second)
	defer cancel()
	resp := c.do(cctx, method, path, body)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(c.t, err, "%s %s: reading the body", method, path)
	return resp.StatusCode, b
}

// The parts of the console API's views this test reads.
type consoleRunView struct {
	Name  string `json:"name"`
	Phase string `json:"phase"`
}

type consoleEnvView struct {
	Namespace string           `json:"namespace"`
	Phase     string           `json:"phase"`
	Runs      []consoleRunView `json:"runs"`
}

type consoleEnvEvent struct {
	Project string          `json:"project"`
	Env     string          `json:"env"`
	View    *consoleEnvView `json:"view"`
}

type consoleSnapshot struct {
	Environments []consoleEnvEvent `json:"environments"`
}

// runPhaseIn is the phase of run in ev, "" when ev does not show it.
func runPhaseIn(ev consoleEnvEvent, run string) string {
	if ev.Project != consoleProject || ev.Env != consoleEnvironment || ev.View == nil {
		return ""
	}
	for _, r := range ev.View.Runs {
		if r.Name == run {
			return r.Phase
		}
	}
	return ""
}

// TestConsoleOnKind: runnel console against the kind cluster, driven as a
// browser would. The printed one-time link sets the session cookie; through
// the local server, the port-forward and the console's loopback listener,
// the API makes a Project whose environment becomes Ready, stores a
// Secret, starts a Run of a Pipeline the test wrote into the Bundle, shows
// the run Succeeded on the live event stream, returns a node's logs, and
// deletes the Project, whose namespace then goes. Requests carry the
// Sec-Fetch-Site and Origin headers a browser sends, which the local
// server accepts and the proxy strips before the in-pod guard.
func TestConsoleOnKind(t *testing.T) {
	removeLeftoverConsoleProject(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpConsoleProject(t)
		}
		deleteConsoleProject(t)
	})

	// 1. runnel console, with the guarded kubeconfig and context.
	cctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := &syncBuffer{}
	done := make(chan error, 1)
	go func() {
		done <- consolecli.Run(cctx, consolecli.Options{
			Kubeconfig: cluster.kubeconfig,
			Context:    KubeContext,
			Port:       0,
		}, out)
	}()
	stopped := false
	stop := func() error {
		if stopped {
			return nil
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(consoleStopWait):
			return fmt.Errorf("runnel console still running %v after its context ended", consoleStopWait)
		}
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("stopping runnel console: %v", err)
		}
	})

	var link, port string
	deadline := time.Now().Add(consoleStartWait)
	for link == "" {
		if m := consoleLinkRE.FindStringSubmatch(out.String()); m != nil {
			link, port = m[1], m[2]
			break
		}
		select {
		case err := <-done:
			stopped = true
			t.Fatalf("runnel console returned before printing a link: %v\noutput:\n%s", err, out.String())
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("runnel console printed no link within %v; output:\n%s", consoleStartWait, out.String())
		}
	}
	require.Contains(t, out.String(), "Opening the console of context "+KubeContext)
	t.Logf("runnel console serves on 127.0.0.1:%s", port) // the link itself holds the key: not logged

	// 2. The link: 303 without the key, and the session cookie.
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	hc := &http.Client{
		Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	base, err := url.Parse("http://127.0.0.1:" + port + "/")
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx(t), http.MethodGet, link, nil)
	require.NoError(t, err)
	req.Header.Set("Sec-Fetch-Site", "none") // a link opened from outside the browser
	resp, err := hc.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusSeeOther, resp.StatusCode, "opening the link")
	require.Equal(t, "/", resp.Header.Get("Location"), "the redirect drops the key")
	portNum, err := strconv.Atoi(port)
	require.NoError(t, err)
	cookie := consolecli.CookieName(portNum)
	var hasCookie bool
	for _, c := range jar.Cookies(base) {
		if c.Name == cookie {
			hasCookie = true
		}
	}
	require.True(t, hasCookie, "the link set the session cookie %s", cookie)

	c := &consoleClient{t: t, base: base, origin: "http://127.0.0.1:" + port, hc: hc}

	// A second use of the link is refused.
	req, err = http.NewRequestWithContext(ctx(t), http.MethodGet, link, nil)
	require.NoError(t, err)
	resp, err = (&http.Client{CheckRedirect: hc.CheckRedirect}).Do(req) // no cookie
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "the link a second time, without the cookie")

	// 3. Ping, through the proxy.
	code, body := c.call(http.MethodGet, "api/ping", nil)
	require.Equal(t, http.StatusOK, code, "GET api/ping: %s", body)

	// 4. The Project.
	code, body = c.call(http.MethodPost, "api/projects", map[string]any{
		"name":         consoleProject,
		"environments": []map[string]string{{"name": consoleEnvironment}},
	})
	require.Equal(t, http.StatusCreated, code, "POST api/projects: %s", body)
	t.Logf("created project %s through the console", consoleProject)

	// 5. Ready, as the API shows it.
	envPath := "api/envs/" + consoleProject + "/" + consoleEnvironment
	var env consoleEnvView
	var last string
	waitFor(t, environmentReadyWait, "GET "+envPath+" to show phase Ready", func() bool {
		code, body := c.call(http.MethodGet, envPath, nil)
		last = fmt.Sprintf("%d %s", code, body)
		if code != http.StatusOK {
			return false
		}
		require.NoError(t, json.Unmarshal(body, &env), "GET %s: %s", envPath, body)
		return env.Phase == string(v1.EnvironmentReady)
	})
	require.Equal(t, consoleNamespace, env.Namespace, "last answer %s", last)

	// 6. A Secret, written through the console; its value is never logged.
	secretValue := randHex(16)
	secretPath := envPath + "/secrets/" + consoleSecret
	waitFor(t, bundleAppliedWait, "PUT "+secretPath+" to be accepted", func() bool {
		code, body := c.call(http.MethodPut, secretPath, map[string]any{"data": map[string]string{"token": secretValue}})
		if code == http.StatusConflict { // the Bundle not there yet
			t.Logf("PUT %s: %d %s; retrying", secretPath, code, body)
			return false
		}
		require.Equal(t, http.StatusNoContent, code, "PUT %s: %s", secretPath, body)
		return true
	})
	var sec corev1.Secret
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: consoleNamespace, Name: consoleSecret}, &sec))
	require.True(t, string(sec.Data["token"]) == secretValue, "Secret %s/%s does not hold the value written", consoleNamespace, consoleSecret)
	require.Equal(t, names.ConsoleName, sec.Labels[names.LabelManagedBy], "Secret labels %v", sec.Labels)

	// 7. The Pipeline, written into the Bundle (the console never writes
	// Pipelines; the applier does).
	writeConsoleBundle(t, 1, consolePipelineObject(t))
	waitFor(t, bundleAppliedWait, "the console to show pipeline "+consolePipeline+" valid", func() bool {
		code, body := c.call(http.MethodGet, envPath, nil)
		if code != http.StatusOK {
			return false
		}
		var v struct {
			Pipelines []struct {
				Name  string `json:"name"`
				Valid bool   `json:"valid"`
			} `json:"pipelines"`
		}
		require.NoError(t, json.Unmarshal(body, &v))
		for _, p := range v.Pipelines {
			if p.Name == consolePipeline && p.Valid {
				return true
			}
		}
		return false
	})
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, consoleNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))

	// 8. The event stream, opened before the run starts.
	sctx, scancel := context.WithTimeout(ctx(t), consoleRunWait)
	defer scancel()
	stream := c.do(sctx, http.MethodGet, "api/events?project="+consoleProject, nil)
	defer stream.Body.Close()
	require.Equal(t, http.StatusOK, stream.StatusCode, "GET api/events")
	require.True(t, strings.HasPrefix(stream.Header.Get("Content-Type"), "text/event-stream"), "content type %q", stream.Header.Get("Content-Type"))

	// 9. A run.
	code, body = c.call(http.MethodPost, envPath+"/runs", map[string]string{"pipeline": consolePipeline})
	require.Equal(t, http.StatusCreated, code, "POST %s/runs: %s", envPath, body)
	var started struct {
		Name string `json:"name"`
	}
	require.NoError(t, json.Unmarshal(body, &started))
	require.NotEmpty(t, started.Name)
	t.Logf("started run %s/%s through the console", consoleNamespace, started.Name)
	t.Cleanup(func() {
		// Registered after the project's cleanup, so it runs first.
		if t.Failed() {
			var r v1.Run
			if err := cluster.c.Get(context.Background(), types.NamespacedName{Namespace: consoleNamespace, Name: started.Name}, &r); err == nil {
				dump(t, &r)
			}
		}
	})

	// 10. The run Succeeded, as the stream shows it.
	phase := readRunPhase(t, stream.Body, started.Name, string(v1.RunSucceeded))
	require.Equal(t, string(v1.RunSucceeded), phase, "run %s on the event stream", started.Name)
	scancel()

	// 11. A node's logs, through the Kubernetes API.
	code, body = c.call(http.MethodGet, envPath+"/runs/"+started.Name+"/logs?node=log", nil)
	require.Equal(t, http.StatusOK, code, "logs of node log: %s", body)
	require.NotEmpty(t, body, "logs of node log")
	require.Contains(t, string(body), consoleLogMarker, "logs of node log")

	// 12. The Project deleted through the console; its namespace goes.
	code, body = c.call(http.MethodDelete, "api/projects/"+consoleProject, nil)
	require.Equal(t, http.StatusAccepted, code, "DELETE api/projects/%s: %s", consoleProject, body)
	waitFor(t, environmentGoneWait, "namespace "+consoleNamespace+" to be gone", func() bool {
		return namespaceGone(t, consoleNamespace)
	})

	// 13. runnel console stops when its context ends.
	require.NoError(t, stop(), "runnel console")
}

// readRunPhase reads the event stream r (a snapshot, then env events)
// until the env event of the console's environment, or the snapshot, shows
// run in phase want, or in a terminal phase, and returns that phase. It
// fails the test when the stream ends first (its context's deadline).
func readRunPhase(t *testing.T, r io.Reader, run, want string) string {
	t.Helper()
	br := bufio.NewReader(r)
	var event string
	var data strings.Builder
	seen := ""
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("event stream ended (%v) before run %s was %s; last phase seen %q", err, run, want, seen)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			continue
		case strings.HasPrefix(line, "data:"):
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
			continue
		case line != "":
			continue // id:, retry:, comments
		}
		// A blank line ends the event.
		var evs []consoleEnvEvent
		switch event {
		case "snapshot":
			var s consoleSnapshot
			require.NoError(t, json.Unmarshal([]byte(data.String()), &s), "snapshot event")
			evs = s.Environments
		case "env":
			var ev consoleEnvEvent
			require.NoError(t, json.Unmarshal([]byte(data.String()), &ev), "env event")
			evs = []consoleEnvEvent{ev}
		}
		event = ""
		data.Reset()
		for _, ev := range evs {
			p := runPhaseIn(ev, run)
			if p == "" {
				continue
			}
			if p != seen {
				t.Logf("event stream: run %s is %s", run, p)
				seen = p
			}
			if p == want || p == string(v1.RunFailed) {
				return p
			}
		}
	}
}

// consolePipelineObject is the Bundle object of the Pipeline seq → log:
// log writes consoleLogMarker to stderr, so that its logs are not empty,
// and passes its input on.
func consolePipelineObject(t *testing.T) runtime.RawExtension {
	t.Helper()
	pl := v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: consolePipeline},
		Spec: chain(nil,
			source("seq", busybox, v1.RecoveryReplay, "seq", "1", "1000"),
			sink("log", busybox, v1.RecoveryReplay, "sh", "-c", "echo "+consoleLogMarker+" >&2; exec cat"),
		),
	}
	raw, err := json.Marshal(pl)
	require.NoError(t, err)
	return runtime.RawExtension{Raw: raw}
}

// writeConsoleBundle sets the console environment's Bundle to revision rev
// holding objs, as writeBundle does for the project test.
func writeConsoleBundle(t *testing.T, rev int64, objs ...runtime.RawExtension) {
	t.Helper()
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var b v1.Bundle
		if err := cluster.c.Get(ctx(t), types.NamespacedName{Namespace: consoleNamespace, Name: names.BundleName}, &b); err != nil {
			return err
		}
		b.Spec.Revision = rev
		b.Spec.Objects = objs
		return cluster.c.Update(ctx(t), &b)
	}))
	t.Logf("wrote bundle %s/%s revision %d with %d objects", consoleNamespace, names.BundleName, rev, len(objs))
}

// removeLeftoverConsoleProject deletes the Project a killed earlier run
// left behind and waits until it and its namespace are gone.
func removeLeftoverConsoleProject(t *testing.T) {
	t.Helper()
	err := cluster.c.Get(ctx(t), types.NamespacedName{Name: consoleProject}, &v1.Project{})
	if apierrors.IsNotFound(err) && namespaceGone(t, consoleNamespace) {
		return
	}
	t.Logf("removing project %s left by an earlier run", consoleProject)
	deleteConsoleProject(t)
}

// deleteConsoleProject deletes the Project with the guarded client (a
// no-op once the test deleted it) and waits for it and its namespace to
// go. It reports with t.Errorf: it runs at cleanup.
func deleteConsoleProject(t *testing.T) {
	deleteNamedProject(t, consoleProject, consoleNamespace)
}

// dumpConsoleProject prints the Project, the Bundle, the pods and events
// of the environment and the console's last log lines.
func dumpConsoleProject(t *testing.T) {
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	section("project "+consoleProject, "get", "projects."+names.APIGroup, consoleProject, "-o", "yaml")
	section("bundle "+consoleNamespace+"/"+names.BundleName, "-n", consoleNamespace, "get", "bundles."+names.APIGroup, names.BundleName, "-o", "yaml")
	section("runs in "+consoleNamespace, "-n", consoleNamespace, "get", "runs."+names.APIGroup, "-o", "yaml")
	section("pods in "+consoleNamespace, "-n", consoleNamespace, "get", "pods", "-o", "wide", "--show-labels")
	section("logs of "+names.ConsoleName, "-n", names.SystemNamespace, "logs", "-l", names.LabelAppName+"="+names.ConsoleName,
		"--all-containers", "--prefix", "--tail", projectLogTail)
	section("events in "+consoleNamespace, "-n", consoleNamespace, "get", "events", "--sort-by=.lastTimestamp")
}

// TestInstallOnKind: runnel install against the kind cluster, over the
// objects `make kind-up` applied with kubectl from the overlay. It takes
// over their fields (--force-conflicts), applies (--reapply, so that the
// apply is exercised even when an earlier run left the cluster stamped up
// to date) and waits for the operator, the coordinator and the console to
// be Available; run again, it finds the cluster up to date and applies
// nothing. At cleanup the overlay is applied again with kubectl, so that
// later tests get the test flags (backoffs, retention, ...) the install's
// plain manifests do not have.
func TestInstallOnKind(t *testing.T) {
	overlay := filepath.Join(cluster.root, OverlayDir)
	t.Cleanup(func() {
		out, err := cluster.kubectlOutput("apply", "-k", overlay)
		if err != nil {
			t.Errorf("restoring the overlay with kubectl apply -k %s: %v\n%s", overlay, err, out)
			return
		}
		for _, app := range []string{names.OperatorName, names.CoordinatorName, names.ConsoleName} {
			if out, err := cluster.rollout(app); err != nil {
				t.Errorf("rollout of %s after restoring the overlay: %v: %s", app, err, out)
			}
		}
	})

	// The guarded kubeconfig, its context named explicitly: never the
	// default kubeconfig or context.
	target, err := install.LoadKubeconfig(cluster.kubeconfig, KubeContext)
	require.NoError(t, err)
	require.True(t, target.Explicit)
	require.NoError(t, requireLoopback(target.Server), "install target")

	args := []string{
		"--kubeconfig", cluster.kubeconfig,
		"--context", KubeContext,
		"--dev-minio",
		"--registry", "",
		"--tag", "dev",
		"--image-pull-policy", string(corev1.PullNever),
		"--wait", installWait.String(),
		"--force-conflicts",
		"--no-rills", // the kind tests reach no registry outside the cluster
	}
	noEnv := func(string) string { return "" }

	// 1. Install over the overlay's objects.
	var stdout, stderr bytes.Buffer
	ictx, cancel := context.WithTimeout(ctx(t), installWait+3*time.Minute)
	defer cancel()
	code := install.Main(ictx, append(slices.Clone(args), "--reapply"), strings.NewReader(""), &stdout, &stderr, noEnv)
	t.Logf("runnel install:\n%s%s", stdout.String(), stderr.String())
	require.Equal(t, 0, code, "runnel install exit code; stderr: %s", stderr.String())
	require.Contains(t, stdout.String(), "Installing into context "+KubeContext)
	require.Contains(t, stdout.String(), "installed")

	for _, name := range []string{names.OperatorName, names.CoordinatorName, names.ConsoleName} {
		var d appsv1.Deployment
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: names.SystemNamespace, Name: name}, &d))
		require.True(t, deploymentAvailable(&d), "Deployment %s not Available: %+v", name, d.Status.Conditions)
	}
	var tok corev1.Secret
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: names.SystemNamespace, Name: names.ConsoleTokenSecret}, &tok))
	require.NotEmpty(t, tok.Data[names.ConsoleTokenKey], "the console's token")

	// 2. Again: already up to date, nothing applied.
	stdout.Reset()
	stderr.Reset()
	code = install.Main(ictx, args, strings.NewReader(""), &stdout, &stderr, noEnv)
	t.Logf("runnel install again:\n%s%s", stdout.String(), stderr.String())
	require.Equal(t, 0, code, "runnel install again; stderr: %s", stderr.String())
	require.Contains(t, stdout.String(), "already up to date")
	require.NotContains(t, stdout.String(), "applied ")
}

// deploymentAvailable reports whether d has condition Available True and
// all its replicas updated and available.
func deploymentAvailable(d *appsv1.Deployment) bool {
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	if d.Status.UpdatedReplicas != want || d.Status.AvailableReplicas < want {
		return false
	}
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentAvailable {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}
