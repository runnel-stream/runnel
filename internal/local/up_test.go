package local

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/names"
)

const remote = "https://10.0.0.1:6443"

// world is a machine with a fake Docker, a fake kind and a fake installer
// that record their calls in order. api is an API server on loopback.
type world struct {
	t      *testing.T
	path   string
	api    string
	state  string // of the node: "", "false" or "true", as docker inspect says
	id     string // of the node
	label  string // its kind cluster label
	since  string // when it was started
	info   string // the answer of docker info
	daemon string // the ID of the Docker daemon
	calls  []string
	out    bytes.Buffer

	server      string // what kind writes into the kubeconfig; api when empty
	createErr   error
	exportErr   error
	deleteErr   error
	installErr  error
	installed   install.Options
	installHost string
	atDelete    string // the output when Delete was called
	deployments string // the items of the Deployments list
	pods        string // the items of the Pods list
	hang        string // the path of requests that are never answered
	atCreate    string // the marker when Create was called
}

func newWorld(t *testing.T) *world {
	w := &world{t: t, daemon: "daemon-1", id: "abc", label: ClusterName, since: "2026-12-24T10:00:00.5Z", info: "4 8589934592\n", path: filepath.Join(t.TempDir(), "runnel", "local", "kubeconfig")}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		if w.hang != "" && r.URL.Path == w.hang {
			<-r.Context().Done()
			return
		}
		base := "/apis/apps/v1/namespaces/" + names.SystemNamespace + "/deployments"
		switch {
		case r.URL.Path == "/readyz":
			io.WriteString(rw, "ok")
		case r.URL.Path == base:
			fmt.Fprintf(rw, `{"kind":"DeploymentList","apiVersion":"apps/v1","items":[%s]}`, w.deployments)
		case r.URL.Path == "/api/v1/namespaces/"+names.SystemNamespace+"/pods":
			fmt.Fprintf(rw, `{"kind":"PodList","apiVersion":"v1","items":[%s]}`, w.pods)
		case r.URL.Path == base+"/"+names.OperatorName && w.deployments != "":
			io.WriteString(rw, w.deployments)
		default:
			rw.WriteHeader(http.StatusNotFound)
			io.WriteString(rw, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
		}
	}))
	t.Cleanup(srv.Close)
	w.api = srv.URL
	return w
}

func (w *world) deps() Deps {
	return Deps{Docker: w, Cluster: w, Install: w.install, KubeconfigPath: w.path}
}

func (w *world) Run(_ context.Context, args ...string) (string, error) {
	switch args[0] {
	case "info":
		if args[len(args)-1] == "{{.ID}}" {
			return w.daemon + "\n", nil
		}
		return w.info, nil
	case "inspect":
		if w.state == "" {
			return "", errors.New("exit status 1: Error: No such object: " + args[len(args)-1])
		}
		return w.state + " " + w.since + " " + w.id + " " + w.label + "\n", nil
	case "start":
		w.state = "true"
	case "stop":
		w.state = "false"
	}
	w.calls = append(w.calls, "docker "+strings.Join(args, " "))
	return "", nil
}

// own is a node that an earlier up made.
func (w *world) own(state string) {
	w.state = state
	w.mark(w.id + "\n" + w.daemon)
}

func (w *world) mark(s string) {
	require.NoError(w.t, os.MkdirAll(filepath.Dir(w.path), 0o755))
	require.NoError(w.t, os.WriteFile(w.owner(), []byte(s+"\n"), 0o600))
}

func (w *world) owner() string { return filepath.Join(filepath.Dir(w.path), "owner") }

func (w *world) marker() string {
	b, err := os.ReadFile(w.owner())
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	require.NoError(w.t, err)
	return strings.TrimSpace(string(b))
}

func (w *world) write(server string) {
	require.NoError(w.t, os.MkdirAll(filepath.Dir(w.path), 0o755))
	require.NoError(w.t, os.WriteFile(w.path, []byte(strings.NewReplacer("SERVER", server, "NAME", KubeContext).Replace(`apiVersion: v1
kind: Config
current-context: NAME
clusters: [{name: NAME, cluster: {server: "SERVER"}}]
contexts: [{name: NAME, context: {cluster: NAME, user: NAME}}]
users: [{name: NAME, user: {token: t}}]
`)), 0o644))
}

func (w *world) kubeconfig(call, path string, err error) error {
	require.Equal(w.t, w.path, path)
	w.calls = append(w.calls, call)
	if err != nil {
		return err
	}
	if w.server == "" {
		w.server = w.api
	}
	w.write(w.server)
	w.state = "true"
	return nil
}

func (w *world) Create(_ context.Context, path string) error {
	require.NoFileExists(w.t, path, "kind would merge into a file that is left over")
	require.Empty(w.t, w.state)
	w.atCreate = w.marker()
	return w.kubeconfig("create", path, w.createErr)
}

func (w *world) ExportKubeconfig(path string) error { return w.kubeconfig("export", path, w.exportErr) }

func (w *world) Delete(path string) error {
	require.Equal(w.t, w.path, path)
	w.calls = append(w.calls, "delete")
	w.atDelete = w.out.String()
	if w.deleteErr == nil {
		w.state = ""
	}
	return w.deleteErr
}

func (w *world) install(_ context.Context, cfg *rest.Config, opt install.Options, out io.Writer) error {
	w.calls = append(w.calls, "install")
	w.installed, w.installHost = opt, cfg.Host
	fmt.Fprintln(out, "applied Namespace runnel-system")
	fmt.Fprintln(out, "starter rills not installed: no network; run 'runnel install' again later or install them from the console")
	return w.installErr
}

func (w *world) up() (*rest.Config, error) {
	return Up(context.Background(), w.deps(), UpOptions{Registry: "ghcr.io/x", Tag: "0.1.0", Version: "v0.1.0", Wait: time.Minute}, &w.out)
}

func TestUpCreates(t *testing.T) {
	w := newWorld(t)
	cfg, err := w.up()
	require.NoError(t, err)
	require.Equal(t, []string{"create", "install"}, w.calls)
	require.Equal(t, install.Options{
		DevMinIO: true, DevMinIOPersistent: true, Local: true,
		CoordinatorReplicas: 1, CoordinatorMemoryRequest: "256Mi", CoordinatorMemoryLimit: "1Gi",
		Registry: "ghcr.io/x", Tag: "0.1.0", Version: "v0.1.0", Wait: time.Minute,
	}, w.installed)
	require.NoError(t, w.installed.Validate())
	require.Equal(t, w.api, w.installHost)
	require.Equal(t, w.api, cfg.Host)

	fi, err := os.Stat(w.path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	fi, err = os.Stat(filepath.Dir(w.path))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), fi.Mode().Perm())

	out := w.out.String()
	require.Contains(t, out, "Docker: ok (4 CPUs, 8 GiB)\n")
	require.Contains(t, out, "Creating the local cluster runnel-local ... done (")
	require.Contains(t, out, "Installing Runnel 0.1.0 ... done (")
	require.NotContains(t, out, "applied", "the installer's own lines are for failures")
	require.Contains(t, out, "starter rills not installed: no network; run 'runnel up' again later")
}

func TestUpRunning(t *testing.T) {
	w := newWorld(t)
	w.own("true")
	w.write(w.api)
	for range 2 {
		_, err := w.up()
		require.NoError(t, err)
	}
	require.Equal(t, []string{"install", "install"}, w.calls)
}

func TestUpStopped(t *testing.T) {
	w := newWorld(t)
	w.own("false")
	w.write(w.api)
	_, err := w.up()
	require.NoError(t, err)
	require.Equal(t, []string{"docker start abc", "install"}, w.calls)
}

func TestUpWritesMissingKubeconfig(t *testing.T) {
	for state, want := range map[string][]string{
		"true":  {"export", "install"},
		"false": {"docker start abc", "export", "install"},
	} {
		w := newWorld(t)
		w.own(state)
		_, err := w.up()
		require.NoError(t, err)
		require.Equal(t, want, w.calls)
	}

	w := newWorld(t)
	w.own("true")
	w.exportErr = errors.New("no admin.conf")
	_, err := w.up()
	require.ErrorIs(t, err, w.exportErr)
	require.NotContains(t, err.Error(), "delete")
}

func TestUpGuard(t *testing.T) {
	// What kind wrote is checked too.
	w := newWorld(t)
	w.server = remote
	_, err := w.up()
	require.ErrorContains(t, err, w.path)
	require.ErrorContains(t, err, "not a loopback address")
	require.Equal(t, []string{"create"}, w.calls)

	// A bad file already there stops everything.
	for _, state := range []string{"", "false", "true"} {
		w := newWorld(t)
		w.own(state)
		w.write(remote)
		_, err := w.up()
		require.ErrorContains(t, err, w.path)
		require.Empty(t, w.calls)
		require.FileExists(t, w.path)
	}
}

// The node was removed behind our back: its kubeconfig is of no use, and
// kind must not find it (see world.Create).
func TestUpStaleKubeconfig(t *testing.T) {
	w := newWorld(t)
	w.write(w.api)
	w.createErr = errors.New("no space left")
	_, err := w.up()
	require.ErrorIs(t, err, w.createErr)
	require.NoFileExists(t, w.path)
	require.Contains(t, w.out.String(), "runnel-local ... failed\n")

	w.createErr = nil
	_, err = w.up()
	require.NoError(t, err)
}

func TestUpPreflight(t *testing.T) {
	w := newWorld(t)
	w.info = "1 1073741824\n"
	_, err := w.up()
	require.ErrorContains(t, err, "Runnel needs 2 CPUs and 4 GiB")
	require.Empty(t, w.calls)
	require.NoDirExists(t, filepath.Dir(w.path))
}

func TestUpInstallFails(t *testing.T) {
	w := newWorld(t)
	w.installErr = errors.New("not available")
	_, err := w.up()
	require.ErrorIs(t, err, w.installErr)
	require.Contains(t, w.out.String(), "applied Namespace runnel-system", "on a failure the installer's lines are shown")
}

func deployment(available int) string {
	return fmt.Sprintf(`{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"runnel-operator","namespace":"runnel-system",
"annotations":{"runnel.stream/version":"v0.1.0"}},"spec":{"replicas":1,"selector":{"matchLabels":{"app":"operator"}}},"status":{"availableReplicas":%d}}`, available)
}

// pod is the operator's, with a container started at that time.
func pod(started string) string {
	return fmt.Sprintf(`{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p","namespace":"runnel-system","labels":{"app":"operator"}},
"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}],
"containerStatuses":[{"name":"c","ready":true,"state":{"running":{"startedAt":%q}}}]}}`, started)
}

// An up interrupted while it waited leaves an install the installer calls
// up to date; the next up still waits for it.
func TestUpWaitsForDeployments(t *testing.T) {
	w := newWorld(t)
	w.deployments = deployment(0)
	_, err := Up(context.Background(), w.deps(), UpOptions{Tag: "0.1.0", Version: "v0.1.0", Wait: 50 * time.Millisecond}, &w.out)
	require.ErrorContains(t, err, "runnel-operator")
	requireRemedy(t, err)

	w.deployments, w.pods = deployment(1), pod("2026-12-24T10:00:03Z")
	_, err = w.up()
	require.NoError(t, err)
}

func TestUpNoAnswer(t *testing.T) {
	old := apiTimeout
	apiTimeout = 50 * time.Millisecond
	defer func() { apiTimeout = old }()
	w := newWorld(t)
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	w.server = closed.URL
	_, err := w.up()
	require.ErrorContains(t, err, "does not answer")
	requireRemedy(t, err)
	require.Equal(t, []string{"create"}, w.calls)
}

// requireRemedy checks that err ends by saying how to start over, and what
// that costs.
func requireRemedy(t *testing.T, err error) {
	t.Helper()
	require.Regexp(t, "`runnel down --delete-data` and then `runnel up` start over; that deletes all local data .*$", err.Error())
}

// After docker start the cluster still lists what ran before the stop as
// available: nothing is said to be done before the pods run again.
func TestUpWaitsAfterStart(t *testing.T) {
	w := newWorld(t)
	w.own("false")
	w.write(w.api)
	w.deployments, w.pods = deployment(1), pod("2026-12-24T09:00:00Z")
	_, err := Up(context.Background(), w.deps(), UpOptions{Tag: "0.1.0", Version: "v0.1.0", Wait: 50 * time.Millisecond}, &w.out)
	require.ErrorContains(t, err, "runnel-operator")
	requireRemedy(t, err)
	require.Contains(t, w.out.String(), "Installing Runnel 0.1.0 ... failed")
	require.NotContains(t, w.out.String(), "Installing Runnel 0.1.0 ... done")

	w.pods = pod("2026-12-24T10:00:03Z")
	_, err = w.up()
	require.NoError(t, err)
}

// Only up's own waits advise deleting the data. An installer error is
// printed as it is, whatever the state of the cluster.
func TestUpInstallerError(t *testing.T) {
	w := newWorld(t)
	w.installErr = errors.New("boom")
	w.deployments = deployment(0)
	_, err := w.up()
	require.EqualError(t, err, "install Runnel: boom")

	// The installer itself: an older CLI after docker start, when no pod
	// runs yet.
	w = newWorld(t)
	w.own("false")
	w.write(w.api)
	w.deployments = strings.ReplaceAll(deployment(1), "v0.1.0", "v0.2.0")
	d := w.deps()
	d.Install = install.Install
	_, err = Up(context.Background(), d, UpOptions{Registry: "ghcr.io/x", Tag: "0.1.0", Version: "v0.1.0", Wait: time.Minute}, &w.out)
	require.EqualError(t, err, "install Runnel: the cluster runs Runnel v0.2.0, newer than this CLI (v0.1.0): not downgrading; use a runnel CLI of v0.2.0 or later")
	require.NotContains(t, err.Error()+w.out.String(), "delete")
}

func TestUpHungRequest(t *testing.T) {
	oldAPI, oldRequest := apiTimeout, requestTimeout
	defer func() { apiTimeout, requestTimeout = oldAPI, oldRequest }()
	for _, path := range []string{"/readyz", "/apis/apps/v1/namespaces/runnel-system/deployments", "/api/v1/namespaces/runnel-system/pods"} {
		// The wait's own bound, then the request's, which is shorter.
		apiTimeout, requestTimeout = 100*time.Millisecond, time.Hour
		w := newWorld(t)
		w.deployments, w.hang = deployment(1), path
		start := time.Now()
		_, err := Up(context.Background(), w.deps(), UpOptions{Tag: "0.1.0", Version: "v0.1.0", Wait: 100 * time.Millisecond}, &w.out)
		requireRemedy(t, err)
		require.Less(t, time.Since(start), 10*time.Second, path)
	}

	requestTimeout = 20 * time.Millisecond
	tries := 0
	err := poll(context.Background(), time.Minute, func(ctx context.Context) error {
		if tries++; tries == 1 {
			<-ctx.Done()
		}
		return ctx.Err()
	})
	require.NoError(t, err)
	require.Equal(t, 2, tries, "a hung request is given up and made again")
}

func TestOwnerMarker(t *testing.T) {
	w := newWorld(t)
	_, err := w.up()
	require.NoError(t, err)
	require.Equal(t, "creating\ndaemon-1", w.atCreate)
	require.Equal(t, "abc\ndaemon-1", w.marker())
	fi, err := os.Stat(w.owner())
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	require.NoError(t, w.down(true))
	require.NoFileExists(t, w.owner())

	// kind cleaned up after its failure: nothing is left to own.
	w = newWorld(t)
	w.createErr = errors.New("no space left")
	_, err = w.up()
	require.Error(t, err)
	require.Empty(t, w.marker())
}

func TestForeignContainer(t *testing.T) {
	for name, foreign := range map[string]func(w *world){
		"no label":       func(w *world) { w.own("true"); w.label = "" },
		"no label, half": func(w *world) { w.own("true"); w.mark("creating"); w.label = "" },
		"another label":  func(w *world) { w.own("true"); w.label = "other" },
		"no marker":      func(w *world) { w.state = "true" },
		"empty marker":   func(w *world) { w.own("true"); w.mark("") },
		"another ID":     func(w *world) { w.own("true"); w.mark("def") },
	} {
		for _, state := range []string{"true", "false"} {
			for _, have := range []bool{false, true} {
				for cmd, run := range map[string]func(w *world) error{
					"up":                 func(w *world) error { _, err := w.up(); return err },
					"down":               func(w *world) error { return w.down(false) },
					"down --delete-data": func(w *world) error { return w.down(true) },
					"status": func(w *world) error {
						require.NoError(t, Status(context.Background(), w.deps(), &w.out))
						return errors.New(w.out.String())
					},
				} {
					t.Run(fmt.Sprintf("%s/%s/%s/%v", name, cmd, state, have), func(t *testing.T) {
						w := newWorld(t)
						foreign(w)
						w.state = state
						if have {
							w.write(w.api)
						}
						before := w.marker()
						err := run(w)
						require.ErrorContains(t, err, NodeContainer)
						require.ErrorContains(t, err, "Runnel did not create it")
						require.ErrorContains(t, err, "remove or rename it by hand")
						require.Empty(t, w.calls)
						require.NotContains(t, w.out.String(), "Deleting")
						require.Equal(t, before, w.marker())
					})
				}
			}
		}
	}
}

// A cluster whose creation was cut short is deleted only when the user says
// so: the container may be of a cluster they made themselves since.
func TestHalfMadeCluster(t *testing.T) {
	const remedy = "a previous `runnel up` did not finish creating the local cluster; " +
		"run `runnel down --delete-data` (it deletes the cluster named runnel-local and its data), then `runnel up`"
	for _, state := range []string{"true", "false"} {
		for _, have := range []bool{false, true} {
			half := func() *world {
				w := newWorld(t)
				w.own(state)
				w.mark("creating")
				if have {
					w.write(w.api)
				}
				return w
			}
			w := half()
			_, err := w.up()
			require.EqualError(t, err, remedy)
			require.Empty(t, w.calls)
			require.Equal(t, "creating", w.marker())

			w = half()
			require.EqualError(t, w.down(false), remedy)
			require.Empty(t, w.calls)
			require.Empty(t, w.out.String())
			require.Equal(t, "creating", w.marker())

			w = half()
			require.NoError(t, Status(context.Background(), w.deps(), &w.out))
			require.Equal(t, "Local cluster runnel-local: create did not finish\n"+remedy+"\n", w.out.String())
			require.Empty(t, w.calls)

			// The way out it names works.
			w = half()
			require.NoError(t, w.down(true))
			require.Equal(t, []string{"delete"}, w.calls)
			require.Contains(t, w.atDelete, "Deleting the local cluster runnel-local")
			require.Empty(t, w.marker())
			_, err = w.up()
			require.NoError(t, err)
			require.Equal(t, []string{"delete", "create", "install"}, w.calls)
		}
	}

	// Killed before there was a container: nothing to delete.
	w := newWorld(t)
	w.mark("creating")
	_, err := w.up()
	require.NoError(t, err)
	require.Equal(t, []string{"create", "install"}, w.calls)
	require.Equal(t, "abc\ndaemon-1", w.marker())
}

// With another Docker selected the cluster is not gone: nothing of it, and
// nothing recorded about it, is touched, whatever that Docker holds.
func TestOtherDaemon(t *testing.T) {
	for name, tc := range map[string]struct{ marker, state, id string }{
		"no container":           {"abc\ndaemon-1", "", "abc"},
		"a container":            {"abc\ndaemon-1", "true", "def"},
		"a stopped container":    {"abc\ndaemon-1", "false", "def"},
		"half made":              {"creating\ndaemon-1", "", "abc"},
		"half made, a container": {"creating\ndaemon-1", "true", "def"},
	} {
		for cmd, run := range map[string]func(w *world) error{
			"up":                 func(w *world) error { _, err := w.up(); return err },
			"down":               func(w *world) error { return w.down(false) },
			"down --delete-data": func(w *world) error { return w.down(true) },
			"status": func(w *world) error {
				require.NoError(t, Status(context.Background(), w.deps(), &w.out))
				return errors.New(w.out.String())
			},
		} {
			t.Run(name+"/"+cmd, func(t *testing.T) {
				w := newWorld(t)
				w.write(w.api)
				w.mark(tc.marker)
				w.state, w.id, w.daemon = tc.state, tc.id, "daemon-2"
				err := run(w)
				require.ErrorContains(t, err, "created under another Docker context or daemon")
				require.ErrorContains(t, err, "switch back to it")
				require.Empty(t, w.calls)
				require.NotContains(t, w.out.String(), "Nothing to delete")
				require.NotContains(t, w.out.String(), "Deleting")
				require.Equal(t, tc.marker, w.marker())
				require.FileExists(t, w.path)
			})
		}
	}

	// Back in the first Docker all is as before.
	w := newWorld(t)
	w.own("true")
	w.write(w.api)
	w.daemon = "daemon-2"
	_, err := w.up()
	require.Error(t, err)
	w.daemon = "daemon-1"
	_, err = w.up()
	require.NoError(t, err)
}

// A marker of one line names no daemon, and any will do.
func TestOldMarker(t *testing.T) {
	w := newWorld(t)
	w.state = "false"
	w.mark("abc")
	w.write(w.api)
	_, err := w.up()
	require.NoError(t, err)
	require.Equal(t, []string{"docker start abc", "install"}, w.calls)
	require.NoError(t, w.down(true))

	w = newWorld(t)
	w.mark("abc")
	require.NoError(t, w.down(true))
	require.Equal(t, "Nothing to delete.\n", w.out.String())

	// A Docker that gives no ID leaves such a marker.
	w = newWorld(t)
	w.daemon = ""
	_, err = w.up()
	require.NoError(t, err)
	require.Equal(t, "abc", w.marker())
}

func TestStatusWhileCreating(t *testing.T) {
	w := newWorld(t)
	w.own("true")
	w.mark("creating")
	unlock, err := lock(filepath.Dir(w.path))
	require.NoError(t, err)
	defer unlock()
	require.NoError(t, Status(context.Background(), w.deps(), &w.out))
	require.Contains(t, w.out.String(), "being created or deleted")
	require.NotContains(t, w.out.String(), "--delete-data")
}

// kind would follow a link and change what it points at.
func TestKubeconfigLink(t *testing.T) {
	w := newWorld(t)
	w.own("true")
	w.write(w.api)
	theirs := w.path + ".theirs"
	require.NoError(t, os.Rename(w.path, theirs))
	require.NoError(t, os.Symlink(theirs, w.path))
	_, err := w.up()
	require.ErrorContains(t, err, w.path+" is not a regular file")
	require.ErrorContains(t, w.down(true), "is not a regular file")
	_, err = Target(w.path)
	require.ErrorContains(t, err, "is not a regular file")
	require.Empty(t, w.calls)
}

// What looks half made may be in the making: an up that still runs is not
// interfered with.
func TestLock(t *testing.T) {
	w := newWorld(t)
	w.own("true")
	w.mark("creating")
	unlock, err := lock(filepath.Dir(w.path))
	require.NoError(t, err)
	_, err = w.up()
	require.ErrorContains(t, err, "another runnel up or runnel down is running")
	require.ErrorContains(t, w.down(true), "another runnel up or runnel down is running")
	require.Empty(t, w.calls)
	unlock()
	require.NoError(t, w.down(true))
}

func (w *world) down(deleteData bool) error {
	return Down(context.Background(), w.deps(), deleteData, &w.out)
}

func TestDown(t *testing.T) {
	w := newWorld(t)
	w.own("true")
	w.write(w.api)
	require.NoError(t, w.down(false))
	require.Equal(t, []string{"docker stop abc"}, w.calls)
	require.Equal(t, "Stopped. Your data is kept; runnel up starts it again.\n", w.out.String())
	require.FileExists(t, w.path)

	w = newWorld(t)
	require.NoError(t, w.down(false))
	require.Empty(t, w.calls)
	require.Contains(t, w.out.String(), "no local cluster")

	for _, deleteData := range []bool{false, true} {
		w = newWorld(t)
		w.own("true")
		w.write(remote)
		require.ErrorContains(t, w.down(deleteData), w.path)
		require.Empty(t, w.calls)
		require.FileExists(t, w.path)
	}
}

func TestDownDeleteData(t *testing.T) {
	const warning = "Deleting the local cluster runnel-local and all its data (runs, history, MinIO objects).\n"
	for _, state := range []string{"true", "false"} {
		w := newWorld(t)
		w.own(state)
		w.write(w.api)
		require.NoError(t, w.down(true))
		require.Equal(t, []string{"delete"}, w.calls)
		require.Equal(t, warning, w.atDelete, "said before it is done")
		require.NoFileExists(t, w.path)
	}

	// Without the kubeconfig there is nothing to guard; the marker says the
	// cluster is ours.
	w := newWorld(t)
	w.own("true")
	require.NoError(t, w.down(true))

	// kind empties the kubeconfig before it removes the node: after a
	// failure the file must not make the next command refuse.
	w = newWorld(t)
	w.own("true")
	w.deleteErr = errors.New("docker rm failed")
	w.write(w.api)
	require.ErrorIs(t, w.down(true), w.deleteErr)
	require.NoFileExists(t, w.path)
	require.Equal(t, "abc\ndaemon-1", w.marker(), "still ours, so that it can be tried again")
	w.deleteErr = nil
	require.NoError(t, w.down(true))
	require.Empty(t, w.marker())

	w = newWorld(t)
	w.write(w.api)
	require.NoError(t, w.down(true))
	require.Empty(t, w.calls)
	require.Equal(t, "Nothing to delete.\n", w.out.String())
	require.NoFileExists(t, w.path)
}

func TestStatus(t *testing.T) {
	status := func(w *world) string {
		require.NoError(t, Status(context.Background(), w.deps(), &w.out))
		require.Empty(t, w.calls)
		return w.out.String()
	}
	w := newWorld(t)
	require.Contains(t, status(w), "runnel-local: not created\n")

	w = newWorld(t)
	w.own("false")
	w.write(w.api)
	require.Contains(t, status(w), "runnel-local: stopped\n")

	w = newWorld(t)
	w.own("true")
	w.write(w.api)
	w.deployments = deployment(1)
	out := status(w)
	require.Contains(t, out, "runnel-local: running\n")
	require.Contains(t, out, "Runnel: v0.1.0\n")
	require.Contains(t, out, "runnel console --local")

	// The nodes come last, and only from a Runnel that is installed.
	nodes := w.deps()
	nodes.Nodes = func(_ context.Context, out io.Writer) { fmt.Fprintln(out, "NODES") }
	var printed bytes.Buffer
	require.NoError(t, Status(context.Background(), nodes, &printed))
	require.Equal(t, out+"NODES\n", printed.String())
	w.deployments = ""
	printed.Reset()
	require.NoError(t, Status(context.Background(), nodes, &printed))
	require.NotContains(t, printed.String(), "NODES")

	w = newWorld(t)
	w.own("true")
	w.write(w.api)
	require.Contains(t, status(w), "Runnel: not installed")

	w = newWorld(t)
	w.own("true")
	require.Contains(t, status(w), "runnel up")

	w = newWorld(t)
	w.own("true")
	w.write(remote)
	require.ErrorContains(t, Status(context.Background(), w.deps(), &w.out), w.path)
}

func TestTarget(t *testing.T) {
	w := newWorld(t)
	_, err := Target(w.path)
	require.ErrorContains(t, err, "runnel up")
	require.ErrorContains(t, err, w.path)

	w.write(w.api)
	target, err := Target(w.path)
	require.NoError(t, err)
	require.Equal(t, KubeContext, target.Name)
	require.True(t, target.Local)
	require.Equal(t, w.api, target.Server)

	w.write(remote)
	_, err = Target(w.path)
	require.ErrorContains(t, err, "not a loopback address")
}

// An empty path means the user's own kubeconfig to kind and to client-go.
func TestEmptyKubeconfigPath(t *testing.T) {
	w := newWorld(t)
	d := w.deps()
	d.KubeconfigPath = ""
	ctx := context.Background()
	_, err := Up(ctx, d, UpOptions{}, io.Discard)
	require.ErrorContains(t, err, "no kubeconfig path")
	require.ErrorContains(t, Down(ctx, d, true, io.Discard), "no kubeconfig path")
	require.ErrorContains(t, Status(ctx, d, io.Discard), "no kubeconfig path")
	_, err = Target("")
	require.ErrorContains(t, err, "no kubeconfig path")
	require.Empty(t, w.calls)
}
