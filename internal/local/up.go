package local

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/localguard"
	"runnel.stream/runnel/internal/names"
)

// UpOptions say which Runnel Up installs.
type UpOptions struct {
	Registry string        // of the images
	Tag      string        // of the images
	Version  string        // the CLI's, stamped on the install
	Wait     time.Duration // for Runnel to be available; 0 does not wait
}

// Deps are what Up, Down and Status act through.
type Deps struct {
	Docker         Docker
	Cluster        Cluster
	Install        func(ctx context.Context, cfg *rest.Config, opt install.Options, out io.Writer) error
	KubeconfigPath string
	// Nodes, when set, prints the nodes of the running cluster, or why they
	// are not known, at the end of Status.
	Nodes func(ctx context.Context, out io.Writer)
}

// apiTimeout bounds the wait for the API server of a cluster that was just
// created or started; a variable for the tests.
var apiTimeout = 2 * time.Minute

// requestTimeout bounds one try within a wait; a variable for the tests.
var requestTimeout = 10 * time.Second

const pollInterval = time.Second

// Up makes Runnel run in the local cluster: it creates the cluster when
// there is none, starts it when it is stopped, and installs Runnel or
// brings it to opt's version. Running it again is safe, also after one that
// was interrupted; only a cluster whose creation was cut short is refused,
// until Down has deleted it. It returns the guarded configuration of the
// cluster.
func Up(ctx context.Context, d Deps, opt UpOptions, out io.Writer) (*rest.Config, error) {
	m, err := Preflight(ctx, d.Docker)
	if err != nil {
		return nil, err
	}
	have, err := guardExisting(d.KubeconfigPath)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(out, "Docker: ok (%s, %s GiB)\n", cpus(m.CPUs), strings.TrimSuffix(gib(m.MemBytes), ".0"))
	n, err := runCluster(ctx, d, have, out)
	if err != nil {
		return nil, err
	}

	cfg, err := guard(d.KubeconfigPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(d.KubeconfigPath, 0o600); err != nil {
		return nil, err
	}
	if err := waitAPI(ctx, cfg); err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		return nil, withRemedy(err)
	}

	var log bytes.Buffer
	err = step(out, "Installing Runnel "+opt.Tag, func() error {
		err := d.Install(ctx, cfg, install.Options{
			Registry: opt.Registry, Tag: opt.Tag, Version: opt.Version, Wait: opt.Wait,
			DevMinIO: true, DevMinIOPersistent: true, Local: true,
			// No WorkerNodeSelector: the cluster has one machine, so worker
			// coordinators would be a second coordinator beside the base one
			// on the same node, and separate nothing.
			CoordinatorReplicas:      1,
			CoordinatorMemoryRequest: "256Mi",
			CoordinatorMemoryLimit:   "1Gi",
		}, &log)
		if err != nil || opt.Wait <= 0 {
			// Without the remedy: for a refused downgrade, say, deleting the
			// data is no advice.
			return err
		}
		if err = waitDeployments(ctx, cfg, opt.Wait, n.Started); err != nil && ctx.Err() == nil {
			return withRemedy(err)
		}
		return err
	})
	if err != nil {
		_, _ = out.Write(log.Bytes())
		return nil, fmt.Errorf("install Runnel: %w", err)
	}
	printNotices(out, log.String())
	return cfg, nil
}

// runCluster makes the local cluster run, creating it when there is none,
// and sees to its kubeconfig; have says that one is there.
func runCluster(ctx context.Context, d Deps, have bool, out io.Writer) (node, error) {
	unlock, err := lockCluster(d)
	if err != nil {
		return node{}, err
	}
	defer unlock()
	n, err := ownNode(ctx, d)
	if err != nil {
		return node{}, err
	}
	switch n.State {
	case Absent:
		// A kubeconfig still there is of a cluster that is gone. kind would
		// merge into it, and leave it without a context when it fails.
		if err := removeFile(d.KubeconfigPath); err != nil {
			return node{}, err
		}
		err := step(out, "Creating the local cluster "+ClusterName, func() error {
			var err error
			n, err = createCluster(ctx, d)
			return err
		})
		if err != nil {
			return node{}, fmt.Errorf("create the local cluster: %w", err)
		}
		return n, nil
	case Stopped:
		err := step(out, "Starting the local cluster "+ClusterName, func() error {
			_, err := d.Docker.Run(ctx, "start", n.ID)
			return err
		})
		if err != nil {
			return node{}, fmt.Errorf("docker start %s: %w", NodeContainer, err)
		}
		// Again, for when it was started.
		if n, err = ownNode(ctx, d); err != nil {
			return node{}, err
		}
	}
	if !have {
		if err := d.Cluster.ExportKubeconfig(d.KubeconfigPath); err != nil {
			return node{}, fmt.Errorf("write the kubeconfig %s again: %w", d.KubeconfigPath, err)
		}
	}
	return n, nil
}

var errLocked = errors.New("another runnel up or runnel down is running; wait until it ends")

// lockCluster makes the directory of the local cluster's files and locks
// the cluster against other commands that change it.
func lockCluster(d Deps) (unlock func(), err error) {
	dir := filepath.Dir(d.KubeconfigPath)
	if err := makeDir(dir); err != nil {
		return nil, err
	}
	return lock(dir)
}

// withRemedy ends err with the way out of a cluster that does not come up.
func withRemedy(err error) error {
	return fmt.Errorf("%w; if it stays like this, `runnel down --delete-data` and then `runnel up` start over; "+
		"that deletes all local data (runs, history, MinIO objects)", err)
}

// Down stops the local cluster and keeps its data or, with deleteData,
// deletes both after saying so.
func Down(ctx context.Context, d Deps, deleteData bool, out io.Writer) error {
	if _, err := guardExisting(d.KubeconfigPath); err != nil {
		return err
	}
	unlock, err := lockCluster(d)
	if err != nil {
		return err
	}
	defer unlock()
	n, err := ownNode(ctx, d)
	if err != nil && !(deleteData && errors.Is(err, errHalfMade)) {
		return err
	}
	switch {
	case deleteData && n.State == Absent:
		fmt.Fprintln(out, "Nothing to delete.")
		return errors.Join(removeFile(d.KubeconfigPath), removeFile(markerPath(d.KubeconfigPath)))
	case deleteData:
		fmt.Fprintf(out, "Deleting the local cluster %s and all its data (runs, history, MinIO objects).\n", ClusterName)
		return deleteCluster(d)
	case n.State == Absent:
		fmt.Fprintln(out, "There is no local cluster; nothing to stop.")
		return nil
	}
	if _, err := d.Docker.Run(ctx, "stop", n.ID); err != nil {
		return fmt.Errorf("docker stop %s: %w", NodeContainer, err)
	}
	fmt.Fprintln(out, "Stopped. Your data is kept; runnel up starts it again.")
	return nil
}

// Status prints whether the local cluster is there and runs, and which
// Runnel is in it.
func Status(ctx context.Context, d Deps, out io.Writer) error {
	have, err := guardExisting(d.KubeconfigPath)
	if err != nil {
		return err
	}
	line := func(s string) { fmt.Fprintf(out, "Local cluster %s: %s\n", ClusterName, s) }
	n, err := ownNode(ctx, d)
	var foreign *foreignError
	if errors.As(err, &foreign) {
		line("not created")
		fmt.Fprintln(out, foreign)
		return nil
	}
	var other *otherDaemonError
	if errors.As(err, &other) {
		line("not in this Docker")
		fmt.Fprintln(out, other)
		return nil
	}
	if errors.Is(err, errHalfMade) {
		// It looks the same while an up is still at it.
		unlock, lerr := lock(filepath.Dir(d.KubeconfigPath))
		if errors.Is(lerr, errLocked) {
			line("being created or deleted")
			fmt.Fprintln(out, "Another runnel up or runnel down is running.")
			return nil
		}
		if lerr == nil {
			unlock()
		}
		line("create did not finish")
		fmt.Fprintln(out, err)
		return nil
	}
	if err != nil {
		return err
	}
	switch n.State {
	case Absent:
		line("not created")
		fmt.Fprintln(out, "Create it with: runnel up")
		return nil
	case Stopped:
		line("stopped")
		fmt.Fprintln(out, "Start it with: runnel up")
		return nil
	}
	line("running")
	if !have {
		fmt.Fprintf(out, "Its kubeconfig %s is missing; runnel up writes it again.\n", d.KubeconfigPath)
		return nil
	}
	cfg, err := guard(d.KubeconfigPath)
	if err != nil {
		return err
	}
	cfg.Timeout = 5 * time.Second
	version, err := install.InstalledVersion(ctx, cfg)
	switch {
	case err != nil:
		fmt.Fprintf(out, "Runnel: unknown, the cluster does not answer (%v)\n", err)
	case version == "":
		fmt.Fprintln(out, "Runnel: not installed; runnel up installs it")
	default:
		fmt.Fprintf(out, "Runnel: %s\nOpen the console with: runnel console --local\n", version)
		if d.Nodes != nil {
			d.Nodes(ctx, out)
		}
	}
	return nil
}

// Target is the local cluster as the commands with a kubeconfig take it,
// after the guard has accepted its kubeconfig.
func Target(kubeconfigPath string) (*install.KubeTarget, error) {
	have, err := guardExisting(kubeconfigPath)
	if err != nil {
		return nil, err
	}
	if !have {
		return nil, fmt.Errorf("there is no local cluster (no file %s): run runnel up", kubeconfigPath)
	}
	t, err := install.LoadKubeconfig(kubeconfigPath, KubeContext)
	if err != nil {
		return nil, err
	}
	t.Local = true
	return t, nil
}

// guard is localguard.Check for the local cluster.
func guard(path string) (*rest.Config, error) {
	cfg, err := localguard.Check(path, KubeContext)
	if err != nil {
		return nil, fmt.Errorf("this is not the kubeconfig of the local cluster: %w; if you do not need the file, remove it and run runnel up", err)
	}
	return cfg, nil
}

// guardExisting reports whether the kubeconfig exists. One that exists has
// passed the guard; one that does not is not an error.
func guardExisting(path string) (bool, error) {
	if err := needPath(path); err != nil {
		return false, err
	}
	fi, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// kind and the guard would follow a link, to a file of the user's.
	if !fi.Mode().IsRegular() {
		return false, fmt.Errorf("%s is not a regular file; remove it and run runnel up", path)
	}
	_, err = guard(path)
	return err == nil, err
}

// makeDir makes the kubeconfig's directory, for the user alone.
func makeDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return os.Chmod(dir, 0o700)
}

// step prints what is done, and how long it took once it is.
func step(out io.Writer, what string, do func() error) error {
	fmt.Fprintf(out, "%s ... ", what)
	start := time.Now()
	if err := do(); err != nil {
		fmt.Fprintln(out, "failed")
		return err
	}
	fmt.Fprintf(out, "done (%d s)\n", int(time.Since(start).Round(time.Second).Seconds()))
	return nil
}

// printNotices prints the lines of the installer's output the user should
// see after a success; the rest names every object it applied.
func printNotices(out io.Writer, log string) {
	for _, l := range strings.Split(log, "\n") {
		if strings.HasPrefix(l, "warning") || strings.HasPrefix(l, "starter rills not installed") {
			fmt.Fprintln(out, strings.ReplaceAll(l, "'runnel install'", "'runnel up'"))
		}
	}
}

// waitAPI waits for the API server to be ready: after docker start it needs
// some seconds.
func waitAPI(ctx context.Context, cfg *rest.Config) error {
	kube, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	err = poll(ctx, apiTimeout, func(ctx context.Context) error {
		return kube.Discovery().RESTClient().Get().AbsPath("/readyz").Do(ctx).Error()
	})
	if err != nil && ctx.Err() == nil {
		return fmt.Errorf("the local cluster does not answer after %v: %w", apiTimeout, err)
	}
	return err
}

// waitDeployments waits until Runnel's Deployments are available in the node
// started at since. The installer waits for those it applied, but not when
// it finds the cluster up to date, as it does after an up that was
// interrupted while waiting and after a down.
func waitDeployments(ctx context.Context, cfg *rest.Config, timeout time.Duration, since time.Time) error {
	kube, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	err = poll(ctx, timeout, func(ctx context.Context) error { return checkDeployments(ctx, kube, since) })
	if err != nil && ctx.Err() == nil {
		return fmt.Errorf("Runnel is not available after %v: %w", timeout, err)
	}
	return err
}

// checkDeployments returns an error unless every Deployment of Runnel is
// available. Its status alone does not say so: after docker start it is for
// a while what it was before the stop. So its pods must have containers
// that were started after the node; both times are of the same clock.
func checkDeployments(ctx context.Context, kube kubernetes.Interface, since time.Time) error {
	deps, err := kube.AppsV1().Deployments(names.SystemNamespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	if len(deps.Items) == 0 {
		return nil
	}
	pods, err := kube.CoreV1().Pods(names.SystemNamespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	for _, dep := range deps.Items {
		want := int32(1)
		if dep.Spec.Replicas != nil {
			want = *dep.Spec.Replicas
		}
		sel, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
		if err != nil {
			return err
		}
		var up int32
		for i := range pods.Items {
			if p := &pods.Items[i]; sel.Matches(labels.Set(p.Labels)) && readySince(p, since) {
				up++
			}
		}
		if dep.Status.ObservedGeneration < dep.Generation || dep.Status.AvailableReplicas < want || up < want {
			return fmt.Errorf("Deployment %s is not available", dep.Name)
		}
	}
	return nil
}

// readySince reports whether the pod is ready with containers all started
// at since or later. Kubernetes keeps whole seconds.
func readySince(p *corev1.Pod, since time.Time) bool {
	if p.DeletionTimestamp != nil || len(p.Status.ContainerStatuses) == 0 {
		return false
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.State.Running == nil || c.State.Running.StartedAt.Time.Before(since.Truncate(time.Second)) {
			return false
		}
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// poll calls f until it succeeds, for at most timeout, and gives each call
// at most requestTimeout. It returns f's last error, or ctx's when that
// ends.
func poll(ctx context.Context, timeout time.Duration, f func(context.Context) error) error {
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var last error
	for {
		rctx, rcancel := context.WithTimeout(tctx, requestTimeout)
		err := f(rctx)
		rcancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			return nil
		}
		// A call cut off by the end of the wait says less than the one before.
		if last == nil || tctx.Err() == nil {
			last = err
		}
		select {
		case <-tctx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return last
		case <-time.After(pollInterval):
		}
	}
}
