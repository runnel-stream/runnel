package install

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"runnel.stream/runnel/internal/kube/placement"
)

// Exit codes of `runnel install`.
const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

// Main runs `runnel install` with args (those after "install") and returns
// its exit code.
func Main(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string) int {
	return run(ctx, args, stdin, stdout, stderr, getenv, isTerminal)
}

// isTerminal reports whether r is a terminal (a character device).
func isTerminal(r any) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string, tty func(any) bool) int {
	err := runErr(ctx, args, stdin, stdout, stderr, getenv, tty)
	var ue *usageError
	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, flag.ErrHelp):
		return exitOK
	case errors.As(err, &ue):
		fmt.Fprintf(stderr, "runnel install: %s\nRun 'runnel install --help' for usage.\n", ue.msg)
		return exitUsage
	default:
		fmt.Fprintf(stderr, "runnel install: %v\n", err)
		return exitFailed
	}
}

const usageHead = `runnel install applies Runnel to the cluster of a kubeconfig context.

Usage:
  runnel install (--gcs-bucket B | --s3-bucket B --s3-region R [--s3-endpoint URL] [--s3-path-style] | --dev-minio [--dev-minio-persistent])
                 [--kubeconfig FILE] [--context NAME] [--yes] [--registry R] [--tag T]
                 [--image-pull-policy P] [--wait D] [--reapply] [--force-conflicts]
                 [--system-node-selector K=V]... [--system-toleration K=V:EFFECT]...
                 [--worker-node-selector K=V[,V2...]]... [--worker-toleration K=V:EFFECT]...
                 [--coordinator-replicas N] [--coordinator-memory-request Q]
                 [--coordinator-memory-limit Q] [--pull-deadline D]
                 [--image-mirror FROM=TO]...
                 [--platform URL --platform-token T | --platform-disconnect]
                 [--no-rills]

It server-side applies Runnel's own objects (field manager runnel-install)
and never deletes anything but, with --platform-disconnect, the Secret
runnel-platform. It refuses to install over a newer Runnel. S3
credentials come from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY and are
stored in the Secret runnel-storage. Without --context it installs into the
kubeconfig's current context only after --yes or a "y" on the terminal.
--platform with --platform-token trades the one-time token for the
cluster's credential at the platform and stores it in the Secret
runnel-platform; without them, an existing connection is kept.
Last, it writes the RillRegistry starter (ghcr.io/runnel-stream) and
installs the basic rills router, devnull, random, inline and mock at the
versions this CLI was built with; when the registry cannot be reached it
prints one warning and still succeeds. --no-rills skips both.
--image-mirror makes node pods pull the images under one registry path
from another, such as a copy in Artifact Registry for GKE image streaming:
  --image-mirror ghcr.io/runnel-stream=europe-west2-docker.pkg.dev/my-project/runnel/rills

Flags:
`

// defaultTag is the default of --tag for a CLI of version: the published
// images' tag, or the version itself for a development build.
func defaultTag(version string) string {
	if tag, ok := ImageTag(version); ok {
		return tag
	}
	return version
}

func runErr(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string, tty func(any) bool) error {
	fs := flag.NewFlagSet("runnel install", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		kubeconfig, kubeContext string
		yes                     bool
		opt                     Options
	)
	opt.Version = CLIVersion()
	fs.StringVar(&kubeconfig, "kubeconfig", "", "the kubeconfig file (default: KUBECONFIG or ~/.kube/config)")
	fs.StringVar(&kubeContext, "context", "", "the kubeconfig context to install into (default: its current context, confirmed)")
	fs.BoolVar(&yes, "yes", false, "install into the current context without asking")
	fs.StringVar(&opt.GCSBucket, "gcs-bucket", "", "store on this Google Cloud Storage bucket")
	fs.StringVar(&opt.S3Bucket, "s3-bucket", "", "store on this S3 bucket")
	fs.StringVar(&opt.S3Endpoint, "s3-endpoint", "", "the S3 store's URL (empty for AWS S3)")
	fs.StringVar(&opt.S3Region, "s3-region", "", "the S3 bucket's region")
	fs.BoolVar(&opt.S3PathStyle, "s3-path-style", false, "path-style S3 requests (MinIO and most other stores)")
	fs.BoolVar(&opt.DevMinIO, "dev-minio", false, "store on a development MinIO in runnel-system, with public credentials")
	fs.BoolVar(&opt.DevMinIOPersistent, "dev-minio-persistent", false,
		"with --dev-minio: keep its data on a 10Gi PersistentVolumeClaim of the default storage class; without it the data goes with the pod")
	fs.StringVar(&opt.Registry, "registry", DefaultRegistry, "the registry of the images; empty for bare local names")
	fs.StringVar(&opt.Tag, "tag", defaultTag(opt.Version), "the tag of the images; a released CLI's is its version without the leading v")
	fs.StringVar(&opt.PullPolicy, "image-pull-policy", "", "imagePullPolicy of Runnel's containers (Always, IfNotPresent, Never)")
	fs.DurationVar(&opt.Wait, "wait", 5*time.Minute, "how long to wait for the Deployments; 0 does not wait")
	fs.BoolVar(&opt.Reapply, "reapply", false, "apply even when the cluster is up to date")
	fs.BoolVar(&opt.ForceConflicts, "force-conflicts", false, "take over fields another tool applied")
	fs.Var((*placement.StringsFlag)(&opt.SystemNodeSelector), "system-node-selector",
		"key=value: a node selector of Runnel's own pods (console, operator, coordinator, appliers); repeatable")
	fs.Var((*placement.StringsFlag)(&opt.SystemTolerations), "system-toleration",
		"key=value:Effect or key:Effect: a toleration of Runnel's own pods; repeatable")
	fs.Var((*placement.StringsFlag)(&opt.WorkerNodeSelector), "worker-node-selector",
		"key=value, or key=a,b,c for a label that is one of these values: the machines pipelines run on, those that fulfil every such flag; a coordinator then runs on each of them and carries the runs, and one small coordinator stays beside the operator; repeatable")
	fs.Var((*placement.StringsFlag)(&opt.WorkerTolerations), "worker-toleration",
		"key=value:Effect or key:Effect: a toleration of the coordinators on those machines; repeatable; needs --worker-node-selector")
	fs.IntVar(&opt.CoordinatorReplicas, "coordinator-replicas", 0,
		"replicas of the coordinator Deployment, 1 to 10 (default: the manifest's 2); 1 restarts with a short outage; ignored, with a warning, with --worker-node-selector")
	fs.StringVar(&opt.CoordinatorMemoryRequest, "coordinator-memory-request", "",
		"memory request of each coordinator, what the scheduler reserves (default: the manifest's 768Mi); ignored, with a warning, with --worker-node-selector: the request is then the limit")
	fs.StringVar(&opt.CoordinatorMemoryLimit, "coordinator-memory-limit", "",
		"memory limit of each coordinator, at least 64Mi; also its --memory-limit (default: the manifest's 2Gi); with --worker-node-selector, the request and limit of each coordinator on those machines (default 2Gi)")
	fs.StringVar(&opt.PullDeadline, "pull-deadline", "",
		"the operator's --pull-deadline, at least 1m: how long a node's image may keep failing to pull, from its first failed pull, before the run fails (default: the operator's 5m)")
	fs.Var((*placement.StringsFlag)(&opt.ImageMirrors), "image-mirror",
		"FROM=TO, the operator's --image-mirror: pull the images of nodes under the registry path FROM from TO instead, "+
			"where you copied them with the same digest; an image TO lacks fails to pull, FROM is not tried. "+
			"Give it on every install: one without it removes the mirror; repeatable")
	fs.StringVar(&opt.PlatformURL, "platform", "",
		"connect the console to the Runnel platform at this https:// URL (with --platform-token)")
	fs.StringVar(&opt.PlatformToken, "platform-token", "",
		"the one-time enrolment token the platform gave for this cluster (with --platform)")
	fs.BoolVar(&opt.PlatformDisconnect, "platform-disconnect", false,
		"remove the console's connection to the platform")
	fs.BoolVar(&opt.NoRills, "no-rills", false,
		"write no RillRegistry starter and install no starter rills")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usageHead)
			fs.SetOutput(stdout)
			fs.PrintDefaults()
			return err
		}
		return &usageError{err.Error()}
	}
	if fs.NArg() > 0 {
		return &usageError{fmt.Sprintf("unexpected argument %q", fs.Arg(0))}
	}
	if opt.S3Bucket != "" {
		opt.S3AccessKeyID = getenv("AWS_ACCESS_KEY_ID")
		opt.S3SecretAccessKey = getenv("AWS_SECRET_ACCESS_KEY")
	}
	if opt.Wait < 0 {
		return &usageError{"--wait must not be negative"}
	}
	if err := opt.Validate(); err != nil {
		return &usageError{err.Error()}
	}

	target, err := LoadKubeconfig(kubeconfig, kubeContext)
	if err != nil {
		return err
	}
	name := target.Name
	fmt.Fprintf(stdout, "Installing into context %s (cluster %s)\n", name, target.Server)
	if !target.Explicit && !yes {
		if !tty(stdin) {
			return errors.New("--context was not given: pass --context " + name + " or --yes to install into the current context")
		}
		fmt.Fprint(stdout, "Continue? [y/N] ")
		line, _ := bufio.NewReader(stdin).ReadString('\n')
		if a := strings.ToLower(strings.TrimSpace(line)); a != "y" && a != "yes" {
			return errors.New("not confirmed; nothing was applied (pass --context or --yes to skip the question)")
		}
	}
	cfg, err := target.RESTConfig()
	if err != nil {
		return err
	}
	if err := Install(ctx, cfg, opt, stdout); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Next: runnel console --context %s\n", name)
	return nil
}

// KubeTarget is the kubeconfig context a command acts on: the one
// --context names, or else the kubeconfig's current context. Commands print
// Name and Server before they contact the cluster.
type KubeTarget struct {
	Name     string // the context
	Server   string // its cluster's server URL; "?" when the cluster is not in the file
	Explicit bool   // Name came from --context, not the current context
	Local    bool   // the cluster of `runnel up`; set by package local alone
	cc       clientcmd.ClientConfig
}

// LoadKubeconfig resolves the context of the kubeconfig file kubeconfig
// (empty: KUBECONFIG or ~/.kube/config) named kubeContext (empty: its
// current context). Only that file is read when it is given, and never a
// context other than the one returned.
func LoadKubeconfig(kubeconfig, kubeContext string) (*KubeTarget, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules = &clientcmd.ClientConfigLoadingRules{ExplicitPath: kubeconfig}
	}
	cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: kubeContext})
	raw, err := cc.RawConfig()
	if err != nil {
		return nil, fmt.Errorf("read kubeconfig: %w", err)
	}
	name := kubeContext
	if name == "" {
		name = raw.CurrentContext
	}
	if name == "" {
		return nil, errors.New("the kubeconfig has no current context: give --context")
	}
	kctx, ok := raw.Contexts[name]
	if !ok {
		return nil, fmt.Errorf("the kubeconfig has no context %q", name)
	}
	server := "?"
	if cl, ok := raw.Clusters[kctx.Cluster]; ok {
		server = cl.Server
	}
	return &KubeTarget{Name: name, Server: server, Explicit: kubeContext != "", cc: cc}, nil
}

// RESTConfig is the client configuration of the context.
func (t *KubeTarget) RESTConfig() (*rest.Config, error) {
	cfg, err := t.cc.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("kubeconfig context %s: %w", t.Name, err)
	}
	return cfg, nil
}
