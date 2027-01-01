// Package localcli is `runnel up`, `runnel down` and `runnel status`: Runnel
// on this machine, in a cluster of its own in Docker (package local). status
// also takes another cluster, by --kubeconfig or --context.
package localcli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/internal/recipecli"
)

// Exit codes of the commands.
const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

// statusTimeout bounds a request for the version of a cluster.
const statusTimeout = 15 * time.Second

// Variables, so that tests reach no Docker, no cluster and no browser.
var (
	deps = func() (local.Deps, error) {
		path, err := local.KubeconfigPath()
		if err != nil {
			return local.Deps{}, err
		}
		return local.Deps{Docker: local.CLI(), Cluster: local.Kind(), Install: install.Install, KubeconfigPath: path}, nil
	}
	runConsole = consolecli.Run
	// startSample starts the first Run of a new cluster and returns the
	// console's route of it; "" when the cluster already has a project.
	startSample = sample
	cliVersion  = install.CLIVersion
)

const upUsage = `runnel up runs Runnel on this machine. It needs Docker and nothing else.

Usage:
  runnel up [--registry R] [--tag T] [--wait D] [--no-console] [--no-sample]

It creates a cluster of its own, runnel-local, in Docker (2 CPUs and 4 GiB
of memory), or starts it when it is stopped, installs Runnel in it or
brings it to this version, and opens the console. Ctrl-C closes the console
and leaves Runnel running. Running it again is safe. Your own kubeconfig
is neither read nor changed.

On a cluster that has no project yet it also makes the project demo with
the environment dev, starts a Run of the recipe first-pipeline there, and
opens the console on that Run, so that there is something to watch;
--no-sample leaves the cluster empty. To see a Run survive the loss of a
pod: runnel demo.

Flags:
`

const downUsage = `runnel down stops the Runnel that runnel up started and keeps its data.

Usage:
  runnel down [--delete-data]

With --delete-data it deletes the local cluster with everything in it.

Flags:
`

const statusUsage = `runnel status shows whether Runnel runs, its version, and the nodes (machines)
of each node class: how many, their GPUs, the age of the oldest, and since when
no run has been on them. It warns when nodes with GPUs have been idle for more
than 15 minutes. With coordinators on the machines pipelines run on (runnel
install --worker-node-selector) it also counts those.

Usage:
  runnel status
  runnel status [--kubeconfig F] [--context C]

Without a flag it is the Runnel of runnel up, and no kubeconfig of yours is
read; with --kubeconfig or --context, the Runnel of that cluster.

Flags:
`

type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

// Main runs the command args[0] (up, down or status) with the rest of args
// and returns its exit code. up serves the console until ctx ends.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "runnel: give up, down or status")
		return exitUsage
	}
	var err error
	switch args[0] {
	case "up":
		err = up(ctx, args[1:], stdout)
	case "down":
		err = down(ctx, args[1:], stdout)
	case "status":
		err = status(ctx, args[1:], stdout)
	default:
		err = &usageError{"unknown command"}
	}
	var ue *usageError
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return exitOK
	case errors.As(err, &ue):
		fmt.Fprintf(stderr, "runnel %s: %s\nRun 'runnel %s --help' for usage.\n", args[0], ue.msg, args[0])
		return exitUsage
	case ctx.Err() != nil:
		fmt.Fprintf(stderr, "runnel %s: interrupted; run it again to finish\n", args[0])
		return exitFailed
	default:
		fmt.Fprintf(stderr, "runnel %s: %v\n", args[0], err)
		return exitFailed
	}
}

// parse parses args, which are flags alone, and prints the help when asked.
func parse(fs *flag.FlagSet, usage string, args []string, stdout io.Writer) error {
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			fs.SetOutput(stdout)
			fs.PrintDefaults()
			return err
		}
		return &usageError{err.Error()}
	}
	if fs.NArg() > 0 {
		return &usageError{fmt.Sprintf("unexpected argument %q", fs.Arg(0))}
	}
	return nil
}

func up(ctx context.Context, args []string, stdout io.Writer) error {
	version := cliVersion()
	tag, released := install.ImageTag(version)
	opt := local.UpOptions{Version: version}
	var noConsole bool
	fs := flag.NewFlagSet("runnel up", flag.ContinueOnError)
	fs.StringVar(&opt.Registry, "registry", install.DefaultRegistry, "the registry of the images")
	fs.StringVar(&opt.Tag, "tag", tag, "the tag of the images; a released CLI's is its version without the leading v")
	fs.DurationVar(&opt.Wait, "wait", 5*time.Minute, "how long to wait for Runnel to be available, also after a restart; 0 means do not wait: up may then end before Runnel runs, and the console may not open")
	fs.BoolVar(&noConsole, "no-console", false, "do not open the console")
	var noSample bool
	fs.BoolVar(&noSample, "no-sample", false, "start no sample Run on a cluster that has no project yet")
	if err := parse(fs, upUsage, args, stdout); err != nil {
		return err
	}
	if opt.Tag == "" && !released {
		return &usageError{"this build has no version; give --tag"}
	}
	if opt.Wait < 0 {
		return &usageError{"--wait must not be negative"}
	}
	// The installer checks these too, but only once there is a cluster.
	check := install.Options{DevMinIO: true, Registry: opt.Registry, Tag: opt.Tag, Version: opt.Version}
	if err := check.Validate(); err != nil {
		return &usageError{err.Error()}
	}

	d, err := deps()
	if err != nil {
		return err
	}
	if _, err := local.Up(ctx, d, opt, stdout); err != nil {
		return err
	}
	route := ""
	if !noSample && opt.Wait > 0 {
		// The sample is a courtesy: Runnel is installed whether or not it
		// starts.
		r, err := startSample(ctx, stdout)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil:
			fmt.Fprintf(stdout, "The sample Run did not start (%v); Runnel itself is installed. Try: runnel recipe apply first-pipeline --local --project demo --env dev --create --install-rills --run\n", err)
		default:
			route = r
		}
	}
	fmt.Fprintln(stdout, "For an agent: runnel mcp --local")
	fmt.Fprintln(stdout, "Stop it with: runnel down   (keeps your data; --delete-data removes it)")
	if noConsole {
		fmt.Fprintln(stdout, "Open the console with: runnel console --local")
		return nil
	}
	target, err := local.Target(d.KubeconfigPath)
	if err != nil {
		return err
	}
	fmt.Fprintln(stdout, "Ctrl-C closes the console; Runnel keeps running.")
	err = runConsole(ctx, consolecli.Options{Target: target, Open: true, Wait: opt.Wait, Route: route}, stdout)
	if err != nil && ctx.Err() == nil {
		return fmt.Errorf("Runnel is installed, but its console did not open: %w", err)
	}
	return nil // Ctrl-C, also while connecting
}

func down(ctx context.Context, args []string, stdout io.Writer) error {
	var deleteData bool
	fs := flag.NewFlagSet("runnel down", flag.ContinueOnError)
	fs.BoolVar(&deleteData, "delete-data", false, "delete the local cluster and all its data: runs, history, MinIO objects")
	if err := parse(fs, downUsage, args, stdout); err != nil {
		return err
	}
	d, err := deps()
	if err != nil {
		return err
	}
	return local.Down(ctx, d, deleteData, stdout)
}

func status(ctx context.Context, args []string, stdout io.Writer) error {
	var c local.ClusterFlags
	fs := flag.NewFlagSet("runnel status", flag.ContinueOnError)
	c.Register(fs)
	fs.Lookup("local").Usage = "the local cluster of runnel up (the default)"
	if err := parse(fs, statusUsage, args, stdout); err != nil {
		return err
	}
	if err := c.Check(); err != nil {
		return &usageError{err.Error()}
	}
	if c.Kubeconfig != "" || c.Context != "" {
		return clusterStatus(ctx, &c, stdout)
	}
	d, err := deps()
	if err != nil {
		return err
	}
	d.Nodes = localNodes(d.KubeconfigPath)
	return local.Status(ctx, d, stdout)
}

// clusterStatus is the status of the cluster c names.
func clusterStatus(ctx context.Context, c *local.ClusterFlags, stdout io.Writer) error {
	target, err := c.Target()
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Context %s (cluster %s)\n", target.Name, target.Server)
	cfg, err := target.RESTConfig()
	if err != nil {
		return err
	}
	cfg.Timeout = statusTimeout
	version, err := install.InstalledVersion(ctx, cfg)
	if err != nil {
		return err
	}
	if version != "" {
		fmt.Fprintf(stdout, "Runnel: %s\n", version)
	}
	body, err := readNodeClasses(ctx, target)
	if err != nil {
		return err
	}
	return printNodes(body, stdout)
}

// localNodes prints the nodes of the local cluster, or why they are not
// known.
func localNodes(kubeconfig string) func(context.Context, io.Writer) {
	return func(ctx context.Context, out io.Writer) {
		target, err := local.Target(kubeconfig)
		var body []byte
		if err == nil {
			body, err = readNodeClasses(ctx, target)
		}
		if err == nil {
			err = printNodes(body, out)
		}
		if err != nil {
			fmt.Fprintf(out, "Node classes: not known (%v)\n", err)
		}
	}
}

// The sample Run of a new cluster: long enough to watch (about a minute),
// in a project a person would name so themselves.
const (
	sampleProject = "demo"
	sampleEnv     = "dev"
	sampleRecipe  = "first-pipeline"
)

var sampleSets = []string{"orders.generate.count=3000", "orders.delayMs=20"}

// sampleTimeout bounds the making of the project, the installing of the
// rills and the start of the Run; a variable for the tests.
var sampleTimeout = 3 * time.Minute

func sample(ctx context.Context, stdout io.Writer) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, sampleTimeout)
	defer cancel()
	s, err := recipecli.Open(ctx, local.ClusterFlags{Local: true}, io.Discard)
	if err != nil {
		return "", err
	}
	defer s.Close()
	n, err := s.Projects(ctx)
	if err != nil || n > 0 {
		return "", err
	}
	fmt.Fprintf(stdout, "A new cluster: starting a sample Run (recipe %s) in project %s, environment %s\n", sampleRecipe, sampleProject, sampleEnv)
	pipeline, run, err := s.StartRecipe(ctx, sampleRecipe, sampleProject, sampleEnv, sampleSets, stdout)
	if err != nil {
		return "", err
	}
	fmt.Fprintf(stdout, "Run %s started: 3,000 generated orders, about a minute. Find it in the console under project demo.\n", run)
	return fmt.Sprintf("/projects/%s/%s/pipelines/%s/runs/%s", sampleProject, sampleEnv, pipeline, run), nil
}
