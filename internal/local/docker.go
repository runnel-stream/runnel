package local

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// Docker runs one docker command and returns its standard output.
type Docker interface {
	Run(ctx context.Context, args ...string) (stdout string, err error)
}

// dockerTimeout bounds one docker command.
const dockerTimeout = 30 * time.Second

// CLI is the docker binary on PATH, with 30 s for each command. Its errors
// hold what docker wrote to standard error, on one line; they do not name
// the command.
func CLI() Docker { return cli{timeout: dockerTimeout} }

type cli struct{ timeout time.Duration }

func (c cli) Run(ctx context.Context, args ...string) (string, error) {
	tctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(tctx, "docker", args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	// A killed docker may leave a plugin holding the output open.
	cmd.WaitDelay = time.Second
	err := cmd.Run()
	if err == nil {
		return stdout.String(), nil
	}
	switch {
	case ctx.Err() != nil:
		err = ctx.Err()
	case tctx.Err() != nil:
		err = fmt.Errorf("no answer within %s: %w", c.timeout, tctx.Err())
	}
	if msg := strings.Join(strings.Fields(stderr.String()), " "); msg != "" {
		err = fmt.Errorf("%w: %s", err, msg)
	}
	return stdout.String(), err
}

// State is what the local cluster's node container is doing.
type State int

const (
	// Absent: there is no such container.
	Absent State = iota
	// Stopped: the container exists and does not run.
	Stopped
	// Running: the container runs.
	Running
)

// clusterLabel is where kind keeps the cluster's name on its containers.
const clusterLabel = "io.x-k8s.kind.cluster"

// node is what Docker says about NodeContainer; the rest is empty when it
// is Absent.
type node struct {
	State   State
	Started time.Time // when it was last started
	ID      string
	Label   string // of clusterLabel
}

// inspectNode asks Docker for NodeContainer. A container that does not
// exist is Absent, not an error.
func inspectNode(ctx context.Context, d Docker) (node, error) {
	out, err := d.Run(ctx, "inspect", "--format",
		`{{.State.Running}} {{.State.StartedAt}} {{.Id}} {{index .Config.Labels "`+clusterLabel+`"}}`, NodeContainer)
	if err != nil {
		if noSuchObject(err) {
			return node{}, nil
		}
		return node{}, fmt.Errorf("docker inspect %s: %w", NodeContainer, err)
	}
	out = strings.TrimRight(out, "\r\n")
	bad := fmt.Errorf("docker inspect %s answered %q, not its state, start, ID and label", NodeContainer, out)
	f := strings.SplitN(out, " ", 4)
	if len(f) != 4 || f[2] == "" {
		return node{}, bad
	}
	n := node{ID: f[2], Label: f[3]}
	switch f[0] {
	case "true":
		n.State = Running
	case "false":
		n.State = Stopped
	default:
		return node{}, bad
	}
	if n.Started, err = time.Parse(time.RFC3339Nano, f[1]); err != nil {
		return node{}, bad
	}
	return n, nil
}

// noSuchObject reports whether err is docker's answer for a container that
// does not exist. Its wording and case differ between versions.
func noSuchObject(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "no such object") || strings.Contains(s, "no such container")
}
