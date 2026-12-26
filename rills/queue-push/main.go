// Command queue-push is the queue-push rill: a sink that pushes each input
// row as an item of a Queue, with the client `runnel queue push` uses
// (package queuecli), connected the way it connects inside a pipeline's
// pod.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"runnel.stream/runnel/internal/queuecli"
	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Queue string `json:"queue"`
	// Namespace is the queue's namespace; absent: the pod's.
	Namespace string `json:"namespace"`
	// Param: a row is plain text, the value of this parameter; absent: a
	// row is a JSON object, the item's params.
	Param    string `json:"param"`
	KeyField string `json:"keyField"`
	NoKeys   bool   `json:"noKeys"`
	// Wait: after the last row, wait until the queue is idle and fail
	// when an item of this push failed.
	Wait        bool   `json:"wait"`
	WaitTimeout string `json:"waitTimeout"`
}

// options are what main fixes and tests change.
type options struct {
	configPath string
	getenv     func(string) string
	// conn are connection flags added to the push; none inside a pod.
	conn []string
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, options{configPath: rill.ConfigPath, getenv: os.Getenv}, os.Stdin, os.Stdout, os.Stderr))
}

// run pushes stdin's rows. The client's report goes to stderr (the log): a
// sink writes no rows. The client stops on the same signals as ctx (it
// prints what it pushed); a stopped node exits 0 like the other rills.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		fmt.Fprintf(stderr, "queue-push: %v\n", err)
		return 1
	}
	a, err := args(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "queue-push: %v\n", err)
		return 1
	}
	code := queuecli.Main(append(a, o.conn...), stdin, stderr, stderr, o.getenv)
	if code != 0 && ctx.Err() != nil {
		fmt.Fprintln(stderr, "queue-push: stopped")
		return 0
	}
	if code != 0 {
		// The client's codes: 1 an item or line failed, 2 usage, 3 the
		// coordinator unreachable. The node fails with 1 for each.
		fmt.Fprintf(stderr, "queue-push: the push ended with code %d\n", code)
		return 1
	}
	return 0
}

// args are the client's arguments for cfg.
func args(cfg config) ([]string, error) {
	if cfg.Queue == "" {
		return nil, errors.New("config: queue is required")
	}
	for name, v := range map[string]string{"queue": cfg.Queue, "namespace": cfg.Namespace, "param": cfg.Param, "keyField": cfg.KeyField} {
		if strings.HasPrefix(v, "-") {
			return nil, fmt.Errorf("config: %s %q must not start with -", name, v)
		}
	}
	if cfg.KeyField != "" && cfg.NoKeys {
		return nil, errors.New("config: keyField and noKeys exclude each other")
	}
	if cfg.KeyField != "" && cfg.Param != "" {
		return nil, errors.New("config: keyField reads a JSON row; with param a row is plain text")
	}
	if cfg.WaitTimeout != "" {
		if !cfg.Wait {
			return nil, errors.New("config: waitTimeout needs wait")
		}
		if d, err := time.ParseDuration(cfg.WaitTimeout); err != nil || d < 0 {
			return nil, fmt.Errorf("config: waitTimeout %q is not a duration such as 30m", cfg.WaitTimeout)
		}
	}
	a := []string{"queue", "push", cfg.Queue, "-f", "-"}
	if cfg.Param != "" {
		a = append(a, "--param", cfg.Param)
	}
	if cfg.KeyField != "" {
		a = append(a, "--key-field", cfg.KeyField)
	}
	if cfg.NoKeys {
		a = append(a, "--no-keys")
	}
	if cfg.Wait {
		a = append(a, "--wait")
	}
	if cfg.WaitTimeout != "" {
		a = append(a, "--wait-timeout", cfg.WaitTimeout)
	}
	if cfg.Namespace != "" {
		a = append(a, "--namespace", cfg.Namespace)
	}
	return a, nil
}
