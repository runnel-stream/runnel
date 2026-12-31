// Package democli is `runnel demo`: a Run on the cluster of `runnel up`
// that loses one of its pods halfway and goes on, with a check afterwards
// that no row was lost and none came twice.
package democli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/recipecli"
)

const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

const usage = `runnel demo shows a Run that survives the loss of a pod.

Usage:
  runnel demo [--rows N]

It works on the cluster of runnel up and on no other. In project demo,
environment dev, it starts a Run of three nodes: orders writes N numbered
rows, work marks each row, end takes them. Halfway it deletes the pod of
work without warning, as a machine that is taken away would. Runnel starts
the node again and it goes on from the row it had reached. At the end the
command reads what work wrote and checks that every row is there once, in
order.

Watch it in the console meanwhile: runnel console --local

Flags:
`

// The demo's place and pipeline.
const (
	project  = "demo"
	env      = "dev"
	pipeline = "survive"
	source   = "orders"
	victim   = "work"
	port     = "output"
	delayMs  = 20
)

var rills = []string{"mock@0.1.1", "js@0.2.1", "devnull@0.1.0"}

// Variables, so that tests reach no cluster and do not wait.
var (
	pollEvery = 500 * time.Millisecond
	// killAfter is how long work writes before its pod is deleted.
	killAfter = 15 * time.Second
	runWait   = 15 * time.Minute
	open      = func(ctx context.Context, stderr io.Writer) (session, func(), error) {
		s, err := recipecli.Open(ctx, local.ClusterFlags{Local: true}, stderr)
		if err != nil {
			return nil, nil, err
		}
		return s, s.Close, nil
	}
	deletePods = deleteNodePods
)

// session is what the demo asks of the console.
type session interface {
	StartPipeline(ctx context.Context, project, env, name string, spec map[string]any, rills []string, stdout io.Writer) (string, error)
	Run(ctx context.Context, project, env, run string) (recipecli.RunState, bool, error)
	Stream(ctx context.Context, project, env, run, node, port string) ([]byte, error)
}

type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

// Main runs `runnel demo args…` and returns the exit code.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	err := run(ctx, args, stdout, stderr)
	var ue *usageError
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return exitOK
	case errors.As(err, &ue):
		fmt.Fprintf(stderr, "runnel demo: %s\nRun 'runnel demo --help' for usage.\n", ue.msg)
		return exitUsage
	case ctx.Err() != nil:
		fmt.Fprintln(stderr, "runnel demo: interrupted; the Run goes on, see it in the console")
		return exitFailed
	default:
		fmt.Fprintf(stderr, "runnel demo: %v\n", err)
		return exitFailed
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	rows := 3000
	fs := flag.NewFlagSet("runnel demo", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.IntVar(&rows, "rows", rows, "how many rows orders writes, 1000 to 20000; a row takes 20 ms")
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
	// Fewer rows end before the pod is deleted; more do not fit the answer
	// the check reads.
	if rows < 1000 || rows > 20000 {
		return &usageError{"--rows must be 1000 to 20000"}
	}

	consolecli.QuietClientGo()
	s, closeSession, err := open(ctx, stderr)
	if err != nil {
		return err
	}
	defer closeSession()

	fmt.Fprintf(stdout, "Starting a Run of three nodes in project %s, environment %s: %s writes %s rows, %s marks each, end takes them\n", project, env, source, thousands(rows), victim)
	name, err := s.StartPipeline(ctx, project, env, pipeline, spec(rows), rills, stdout)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Run %s started (about %s). Watch it: runnel console --local\n", name, (time.Duration(rows*delayMs) * time.Millisecond).Round(10*time.Second))

	state, err := wait(ctx, s, name, "the node "+victim+" to write", func(r recipecli.RunState) bool { return r.Node(victim).Wrote() > 0 })
	if err != nil {
		return err
	}
	if !state.Ended() {
		fmt.Fprintf(stdout, "%s is writing; its pod is deleted in %s\n", victim, killAfter.Round(time.Second))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(killAfter):
		}
		if state, _, err = s.Run(ctx, project, env, name); err != nil {
			return err
		}
	}
	if state.Ended() {
		return fmt.Errorf("run %s ended (%s) before the pod could be deleted: %s", name, state.Phase, strings.TrimSpace(state.Message))
	}
	before := state.Node(victim)
	killed, err := deletePods(ctx, state.Namespace, name, victim)
	if err != nil {
		return err
	}
	if len(killed) == 0 {
		return fmt.Errorf("the node %s of run %s has no pod to delete", victim, name)
	}
	fmt.Fprintf(stdout, "Deleted pod %s without warning, after %s had written %s\n", strings.Join(killed, ", "), victim, size(before.Wrote()))

	said := ""
	state, err = wait(ctx, s, name, "run "+name+" to end", func(r recipecli.RunState) bool {
		n := r.Node(victim)
		// One line per change of phase or attempt: the story, not a meter.
		if line := fmt.Sprintf("%s: %s, attempt %d", victim, n.Phase, n.Attempt); line != said && n.Phase != "" && !r.Ended() {
			said = line
			fmt.Fprintf(stdout, "  %s, has written %s\n", line, size(n.Wrote()))
		}
		return r.Ended()
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Run %s %s\n", name, state.Phase)
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	for _, n := range state.Nodes {
		fmt.Fprintf(tw, "  %s\t%s\tattempt %d\twrote %s\n", n.ID, n.Phase, n.Attempt, size(n.Wrote()))
	}
	_ = tw.Flush()
	if state.Phase != "succeeded" {
		return fmt.Errorf("run %s %s: %s", name, state.Phase, strings.TrimSpace(state.Message))
	}

	out, err := s.Stream(ctx, project, env, name, victim, port)
	if err != nil {
		return fmt.Errorf("reading what %s wrote: %w", victim, err)
	}
	if err := check(out, rows); err != nil {
		return fmt.Errorf("the check failed: %w", err)
	}
	fmt.Fprintf(stdout, "Checked what %s wrote: rows 1 to %s, each once and in order. None lost, none twice.\n", victim, thousands(rows))
	return nil
}

// spec is the demo's Pipeline. mock's generated rows depend only on their
// number, so the rows are the same on every attempt.
func spec(rows int) map[string]any {
	return map[string]any{
		"apiVersion": names.APIGroup + "/v1alpha1",
		"kind":       "Pipeline",
		"metadata":   map[string]any{"name": pipeline},
		"spec": map[string]any{
			"nodes": []any{
				map[string]any{"id": source, "rill": rills[0], "config": map[string]any{
					"delayMs":  delayMs,
					"generate": map[string]any{"count": rows, "fields": map[string]any{"id": "seq", "customer": "string", "total": "float"}},
				}},
				map[string]any{"id": victim, "rill": rills[1], "config": map[string]any{
					"code": "function transform(row) {\n  row.seen = true;\n  return row;\n}\n",
				}},
				map[string]any{"id": "end", "rill": rills[2]},
			},
			"edges": []any{
				map[string]any{"from": source, "to": victim},
				map[string]any{"from": victim, "to": "end"},
			},
		},
	}
}

// wait reads the Run until done says so or the Run has ended.
func wait(ctx context.Context, s session, name, what string, done func(recipecli.RunState) bool) (recipecli.RunState, error) {
	deadline := time.Now().Add(runWait)
	for {
		state, found, err := s.Run(ctx, project, env, name)
		if err != nil {
			return state, err
		}
		if found && (done(state) || state.Ended()) {
			return state, nil
		}
		if time.Now().After(deadline) {
			return state, fmt.Errorf("gave up waiting for %s: %s", what, strings.TrimSpace(state.Phase+" "+state.Message))
		}
		select {
		case <-ctx.Done():
			return state, ctx.Err()
		case <-time.After(pollEvery):
		}
	}
}

// check reads the rows work wrote and says whether they are rows 1 to n,
// each once, in order, and each marked.
func check(out []byte, n int) error {
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	want := 1
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var row struct {
			ID   int  `json:"id"`
			Seen bool `json:"seen"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return fmt.Errorf("line %d is no JSON row: %w", want, err)
		}
		switch {
		case row.ID < want:
			return fmt.Errorf("row %d came twice", row.ID)
		case row.ID > want:
			return fmt.Errorf("row %d is missing (after it comes %d)", want, row.ID)
		case !row.Seen:
			return fmt.Errorf("row %d is not marked", row.ID)
		}
		want++
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if want-1 != n {
		return fmt.Errorf("%d rows of %d are there: the last ones are missing", want-1, n)
	}
	return nil
}

// deleteNodePods deletes the pods of a node of a Run in the local cluster,
// with no grace period, and returns their names. It reaches the cluster of
// runnel up and no other: the target is the guarded one.
func deleteNodePods(ctx context.Context, namespace, run, node string) ([]string, error) {
	path, err := local.KubeconfigPath()
	if err != nil {
		return nil, err
	}
	target, err := local.Target(path)
	if err != nil {
		return nil, err
	}
	cfg, err := target.RESTConfig()
	if err != nil {
		return nil, err
	}
	cfg.WarningHandler = rest.NoWarnings{}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	sel := fmt.Sprintf("%s=%s,%s=%s", names.LabelRun, run, names.LabelNode, node)
	pods, err := cs.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, fmt.Errorf("list the pods of node %s: %w", node, err)
	}
	var killed []string
	now := int64(0)
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil {
			continue
		}
		if err := cs.CoreV1().Pods(namespace).Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &now}); err != nil {
			return killed, fmt.Errorf("delete the pod %s: %w", p.Name, err)
		}
		killed = append(killed, p.Name)
	}
	return killed, nil
}

func size(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f KiB", float64(n)/1024)
}

// thousands writes n with a comma between each three digits.
func thousands(n int) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
