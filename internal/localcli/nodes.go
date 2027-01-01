package localcli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"k8s.io/apimachinery/pkg/util/duration"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/install"
)

const (
	// connectTimeout bounds reading the console's token and opening the
	// port-forward; nodesTimeout the request.
	connectTimeout = 30 * time.Second
	nodesTimeout   = 30 * time.Second
	// maxNodesAnswer bounds the console's answer.
	maxNodesAnswer = 8 << 20
	// fewClasses is up to how many node classes the table shows all;
	// past it, only those with nodes.
	fewClasses = 10
	// idleWarnAfter is how long a class with GPUs may be idle before
	// status warns: autoscalers commonly wait some 10 minutes.
	idleWarnAfter = 15 * time.Minute
)

// readNodeClasses is GET /api/nodeclasses of the console of the cluster
// target; a variable, so that tests reach no cluster.
var readNodeClasses = func(ctx context.Context, target *install.KubeTarget) ([]byte, error) {
	consolecli.QuietClientGo()
	cfg, err := target.RESTConfig()
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	token, err := consolecli.ReadToken(cctx, cfg, target.Local)
	if err != nil {
		return nil, err
	}
	fw, err := (&consolecli.KubeForwarder{Config: cfg, Local: target.Local}).Open(cctx)
	if err != nil {
		return nil, err
	}
	defer fw.Stop()
	return getNodeClasses(ctx, "http://"+fw.Addr, token)
}

func getNodeClasses(ctx context.Context, base, token string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, nodesTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/nodeclasses", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return nil, fmt.Errorf("the console: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxNodesAnswer))
	if err != nil {
		return nil, fmt.Errorf("reading the console's answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(b, &e) != nil || e.Error == "" {
			e.Error = http.StatusText(resp.StatusCode)
		}
		return nil, fmt.Errorf("the console: %s (HTTP %d)", clean(e.Error), resp.StatusCode)
	}
	return b, nil
}

// nodeClass is an entry of the console's answer. Nodes is nil from a
// console that does not count them, or cannot.
type nodeClass struct {
	Name                string           `json:"name"`
	Nodes               *int             `json:"nodes"`
	Ready               int              `json:"ready"`
	GPUs                int64            `json:"gpus"`
	ExtendedResources   map[string]int64 `json:"extendedResources"`
	OldestNodeCreatedAt *time.Time       `json:"oldestNodeCreatedAt"`
	BusyNodes           *int             `json:"busyNodes"`
	IdleSince           *time.Time       `json:"idleSince"`
}

// printNodes prints the worker coordinators, if there are any, and the
// table of the node classes in body, the console's answer, and a warning per class whose GPUs have been idle for long.
func printNodes(body []byte, out io.Writer) error {
	var a struct {
		NodeClasses  []nodeClass `json:"nodeClasses"`
		OtherNodes   *int        `json:"otherNodes"`
		NodesAsOf    *time.Time  `json:"nodesAsOf"`
		NodesMessage string      `json:"nodesMessage"`
		// Coordinators is nil without worker coordinators, and from a
		// console that does not count them.
		Coordinators *struct {
			Workers  int `json:"workers"`
			Machines int `json:"machines"`
			Base     int `json:"base"`
		} `json:"coordinators"`
	}
	if err := json.Unmarshal(body, &a); err != nil {
		return fmt.Errorf("the console's answer: %w", err)
	}
	if a.NodesAsOf == nil {
		if a.NodesMessage == "" {
			return errors.New("this version of Runnel does not count nodes")
		}
		return errors.New(clean(a.NodesMessage))
	}
	if c := a.Coordinators; c != nil {
		fmt.Fprintf(out, "Coordinators: %s on %s, %d base\n", count(c.Workers, "worker coordinator"), count(c.Machines, "machine"), c.Base)
	}
	fmt.Fprintln(out)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE CLASS\tNODES\tGPUS\tOLDEST\tIDLE SINCE")
	var warnings []string
	hidden := 0
	for _, c := range a.NodeClasses {
		if c.Nodes == nil {
			continue
		}
		if *c.Nodes == 0 && len(a.NodeClasses) > fewClasses {
			hidden++
			continue
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", clean(c.Name), c.nodes(), c.gpus(), age(c.OldestNodeCreatedAt, *a.NodesAsOf), c.idle(*a.NodesAsOf))
		if w := c.warning(*a.NodesAsOf); w != "" {
			warnings = append(warnings, w)
		}
	}
	if a.OtherNodes != nil && *a.OtherNodes > 0 {
		fmt.Fprintf(tw, "(other)\t%d\n", *a.OtherNodes)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if hidden > 0 {
		fmt.Fprintf(out, "%d more node classes have no nodes.\n", hidden)
	}
	if a.NodesMessage != "" {
		fmt.Fprintf(out, "Note: %s\n", clean(a.NodesMessage))
	}
	for _, w := range warnings {
		fmt.Fprintln(out, w)
	}
	return nil
}

// count is n things: "1 machine", "3 machines".
func count(n int, thing string) string {
	if n != 1 {
		thing += "s"
	}
	return fmt.Sprintf("%d %s", n, thing)
}

func (c *nodeClass) nodes() string {
	if c.Ready < *c.Nodes {
		return fmt.Sprintf("%d (%d ready)", *c.Nodes, c.Ready)
	}
	return fmt.Sprint(*c.Nodes)
}

// devices are the extended resources but GPUs, by name.
func (c *nodeClass) devices() []string {
	var out []string
	for name := range c.ExtendedResources {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func (c *nodeClass) gpus() string {
	var parts []string
	if c.GPUs > 0 {
		parts = append(parts, fmt.Sprint(c.GPUs))
	}
	for _, name := range c.devices() {
		parts = append(parts, fmt.Sprintf("%d %s", c.ExtendedResources[name], clean(name)))
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ", ")
}

func (c *nodeClass) idle(now time.Time) string {
	switch {
	case *c.Nodes == 0:
		return "-"
	case c.BusyNodes != nil && *c.BusyNodes > 0:
		return fmt.Sprintf("in use (%d of %d)", *c.BusyNodes, *c.Nodes)
	case c.IdleSince == nil:
		return "unknown"
	}
	return age(c.IdleSince, now) + " ago"
}

func (c *nodeClass) warning(now time.Time) string {
	what := "GPU nodes"
	if c.GPUs == 0 {
		names := c.devices()
		if len(names) == 0 {
			return ""
		}
		what = "nodes with " + clean(strings.Join(names, ", "))
	}
	if *c.Nodes == 0 || c.IdleSince == nil || now.Sub(*c.IdleSince) <= idleWarnAfter {
		return ""
	}
	return fmt.Sprintf("WARNING: %s of class %s idle for %s: the cluster's autoscaler normally removes them after its own delay; "+
		"check what holds them (a minimum number of nodes, or other pods on them).", what, clean(c.Name), age(c.IdleSince, now))
}

// age is how long before now t was, as kubectl writes it: "42m", "3h12m".
func age(t *time.Time, now time.Time) string {
	if t == nil {
		return "-"
	}
	return duration.HumanDuration(max(0, now.Sub(*t)))
}

// clean is s, which came from the cluster, without control characters.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
}
