// Package recipecli is `runnel recipe`: it lists the ready-made pipelines
// that ship with this binary (package recipes), shows one, saves one's files
// to a folder to change, and applies one, or such a folder, to an
// environment over the console's API: its rills installed when asked, its
// objects written to the environment's Bundle, and what a person still has
// to make (Credentials, Secrets) named. It reaches the console as
// `runnel runs` does: a port-forward and the bearer token of its Secret,
// read with the user's kubeconfig and never printed.
package recipecli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/recipes"
)

const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

// Bounds of the work against the console.
const (
	connectTimeout = 30 * time.Second // reading the token and opening the port-forward
	requestTimeout = 60 * time.Second // one request
	maxAnswer      = 4 << 20          // bytes of an answer read
	applyWaitSecs  = 20               // how long one write waits for the applier
)

// Waits; variables so that tests need not sit through them.
var (
	envWait     = 3 * time.Minute  // a new environment to be Ready
	installWait = 5 * time.Minute  // one rill to be installed (its image is pulled)
	applyWait   = 2 * time.Minute  // one object to be applied
	runWait     = 30 * time.Minute // a Run started with --run to end
	pollEvery   = 2 * time.Second
)

const usage = `runnel recipe lists the ready-made pipelines that ship with Runnel, shows one,
saves its files to change, and applies it to an environment. apply reaches
the console with your kubeconfig, or with --local the cluster of runnel up.

  runnel recipe list [-o table|json]
  runnel recipe show NAME [--yaml | -o json]
  runnel recipe save NAME [--dir DIR]
  runnel recipe apply NAME|DIR --project P --env E [--create] [--install-rills]
      [--set NODE.FIELD=VALUE]... [--run [--param KEY=VALUE]...]
      [--start-schedule] [--dry-run]

The hosts, buckets, tables and credential names in a recipe are examples.
To use your own: save the recipe, change the files, and apply the folder
(a DIR is an argument with a slash in it, as ./api-to-postgres). For a few
values --set is enough: --set write.host=db.internal sets host in the config
of the node write, and --set fetch.params.limit=50 a field below. A VALUE
that reads as JSON (a number, true, [1,2], "50") is that value, anything
else is text.

--run starts a Run once everything is applied and waits until it has ended;
the exit code is 1 when it did not succeed. It starts nothing while the
pipeline is not valid or a Credential is missing. The Run gets the recipe's
params.json, with each --param over it.

apply writes the recipe's Pipeline, then its Queue, Schedule and Notifier
when it has them, and says what the pipeline still needs from you: the
Credentials its nodes name that do not exist yet. A Notifier whose Secret
(the webhook URL) is not set in the console yet is left out and named: set
the Secret and apply again; applying twice is harmless. --create makes
the project and environment when they are missing. --install-rills installs
the rills the pipeline names from the starter registry; without it apply
stops and names the ones that are missing. A Schedule is applied suspended,
so that nothing fires before the credentials are there; --start-schedule
applies it as written. --dry-run prints the objects and changes nothing.

Flags:
`

type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return &usageError{fmt.Sprintf(format, a...)} }

type options struct {
	cluster               local.ClusterFlags
	project, env, dir     string
	output                string
	yaml, create, rills   bool
	startSchedule, dryRun bool
	run                   bool
	sets, params          stringList
}

// stringList is a repeatable flag.
type stringList []string

func (l *stringList) String() string     { return strings.Join(*l, ",") }
func (l *stringList) Set(v string) error { *l = append(*l, v); return nil }

func flags(o *options) *flag.FlagSet {
	fs := flag.NewFlagSet("runnel recipe", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o.cluster.Register(fs)
	fs.StringVar(&o.project, "project", "", "apply: the project")
	fs.StringVar(&o.env, "env", "", "apply: the environment")
	fs.StringVar(&o.dir, "dir", "", "save: the folder to write (default: ./NAME)")
	fs.StringVar(&o.output, "output", "", "list: table or json; show: text or json")
	fs.StringVar(&o.output, "o", "", "short for --output")
	fs.BoolVar(&o.yaml, "yaml", false, "show: only the objects, as YAML")
	fs.BoolVar(&o.create, "create", false, "apply: make the project and the environment when they are missing")
	fs.BoolVar(&o.rills, "install-rills", false, "apply: install the rills that are missing, from the starter registry")
	fs.BoolVar(&o.startSchedule, "start-schedule", false, "apply: apply the Schedule as written, not suspended")
	fs.Var(&o.sets, "set", "apply: NODE.FIELD=VALUE, a value in a node's config; may be repeated")
	fs.BoolVar(&o.run, "run", false, "apply: start a Run and wait until it has ended")
	fs.Var(&o.params, "param", "apply --run: KEY=VALUE, a param of the Run; may be repeated")
	fs.BoolVar(&o.dryRun, "dry-run", false, "apply: print the objects and change nothing")
	return fs
}

// Main runs `runnel recipe args…` and returns the exit code.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return exitCode(run(ctx, args, connect, stdout, stderr), stdout, stderr)
}

func exitCode(err error, stdout, stderr io.Writer) int {
	var ue *usageError
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, usage)
		var o options
		fs := flags(&o)
		fs.SetOutput(stdout)
		fs.PrintDefaults()
		return exitOK
	case errors.As(err, &ue):
		fmt.Fprintf(stderr, "runnel recipe: %s\nRun 'runnel recipe --help' for usage.\n", ue.msg)
		return exitUsage
	case err != nil:
		fmt.Fprintf(stderr, "runnel recipe: %v\n", err)
		return exitFailed
	}
	return exitOK
}

// connectFunc reaches the console: a client and the function that closes
// the connection.
type connectFunc func(ctx context.Context, o *options, stderr io.Writer) (*Client, func(), error)

func connect(ctx context.Context, o *options, stderr io.Writer) (*Client, func(), error) {
	consolecli.QuietClientGo()
	target, err := o.cluster.Target()
	if err != nil {
		return nil, nil, err
	}
	fmt.Fprintf(stderr, "Context %s (cluster %s)\n", target.Name, target.Server)
	cfg, err := target.RESTConfig()
	if err != nil {
		return nil, nil, err
	}
	cfg.WarningHandler = rest.NoWarnings{}
	cctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	tok, err := consolecli.ReadToken(cctx, cfg, target.Local)
	if err != nil {
		return nil, nil, err
	}
	fw, err := (&consolecli.KubeForwarder{Config: cfg, Local: target.Local}).Open(cctx)
	if err != nil {
		return nil, nil, err
	}
	return &Client{Base: "http://" + fw.Addr, Token: tok, HTTP: &http.Client{}}, fw.Stop, nil
}

func run(ctx context.Context, args []string, conn connectFunc, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usagef("give a command: list, show, save or apply")
	}
	cmd, args := args[0], args[1:]
	switch cmd {
	case "help", "-h", "-help", "--help":
		return flag.ErrHelp
	case "list", "show", "save", "apply":
	default:
		if strings.HasPrefix(cmd, "-") {
			return usagef("give a command first: list, show, save or apply")
		}
		return usagef("unknown command %q", "recipe "+cmd)
	}
	var o options
	fs := flags(&o)
	// NAME may come before the flags or after them.
	var rest []string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		rest, args = append(rest, args[0]), args[1:]
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usagef("%v", err)
	}
	if err := o.cluster.Check(); err != nil {
		return usagef("%v", err)
	}
	rest = append(rest, fs.Args()...)
	if cmd == "list" {
		if len(rest) > 0 {
			return usagef("unexpected argument %q", rest[0])
		}
		return list(o.output, stdout)
	}
	if len(rest) == 0 {
		return usagef("%s needs a recipe's name; 'runnel recipe list' prints them", cmd)
	}
	if len(rest) > 1 {
		return usagef("unexpected argument %q", rest[1])
	}
	switch cmd {
	case "show":
		r, err := named(rest[0])
		if err != nil {
			return err
		}
		return show(r, &o, stdout)
	case "save":
		r, err := named(rest[0])
		if err != nil {
			return err
		}
		return save(r, o.dir, stdout)
	}
	r, err := source(rest[0])
	if err != nil {
		return err
	}
	objs, err := objects(r, o.startSchedule)
	if err != nil {
		return err
	}
	if err := applySets(objs, o.sets); err != nil {
		return err
	}
	if len(o.params) > 0 && !o.run {
		return usagef("--param is for --run")
	}
	runParams, err := paramsOf(r.Params, o.params)
	if err != nil {
		return err
	}
	if o.dryRun {
		if o.run {
			return usagef("--dry-run starts no Run: leave --run out")
		}
		return printObjects(objs, stdout)
	}
	if o.project == "" || o.env == "" {
		return usagef("apply needs --project and --env")
	}
	c, stop, err := conn(ctx, &o, stderr)
	if err != nil {
		return err
	}
	defer stop()
	return apply(ctx, c, r, objs, runParams, &o, stdout)
}

// named is the built-in recipe of that name.
func named(name string) (recipes.Recipe, error) {
	if r, ok := recipes.Get(name); ok {
		return r, nil
	}
	var names []string
	for _, r := range recipes.All() {
		names = append(names, r.Name)
	}
	return recipes.Recipe{}, usagef("no recipe %q: the recipes are %s", name, strings.Join(names, ", "))
}

// source is what apply was given: a folder when the argument has a path
// separator in it or is "." or "..", else a built-in recipe.
func source(arg string) (recipes.Recipe, error) {
	if !strings.ContainsAny(arg, `/\`) && arg != "." && arg != ".." {
		return named(arg)
	}
	r, err := recipes.FromDir(arg)
	if err != nil {
		return recipes.Recipe{}, fmt.Errorf("the folder %s: %w", arg, err)
	}
	return r, nil
}

// --- list, show, save ---

func list(output string, stdout io.Writer) error {
	all := recipes.All()
	switch output {
	case "json":
		type head struct {
			Name    string   `json:"name"`
			Title   string   `json:"title"`
			Summary string   `json:"summary"`
			Rills   []string `json:"rills"`
			Objects []string `json:"objects"`
		}
		out := make([]head, len(all))
		for i, r := range all {
			out[i] = head{Name: r.Name, Title: r.Title, Summary: r.Summary, Rills: r.Rills, Objects: kinds(r)}
		}
		return writeJSON(stdout, out)
	case "", "table":
	default:
		return usagef("--output %q: give table or json", output)
	}
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tOBJECTS\tSUMMARY")
	for _, r := range all {
		fmt.Fprintf(tw, "%s\t%s\t%s\n", r.Name, strings.Join(kinds(r), ","), r.Summary)
	}
	return tw.Flush()
}

func kinds(r recipes.Recipe) []string {
	out := make([]string, len(r.Objects))
	for i, o := range r.Objects {
		out[i] = o.Kind
	}
	return out
}

func show(r recipes.Recipe, o *options, stdout io.Writer) error {
	switch o.output {
	case "json":
		return writeJSON(stdout, r)
	case "", "text":
	default:
		return usagef("--output %q: give text or json", o.output)
	}
	if !o.yaml {
		fmt.Fprintln(stdout, strings.TrimRight(r.Readme, "\n"))
		fmt.Fprintln(stdout)
	}
	for i, obj := range r.Objects {
		if i > 0 || !o.yaml {
			fmt.Fprintln(stdout, "---")
		}
		fmt.Fprintf(stdout, "# %s\n%s\n", obj.File, strings.TrimRight(obj.YAML(), "\n"))
	}
	if len(r.Params) > 0 && !o.yaml {
		fmt.Fprintf(stdout, "---\n# params.json: params to start a Run with\n%s\n", r.Params)
	}
	return nil
}

// save writes the recipe's files to dir, which it makes; it overwrites no
// file.
func save(r recipes.Recipe, dir string, stdout io.Writer) error {
	if dir == "" {
		dir = r.Name
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	type file struct{ name, text string }
	out := []file{{"README.md", r.Readme}}
	for _, o := range r.Objects {
		out = append(out, file{o.File, o.YAML()})
	}
	if len(r.Params) > 0 {
		out = append(out, file{"params.json", string(r.Params) + "\n"})
	}
	for _, f := range out {
		if _, err := os.Lstat(filepath.Join(dir, f.name)); err == nil {
			return fmt.Errorf("%s exists already; give another --dir or remove it", filepath.Join(dir, f.name))
		}
	}
	for _, f := range out {
		if err := os.WriteFile(filepath.Join(dir, f.name), []byte(f.text), 0o644); err != nil {
			return err
		}
		fmt.Fprintln(stdout, filepath.Join(dir, f.name))
	}
	arg := filepath.ToSlash(dir)
	if !strings.Contains(arg, "/") {
		arg = "./" + arg
	}
	fmt.Fprintf(stdout, "\nChange the files, then: runnel recipe apply %s --project P --env E\n", arg)
	return nil
}

// --- apply ---

// object is one object of a recipe as apply writes it.
type object struct {
	Kind, Name string
	JSON       map[string]any
	// Suspended is true for a Schedule that apply suspended.
	Suspended bool
}

// objects are the recipe's objects as apply writes them: a Schedule
// suspended unless asked otherwise.
func objects(r recipes.Recipe, startSchedule bool) ([]object, error) {
	var out []object
	for _, ro := range r.Objects {
		o := object{Kind: ro.Kind, Name: ro.Name}
		if err := json.Unmarshal(ro.Object, &o.JSON); err != nil {
			return nil, fmt.Errorf("%s: %w", ro.File, err)
		}
		if o.Name == "" {
			return nil, fmt.Errorf("%s: metadata.name is missing", ro.File)
		}
		if o.Kind == "Schedule" && !startSchedule {
			spec, _ := o.JSON["spec"].(map[string]any)
			if spec == nil {
				spec = map[string]any{}
				o.JSON["spec"] = spec
			}
			if s, _ := spec["suspend"].(bool); !s {
				spec["suspend"], o.Suspended = true, true
			}
		}
		out = append(out, o)
	}
	return out, nil
}

func printObjects(objs []object, stdout io.Writer) error {
	out := make([]map[string]any, len(objs))
	for i, o := range objs {
		out[i] = o.JSON
	}
	return writeJSON(stdout, out)
}

// needs are the names a pipeline's nodes and a Notifier take from the
// cluster: Credentials (node credentials maps) and Secrets (a Notifier's
// secretRef), each sorted.
func needs(objs []object) (creds, secrets []string) {
	for _, o := range objs {
		spec, _ := o.JSON["spec"].(map[string]any)
		switch o.Kind {
		case "Pipeline":
			nodes, _ := spec["nodes"].([]any)
			for _, n := range nodes {
				node, _ := n.(map[string]any)
				m, _ := node["credentials"].(map[string]any)
				for _, v := range m {
					if s, _ := v.(string); s != "" && !slices.Contains(creds, s) {
						creds = append(creds, s)
					}
				}
			}
		case "Notifier":
			ref, _ := spec["secretRef"].(map[string]any)
			if s, _ := ref["name"].(string); s != "" && !slices.Contains(secrets, s) {
				secrets = append(secrets, s)
			}
		}
	}
	slices.Sort(creds)
	slices.Sort(secrets)
	return creds, secrets
}

// applySets writes each NODE.FIELD=VALUE of --set into the config of that
// node of the Pipeline.
func applySets(objs []object, sets []string) error {
	if len(sets) == 0 {
		return nil
	}
	var nodes []any
	for _, o := range objs {
		if o.Kind == "Pipeline" {
			spec, _ := o.JSON["spec"].(map[string]any)
			nodes, _ = spec["nodes"].([]any)
		}
	}
	for _, set := range sets {
		key, value, ok := strings.Cut(set, "=")
		id, path, dot := strings.Cut(key, ".")
		if !ok || !dot || id == "" || path == "" {
			return usagef("--set %q: write NODE.FIELD=VALUE, as write.host=db.internal", set)
		}
		var node map[string]any
		var ids []string
		for _, n := range nodes {
			m, _ := n.(map[string]any)
			nid, _ := m["id"].(string)
			ids = append(ids, nid)
			if nid == id {
				node = m
			}
		}
		if node == nil {
			return usagef("--set %q: no node %q; the nodes are %s", set, id, strings.Join(ids, ", "))
		}
		at, _ := node["config"].(map[string]any)
		if at == nil {
			at = map[string]any{}
			node["config"] = at
		}
		fields := strings.Split(path, ".")
		for i, f := range fields[:len(fields)-1] {
			if f == "" {
				return usagef("--set %q: an empty field name", set)
			}
			next, isMap := at[f].(map[string]any)
			if _, there := at[f]; there && !isMap {
				return usagef("--set %q: %s of node %s is not an object", set, strings.Join(fields[:i+1], "."), id)
			}
			if next == nil {
				next = map[string]any{}
				at[f] = next
			}
			at = next
		}
		last := fields[len(fields)-1]
		if last == "" {
			return usagef("--set %q: an empty field name", set)
		}
		at[last] = valueOf(value)
	}
	return nil
}

// valueOf is a flag's VALUE: the JSON value it reads as, else its text.
func valueOf(s string) any {
	var v any
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	if dec.Decode(&v) == nil && !dec.More() {
		if _, err := dec.Token(); err == io.EOF {
			return v
		}
	}
	return s
}

// paramsOf are the params a Run is started with: the recipe's params.json
// with each KEY=VALUE of --param over it; nil when there are none.
func paramsOf(recipe json.RawMessage, sets []string) (map[string]any, error) {
	out := map[string]any{}
	if len(recipe) > 0 {
		dec := json.NewDecoder(bytes.NewReader(recipe))
		dec.UseNumber()
		if err := dec.Decode(&out); err != nil {
			return nil, fmt.Errorf("params.json: %w", err)
		}
	}
	for _, set := range sets {
		key, value, ok := strings.Cut(set, "=")
		if !ok || key == "" {
			return nil, usagef("--param %q: write KEY=VALUE", set)
		}
		out[key] = valueOf(value)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func apply(ctx context.Context, c *Client, r recipes.Recipe, objs []object, runParams map[string]any, o *options, stdout io.Writer) error {
	envPath := "/api/envs/" + url.PathEscape(o.project) + "/" + url.PathEscape(o.env)
	if err := ensureEnv(ctx, c, envPath, o, stdout); err != nil {
		return err
	}
	if err := ensureRills(ctx, c, r.Rills, o.rills, stdout); err != nil {
		return err
	}
	missingCreds, missingSecrets, err := missing(ctx, c, envPath, o.project, objs)
	if err != nil {
		return err
	}
	invalid := ""
	var skipped []object
	for _, obj := range objs {
		// The console refuses a Notifier whose Secret a person has not set
		// there, so it waits for the Secret; the rest is applied.
		if _, secrets := needs([]object{obj}); obj.Kind == "Notifier" && slices.ContainsFunc(secrets, func(s string) bool { return slices.Contains(missingSecrets, s) }) {
			skipped = append(skipped, obj)
			continue
		}
		// A Run is started only on the operator's word that the pipeline
		// is valid, so --run waits for it.
		res, err := put(ctx, c, envPath, obj, o.run && obj.Kind == "Pipeline")
		if err != nil {
			return err
		}
		line := fmt.Sprintf("%s %s applied", obj.Kind, obj.Name)
		if obj.Suspended {
			line += " (suspended)"
		}
		fmt.Fprintln(stdout, line)
		if obj.Kind == "Pipeline" && res.Valid != nil && !*res.Valid {
			invalid = res.ValidMessage
		}
	}
	fmt.Fprintln(stdout)
	if invalid != "" {
		fmt.Fprintf(stdout, "The pipeline is not valid yet: %s\n", invalid)
	}
	for _, m := range missingCreds {
		fmt.Fprintf(stdout, "Make the Credential %s and grant it to project %s: see 'runnel credential create --help'.\n", m, o.project)
	}
	for _, obj := range skipped {
		_, secrets := needs([]object{obj})
		fmt.Fprintf(stdout, "The Notifier %s is not applied: set the Secret %s (the webhook URL) in the console, under the environment's Notifiers, then apply again.\n", obj.Name, strings.Join(secrets, ", "))
	}
	for _, obj := range objs {
		if obj.Suspended {
			fmt.Fprintf(stdout, "The Schedule %s is suspended: after a Run has succeeded, apply again with --start-schedule or resume it in the console.\n", obj.Name)
		}
	}
	where := ""
	if o.cluster.Local {
		where = " --local"
	}
	if o.run {
		switch {
		case len(missingCreds) > 0:
			return fmt.Errorf("no Run is started: make the Credential %s first", strings.Join(missingCreds, ", "))
		case invalid != "":
			return errors.New("no Run is started: the pipeline is not valid")
		}
		return startRun(ctx, c, envPath, objs[0].Name, runParams, o, where, stdout)
	}
	fmt.Fprintf(stdout, "Start a Run with --run, in the console (runnel console%s) or let your agent do it (runnel mcp%s).\n", where, where)
	if len(r.Params) > 0 {
		fmt.Fprintf(stdout, "Params to start it with: %s\n", compact(r.Params))
	}
	return nil
}

// startRun starts a Run of the pipeline and waits until it has ended; a
// Run that did not succeed is an error.
func startRun(ctx context.Context, c *Client, envPath, pipeline string, runParams map[string]any, o *options, where string, stdout io.Writer) error {
	body := map[string]any{"pipeline": pipeline}
	if runParams != nil {
		body["params"] = runParams
	}
	code, answer, err := c.call(ctx, http.MethodPost, envPath+"/runs", body)
	if err != nil {
		return err
	}
	var started struct {
		Name string `json:"name"`
	}
	if code != http.StatusCreated || json.Unmarshal(answer, &started) != nil || started.Name == "" {
		return fmt.Errorf("starting a Run: %s", apiMessage(code, answer))
	}
	fmt.Fprintf(stdout, "Run %s started\n", started.Name)
	type node struct {
		ID    string `json:"id"`
		Phase string `json:"phase"`
		Ports []struct {
			Bytes int64 `json:"bytes"`
		} `json:"ports"`
	}
	var run struct {
		Phase     string `json:"phase"`
		Message   string `json:"message"`
		CreatedAt string `json:"createdAt"`
		StartedAt string `json:"startedAt"`
		EndedAt   string `json:"endedAt"`
		Nodes     []node `json:"nodes"`
	}
	said := ""
	runPath := envPath + "/runs/" + url.PathEscape(started.Name)
	err = waitFor(ctx, runWait, "run "+started.Name+" to end", func() (bool, string, error) {
		code, answer, err := c.call(ctx, http.MethodGet, runPath, nil)
		if err != nil {
			return false, "", err
		}
		if code != http.StatusOK {
			return false, apiMessage(code, answer), nil
		}
		if err := json.Unmarshal(answer, &run); err != nil {
			return false, "", fmt.Errorf("the console's answer: %w", err)
		}
		ended := run.Phase == "succeeded" || run.Phase == "failed" || run.Phase == "cancelled"
		if line := strings.TrimSpace(run.Phase + " " + run.Message); line != said && !ended {
			said = line
			fmt.Fprintf(stdout, "Run %s: %s\n", started.Name, line)
		}
		return ended, run.Phase + " " + run.Message, nil
	})
	at := fmt.Sprintf("%s --project %s --env %s%s", started.Name, o.project, o.env, where)
	if err != nil {
		return fmt.Errorf("%w; it may still be going: runnel runs get %s", err, at)
	}
	took := ""
	from := run.StartedAt
	if from == "" {
		from = run.CreatedAt
	}
	if s, err1 := time.Parse(time.RFC3339, from); err1 == nil {
		if e, err2 := time.Parse(time.RFC3339, run.EndedAt); err2 == nil {
			took = " in " + e.Sub(s).Round(time.Second).String()
		}
	}
	fmt.Fprintf(stdout, "Run %s %s%s\n", started.Name, run.Phase, took)
	failed := ""
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	for _, n := range run.Nodes {
		var wrote int64
		for _, p := range n.Ports {
			wrote += p.Bytes
		}
		fmt.Fprintf(tw, "  %s\t%s\twrote %s\n", n.ID, n.Phase, size(wrote))
		if failed == "" && n.Phase == "failed" {
			failed = n.ID
		}
	}
	_ = tw.Flush()
	if run.Phase != "succeeded" {
		hint := ""
		if failed != "" {
			hint = fmt.Sprintf("; its log: runnel runs logs %s --node %s", at, failed)
		}
		return fmt.Errorf("run %s %s: %s%s", started.Name, run.Phase, strings.TrimSpace(run.Message), hint)
	}
	fmt.Fprintf(stdout, "The rows each node wrote are in the console (runnel console%s), under the Run; or: runnel runs get %s\n", where, at)
	return nil
}

// ensureEnv checks that the environment is there and Ready; with --create
// it makes the project or the environment and waits.
func ensureEnv(ctx context.Context, c *Client, envPath string, o *options, stdout io.Writer) error {
	ready := func() (bool, string, int, error) {
		code, body, err := c.call(ctx, http.MethodGet, envPath, nil)
		if err != nil {
			return false, "", 0, err
		}
		var env struct {
			Phase, Message string
		}
		_ = json.Unmarshal(body, &env)
		if code != http.StatusOK {
			return false, apiMessage(code, body), code, nil
		}
		return env.Phase == "Ready", strings.TrimSpace(env.Phase + " " + env.Message), code, nil
	}
	ok, msg, code, err := ready()
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	if code == http.StatusNotFound {
		if !o.create {
			return fmt.Errorf("%s; add --create to make the project and environment", msg)
		}
		if err := createEnv(ctx, c, o); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "Environment %s of project %s made; waiting until it is Ready\n", o.env, o.project)
	} else if code != http.StatusOK {
		return errors.New(msg)
	}
	return waitFor(ctx, envWait, fmt.Sprintf("environment %s of project %s to be Ready", o.env, o.project), func() (bool, string, error) {
		ok, msg, _, err := ready()
		return ok, msg, err
	})
}

func createEnv(ctx context.Context, c *Client, o *options) error {
	code, body, err := c.call(ctx, http.MethodGet, "/api/projects", nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return errors.New(apiMessage(code, body))
	}
	var projects []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(body, &projects); err != nil {
		return fmt.Errorf("the console's list of projects: %w", err)
	}
	env := map[string]any{"name": o.env}
	if slices.ContainsFunc(projects, func(p struct {
		Name string `json:"name"`
	}) bool {
		return p.Name == o.project
	}) {
		code, body, err = c.call(ctx, http.MethodPost, "/api/projects/"+url.PathEscape(o.project)+"/environments", env)
	} else {
		code, body, err = c.call(ctx, http.MethodPost, "/api/projects", map[string]any{"name": o.project, "environments": []any{env}})
	}
	if err != nil {
		return err
	}
	if code/100 != 2 {
		return errors.New(apiMessage(code, body))
	}
	return nil
}

// ensureRills checks that every rill the recipe names is installed; with
// install it installs the missing ones from the starter registry.
func ensureRills(ctx context.Context, c *Client, refs []string, doInstall bool, stdout io.Writer) error {
	var absent []string
	for _, ref := range refs {
		name, version, _ := strings.Cut(ref, "@")
		code, body, err := c.call(ctx, http.MethodGet, "/api/rills/"+url.PathEscape(name)+"/"+url.PathEscape(version), nil)
		switch {
		case err != nil:
			return err
		case code == http.StatusOK:
		case code == http.StatusNotFound:
			absent = append(absent, ref)
		default:
			return errors.New(apiMessage(code, body))
		}
	}
	if len(absent) == 0 {
		return nil
	}
	if !doInstall {
		return fmt.Errorf("not installed: %s; add --install-rills to install them from the %s registry", strings.Join(absent, ", "), install.StarterRegistry)
	}
	for _, ref := range absent {
		name, version, _ := strings.Cut(ref, "@")
		err := waitFor(ctx, installWait, "the rill "+ref+" to be installed", func() (bool, string, error) {
			code, body, err := c.call(ctx, http.MethodPost, "/api/rills/install",
				map[string]any{"registry": install.StarterRegistry, "repository": name, "tag": version})
			if err != nil {
				return false, "", err
			}
			// A request the console refuses for good is not worth repeating.
			if code == http.StatusBadRequest || code == http.StatusForbidden || code == http.StatusNotFound {
				return false, "", errors.New(apiMessage(code, body))
			}
			return code/100 == 2, apiMessage(code, body), nil
		})
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "Rill %s installed\n", ref)
	}
	return nil
}

type applyResult struct {
	Applied      bool   `json:"applied"`
	Message      string `json:"message"`
	Valid        *bool  `json:"valid"`
	ValidMessage string `json:"validMessage"`
}

// put writes one object to the environment's Bundle and waits until the
// applier has applied it.
// With needVerdict it waits for the operator's word on a Pipeline too.
func put(ctx context.Context, c *Client, envPath string, o object, needVerdict bool) (applyResult, error) {
	path := fmt.Sprintf("%s/bundle/%s/%s?wait=%d", envPath, strings.ToLower(o.Kind), url.PathEscape(o.Name), applyWaitSecs)
	var res applyResult
	err := waitFor(ctx, applyWait, fmt.Sprintf("the %s %s to be applied", o.Kind, o.Name), func() (bool, string, error) {
		code, body, err := c.call(ctx, http.MethodPut, path, o.JSON)
		if err != nil {
			return false, "", err
		}
		if code == http.StatusBadRequest || code == http.StatusUnprocessableEntity || code == http.StatusForbidden {
			return false, "", fmt.Errorf("%s %s: %s", o.Kind, o.Name, apiMessage(code, body))
		}
		if code != http.StatusOK {
			return false, apiMessage(code, body), nil
		}
		res = applyResult{}
		if err := json.Unmarshal(body, &res); err != nil {
			return false, "", fmt.Errorf("the console's answer: %w", err)
		}
		if res.Applied && needVerdict && res.Valid == nil {
			return false, "applied; the operator has not said yet whether it is valid", nil
		}
		return res.Applied, res.Message, nil
	})
	return res, err
}

// missing are the Credentials and Secrets the objects name that do not
// exist, or (a Credential) are not granted to the project.
func missing(ctx context.Context, c *Client, envPath, project string, objs []object) (creds, secrets []string, err error) {
	wantCreds, wantSecrets := needs(objs)
	if len(wantCreds) > 0 {
		code, body, err := c.call(ctx, http.MethodGet, "/api/credentials", nil)
		if err != nil {
			return nil, nil, err
		}
		if code != http.StatusOK {
			return nil, nil, errors.New(apiMessage(code, body))
		}
		var have []struct {
			Name     string   `json:"name"`
			Projects []string `json:"projects"`
		}
		if err := json.Unmarshal(body, &have); err != nil {
			return nil, nil, fmt.Errorf("the console's list of credentials: %w", err)
		}
		for _, w := range wantCreds {
			ok := false
			for _, h := range have {
				ok = ok || h.Name == w && (slices.Contains(h.Projects, project) || slices.Contains(h.Projects, "*"))
			}
			if !ok {
				creds = append(creds, w)
			}
		}
	}
	if len(wantSecrets) > 0 {
		code, body, err := c.call(ctx, http.MethodGet, envPath+"/secrets", nil)
		if err != nil {
			return nil, nil, err
		}
		if code != http.StatusOK {
			return nil, nil, errors.New(apiMessage(code, body))
		}
		var have struct {
			Secrets []string `json:"secrets"`
		}
		if err := json.Unmarshal(body, &have); err != nil {
			return nil, nil, fmt.Errorf("the console's list of secrets: %w", err)
		}
		for _, w := range wantSecrets {
			if !slices.Contains(have.Secrets, w) {
				secrets = append(secrets, w)
			}
		}
	}
	return creds, secrets, nil
}

// waitFor calls f every pollEvery until it says done, fails, or d has
// passed; then the error names what was waited for and f's last word.
func waitFor(ctx context.Context, d time.Duration, what string, f func() (bool, string, error)) error {
	deadline := time.Now().Add(d)
	for {
		ok, msg, err := f()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("gave up waiting for %s: %s", what, msg)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollEvery):
		}
	}
}

// --- the console's API ---

// Client calls the console's API at Base (http://host:port, the forward)
// with its bearer Token.
type Client struct {
	Base  string
	Token string
	HTTP  *http.Client
}

// call sends one request, body as JSON when not nil, and returns the
// status and the answer.
func (c *Client) call(ctx context.Context, method, path string, body any) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, rd)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("the console: %w", err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return 0, nil, fmt.Errorf("the console: %w", err)
	}
	return resp.StatusCode, b, nil
}

// apiMessage is the console's error of an answer, or its status.
func apiMessage(code int, body []byte) string {
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &e) == nil && e.Error != "" {
		return fmt.Sprintf("%s (HTTP %d)", e.Error, code)
	}
	return fmt.Sprintf("HTTP %d", code)
}

// size is a count of bytes as a person reads it.
func size(n int64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	f, i := float64(n), 0
	for f >= 1024 && i < len(units)-1 {
		f, i = f/1024, i+1
	}
	if i == 0 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f %s", f, units[i])
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func compact(j json.RawMessage) string {
	var b bytes.Buffer
	if json.Compact(&b, j) != nil {
		return string(j)
	}
	return b.String()
}
