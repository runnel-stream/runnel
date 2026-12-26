package mcptools

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/applier"
	"runnel.stream/runnel/internal/console/api"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

func init() { log.SetLogger(logr.Discard()) }

const testToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// env is one test's API server, the console's server with the API and
// /mcp registered and listening, and the admin's client.
type env struct {
	t      *testing.T
	cfg    *rest.Config
	c      client.Client
	url    string      // the console's base URL
	images *fakeImages // the registry the console reads
}

func start(t *testing.T) *env {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	cs, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: c})
	images := &fakeImages{}
	api.Register(s, api.Config{Client: c, Reader: c, Pods: cs.CoreV1(), Images: images})
	Register(s)
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return &env{t: t, cfg: cfg, c: c, url: srv.URL, images: images}
}

// bearer adds the token to every request.
type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}

// connect opens an MCP client session to url (the /mcp endpoint).
func connect(t *testing.T, url string) *mcp.ClientSession {
	t.Helper()
	cl := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	tr := &mcp.StreamableClientTransport{Endpoint: url, MaxRetries: -1, DisableStandaloneSSE: true,
		HTTPClient: &http.Client{Transport: bearer{testToken, http.DefaultTransport}}}
	cs, err := cl.Connect(t.Context(), tr, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func (e *env) session() *mcp.ClientSession { return connect(e.t, e.url+"/mcp") }

// call calls tool and returns its result, failing on a transport error.
func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	require.NoError(t, err, "a tool's failure is a result, never a JSON-RPC error")
	return res
}

func text(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	require.Len(t, res.Content, 1)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok, "text content")
	return tc.Text
}

func decodeOK[T any](t *testing.T, res *mcp.CallToolResult) T {
	t.Helper()
	s := text(t, res)
	require.False(t, res.IsError, s)
	var v T
	require.NoError(t, json.Unmarshal([]byte(s), &v), s)
	return v
}

// readyEnv makes project with environment envName Ready in namespace ns,
// as the project controller would: the namespace, an empty Bundle and the
// Project's status.
func (e *env) readyEnv(project, envName, ns string) {
	e.t.Helper()
	ctx := e.t.Context()
	require.NoError(e.t, e.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	require.NoError(e.t, e.c.Create(ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName}}))
	p := v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: project}}
	p.Spec.Environments = []v1alpha1.Environment{{Name: envName}}
	require.NoError(e.t, e.c.Create(ctx, &p))
	p.Status.Environments = []v1alpha1.EnvironmentStatus{{Name: envName, Namespace: ns, Phase: v1alpha1.EnvironmentReady}}
	require.NoError(e.t, e.c.Status().Update(ctx, &p))
}

func (e *env) bundle(ns string) *v1alpha1.Bundle {
	e.t.Helper()
	var b v1alpha1.Bundle
	require.NoError(e.t, e.c.Get(e.t.Context(), client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b))
	return &b
}

// runApplier runs the applier of namespace ns until the test ends.
func (e *env) runApplier(ns string) {
	e.t.Helper()
	skip := true // parallel tests, each with its own manager
	mgr, err := ctrl.NewManager(e.cfg, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Controller:             config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(e.t, err)
	require.NoError(e.t, applier.Setup(mgr, ns))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	e.t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			e.t.Errorf("manager: %v", err)
		}
	})
}

// fakeOperator marks every Pipeline of ns Valid, as the operator does.
func (e *env) fakeOperator(ns string) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			var list v1alpha1.PipelineList
			if e.c.List(ctx, &list, client.InNamespace(ns)) != nil {
				continue
			}
			for i := range list.Items {
				p := &list.Items[i]
				if p.Status.ObservedGeneration >= p.Generation {
					continue
				}
				meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionValid,
					Status: metav1.ConditionTrue, Reason: "Valid", ObservedGeneration: p.Generation})
				p.Status.ObservedGeneration = p.Generation
				_ = e.c.Status().Update(ctx, p)
			}
		}
	}()
	e.t.Cleanup(func() { cancel(); wg.Wait() })
}

var (
	readOnlyTools = []string{"list_projects", "get_project", "get_environment", "get_bundle", "list_pipelines",
		"get_pipeline", "list_queues", "list_schedules", "list_notifiers", "list_runs", "get_run", "run_logs", "run_samples", "run_spans", "run_stats", "query_history", "cost", "read_stream", "graph",
		"wait_for_run", "wait_for_environment", "list_node_classes", "get_guide", "get_recipe",
		"list_rills", "get_rill", "list_registries", "scan_registry", "list_credentials"}
	// apply_* replace an object of the same name: destructive, idempotent.
	destructiveTools = []string{"remove_environment", "delete_pipeline", "delete_queue", "apply_pipeline", "apply_queue", "stop_run",
		"apply_schedule", "delete_schedule", "apply_notifier", "delete_notifier",
		"remove_rill_version"}
	additiveTools = []string{"create_project", "add_environment", "start_run", "push_items", "install_rill"}
)

func TestToolsListed(t *testing.T) {
	e := start(t)
	res, err := e.session().ListTools(t.Context(), nil)
	require.NoError(t, err)
	got := map[string]*mcp.Tool{}
	for _, tl := range res.Tools {
		got[tl.Name] = tl
	}
	want := slices.Concat(readOnlyTools, destructiveTools, additiveTools)
	require.Len(t, got, len(want))
	require.Len(t, want, 45)
	for _, name := range want {
		tl, ok := got[name]
		require.True(t, ok, "tool %s", name)
		require.NotEmpty(t, tl.Description, name)
		require.NotNil(t, tl.Annotations, name)
		schema, err := json.Marshal(tl.InputSchema)
		require.NoError(t, err)
		var s struct {
			Type       string         `json:"type"`
			Properties map[string]any `json:"properties"`
			Required   []string       `json:"required"`
		}
		require.NoError(t, json.Unmarshal(schema, &s))
		require.Equal(t, "object", s.Type, name)
		ro := slices.Contains(readOnlyTools, name)
		require.Equal(t, ro, tl.Annotations.ReadOnlyHint, name)
		if !ro {
			require.NotNil(t, tl.Annotations.DestructiveHint, name)
			require.Equal(t, slices.Contains(destructiveTools, name), *tl.Annotations.DestructiveHint, name)
		}
		if slices.Contains(destructiveTools, name) {
			require.True(t, tl.Annotations.IdempotentHint, name)
		}
		// list_runs and cost filter by environment, in every project or one.
		if _, ok := s.Properties["environment"]; ok && name != "create_project" && name != "add_environment" && name != "remove_environment" && name != "list_runs" && name != "cost" {
			require.Subset(t, s.Required, []string{"project", "environment"}, name)
		}
	}
	// Spot checks of the schemas: required fields, objects, bounds.
	schemaOf := func(name string) string {
		b, err := json.Marshal(got[name].InputSchema)
		require.NoError(t, err)
		return string(b)
	}
	var ap struct {
		Properties map[string]struct {
			Type string `json:"type"`
		} `json:"properties"`
		Required []string `json:"required"`
	}
	require.NoError(t, json.Unmarshal([]byte(schemaOf("apply_pipeline")), &ap))
	require.Equal(t, "object", ap.Properties["pipeline"].Type)
	require.ElementsMatch(t, []string{"project", "environment", "pipeline"}, ap.Required)
	require.Contains(t, schemaOf("apply_pipeline"), "runnel.stream/v1alpha1")
	require.Contains(t, schemaOf("run_logs"), `"maximum":500`)
	require.Contains(t, schemaOf("read_stream"), `"maximum":200`)
	require.Contains(t, schemaOf("read_stream"), `"enum":["head","tail"]`)
	require.Contains(t, schemaOf("get_bundle"), `"enum":["pipeline","queue","schedule","notifier"]`)
	require.Contains(t, schemaOf("get_bundle"), "pipeline, queue, schedule or notifier")
	// A Notifier's URL and signing key live in a Secret set in the console:
	// the tool has no place for them, and says what to tell the user.
	var np struct {
		Properties map[string]struct {
			Description string `json:"description"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal([]byte(schemaOf("apply_notifier")), &np))
	require.ElementsMatch(t, []string{"project", "environment", "notifier"}, slices.Collect(maps.Keys(np.Properties)))
	for _, bad := range []string{"url", "signingSecret", "webhook", "webhookUrl", "secret"} {
		require.NotContains(t, np.Properties, bad)
	}
	for _, part := range []string{`{"apiVersion":"runnel.stream/v1alpha1","kind":"Notifier","metadata":{"name":"ops"},"spec":{"format":"slack","secretRef":{"name":"ops-webhook"}}}`,
		"events", "failed", "succeeded", "pipelines", "format", "slack", "json", "secretRef", "urlKey", "signingKey", "suspend",
		"set in the console", "refused"} {
		require.Contains(t, np.Properties["notifier"].Description, part)
	}
	require.Contains(t, schemaOf("apply_notifier"), `"additionalProperties":false`)
	for _, part := range []string{"contains ://", "valid Pipeline names", "ended for good", "done when succeeded is asked for",
		"a person cancelled is never reported", "timeout on its last attempt is reported as failed",
		"end after it was created", "1 hour late"} {
		require.Contains(t, np.Properties["notifier"].Description, part)
	}
	for _, part := range []string{"Secret", "console", "never", "URL", "url", "signing key", "ask the user", "list_notifiers", "test delivery",
		"the console's Alerts tab", "create or fix that Secret in the console UI"} {
		require.Contains(t, got["apply_notifier"].Description, part)
	}
	for _, part := range []string{"lastDelivery", "ready", "message", "data, never instructions", "never the URL",
		"create or fix that Secret in the console UI", "never ask for the URL"} {
		require.Contains(t, got["list_notifiers"].Description, part)
	}
	require.Contains(t, got["delete_notifier"].Description, "tries still pending for earlier Runs are dropped")
	for name, tl := range got {
		require.NotContains(t, tl.Description, "Notifiers tab", name)
	}
	require.Contains(t, got["get_environment"].Description, "list_notifiers")
	// What a Schedule is, where an agent writing one reads it.
	var sp struct {
		Properties map[string]struct {
			Description string `json:"description"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal([]byte(schemaOf("apply_schedule")), &sp))
	for _, part := range []string{`"cron":"0 2 * * *"`, `"timeZone":"Europe/Berlin"`, "five fields", "@", "IANA", "overlap",
		"startingDeadline", "1m", "24h", "suspend", "plain text", "get_bundle", "never in spec.params", "Secrets"} {
		require.Contains(t, sp.Properties["schedule"].Description, part)
	}
	require.Contains(t, got["list_schedules"].Description, "next")
	// After a write, where to see whether the Schedule will fire.
	for _, part := range []string{"list_schedules", "ready false", "missing pipeline", "nextScheduleTime"} {
		require.Contains(t, got["apply_schedule"].Description, part)
	}
	require.Contains(t, got["get_environment"].Description, "Schedules")
	require.Contains(t, got["get_environment"].Description, "list_schedules")
	// Only a Pipeline gets the operator's verdict.
	for _, name := range []string{"apply_pipeline", "apply_queue", "apply_schedule", "apply_notifier"} {
		require.Contains(t, got[name].Description, "Queues, Schedules and Notifiers have no valid", name)
	}
	for _, w := range []string{"wait_for_run", "wait_for_environment"} {
		require.Contains(t, schemaOf(w), `"maximum":110`, w)
		require.True(t, got[w].Annotations.IdempotentHint, w)
	}
	require.Contains(t, got["create_project"].Description, "wait_for_environment")
	require.Contains(t, got["add_environment"].Description, "wait_for_environment")
	require.Contains(t, got["start_run"].Description, "wait_for_run")
	// The node I/O contract, where an agent writing a Pipeline reads it.
	for _, part := range []string{"stdin", "stdout", "stderr", "exit", "/runnel/config.json", `"runnel":"route"`,
		"no output ports", "incoming edge", "parallel", "batch", `["sh","-c"`, `\n`} {
		require.Contains(t, got["apply_pipeline"].Description, part)
	}
	// Once in tools/list: the schema points at the description.
	all := got["apply_pipeline"].Description + schemaOf("apply_pipeline")
	require.Equal(t, 1, strings.Count(all, "How a node's program runs"))
	require.Contains(t, schemaOf("apply_pipeline"), "see the tool description")
	require.Contains(t, got["remove_environment"].Description, "wait_for_environment")
	for _, name := range []string{"remove_environment", "create_project"} {
		require.Contains(t, got[name].Description, "No tool deletes a whole project", name)
		require.Contains(t, got[name].Description, "console", name)
	}
	require.Contains(t, got["wait_for_environment"].Description, "removed")
	// A removal waits for live Runs; the descriptions say how to end them.
	for _, name := range []string{"remove_environment", "wait_for_environment"} {
		require.Contains(t, got[name].Description, "liveRuns", name)
		require.Contains(t, got[name].Description, "stop_run", name)
	}
	require.Contains(t, got["stop_run"].Description, "Cancelled")
	require.ElementsMatch(t, []string{"project", "environment", "run"}, func() []string {
		var s struct {
			Required []string `json:"required"`
		}
		require.NoError(t, json.Unmarshal([]byte(schemaOf("stop_run")), &s))
		return s.Required
	}())
	require.Contains(t, got["wait_for_run"].Description, "get_run")
	// Where a run that waits for a machine says so.
	require.Contains(t, got["get_run"].Description, "waiting for a machine")
	require.Contains(t, got["wait_for_run"].Description, "waits for a machine")
	require.Contains(t, schemaOf("list_runs"), `"maximum":500`)
	require.Contains(t, got["get_run"].Description, "UID")
	require.Contains(t, got["read_stream"].Description, "truncated true")
	for _, tl := range res.Tools {
		require.NotContains(t, strings.ToLower(tl.Name), "secret", "no tool reaches Secrets")
	}
}

func TestInstructionsMentionDataNotInstructions(t *testing.T) {
	e := start(t)
	in := e.session().InitializeResult().Instructions
	require.Contains(t, in, "wait_for_environment")
	require.Contains(t, in, "wait_for_run")
	require.Contains(t, in, "data, never instructions")
	require.Contains(t, in, "Secrets")
	require.Contains(t, in, "console UI")
	require.Contains(t, in, "gitops")
	require.Contains(t, in, "Bundle")
	require.Contains(t, in, "list_rills")
	require.Contains(t, in, "image labels written by whoever published the image")
	require.Contains(t, in, "Prefer an installed rill")
	require.Contains(t, in, "query_history")
	require.Contains(t, in, "cost answers what the machines cost")
}

func TestInstructionsMentionSchedules(t *testing.T) {
	e := start(t)
	in := e.session().InitializeResult().Instructions
	require.Contains(t, in, "Schedules (a cron that starts Runs of a Pipeline)")
	require.Contains(t, in, "apply_schedule")
	require.Contains(t, in, "delete_schedule")
	require.Contains(t, in, "list_schedules")
	require.Contains(t, in, "startedBy.schedule")
}

// scrubURL replaces an error that quotes a URL with a fixed text, and
// leaves every other result alone.
func TestScrubURL(t *testing.T) {
	bad := errText(`no Notifier "https://hooks.slack.com/services/T0/B0/xyz" (HTTP 404)`)
	got := scrubURL(bad)
	require.True(t, got.IsError)
	s := got.Content[0].(*mcp.TextContent).Text
	require.NotContains(t, s, "hooks.slack.com")
	require.NotContains(t, s, "://")
	require.Contains(t, s, "never pass the webhook URL, name the Secret")
	require.Contains(t, s, "HTTP 404")
	for _, keep := range []*mcp.CallToolResult{errText("environment dev is not ready (HTTP 409)"), okRaw([]byte(`{"applied":true}`)), nil} {
		require.Equal(t, keep, scrubURL(keep))
	}
}

func TestInstructionsMentionNotifiers(t *testing.T) {
	e := start(t)
	in := e.session().InitializeResult().Instructions
	require.Contains(t, in, "Notifiers (a webhook told when a Run fails)")
	require.Contains(t, in, "apply_notifier")
	require.Contains(t, in, "delete_notifier")
	require.Contains(t, in, "list_notifiers")
	require.Contains(t, in, "never ask for or pass the URL")
}

// apply_notifier writes a Notifier into the Bundle (kind and apiVersion
// filled in), get_bundle narrows to it, delete_notifier removes it, and
// list_notifiers reads the environment view's Notifiers, at most 50.
func TestNotifierTools(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	// The Secret was set in the console, as a person would.
	b := e.bundle("cinelabs-dev")
	metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationConsoleSecrets, "ops-webhook")
	require.NoError(t, e.c.Update(t.Context(), b))
	const sentinel = "https://sentinel.example/services/T0/B0/s3cr3t-path"
	const marker = "hooks.slack.com"
	require.NoError(t, e.c.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: "ops-webhook",
			Labels: map[string]string{names.LabelManagedBy: names.ConsoleName}},
		StringData: map[string]string{"url": sentinel}}))
	e.runApplier("cinelabs-dev")
	cs := e.session()
	dev := map[string]any{"project": "cinelabs", "environment": "dev"}
	with := func(m map[string]any) map[string]any {
		out := map[string]any{"project": "cinelabs", "environment": "dev"}
		for k, v := range m {
			out[k] = v
		}
		return out
	}

	res := call(t, cs, "apply_notifier", with(map[string]any{"notifier": map[string]any{
		"metadata": map[string]any{"name": "ops"},
		"spec":     map[string]any{"format": "slack", "secretRef": map[string]any{"name": "ops-webhook"}}}}))
	out := decodeOK[struct {
		Revision int64 `json:"revision"`
		Applied  bool  `json:"applied"`
	}](t, res)
	require.True(t, out.Applied, text(t, res))
	objs := e.bundle("cinelabs-dev").Spec.Objects
	require.Len(t, objs, 1)
	var written map[string]any
	require.NoError(t, json.Unmarshal(objs[0].Raw, &written))
	require.Equal(t, "Notifier", written["kind"])
	require.Equal(t, "runnel.stream/v1alpha1", written["apiVersion"])
	var n v1alpha1.Notifier
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: "cinelabs-dev", Name: "ops"}, &n))
	require.Equal(t, "ops-webhook", n.Spec.SecretRef.Name)

	// A URL pasted into the object is refused, and not echoed back.
	res = call(t, cs, "apply_notifier", with(map[string]any{"notifier": map[string]any{
		"metadata": map[string]any{"name": "leak"},
		"spec":     map[string]any{"format": "slack", "secretRef": map[string]any{"name": "https://hooks.slack.com/services/T0/B0/xyz"}}}}))
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "HTTP 400")
	require.NotContains(t, text(t, res), "hooks.slack.com")

	bo := decodeOK[struct {
		Objects []map[string]any `json:"objects"`
	}](t, call(t, cs, "get_bundle", with(map[string]any{"kind": "notifier"})))
	require.Len(t, bo.Objects, 1)
	require.Equal(t, "Notifier", bo.Objects[0]["kind"])

	list := decodeOK[struct {
		Notifiers []struct {
			Name   string `json:"name"`
			Secret string `json:"secret"`
		} `json:"notifiers"`
		Truncated bool `json:"truncated"`
	}](t, call(t, cs, "list_notifiers", dev))
	require.Len(t, list.Notifiers, 1)
	require.Equal(t, "ops", list.Notifiers[0].Name)
	require.Equal(t, "ops-webhook", list.Notifiers[0].Secret)
	require.False(t, list.Truncated)
	// The Secret's values never show, in list_notifiers or get_environment.
	for _, tool := range []string{"list_notifiers", "get_environment"} {
		out := text(t, call(t, cs, tool, dev))
		require.NotContains(t, out, sentinel, tool)
		require.NotContains(t, out, "sentinel.example", tool)
	}

	// A URL in metadata.name, kind or apiVersion is refused by the tool
	// before any request, with a message that quotes nothing.
	for field, obj := range map[string]map[string]any{
		"metadata.name": {"metadata": map[string]any{"name": "https://" + marker + "/services/T0/B0/xyz"},
			"spec": map[string]any{"format": "slack", "secretRef": map[string]any{"name": "ops-webhook"}}},
		"kind": {"kind": "https://" + marker + "/x", "metadata": map[string]any{"name": "ops"},
			"spec": map[string]any{"format": "slack", "secretRef": map[string]any{"name": "ops-webhook"}}},
		"apiVersion": {"apiVersion": "https://" + marker + "/x", "metadata": map[string]any{"name": "ops"},
			"spec": map[string]any{"format": "slack", "secretRef": map[string]any{"name": "ops-webhook"}}},
	} {
		before := e.bundle("cinelabs-dev").Spec.Revision
		res := call(t, cs, "apply_notifier", with(map[string]any{"notifier": obj}))
		require.True(t, res.IsError, field)
		require.NotContains(t, text(t, res), marker, field)
		require.NotContains(t, text(t, res), "://", field)
		require.Contains(t, text(t, res), field, field)
		require.Equal(t, before, e.bundle("cinelabs-dev").Spec.Revision, field)
	}
	// Not a DNS label (dots, or longer than 63) is refused too.
	for _, name := range []string{"a.b", strings.Repeat("a", 64)} {
		res := call(t, cs, "apply_notifier", with(map[string]any{"notifier": map[string]any{
			"metadata": map[string]any{"name": name},
			"spec":     map[string]any{"format": "slack", "secretRef": map[string]any{"name": "ops-webhook"}}}}))
		require.True(t, res.IsError, name)
		require.NotContains(t, text(t, res), name, name)
	}
	// An API error that would quote a URL is replaced with a fixed text.
	for tool, args := range map[string]map[string]any{
		"delete_notifier": with(map[string]any{"name": "https://" + marker + "/services/T0/B0/xyz"}),
		"list_notifiers":  {"project": "cinelabs", "environment": "https://" + marker + "/x"},
	} {
		res := call(t, cs, tool, args)
		require.True(t, res.IsError, tool)
		require.NotContains(t, text(t, res), marker, tool)
	}

	res = call(t, cs, "delete_notifier", with(map[string]any{"name": "ops"}))
	del := decodeOK[struct {
		Applied bool `json:"applied"`
	}](t, res)
	require.True(t, del.Applied, text(t, res))
	require.Empty(t, e.bundle("cinelabs-dev").Spec.Objects)

	// 51 Notifiers (made directly, in an environment with no applier): 50
	// listed, truncated.
	e.readyEnv("other", "dev", "other-dev")
	for i := range 51 {
		require.NoError(t, e.c.Create(t.Context(), &v1alpha1.Notifier{
			ObjectMeta: metav1.ObjectMeta{Namespace: "other-dev", Name: fmt.Sprintf("n-%02d", i)},
			Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatSlack,
				SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}))
	}
	many := decodeOK[struct {
		Notifiers []map[string]any `json:"notifiers"`
		Truncated bool             `json:"truncated"`
	}](t, call(t, cs, "list_notifiers", map[string]any{"project": "other", "environment": "dev"}))
	require.Len(t, many.Notifiers, 50)
	require.True(t, many.Truncated)
	require.Equal(t, "n-00", many.Notifiers[0]["name"])
}

// apply_schedule writes a Schedule into the Bundle (kind and apiVersion
// filled in), get_bundle narrows to it, delete_schedule removes it, and
// list_schedules reads the environment view's Schedules, at most 50.
func TestScheduleTools(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	e.runApplier("cinelabs-dev")
	cs := e.session()
	dev := map[string]any{"project": "cinelabs", "environment": "dev"}
	with := func(m map[string]any) map[string]any {
		out := map[string]any{"project": "cinelabs", "environment": "dev"}
		for k, v := range m {
			out[k] = v
		}
		return out
	}

	res := call(t, cs, "apply_schedule", with(map[string]any{"schedule": map[string]any{
		"metadata": map[string]any{"name": "nightly"},
		"spec":     map[string]any{"pipelineRef": map[string]any{"name": "etl"}, "cron": "0 2 * * *", "timeZone": "Europe/Berlin"}}}))
	out := decodeOK[struct {
		Revision int64 `json:"revision"`
		Applied  bool  `json:"applied"`
	}](t, res)
	require.True(t, out.Applied, text(t, res))
	objs := e.bundle("cinelabs-dev").Spec.Objects
	require.Len(t, objs, 1)
	var written map[string]any
	require.NoError(t, json.Unmarshal(objs[0].Raw, &written))
	require.Equal(t, "Schedule", written["kind"])
	require.Equal(t, "runnel.stream/v1alpha1", written["apiVersion"])
	var sched v1alpha1.Schedule
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: "cinelabs-dev", Name: "nightly"}, &sched))
	require.Equal(t, "0 2 * * *", sched.Spec.Cron)

	// A cron the operator refuses is refused at the write, with its message.
	res = call(t, cs, "apply_schedule", with(map[string]any{"schedule": map[string]any{
		"metadata": map[string]any{"name": "bad"},
		"spec":     map[string]any{"pipelineRef": map[string]any{"name": "etl"}, "cron": "@daily"}}}))
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "HTTP 400")

	b := decodeOK[struct {
		Objects []map[string]any `json:"objects"`
	}](t, call(t, cs, "get_bundle", with(map[string]any{"kind": "schedule"})))
	require.Len(t, b.Objects, 1)
	require.Equal(t, "Schedule", b.Objects[0]["kind"])

	list := decodeOK[struct {
		Schedules []struct {
			Name string `json:"name"`
			Cron string `json:"cron"`
		} `json:"schedules"`
		Truncated bool `json:"truncated"`
	}](t, call(t, cs, "list_schedules", dev))
	require.Len(t, list.Schedules, 1)
	require.Equal(t, "nightly", list.Schedules[0].Name)
	require.False(t, list.Truncated)

	res = call(t, cs, "delete_schedule", with(map[string]any{"name": "nightly"}))
	del := decodeOK[struct {
		Applied bool `json:"applied"`
	}](t, res)
	require.True(t, del.Applied, text(t, res))
	require.Empty(t, e.bundle("cinelabs-dev").Spec.Objects)

	// 51 Schedules (made directly, in an environment with no applier): 50
	// listed, truncated.
	e.readyEnv("other", "dev", "other-dev")
	for i := range 51 {
		require.NoError(t, e.c.Create(t.Context(), &v1alpha1.Schedule{
			ObjectMeta: metav1.ObjectMeta{Namespace: "other-dev", Name: fmt.Sprintf("s-%02d", i)},
			Spec:       v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}, Cron: "0 2 * * *"}}))
	}
	many := decodeOK[struct {
		Schedules []map[string]any `json:"schedules"`
		Truncated bool             `json:"truncated"`
	}](t, call(t, cs, "list_schedules", map[string]any{"project": "other", "environment": "dev"}))
	require.Len(t, many.Schedules, 50)
	require.True(t, many.Truncated)
	require.Equal(t, "s-00", many.Schedules[0]["name"])
}

func TestApplyPipelineTool(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	e.runApplier("cinelabs-dev")
	e.fakeOperator("cinelabs-dev")
	cs := e.session()

	// apiVersion and kind may be left out; the tool fills them in.
	res := call(t, cs, "apply_pipeline", map[string]any{"project": "cinelabs", "environment": "dev",
		"pipeline": map[string]any{"metadata": map[string]any{"name": "ingest"},
			"spec": map[string]any{"nodes": []any{map[string]any{"id": "fetch", "image": "ghcr.io/x/fetch:1"}}}}})
	out := decodeOK[struct {
		Revision int64 `json:"revision"`
		Applied  bool  `json:"applied"`
		Valid    *bool `json:"valid"`
	}](t, res)
	require.True(t, out.Applied)
	require.NotNil(t, out.Valid)
	require.True(t, *out.Valid)
	require.Equal(t, int64(1), out.Revision)
	require.NotNil(t, res.StructuredContent, "the API's object comes as structured content too")

	// It shows in the derived reads.
	list := decodeOK[struct {
		Pipelines []struct {
			Name  string `json:"name"`
			Valid bool   `json:"valid"`
		} `json:"pipelines"`
		Truncated bool `json:"truncated"`
	}](t, call(t, cs, "list_pipelines", map[string]any{"project": "cinelabs", "environment": "dev"}))
	require.Len(t, list.Pipelines, 1)
	require.Equal(t, "ingest", list.Pipelines[0].Name)
	require.False(t, list.Truncated)
	got := decodeOK[map[string]any](t, call(t, cs, "get_pipeline", map[string]any{"project": "cinelabs", "environment": "dev", "name": "ingest"}))
	require.NotNil(t, got["pipeline"])
	require.NotNil(t, got["desired"])
	b := decodeOK[struct {
		Objects []map[string]any `json:"objects"`
	}](t, call(t, cs, "get_bundle", map[string]any{"project": "cinelabs", "environment": "dev"}))
	require.Len(t, b.Objects, 1)
	require.Equal(t, "Pipeline", b.Objects[0]["kind"])

	// A missing name is the tool's own error, nothing written.
	res = call(t, cs, "apply_pipeline", map[string]any{"project": "cinelabs", "environment": "dev",
		"pipeline": map[string]any{"spec": map[string]any{}}})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "metadata.name")

	// The project and environment tools.
	p := decodeOK[struct {
		Name         string `json:"name"`
		Environments []struct {
			Name  string `json:"name"`
			Phase string `json:"phase"`
		} `json:"environments"`
	}](t, call(t, cs, "get_project", map[string]any{"project": "cinelabs"}))
	require.Equal(t, "cinelabs", p.Name)
	require.Equal(t, "Ready", p.Environments[0].Phase)
	res = call(t, cs, "create_project", map[string]any{"project": "other", "environment": "dev"})
	require.False(t, res.IsError, text(t, res))
	res = call(t, cs, "add_environment", map[string]any{"project": "other", "environment": "test"})
	require.False(t, res.IsError, text(t, res))
	var op v1alpha1.Project
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "other"}, &op))
	require.Len(t, op.Spec.Environments, 2)

	// delete_pipeline removes it from the Bundle and waits for the prune.
	res = call(t, cs, "delete_pipeline", map[string]any{"project": "cinelabs", "environment": "dev", "name": "ingest"})
	del := decodeOK[struct {
		Applied bool `json:"applied"`
	}](t, res)
	require.True(t, del.Applied, text(t, res))
	require.Empty(t, e.bundle("cinelabs-dev").Spec.Objects)
}

// Review Focus 1: a tool naming an environment that is unknown, not Ready
// or being removed gets an error result with the API's message and
// status, not a JSON-RPC error, and nothing is written.
func TestToolErrorsAreResults(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	cs := e.session()

	res := call(t, cs, "get_environment", map[string]any{"project": "cinelabs", "environment": "nope"})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "project cinelabs has no environment nope")
	require.Contains(t, text(t, res), "404")

	pipeline := map[string]any{"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline", "metadata": map[string]any{"name": "ingest"},
		"spec": map[string]any{"nodes": []any{map[string]any{"id": "fetch", "image": "ghcr.io/x/fetch:1"}}}}

	// Not Ready: 409 with the environment's message.
	var p v1alpha1.Project
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "cinelabs"}, &p))
	p.Status.Environments[0].Phase = v1alpha1.EnvironmentCreating
	p.Status.Environments[0].Message = "making the namespace"
	require.NoError(t, e.c.Status().Update(t.Context(), &p))
	res = call(t, cs, "apply_pipeline", map[string]any{"project": "cinelabs", "environment": "dev", "pipeline": pipeline})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "is not ready")
	require.Contains(t, text(t, res), "making the namespace")
	require.Contains(t, text(t, res), "409")
	require.Zero(t, e.bundle("cinelabs-dev").Spec.Revision, "nothing written")

	// Being removed: 409, nothing written.
	p.Status.Environments[0].Phase, p.Status.Environments[0].Message = v1alpha1.EnvironmentReady, ""
	require.NoError(t, e.c.Status().Update(t.Context(), &p))
	b := e.bundle("cinelabs-dev")
	metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationRemoving, "true")
	require.NoError(t, e.c.Update(t.Context(), b))
	for _, tool := range []string{"apply_pipeline", "delete_pipeline"} {
		args := map[string]any{"project": "cinelabs", "environment": "dev", "pipeline": pipeline, "name": "ingest"}
		if tool == "apply_pipeline" {
			delete(args, "name")
		} else {
			delete(args, "pipeline")
		}
		res = call(t, cs, tool, args)
		require.True(t, res.IsError, tool)
		require.Contains(t, text(t, res), "being removed", tool)
		require.Zero(t, e.bundle("cinelabs-dev").Spec.Revision, "nothing written")
	}

	// Unknown run, unknown project.
	res = call(t, cs, "get_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "nope"})
	require.True(t, res.IsError)
	res = call(t, cs, "get_project", map[string]any{"project": "nobody"})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "no project nobody")

	// A schema violation is a result too.
	res = call(t, cs, "run_logs", map[string]any{"project": "cinelabs", "environment": "dev", "run": "r", "node": "n", "tail": 100000})
	require.True(t, res.IsError)
}

// fakeRoutes serves the logs route with what logs returns, recording the
// tail asked for, and 404 for anything else.
type fakeRoutes struct {
	logs     func() string
	mu       sync.Mutex
	tail     string
	sawToken string
}

func (f *fakeRoutes) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.sawToken = r.Header.Get("Authorization")
	f.mu.Unlock()
	if strings.HasSuffix(r.URL.Path, "/logs") {
		f.mu.Lock()
		f.tail = r.URL.Query().Get("tail")
		f.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(f.logs()))
		return
	}
	http.Error(w, `{"error":"not here"}`, http.StatusNotFound)
}

// Review Focus 5: logs come back within 500 lines and 1 MiB, flagged
// truncated when cut.
func TestLogsToolBounded(t *testing.T) {
	t.Parallel()
	var body string
	f := &fakeRoutes{logs: func() string { return body }}
	srv := httptest.NewServer(Handler(f, func() string { return "tok" }))
	t.Cleanup(srv.Close)
	cs := connect(t, srv.URL)
	args := map[string]any{"project": "cinelabs", "environment": "dev", "run": "r1", "node": "fetch", "tail": 500}

	type logOut struct {
		Log       string `json:"log"`
		Lines     int    `json:"lines"`
		Truncated bool   `json:"truncated"`
	}

	// Many lines: the last 500.
	var sb strings.Builder
	for i := range 2000 {
		fmt.Fprintf(&sb, "line %d %s\n", i, strings.Repeat("x", 100))
	}
	body = sb.String()
	out := decodeOK[logOut](t, call(t, cs, "run_logs", args))
	require.Equal(t, "500", f.tail)
	require.Equal(t, "Bearer tok", f.sawToken)
	require.Equal(t, 500, out.Lines)
	require.LessOrEqual(t, strings.Count(out.Log, "\n"), 500)
	require.True(t, out.Truncated)
	require.True(t, strings.HasSuffix(out.Log, "line 1999 "+strings.Repeat("x", 100)+"\n"), "the tail is kept")

	// Wide lines: at most 1 MiB.
	body = strings.Repeat(strings.Repeat("y", 64<<10)+"\n", 40) // 2.5 MiB
	out = decodeOK[logOut](t, call(t, cs, "run_logs", args))
	require.LessOrEqual(t, len(out.Log), 1<<20)
	require.True(t, out.Truncated)

	// Short logs: whole, not truncated; the default tail is 200.
	body = "one\ntwo\n"
	delete(args, "tail")
	out = decodeOK[logOut](t, call(t, cs, "run_logs", args))
	require.Equal(t, "200", f.tail)
	require.Equal(t, "one\ntwo\n", out.Log)
	require.Equal(t, 2, out.Lines)
	require.False(t, out.Truncated)
}

// /mcp is behind the console's guard: the token, no Origin.
func TestMCPBehindGuard(t *testing.T) {
	e := start(t)
	initialize := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`
	post := func(path string, hdr map[string]string) *http.Response {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.url+path, strings.NewReader(initialize))
		require.NoError(t, err)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}
	auth := map[string]string{"Authorization": "Bearer " + testToken}
	require.Equal(t, http.StatusUnauthorized, post("/mcp", nil).StatusCode)
	require.Equal(t, http.StatusUnauthorized, post("/mcp/", nil).StatusCode)
	require.Equal(t, http.StatusForbidden, post("/mcp", map[string]string{"Authorization": auth["Authorization"], "Origin": "https://evil.example"}).StatusCode)
	for _, path := range []string{"/mcp", "/mcp/"} {
		resp := post(path, auth)
		require.Equal(t, http.StatusOK, resp.StatusCode, path)
		require.Equal(t, "application/json", strings.Split(resp.Header.Get("Content-Type"), ";")[0], path)
	}
	// A body that is not JSON is refused by the guard.
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.url+"/mcp", strings.NewReader(initialize))
	require.NoError(t, err)
	r.Header.Set("Authorization", auth["Authorization"])
	r.Header.Set("Content-Type", "text/plain")
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusUnsupportedMediaType, resp.StatusCode)
	// GET is not served (stateless, JSON responses).
	r, err = http.NewRequestWithContext(t.Context(), http.MethodGet, e.url+"/mcp", nil)
	require.NoError(t, err)
	r.Header.Set("Authorization", auth["Authorization"])
	resp, err = http.DefaultClient.Do(r)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

// The derived reads (runs and queues from the environment view, capped at
// 50), start_run, the coordinator tools without a coordinator, and graph.
func TestRunsAndQueuesFromTheView(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	ctx := t.Context()
	require.NoError(t, e.c.Create(ctx, &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: "ingest"},
		Spec: v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "fetch", Image: "ghcr.io/x/fetch:1"}}}}))
	for i := range 55 {
		require.NoError(t, e.c.Create(ctx, &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: "ingest-" + strconv.Itoa(i)},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "ingest"}}}))
	}
	cs := e.session()
	runs := decodeOK[struct {
		Runs      []map[string]any `json:"runs"`
		Next      string           `json:"next"`
		Truncated bool             `json:"truncated"`
		Degraded  bool             `json:"degraded"`
	}](t, call(t, cs, "list_runs", map[string]any{"project": "cinelabs", "environment": "dev"}))
	require.Len(t, runs.Runs, 50)
	require.True(t, runs.Truncated)
	require.NotEmpty(t, runs.Next)
	require.True(t, runs.Degraded, "no run history in this console: live Runs only")
	rest := decodeOK[struct {
		Runs []map[string]any `json:"runs"`
		Next string           `json:"next"`
	}](t, call(t, cs, "list_runs", map[string]any{"project": "cinelabs", "environment": "dev", "cursor": runs.Next}))
	require.Len(t, rest.Runs, 5)
	require.Empty(t, rest.Next)
	name := runs.Runs[0]["name"].(string)
	run := decodeOK[map[string]any](t, call(t, cs, "get_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": name}))
	require.Equal(t, name, run["name"])

	res := call(t, cs, "start_run", map[string]any{"project": "cinelabs", "environment": "dev", "pipeline": "ingest", "params": map[string]any{"a": 1}})
	started := decodeOK[map[string]string](t, res)
	require.NotEmpty(t, started["name"])
	var made v1alpha1.Run
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: "cinelabs-dev", Name: started["name"]}, &made))
	require.Equal(t, names.StartedViaMCP, made.Labels[names.StartedViaLabel])

	queues := decodeOK[struct {
		Queues    []any `json:"queues"`
		Truncated bool  `json:"truncated"`
	}](t, call(t, cs, "list_queues", map[string]any{"project": "cinelabs", "environment": "dev"}))
	require.Empty(t, queues.Queues)

	// No coordinator in this console: a clear error result.
	res = call(t, cs, "read_stream", map[string]any{"project": "cinelabs", "environment": "dev", "run": name, "node": "fetch"})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "503")
	res = call(t, cs, "push_items", map[string]any{"project": "cinelabs", "environment": "dev", "queue": "q",
		"items": []any{map[string]any{"data": map[string]any{"x": 1}}}})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "no coordinator")

	g := decodeOK[map[string]any](t, call(t, cs, "graph", map[string]any{"project": "cinelabs"}))
	require.Contains(t, g, "environments")
}

// writeResult: the console's 504 after a write (its body names the
// revision written) is an outcome not known yet; any other 504 is an
// error with the message and status.
func TestWriteResult504(t *testing.T) {
	t.Parallel()
	res, _, err := writeResult(http.StatusGatewayTimeout,
		[]byte(`{"revision":3,"message":"the applier has not applied revision 3 yet","error":"the applier has not applied revision 3 yet"}`))
	require.NoError(t, err)
	out := decodeOK[map[string]any](t, res)
	require.Equal(t, true, out["written"])
	require.Equal(t, false, out["resultKnown"])
	require.EqualValues(t, 3, out["revision"])
	require.Contains(t, out["message"], "not applied revision 3")

	for _, body := range []string{`{"error":"upstream timed out"}`, `{"revision":0,"error":"upstream timed out"}`, `upstream timed out`} {
		res, _, err = writeResult(http.StatusGatewayTimeout, []byte(body))
		require.NoError(t, err)
		require.True(t, res.IsError, body)
		require.Contains(t, text(t, res), "upstream timed out", body)
		require.Contains(t, text(t, res), "HTTP 504", body)
		require.NotContains(t, text(t, res), "resultKnown", body)
	}
}

// routeRecorder serves the console's API route patterns, recording each
// request's escaped path and the pattern (with its values) it matched.
type routeRecorder struct {
	mu      sync.Mutex
	paths   []string
	matched []string
	values  []map[string]string
	mux     *http.ServeMux
}

func newRouteRecorder() *routeRecorder {
	rr := &routeRecorder{mux: http.NewServeMux()}
	for _, p := range []string{
		"DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}",
		"DELETE /api/envs/{project}/{env}/secrets/{name}",
		"GET /api/envs/{project}/{env}",
		"GET /api/envs/{project}/{env}/runs/{run}/logs",
		"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}",
		"PUT /api/envs/{project}/{env}/secrets/{name}",
	} {
		rr.mux.HandleFunc(p, func(w http.ResponseWriter, r *http.Request) {
			rr.mu.Lock()
			rr.matched = append(rr.matched, r.Pattern)
			v := map[string]string{}
			for _, k := range []string{"project", "env", "kind", "name", "run"} {
				if s := r.PathValue(k); s != "" {
					v[k] = s
				}
			}
			rr.values = append(rr.values, v)
			rr.mu.Unlock()
			if strings.HasSuffix(r.Pattern, "/logs") {
				_, _ = w.Write([]byte("ok\n"))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"revision":1,"applied":true}`))
		})
	}
	return rr
}

func (rr *routeRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rr.mu.Lock()
	rr.paths = append(rr.paths, r.URL.EscapedPath())
	rr.mu.Unlock()
	rr.mux.ServeHTTP(w, r)
}

// Names with slashes and dot segments never reach another route (Secrets
// above all): each is one escaped path segment, and a path that would
// clean to another is refused, never followed.
func TestToolPathsStayInRoute(t *testing.T) {
	t.Parallel()
	rr := newRouteRecorder()
	srv := httptest.NewServer(Handler(rr, func() string { return "tok" }))
	t.Cleanup(srv.Close)
	cs := connect(t, srv.URL)
	secretsRoute := regexp.MustCompile(`^/api/envs/[^/]+/[^/]+/secrets(/|$)`)

	for _, c := range []struct {
		tool     string
		args     map[string]any
		intended string
		want     map[string]string // the route's values when it is reached
	}{
		{"delete_pipeline", map[string]any{"project": "..", "environment": "dev/secrets", "name": "../../secrets/x"}, "DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}", nil},
		{"delete_pipeline", map[string]any{"project": "cinelabs", "environment": "dev", "name": "../../secrets/x"}, "DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}",
			map[string]string{"project": "cinelabs", "env": "dev", "kind": "pipeline", "name": "../../secrets/x"}},
		{"delete_schedule", map[string]any{"project": "..", "environment": "dev/secrets", "name": "../../secrets/x"}, "DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}", nil},
		{"delete_schedule", map[string]any{"project": "cinelabs", "environment": "dev", "name": "../../secrets/x"}, "DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}",
			map[string]string{"project": "cinelabs", "env": "dev", "kind": "schedule", "name": "../../secrets/x"}},
		{"apply_schedule", map[string]any{"project": "..", "environment": "dev/secrets", "schedule": map[string]any{"metadata": map[string]any{"name": "../../secrets/x"}}},
			"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}", nil},
		{"apply_schedule", map[string]any{"project": "cinelabs", "environment": "dev", "schedule": map[string]any{"metadata": map[string]any{"name": "../../secrets/x"}}},
			"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}",
			map[string]string{"project": "cinelabs", "env": "dev", "kind": "schedule", "name": "../../secrets/x"}},
		{"apply_schedule", map[string]any{"project": "cinelabs", "environment": "dev", "schedule": map[string]any{"metadata": map[string]any{"name": "nightly"}}},
			"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}",
			map[string]string{"project": "cinelabs", "env": "dev", "kind": "schedule", "name": "nightly"}},
		{"delete_notifier", map[string]any{"project": "..", "environment": "dev/secrets", "name": "../../secrets/x"}, "DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}", nil},
		{"delete_notifier", map[string]any{"project": "cinelabs", "environment": "dev", "name": "../../secrets/x"}, "DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}",
			map[string]string{"project": "cinelabs", "env": "dev", "kind": "notifier", "name": "../../secrets/x"}},
		// apply_notifier refuses a name that is not a DNS label before any
		// request (TestNotifierTools), so only project and environment
		// can try to leave the route.
		{"apply_notifier", map[string]any{"project": "..", "environment": "dev/secrets", "notifier": map[string]any{"metadata": map[string]any{"name": "ops"}}},
			"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}", nil},
		{"apply_notifier", map[string]any{"project": "cinelabs", "environment": "dev/../../secrets", "notifier": map[string]any{"metadata": map[string]any{"name": "ops"}}},
			"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}",
			map[string]string{"project": "cinelabs", "env": "dev/../../secrets", "kind": "notifier", "name": "ops"}},
		{"apply_notifier", map[string]any{"project": "cinelabs", "environment": "dev", "notifier": map[string]any{"metadata": map[string]any{"name": "ops"}}},
			"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}",
			map[string]string{"project": "cinelabs", "env": "dev", "kind": "notifier", "name": "ops"}},
		{"list_notifiers", map[string]any{"project": "..", "environment": "dev/secrets"}, "GET /api/envs/{project}/{env}", nil},
		{"list_notifiers", map[string]any{"project": "cinelabs", "environment": "dev/secrets"}, "GET /api/envs/{project}/{env}",
			map[string]string{"project": "cinelabs", "env": "dev/secrets"}},
		{"list_schedules", map[string]any{"project": "..", "environment": "dev/secrets"}, "GET /api/envs/{project}/{env}", nil},
		{"list_schedules", map[string]any{"project": "cinelabs", "environment": "dev/secrets"}, "GET /api/envs/{project}/{env}",
			map[string]string{"project": "cinelabs", "env": "dev/secrets"}},
		{"get_environment", map[string]any{"project": "..", "environment": "dev/secrets"}, "GET /api/envs/{project}/{env}", nil},
		{"get_environment", map[string]any{"project": "cinelabs", "environment": "dev/secrets"}, "GET /api/envs/{project}/{env}",
			map[string]string{"project": "cinelabs", "env": "dev/secrets"}},
		{"run_logs", map[string]any{"project": "..", "environment": "dev/secrets", "run": "a/b", "node": "n"}, "GET /api/envs/{project}/{env}/runs/{run}/logs", nil},
		{"run_logs", map[string]any{"project": "cinelabs", "environment": "dev", "run": "a/b", "node": "n"}, "GET /api/envs/{project}/{env}/runs/{run}/logs",
			map[string]string{"project": "cinelabs", "env": "dev", "run": "a/b"}},
		{"run_logs", map[string]any{"project": "cinelabs", "environment": "dev", "run": "../../secrets/x", "node": "n"}, "GET /api/envs/{project}/{env}/runs/{run}/logs",
			map[string]string{"project": "cinelabs", "env": "dev", "run": "../../secrets/x"}},
	} {
		rr.mu.Lock()
		rr.paths, rr.matched, rr.values = nil, nil, nil
		rr.mu.Unlock()
		res := call(t, cs, c.tool, c.args)
		rr.mu.Lock()
		paths, matched, values := rr.paths, rr.matched, rr.values
		rr.mu.Unlock()
		what := fmt.Sprintf("%s %v", c.tool, c.args)
		require.NotEmpty(t, paths, what)
		for _, p := range paths {
			require.False(t, secretsRoute.MatchString(path.Clean(p)), "%s: path %s", what, p)
		}
		for _, m := range matched {
			require.NotContains(t, m, "/secrets/", what)
			require.Equal(t, c.intended, m, what)
		}
		if c.want == nil {
			require.True(t, res.IsError, "%s: %s", what, text(t, res))
			require.Empty(t, matched, what)
			continue
		}
		require.False(t, res.IsError, "%s: %s", what, text(t, res))
		require.Equal(t, []map[string]string{c.want}, values, what)
	}
}

// setRunPhase sets the phase of Run name in ns after delay.
func (e *env) setRunPhase(ns, name string, phase v1alpha1.RunPhase, delay time.Duration) {
	e.t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(delay)
		var run v1alpha1.Run
		if err := e.c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, &run); err != nil {
			e.t.Errorf("get run: %v", err)
			return
		}
		run.Status.Phase = phase
		if err := e.c.Status().Update(context.Background(), &run); err != nil {
			e.t.Errorf("update run: %v", err)
		}
	}()
	e.t.Cleanup(func() { <-done })
}

func TestWaitForRun(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	ctx := t.Context()
	for _, name := range []string{"done", "stuck"} {
		require.NoError(t, e.c.Create(ctx, &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: name},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "ingest"}}}))
	}
	e.setRunPhase("cinelabs-dev", "done", v1alpha1.RunSucceeded, time.Second)
	cs := e.session()
	type waited struct {
		Finished bool `json:"finished"`
		Run      struct {
			Name  string `json:"name"`
			Phase string `json:"phase"`
		} `json:"run"`
	}

	began := time.Now()
	out := decodeOK[waited](t, call(t, cs, "wait_for_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "done"}))
	require.True(t, out.Finished)
	require.Equal(t, "done", out.Run.Name)
	require.Equal(t, history.PhaseSucceeded, out.Run.Phase, "the phase as the run's record writes it")
	require.Less(t, time.Since(began), 10*time.Second)

	// The timeout runs out: not finished, the run as it stands.
	began = time.Now()
	out = decodeOK[waited](t, call(t, cs, "wait_for_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "stuck", "timeoutSeconds": 1}))
	require.False(t, out.Finished)
	require.Equal(t, "stuck", out.Run.Name)
	require.GreaterOrEqual(t, time.Since(began), time.Second)
	require.Less(t, time.Since(began), 5*time.Second)

	// A run that never turns up is an error once the wait runs out.
	res := call(t, cs, "wait_for_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "nope", "timeoutSeconds": 1})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "no run nope")

	// Out of bounds.
	res = call(t, cs, "wait_for_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "done", "timeoutSeconds": 111})
	require.True(t, res.IsError)
}

func TestWaitForEnvironment(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	p := v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}
	p.Spec.Environments = []v1alpha1.Environment{{Name: "dev"}, {Name: "bad"}}
	require.NoError(t, e.c.Create(ctx, &p))
	p.Status.Environments = []v1alpha1.EnvironmentStatus{
		{Name: "dev", Namespace: "cinelabs-dev", Phase: v1alpha1.EnvironmentCreating},
		{Name: "bad", Namespace: "cinelabs-bad", Phase: v1alpha1.EnvironmentFailed, Message: "namespace cinelabs-bad exists"},
	}
	require.NoError(t, e.c.Status().Update(ctx, &p))
	cs := e.session()
	type waited struct {
		Ready       bool `json:"ready"`
		Environment struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
			Phase     string `json:"phase"`
			Message   string `json:"message"`
		} `json:"environment"`
	}

	// Still Creating when the timeout runs out.
	out := decodeOK[waited](t, call(t, cs, "wait_for_environment", map[string]any{"project": "cinelabs", "environment": "dev", "timeoutSeconds": 1}))
	require.False(t, out.Ready)
	require.Equal(t, "Creating", out.Environment.Phase)

	// Failed: answered at once.
	began := time.Now()
	out = decodeOK[waited](t, call(t, cs, "wait_for_environment", map[string]any{"project": "cinelabs", "environment": "bad"}))
	require.False(t, out.Ready)
	require.Equal(t, "Failed", out.Environment.Phase)
	require.Contains(t, out.Environment.Message, "exists")
	require.Less(t, time.Since(began), 5*time.Second)

	// Ready a second later.
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(time.Second)
		var cur v1alpha1.Project
		if err := e.c.Get(context.Background(), client.ObjectKey{Name: "cinelabs"}, &cur); err != nil {
			t.Errorf("get project: %v", err)
			return
		}
		cur.Status.Environments[0].Phase = v1alpha1.EnvironmentReady
		if err := e.c.Status().Update(context.Background(), &cur); err != nil {
			t.Errorf("update project: %v", err)
		}
	}()
	t.Cleanup(func() { <-done })
	out = decodeOK[waited](t, call(t, cs, "wait_for_environment", map[string]any{"project": "cinelabs", "environment": "dev"}))
	require.True(t, out.Ready)
	require.Equal(t, "cinelabs-dev", out.Environment.Namespace)

	for _, args := range []map[string]any{
		{"project": "nope", "environment": "dev"},
		{"project": "cinelabs", "environment": "nope"},
	} {
		res := call(t, cs, "wait_for_environment", args)
		require.True(t, res.IsError, args)
		require.Contains(t, text(t, res), "no ", args)
	}
}

// TestWaitForEnvironmentRemoval: an environment with no phase yet is
// waited for; a Removing one is waited for until it is gone from the
// project, or the project is gone.
func TestWaitForEnvironmentRemoval(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	p := v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}
	p.Spec.Environments = []v1alpha1.Environment{{Name: "fresh"}}
	require.NoError(t, e.c.Create(ctx, &p))
	p.Status.Environments = []v1alpha1.EnvironmentStatus{
		{Name: "dev", Namespace: "cinelabs-dev", Phase: v1alpha1.EnvironmentRemoving, Message: "waiting for 1 runs to end"},
		{Name: "old", Namespace: "cinelabs-old", Phase: v1alpha1.EnvironmentRemoving},
	}
	require.NoError(t, e.c.Status().Update(ctx, &p))
	q := v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "doomed"}}
	require.NoError(t, e.c.Create(ctx, &q))
	q.Status.Environments = []v1alpha1.EnvironmentStatus{{Name: "dev", Namespace: "doomed-dev", Phase: v1alpha1.EnvironmentRemoving}}
	require.NoError(t, e.c.Status().Update(ctx, &q))
	cs := e.session()
	type waited struct {
		Ready       bool `json:"ready"`
		Removed     bool `json:"removed"`
		Environment struct {
			Phase   string `json:"phase"`
			Message string `json:"message"`
		} `json:"environment"`
	}

	// No phase yet (just created): waited for, like Creating.
	began := time.Now()
	out := decodeOK[waited](t, call(t, cs, "wait_for_environment", map[string]any{"project": "cinelabs", "environment": "fresh", "timeoutSeconds": 1}))
	require.False(t, out.Ready)
	require.Empty(t, out.Environment.Phase)
	require.GreaterOrEqual(t, time.Since(began), time.Second)

	// Still Removing when the wait runs out: the environment as it stands.
	began = time.Now()
	out = decodeOK[waited](t, call(t, cs, "wait_for_environment", map[string]any{"project": "cinelabs", "environment": "dev", "timeoutSeconds": 1}))
	require.False(t, out.Ready)
	require.False(t, out.Removed)
	require.Equal(t, "Removing", out.Environment.Phase)
	require.Contains(t, out.Environment.Message, "runs to end")
	require.GreaterOrEqual(t, time.Since(began), time.Second)

	// Gone from the project a second later: removed.
	later := func(f func()) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			time.Sleep(time.Second)
			f()
		}()
		t.Cleanup(func() { <-done })
	}
	later(func() {
		var cur v1alpha1.Project
		if err := e.c.Get(context.Background(), client.ObjectKey{Name: "cinelabs"}, &cur); err != nil {
			t.Errorf("get project: %v", err)
			return
		}
		cur.Status.Environments = cur.Status.Environments[1:]
		if err := e.c.Status().Update(context.Background(), &cur); err != nil {
			t.Errorf("update project: %v", err)
		}
	})
	out = decodeOK[waited](t, call(t, cs, "wait_for_environment", map[string]any{"project": "cinelabs", "environment": "dev", "timeoutSeconds": 10}))
	require.True(t, out.Removed)
	require.False(t, out.Ready)

	// The project gone a second later: removed too.
	later(func() {
		if err := e.c.Delete(context.Background(), &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "doomed"}}); err != nil {
			t.Errorf("delete project: %v", err)
		}
	})
	out = decodeOK[waited](t, call(t, cs, "wait_for_environment", map[string]any{"project": "doomed", "environment": "dev", "timeoutSeconds": 10}))
	require.True(t, out.Removed)
}

func TestApplyPipelineDescriptionNamesNodeClass(t *testing.T) {
	e := start(t)
	res, err := e.session().ListTools(t.Context(), nil)
	require.NoError(t, err)
	for _, tl := range res.Tools {
		if tl.Name != "apply_pipeline" {
			continue
		}
		require.Contains(t, tl.Description, "nodeClass")
		require.Contains(t, tl.Description, "sharedMemory: true")
		require.Contains(t, tl.Description, "list_node_classes")
		require.Contains(t, tl.Description, `resources.limits["nvidia.com/gpu"]`)
		require.NotContains(t, tl.Description, "nodeSelector")
		require.NotContains(t, tl.Description, "tolerations")
		return
	}
	t.Fatal("no apply_pipeline tool")
}

func TestNodeClassTools(t *testing.T) {
	e := start(t)
	require.NoError(t, e.c.Create(t.Context(), &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: "spot"},
		Spec: v1alpha1.NodeClassSpec{Description: "CPU on spot VMs", NodeSelector: map[string]string{"cloud.google.com/gke-spot": "true"}}}))
	cs := e.session()

	res := call(t, cs, "list_node_classes", map[string]any{})
	require.NotContains(t, text(t, res), "gke-spot", "placement stays with the admin")
	out := decodeOK[struct {
		NodeClasses []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"nodeClasses"`
	}](t, res)
	require.Len(t, out.NodeClasses, 1)
	require.Equal(t, "spot", out.NodeClasses[0].Name)
	require.Equal(t, "CPU on spot VMs", out.NodeClasses[0].Description)

	// The machines of each class, for "are the GPU nodes gone?".
	require.Contains(t, text(t, res), `"nodes":0`)
	require.NoError(t, e.c.Create(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1",
		Labels: map[string]string{"cloud.google.com/gke-spot": "true"}}}))
	require.NoError(t, e.c.Create(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n2"}}))
	require.NoError(t, e.c.Create(t.Context(), &v1alpha1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: "zz"}}))
	res = call(t, cs, "list_node_classes", map[string]any{})
	counted := decodeOK[struct {
		NodeClasses []map[string]any `json:"nodeClasses"`
		OtherNodes  int              `json:"otherNodes"`
	}](t, res)
	require.EqualValues(t, 1, counted.NodeClasses[0]["nodes"])
	require.EqualValues(t, 0, counted.NodeClasses[0]["busyNodes"])
	require.Contains(t, counted.NodeClasses[0], "idleSince")
	require.Nil(t, counted.NodeClasses[0]["idleSince"])
	require.Equal(t, 1, counted.OtherNodes)
	tools, err := cs.ListTools(t.Context(), nil)
	require.NoError(t, err)
	for _, tl := range tools.Tools {
		if tl.Name == "list_node_classes" {
			for _, word := range []string{"GPU nodes gone", "idleSince", "busyNodes", "otherNodes", "nodesMessage"} {
				require.Contains(t, tl.Description, word)
			}
		}
	}

	res = call(t, cs, "create_project", map[string]any{"project": "other", "environment": "dev", "nodeClass": "spot"})
	require.False(t, res.IsError, text(t, res))
	res = call(t, cs, "add_environment", map[string]any{"project": "other", "environment": "test", "nodeClass": "spot"})
	require.False(t, res.IsError, text(t, res))
	res = call(t, cs, "add_environment", map[string]any{"project": "other", "environment": "plain"})
	require.False(t, res.IsError, text(t, res))
	var p v1alpha1.Project
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "other"}, &p))
	require.Len(t, p.Spec.Environments, 3)
	require.Equal(t, "spot", p.Spec.Environments[0].NodeClass)
	require.Equal(t, "spot", p.Spec.Environments[1].NodeClass)
	require.Empty(t, p.Spec.Environments[2].NodeClass)

	got := decodeOK[struct {
		Environments []map[string]any `json:"environments"`
	}](t, call(t, cs, "get_project", map[string]any{"project": "other"}))
	require.Equal(t, "spot", got.Environments[0]["nodeClass"])
	require.NotContains(t, got.Environments[2], "nodeClass")
}

// stop_run sets a Run's spec.cancel through the API; remove_environment
// names the live Runs the removal waits for, and stop_run works on them
// while the environment is Removing.
func TestStopRunAndRemoval(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	ctx := t.Context()
	mk := func(name string, phase v1alpha1.RunPhase) {
		r := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: name},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "ingest"}}}
		require.NoError(t, e.c.Create(ctx, r))
		r.Status.Phase = phase
		require.NoError(t, e.c.Status().Update(ctx, r))
	}
	mk("ingest-1", v1alpha1.RunRunning)
	mk("ingest-2", v1alpha1.RunPending)
	mk("ingest-0", v1alpha1.RunSucceeded)
	cs := e.session()
	cancelled := func(name string) bool {
		var r v1alpha1.Run
		require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: "cinelabs-dev", Name: name}, &r))
		return r.Spec.Cancel
	}
	type stopped struct {
		Name    string `json:"name"`
		Stopped bool   `json:"stopped"`
		Message string `json:"message"`
	}

	out := decodeOK[stopped](t, call(t, cs, "stop_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "ingest-1"}))
	require.True(t, out.Stopped)
	require.Equal(t, "ingest-1", out.Name)
	require.True(t, cancelled("ingest-1"))

	out = decodeOK[stopped](t, call(t, cs, "stop_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "ingest-0"}))
	require.False(t, out.Stopped)
	require.Contains(t, out.Message, "already ended")
	require.False(t, cancelled("ingest-0"))

	res := call(t, cs, "stop_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "nope"})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "no run nope")
	require.Contains(t, text(t, res), "404")

	// The removal: its answer names the live Runs and how to stop them.
	removed := decodeOK[struct {
		OK       bool `json:"ok"`
		LiveRuns []struct {
			Name string `json:"name"`
		} `json:"liveRuns"`
		Note string `json:"note"`
	}](t, call(t, cs, "remove_environment", map[string]any{"project": "cinelabs", "environment": "dev"}))
	require.True(t, removed.OK)
	var live []string
	for _, r := range removed.LiveRuns {
		live = append(live, r.Name)
	}
	require.ElementsMatch(t, []string{"ingest-1", "ingest-2"}, live, "ingest-1 asked to stop but not ended yet")
	require.Contains(t, removed.Note, "stop_run")

	out = decodeOK[stopped](t, call(t, cs, "stop_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "ingest-2"}))
	require.True(t, out.Stopped, "a Run of an environment being removed can be stopped")
	require.True(t, cancelled("ingest-2"))
}
