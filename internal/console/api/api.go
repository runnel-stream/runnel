// Package api is the console's JSON API, served behind the checks of
// package server: Projects and their environments, the NodeClasses an
// environment or node may name, with the machines each has now
// (nodeclasses.go, nodecounts.go), a view of one
// environment (its Bundle, Pipelines, Queues, Schedules, Notifiers and newest Runs), the log of a
// run's node, starting and stopping a Run, and writing (never reading) Secrets; the
// desired Pipelines, Queues, Schedules and Notifiers of an environment's Bundle, read and edited
// one object at a time (bundle.go: never the objects
// themselves), a cron's next fire times (schedules.go), and a Notifier's
// test delivery (notifiers.go); a graph of a project's nodes and queues (graph.go), a
// server-sent-events stream of changes (events.go), and samples and byte
// ranges of a run's streams and pushes to a queue through the coordinator
// (coord.go); the installed rills and their registries, a registry's scan
// and its write-only credentials (rills.go); the Credentials the broker mints from
// and their write-only material (credentials.go); what the machines cost
// over time, by queue and by machine group (cost.go), and the PriceList
// that prices them (pricelist.go).
//
// An environment is named by its project and its name; its namespace is
// taken only from the Project's status, never from the client. A view of
// an environment that is not Ready is 404; a write to one is 409 with the
// environment's message.
//
// The console holds no read right on Secrets: it records the names of the
// Secrets it made in an environment in an annotation on the environment's
// Bundle (names.AnnotationConsoleSecrets), and replaces or deletes only
// those, and only while they still carry its managed-by label (a JSON
// patch whose first operation tests it; a delete then holds the tested
// UID as its precondition). Secret values are never returned and never
// logged. The one exception to reading them is the pull secrets of rill
// registries in names.RegistriesNamespace, read by name to scan a private
// registry (rills.go); a Credential's material in names.CredentialsNamespace
// is written without ever being read (credentials.go). Path names client-go would refuse are 404, body names 400.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/registry"
)

const (
	// maxBody caps a request body; a Secret's (at most 1 MiB of data in
	// the API server) gets maxSecretBody.
	maxBody       = 64 << 10
	maxSecretBody = 2 << 20
	// maxRuns is how many Runs an environment view lists, newest first.
	maxRuns = 50
	// Logs: the default and largest tail, and the most bytes returned.
	defaultTail = 200
	maxTail     = 500
	maxLogBytes = 1 << 20
)

// Config is what the routes use.
type Config struct {
	// Client writes Projects, Bundles (their objects and the Secrets
	// annotation), Runs and Secrets.
	Client client.Client
	// Reader reads; the manager's API reader, so nothing is cached.
	Reader client.Reader
	// Pods reads pod logs.
	Pods corev1client.PodsGetter
	// Now is the clock (Run names); nil means time.Now.
	Now func() time.Time

	// Cache, when set, backs GET /api/events: its informers report changes
	// and the stream's views are read from it. Nil leaves the route out.
	Cache cache.Cache
	// Heartbeat, Debounce and StreamLifetime time the stream (events.go);
	// zero takes the defaults.
	Heartbeat      time.Duration
	Debounce       time.Duration
	StreamLifetime time.Duration
	// ReadyWait is how long a stream opened before the cache synced waits
	// for it before a 503; zero takes 30 s.
	ReadyWait time.Duration
	// Log receives the stream's build and cache errors, each distinct one
	// once, at debug level; nil discards.
	Log *slog.Logger

	// Coordinator, when set, serves stream samples and queue pushes
	// (coord.go), and the log lines and samples of the run history
	// (history.go); nil answers them 503.
	Coordinator *Coordinator

	// History, when set, is the run history's SQL (the sidecar
	// runnel-query): the runs list, a run, the stats and the environment
	// view read runs from it (runs.go, history.go). Nil lists live Runs
	// only, and answers POST /api/history/query 503.
	History *History

	// Images reads registries for a scan and an install of a rill
	// (rills.go); nil answers them 503.
	Images registry.Resolver
	// Audit receives one Info line per change of a rill, a registry or a
	// credential; nil discards.
	Audit *slog.Logger

	// validateConfig stands in for params.ValidateConfig in tests; nil
	// means params.ValidateConfig.
	validateConfig func(schema, config []byte) ([]params.ConfigError, error)
	// downloadWriteTimeout stands in for writeTimeout in a stream
	// download, so that a test need not wait 10 s; 0 means writeTimeout.
	downloadWriteTimeout time.Duration
	// liveInterval stands in for liveInterval, how often a watched run's
	// progress is read (live.go); 0 means liveInterval.
	liveInterval time.Duration
	// liveGrace stands in for liveGrace (live.go); 0 means liveGrace.
	liveGrace time.Duration
	// notifierWait stands in for notifierTestWait (notifiers.go); 0 means
	// notifierTestWait.
	notifierWait time.Duration
	// testWaits stands in for maxTestWaits (notifiers.go); 0 means
	// maxTestWaits.
	testWaits int
	// costRows stands in for maxCostRows (cost_sql.go); 0 means
	// maxCostRows.
	costRows int
	// progress reads a run's progress for its live stream; nil means the
	// Coordinator's.
	progress coordapi.ProgressClient
}

type api struct {
	Config
	// validating holds one token while a config validation runs: one at a
	// time per console (validateRillConfig).
	validating chan struct{}
	// downloads holds one token per stream download in flight, at most
	// maxDownloads (streamDownload).
	downloads chan struct{}
	// spanReads holds one token per spans read in flight, at most
	// maxSpanReads (spans).
	spanReads chan struct{}
	// testWaitSlots holds one token per test delivery waiting for the
	// operator, at most testWaits; testing keeps the Notifiers waited on
	// (testNotifier).
	testWaitSlots chan struct{}
	testing       testFlight
	// hub and live serve the live stream of a run (live.go); set only
	// with Cache.
	hub  *Hub
	live *liveRegistry
	// nodes counts the machines of the NodeClasses (nodecounts.go).
	nodes nodeCounter
}

// Register adds the API's routes to s. With c.Cache set it also adds GET
// /api/events and GET /api/envs/{project}/{env}/runs/{run}/live, and
// returns their Hub, a manager Runnable the caller must add; otherwise it
// returns nil.
func Register(s *server.Server, c Config) *Hub {
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.validateConfig == nil {
		c.validateConfig = params.ValidateConfig
	}
	if c.downloadWriteTimeout == 0 {
		c.downloadWriteTimeout = writeTimeout
	}
	if c.liveInterval == 0 {
		c.liveInterval = liveInterval
	}
	if c.liveGrace == 0 {
		c.liveGrace = liveGrace
	}
	if c.notifierWait == 0 {
		c.notifierWait = notifierTestWait
	}
	if c.testWaits == 0 {
		c.testWaits = maxTestWaits
	}
	if c.costRows == 0 {
		c.costRows = maxCostRows
	}
	if c.progress == nil && c.Coordinator != nil {
		c.progress = c.Coordinator.progress
	}
	a := &api{Config: c, validating: make(chan struct{}, 1), downloads: make(chan struct{}, maxDownloads),
		spanReads: make(chan struct{}, maxSpanReads), testWaitSlots: make(chan struct{}, c.testWaits)}
	for _, r := range []struct {
		pattern string
		h       http.HandlerFunc
	}{
		{"GET /api/projects", a.listProjects},
		{"POST /api/projects", a.createProject},
		{"DELETE /api/projects/{name}", a.deleteProject},
		{"POST /api/projects/{name}/environments", a.addEnvironment},
		{"DELETE /api/projects/{name}/environments/{env}", a.removeEnvironment},
		{"GET /api/projects/{name}/graph", a.graph},
		{"GET /api/nodeclasses", a.listNodeClasses},
		{"GET /api/envs/{project}/{env}", a.environment},
		{"GET /api/runs", a.runsList},
		{"GET /api/run-stats", a.runStatsRoute},
		{"POST /api/history/query", a.historyQuery},
		{"GET /api/envs/{project}/{env}/runs/{run}", a.runGet},
		{"GET /api/envs/{project}/{env}/runs/{run}/logs", a.logs},
		{"GET /api/envs/{project}/{env}/runs/{run}/samples", a.samples},
		{"GET /api/envs/{project}/{env}/runs/{run}/spans", a.spans},
		{"POST /api/envs/{project}/{env}/runs", a.startRun},
		{"POST /api/envs/{project}/{env}/runs/{run}/stop", a.stopRun},
		{"GET /api/envs/{project}/{env}/pipelines/{name}", a.getPipeline},
		{"GET /api/envs/{project}/{env}/secrets", a.listSecrets},
		{"PUT /api/envs/{project}/{env}/secrets/{name}", a.putSecret},
		{"DELETE /api/envs/{project}/{env}/secrets/{name}", a.deleteSecret},
		{"GET /api/envs/{project}/{env}/bundle", a.getBundle},
		{"PUT /api/envs/{project}/{env}/bundle/{kind}/{name}", a.putBundleObject},
		{"DELETE /api/envs/{project}/{env}/bundle/{kind}/{name}", a.deleteBundleObject},
		{"GET /api/envs/{project}/{env}/runs/{run}/streams/{node}/{port}", a.streamSample},
		{"GET /api/envs/{project}/{env}/runs/{run}/streams/{node}/{port}/bytes", a.streamBytes},
		{"GET /api/envs/{project}/{env}/runs/{run}/streams/{node}/{port}/download", a.streamDownload},
		{"POST /api/envs/{project}/{env}/queues/{queue}/items", a.pushItems},
		{"POST /api/envs/{project}/{env}/notifiers/{name}/test", a.testNotifier},
		{"POST /api/schedules/preview", a.previewSchedule},
		{"GET /api/rills", a.listRills},
		{"GET /api/rills/{name}/{version}", a.getRill},
		{"POST /api/rills/{name}/{version}/validate", a.validateRillConfig},
		{"POST /api/rills/install", a.installRill},
		{"DELETE /api/rills/{name}/{version}", a.removeRill},
		{"GET /api/registries", a.listRegistries},
		{"PUT /api/registries/{name}", a.putRegistry},
		{"PUT /api/registries/{name}/credentials", a.putCredentials},
		{"DELETE /api/registries/{name}", a.deleteRegistry},
		{"POST /api/registries/{name}/scan", a.scan},
		{"GET /api/credentials", a.listCredentials},
		{"PUT /api/credentials/{name}", a.putCredential},
		{"PUT /api/credentials/{name}/material", a.putMaterial},
		{"DELETE /api/credentials/{name}", a.deleteCredential},
		{"GET /api/cost", a.costRoute},
		{"GET /api/cost/queues", a.costQueuesRoute},
		{"GET /api/cost/machines", a.costMachinesRoute},
		{"GET /api/pricelist", a.getPriceList},
		{"PUT /api/pricelist", a.putPriceList},
	} {
		s.Handle(r.pattern, r.h)
	}
	if c.Cache == nil {
		return nil
	}
	h := newHub(c)
	s.Handle("GET /api/events", http.HandlerFunc(h.serve))
	a.hub, a.live = h, newLive(c.Cache, c.Reader, c.progress, c.liveInterval, c.liveGrace)
	a.live.logErr = h.logOnce
	s.Handle("GET /api/envs/{project}/{env}/runs/{run}/live", http.HandlerFunc(a.runLive))
	return h
}

// --- responses ---

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, format string, a ...any) {
	writeJSON(w, code, map[string]string{"error": fmt.Sprintf(format, a...)})
}

// writeAPIError answers with an API server error: its message, and its
// status mapped (a validation failure is 400).
func writeAPIError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
		code = http.StatusBadRequest
	case apierrors.IsNotFound(err):
		code = http.StatusNotFound
	case apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err):
		code = http.StatusConflict
	case apierrors.IsForbidden(err):
		code = http.StatusForbidden
	default:
		var st apierrors.APIStatus
		if errors.As(err, &st) && st.Status().Code >= 400 && st.Status().Code < 600 {
			code = int(st.Status().Code)
		}
	}
	writeError(w, code, "%s", err.Error())
}

// decode reads a JSON body of at most limit bytes into v, refusing
// unknown fields and trailing data. The error names what is wrong, quoting
// the input; decodeQuiet's, for a body holding secret values, does not.
func decode(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	return readBody(w, r, limit, v, false)
}

func decodeQuiet(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	return readBody(w, r, limit, v, true)
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64, v any, quiet bool) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil {
		if _, terr := dec.Token(); terr != io.EOF {
			err = errors.New("data after the JSON value")
		}
	}
	if err != nil {
		if quiet {
			writeError(w, http.StatusBadRequest, "invalid JSON body")
		} else {
			writeError(w, http.StatusBadRequest, "invalid JSON body: %v", err)
		}
		return false
	}
	return true
}

// isLabel and isSubdomain report whether name is a DNS-1123 label (a
// Project's or an environment's name, as the CRD checks) or subdomain
// (any other object's): names client-go puts in a request path. Others
// ("..", "a/b") it refuses before sending.
func isLabel(name string) bool     { return len(validation.IsDNS1123Label(name)) == 0 }
func isSubdomain(name string) bool { return len(validation.IsDNS1123Subdomain(name)) == 0 }

// --- projects ---

type envSummary struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace"`
	Phase           string `json:"phase"`
	Message         string `json:"message"`
	AppliedRevision int64  `json:"appliedRevision"`
	// NodeClass is the environment's default class, from the spec; left
	// out when it names none (and for an environment being removed).
	NodeClass string `json:"nodeClass,omitempty"`
	// LiveRuns, of an environment being removed only, are its Runs that
	// have not ended, newest first, at most maxRuns: the removal waits for
	// them (POST .../runs/{run}/stop stops one).
	LiveRuns []liveRun `json:"liveRuns,omitempty"`
}

// liveRun is a Run that has not ended.
type liveRun struct {
	Name     string `json:"name"`
	Pipeline string `json:"pipeline"`
	Phase    string `json:"phase"`
}

type projectSummary struct {
	Name         string       `json:"name"`
	Environments []envSummary `json:"environments"`
}

// summary is p's environments: those of the spec in order, with their
// status, then those only in the status (being removed).
func summary(p *v1alpha1.Project) projectSummary {
	out := projectSummary{Name: p.Name, Environments: []envSummary{}}
	status := func(name string) *v1alpha1.EnvironmentStatus {
		for i := range p.Status.Environments {
			if p.Status.Environments[i].Name == name {
				return &p.Status.Environments[i]
			}
		}
		return nil
	}
	add := func(name, class string, s *v1alpha1.EnvironmentStatus) {
		e := envSummary{Name: name, NodeClass: class}
		if s != nil {
			e.Namespace, e.Phase, e.Message, e.AppliedRevision = s.Namespace, string(s.Phase), s.Message, s.AppliedRevision
		}
		out.Environments = append(out.Environments, e)
	}
	for _, e := range p.Spec.Environments {
		add(e.Name, e.NodeClass, status(e.Name))
	}
	// An environment in the status but no longer in the spec is being
	// removed, whatever phase the controller last wrote (it may not have
	// acted on the removal yet): never Ready to a reader.
	for _, s := range p.Status.Environments {
		if !slices.ContainsFunc(p.Spec.Environments, func(e v1alpha1.Environment) bool { return e.Name == s.Name }) {
			s.Phase = v1alpha1.EnvironmentRemoving
			add(s.Name, "", &s)
		}
	}
	return out
}

func (a *api) listProjects(w http.ResponseWriter, r *http.Request) {
	out, err := projectList(r.Context(), a.Reader)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// projectList is the body of GET /api/projects read from rd: every
// Project's summary, by name.
func projectList(ctx context.Context, rd client.Reader) ([]projectSummary, error) {
	var list v1alpha1.ProjectList
	if err := rd.List(ctx, &list); err != nil {
		return nil, err
	}
	slices.SortFunc(list.Items, func(x, y v1alpha1.Project) int { return strings.Compare(x.Name, y.Name) })
	out := make([]projectSummary, 0, len(list.Items))
	for i := range list.Items {
		ps := summary(&list.Items[i])
		for j := range ps.Environments {
			e := &ps.Environments[j]
			if e.Phase != string(v1alpha1.EnvironmentRemoving) || e.Namespace == "" {
				continue
			}
			live, err := liveRuns(ctx, rd, e.Namespace)
			if err != nil {
				return nil, err
			}
			e.LiveRuns = live
		}
		out = append(out, ps)
	}
	return out, nil
}

// liveRuns are the Runs of namespace ns that have not ended (what the
// project controller waits for before it deletes the namespace), newest
// first, at most maxRuns; nil for none.
func liveRuns(ctx context.Context, rd client.Reader, ns string) ([]liveRun, error) {
	var runs v1alpha1.RunList
	if err := rd.List(ctx, &runs, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	slices.SortFunc(runs.Items, newestFirst)
	var out []liveRun
	for _, run := range runs.Items {
		if run.Status.Phase.Terminal() {
			continue
		}
		if len(out) == maxRuns {
			break
		}
		out = append(out, liveRun{Name: run.Name, Pipeline: run.Spec.PipelineRef.Name, Phase: string(run.Status.Phase)})
	}
	return out, nil
}

type envBody struct {
	Name string `json:"name"`
	// NodeClass is optional; a class that does not exist is accepted here
	// (the operator checks it at run start).
	NodeClass string `json:"nodeClass,omitempty"`
}

func (a *api) createProject(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name         string    `json:"name"`
		Environments []envBody `json:"environments"`
	}
	if !decode(w, r, maxBody, &body) {
		return
	}
	p := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: body.Name}}
	for _, e := range body.Environments {
		p.Spec.Environments = append(p.Spec.Environments, v1alpha1.Environment{Name: e.Name, NodeClass: e.NodeClass})
	}
	if err := a.Client.Create(r.Context(), p); err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, summary(p))
}

func (a *api) deleteProject(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !isLabel(name) {
		writeError(w, http.StatusNotFound, "no project %q", name)
		return
	}
	p := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := a.Client.Delete(r.Context(), p); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// updateProject reads Project name, applies edit and writes it back with
// the resourceVersion read (an optimistic lock): a concurrent change is a
// 409 asking to retry. edit answers itself and returns false to stop.
func (a *api) updateProject(w http.ResponseWriter, r *http.Request, name string, edit func(*v1alpha1.Project) bool) {
	if !isLabel(name) {
		writeError(w, http.StatusNotFound, "no project %q", name)
		return
	}
	var p v1alpha1.Project
	if err := a.Reader.Get(r.Context(), client.ObjectKey{Name: name}, &p); err != nil {
		writeAPIError(w, err)
		return
	}
	if !edit(&p) {
		return
	}
	if err := a.Client.Update(r.Context(), &p); err != nil {
		if apierrors.IsConflict(err) {
			writeError(w, http.StatusConflict, "project %s changed meanwhile; retry", name)
			return
		}
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (a *api) addEnvironment(w http.ResponseWriter, r *http.Request) {
	var body envBody
	if !decode(w, r, maxBody, &body) {
		return
	}
	project := r.PathValue("name")
	a.updateProject(w, r, project, func(p *v1alpha1.Project) bool {
		if slices.ContainsFunc(p.Spec.Environments, func(e v1alpha1.Environment) bool { return e.Name == body.Name }) {
			writeError(w, http.StatusConflict, "project %s already has environment %s", project, body.Name)
			return false
		}
		p.Spec.Environments = append(p.Spec.Environments, v1alpha1.Environment{Name: body.Name, NodeClass: body.NodeClass})
		return true
	})
}

func (a *api) removeEnvironment(w http.ResponseWriter, r *http.Request) {
	project, name := r.PathValue("name"), r.PathValue("env")
	a.updateProject(w, r, project, func(p *v1alpha1.Project) bool {
		i := slices.IndexFunc(p.Spec.Environments, func(e v1alpha1.Environment) bool { return e.Name == name })
		if i < 0 {
			writeError(w, http.StatusNotFound, "project %s has no environment %s", project, name)
			return false
		}
		p.Spec.Environments = slices.Delete(p.Spec.Environments, i, i+1)
		return true
	})
}

// --- environments ---

// resolve finds the namespace of the environment the request names, from
// the Project's status. It answers itself when it returns false: 404 for a
// project or environment it does not know; for one that is not Ready, 404
// to a view and 409 to a write.
func (a *api) resolve(w http.ResponseWriter, r *http.Request, write bool) (*v1alpha1.EnvironmentStatus, bool) {
	s, ok := a.find(w, r)
	if !ok {
		return nil, false
	}
	project, name := r.PathValue("project"), r.PathValue("env")
	if s == nil || s.Phase != v1alpha1.EnvironmentReady || s.Namespace == "" {
		code := http.StatusNotFound
		if write {
			code = http.StatusConflict
		}
		msg := fmt.Sprintf("environment %s of project %s is not ready", name, project)
		if s != nil && s.Phase != "" {
			msg += " (" + string(s.Phase) + ")"
		}
		if s != nil && s.Message != "" {
			msg += ": " + s.Message
		}
		writeError(w, code, "%s", msg)
		return nil, false
	}
	return s, true
}

// find finds the environment the request names in its Project: its
// status, nil while it has none yet. It answers 404 itself, and returns
// false, for a project or environment it does not know.
func (a *api) find(w http.ResponseWriter, r *http.Request) (*v1alpha1.EnvironmentStatus, bool) {
	project, name := r.PathValue("project"), r.PathValue("env")
	if !isLabel(project) {
		writeError(w, http.StatusNotFound, "no project %q", project)
		return nil, false
	}
	if !isLabel(name) {
		writeError(w, http.StatusNotFound, "project %s has no environment %q", project, name)
		return nil, false
	}
	var p v1alpha1.Project
	if err := a.Reader.Get(r.Context(), client.ObjectKey{Name: project}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "no project %s", project)
			return nil, false
		}
		writeAPIError(w, err)
		return nil, false
	}
	var s *v1alpha1.EnvironmentStatus
	for i := range p.Status.Environments {
		if p.Status.Environments[i].Name == name {
			s = &p.Status.Environments[i]
		}
	}
	inSpec := slices.ContainsFunc(p.Spec.Environments, func(e v1alpha1.Environment) bool { return e.Name == name })
	if s == nil && !inSpec {
		writeError(w, http.StatusNotFound, "project %s has no environment %s", project, name)
		return nil, false
	}
	return s, true
}

type condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason"`
	Message            string `json:"message"`
	LastTransitionTime string `json:"lastTransitionTime,omitempty"`
}

func conditions(cs []metav1.Condition) []condition {
	out := make([]condition, 0, len(cs))
	for _, c := range cs {
		out = append(out, condition{Type: c.Type, Status: string(c.Status), Reason: c.Reason, Message: c.Message,
			LastTransitionTime: timestamp(&c.LastTransitionTime)})
	}
	return out
}

// timestamp is t in RFC 3339, or "" when unset.
func timestamp(t *metav1.Time) string {
	if t == nil || t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

type bundleObject struct {
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	Applied bool   `json:"applied"`
	Message string `json:"message"`
}

type bundleView struct {
	Revision        int64          `json:"revision"`
	AppliedRevision int64          `json:"appliedRevision"`
	Objects         []bundleObject `json:"objects"`
	Conditions      []condition    `json:"conditions"`
}

// pipelineNode is a node of a Pipeline: its image, or for a rill node its
// rill (<name>@<version>) and the pinned image the newest Run of the
// Pipeline resolved it to ("" until one has).
type pipelineNode struct {
	ID    string `json:"id"`
	Image string `json:"image"`
	Rill  string `json:"rill,omitempty"`
}

type pipelineEdge struct {
	From string `json:"from"`
	Port string `json:"port,omitempty"`
	To   string `json:"to"`
}

type pipelineView struct {
	Name    string         `json:"name"`
	Valid   bool           `json:"valid"`
	Message string         `json:"message"`
	Nodes   []pipelineNode `json:"nodes"`
	Edges   []pipelineEdge `json:"edges"`
}

type queueStatus struct {
	Ready                bool   `json:"ready"`
	Message              string `json:"message"`
	Waiting              int64  `json:"waiting"`
	Retrying             int64  `json:"retrying"`
	Running              int64  `json:"running"`
	Done                 int64  `json:"done"`
	Failed               int64  `json:"failed"`
	OldestWaitingSeconds int64  `json:"oldestWaitingSeconds"`
}

type queueView struct {
	Name     string      `json:"name"`
	Pipeline string      `json:"pipeline"`
	Status   queueStatus `json:"status"`
}

type nodeFailure struct {
	Attempt  int32  `json:"attempt"`
	ExitCode int32  `json:"exitCode"`
	Reason   string `json:"reason"`
	Message  string `json:"message"`
	Time     string `json:"time"`
}

// runNode is a node of a runView. Message is what a node of a live Run says
// now (why it waits, for one); left out when it says nothing, and once the
// Run has ended.
type runNode struct {
	ID          string       `json:"id"`
	Phase       string       `json:"phase"`
	Message     string       `json:"message,omitempty"`
	Attempt     int32        `json:"attempt"`
	LastFailure *nodeFailure `json:"lastFailure"`
}

// runView is a run of the environment view: from its Run in Kubernetes
// (Live when it has not ended), or from the run history once the Run is
// gone.
type runView struct {
	UID        string    `json:"uid"`
	Name       string    `json:"name"`
	Pipeline   string    `json:"pipeline"`
	Phase      string    `json:"phase"`
	Start      string    `json:"start"`
	Completion string    `json:"completion"`
	Message    string    `json:"message"`
	Nodes      []runNode `json:"nodes"`
	Live       bool      `json:"live"`

	created time.Time // the order of the list
}

type envView struct {
	Namespace string         `json:"namespace"`
	Phase     string         `json:"phase"`
	Bundle    bundleView     `json:"bundle"`
	Pipelines []pipelineView `json:"pipelines"`
	Queues    []queueView    `json:"queues"`
	Schedules []scheduleView `json:"schedules"`
	Notifiers []notifierView `json:"notifiers"`
	// Runs are the newest maxRuns runs, from the run history with the
	// Runs in Kubernetes over them (runs.go envRuns); RunsDegraded tells
	// that the history could not be read, so only the Runs in Kubernetes
	// are listed.
	Runs         []runView `json:"runs"`
	RunsDegraded bool      `json:"runsDegraded,omitempty"`
}

func (a *api) environment(w http.ResponseWriter, r *http.Request) {
	s, ok := a.resolve(w, r, false)
	if !ok {
		return
	}
	v, err := view(r.Context(), a.Reader, a.History, r.PathValue("project"), s)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// view reads the environment whose status is s, of project, from rd: the
// API reader for GET /api/envs, the cache for the event stream; its runs
// also from hist (nil: none).
func view(ctx context.Context, rd client.Reader, hist *History, project string, s *v1alpha1.EnvironmentStatus) (*envView, error) {
	ns := s.Namespace
	v := &envView{Namespace: ns, Phase: string(s.Phase),
		Bundle:    bundleView{Objects: []bundleObject{}, Conditions: []condition{}},
		Pipelines: []pipelineView{}, Queues: []queueView{}, Schedules: []scheduleView{},
		Notifiers: []notifierView{}, Runs: []runView{}}

	var b v1alpha1.Bundle
	switch err := rd.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b); {
	case err == nil:
		v.Bundle.Revision, v.Bundle.AppliedRevision = b.Spec.Revision, b.Status.AppliedRevision
		for _, o := range b.Status.Objects {
			v.Bundle.Objects = append(v.Bundle.Objects, bundleObject{Kind: o.Kind, Name: o.Name, Applied: o.Applied, Message: o.Message})
		}
		v.Bundle.Conditions = conditions(b.Status.Conditions)
	case !apierrors.IsNotFound(err):
		return nil, err
	}

	var runs v1alpha1.RunList
	if err := rd.List(ctx, &runs, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	slices.SortFunc(runs.Items, newestFirst)

	var pipelines v1alpha1.PipelineList
	if err := rd.List(ctx, &pipelines, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	slices.SortFunc(pipelines.Items, func(x, y v1alpha1.Pipeline) int { return strings.Compare(x.Name, y.Name) })
	for _, p := range pipelines.Items {
		pv := pipelineView{Name: p.Name, Nodes: []pipelineNode{}, Edges: []pipelineEdge{}}
		if valid, msg := verdict(&p); valid != nil {
			pv.Valid, pv.Message = *valid, msg
		}
		for _, n := range p.Spec.Nodes {
			pn := pipelineNode{ID: n.ID, Image: n.Image, Rill: n.Rill}
			if n.Rill != "" {
				pn.Image = resolvedImage(runs.Items, p.Name, n.ID, n.Rill)
			}
			pv.Nodes = append(pv.Nodes, pn)
		}
		for _, e := range p.Spec.Edges {
			pv.Edges = append(pv.Edges, pipelineEdge{From: e.From, Port: e.Port, To: e.To})
		}
		v.Pipelines = append(v.Pipelines, pv)
	}

	var queues v1alpha1.QueueList
	if err := rd.List(ctx, &queues, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	slices.SortFunc(queues.Items, func(x, y v1alpha1.Queue) int { return strings.Compare(x.Name, y.Name) })
	for _, q := range queues.Items {
		qv := queueView{Name: q.Name, Status: queueStatus{
			Waiting: q.Status.Waiting, Retrying: q.Status.Retrying, Running: q.Status.Running,
			Done: q.Status.Done, Failed: q.Status.Failed, OldestWaitingSeconds: q.Status.OldestWaitingSeconds}}
		if q.Spec.PipelineRef != nil {
			qv.Pipeline = q.Spec.PipelineRef.Name
		}
		if c := meta.FindStatusCondition(q.Status.Conditions, v1alpha1.ConditionReady); c != nil {
			qv.Status.Ready, qv.Status.Message = c.Status == metav1.ConditionTrue, c.Message
		}
		v.Queues = append(v.Queues, qv)
	}

	var schedules v1alpha1.ScheduleList
	if err := rd.List(ctx, &schedules, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	v.Schedules = scheduleViews(schedules.Items)

	var notifiers v1alpha1.NotifierList
	if err := rd.List(ctx, &notifiers, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	v.Notifiers = notifierViews(notifiers.Items)

	v.Runs, v.RunsDegraded = envRuns(ctx, hist, project, s.Name, ns, runs.Items)
	return v, nil
}

// resolvedImage is the pinned image the newest of runs (newest first) of
// pipeline resolved its rill node id to, while the node named rill; "" when
// none has.
func resolvedImage(runs []v1alpha1.Run, pipeline, id, rill string) string {
	for _, run := range runs {
		if run.Spec.PipelineRef.Name != pipeline {
			continue
		}
		for _, n := range run.Status.Resolved {
			if n.ID == id && n.Rill == rill && n.Image != "" {
				return n.Image
			}
		}
	}
	return ""
}

// newestFirst orders Runs newest first: by creation time, then by name
// (a later name first) within a second.
func newestFirst(x, y v1alpha1.Run) int {
	if c := y.CreationTimestamp.Compare(x.CreationTimestamp.Time); c != 0 {
		return c
	}
	return strings.Compare(y.Name, x.Name)
}

// --- runs ---

func (a *api) startRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Pipeline string          `json:"pipeline"`
		Params   json.RawMessage `json:"params,omitempty"`
		// Via is "mcp" from the MCP tool start_run; empty for the UI.
		Via string `json:"via,omitempty"`
	}
	if !decode(w, r, maxBody, &body) {
		return
	}
	via := names.StartedViaConsole
	switch body.Via {
	case "":
	case names.StartedViaMCP:
		via = names.StartedViaMCP
	default:
		writeError(w, http.StatusBadRequest, "via must be empty or %q", names.StartedViaMCP)
		return
	}
	if body.Pipeline == "" {
		writeError(w, http.StatusBadRequest, "pipeline is required")
		return
	}
	if !isSubdomain(body.Pipeline) {
		writeError(w, http.StatusBadRequest, "pipeline %q is not a valid name", body.Pipeline)
		return
	}
	var runParams *apiextensionsv1.JSON
	if p := strings.TrimSpace(string(body.Params)); p != "" && p != "null" {
		if !strings.HasPrefix(p, "{") {
			writeError(w, http.StatusBadRequest, "params must be a JSON object")
			return
		}
		// Refused here, before anything is written, as the operator
		// would fail the Run at start.
		if err := params.CheckParamsShape([]byte(p)); err != nil {
			writeError(w, http.StatusBadRequest, "%v", err)
			return
		}
		runParams = &apiextensionsv1.JSON{Raw: []byte(p)}
	}
	s, ok := a.resolve(w, r, true)
	if !ok {
		return
	}
	ctx := r.Context()
	if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: s.Namespace, Name: body.Pipeline}, &v1alpha1.Pipeline{}); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusBadRequest, "environment has no pipeline %s", body.Pipeline)
			return
		}
		writeAPIError(w, err)
		return
	}
	name := fmt.Sprintf("%s-%d", body.Pipeline, a.Now().Unix())
	create := func(name string) error {
		return a.Client.Create(ctx, &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Namespace: s.Namespace, Name: name,
				Labels: map[string]string{names.LabelManagedBy: names.ConsoleName, names.StartedViaLabel: via}},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: body.Pipeline}, Params: runParams},
		})
	}
	err := create(name)
	if apierrors.IsAlreadyExists(err) {
		var suffix [2]byte
		_, _ = rand.Read(suffix[:])
		name += "-" + hex.EncodeToString(suffix[:])
		err = create(name)
	}
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"name": name})
}

// stopRun asks a Run to stop: spec.cancel set true (the operator then
// stops its pods and the Run ends Cancelled). It works in an environment
// of any phase whose namespace is known, Removing included: a removal
// waits for the environment's Runs to end, and this is how a person or an
// agent ends them. A Run that has ended is left alone, and one already
// asked is not written again; both answer 200 like a stop. The patch is a
// JSON patch that tests the UID read and adds only /spec/cancel.
func (a *api) stopRun(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("run")
	s, ok := a.find(w, r)
	if !ok {
		return
	}
	if s == nil || s.Namespace == "" {
		writeError(w, http.StatusConflict, "environment %s of project %s has no namespace yet", r.PathValue("env"), r.PathValue("project"))
		return
	}
	if !isSubdomain(name) {
		writeError(w, http.StatusNotFound, "no run %q", name)
		return
	}
	ctx := r.Context()
	var run v1alpha1.Run
	if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: s.Namespace, Name: name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "no run %s in environment %s", name, r.PathValue("env"))
			return
		}
		writeAPIError(w, err)
		return
	}
	phase := run.Status.Phase
	answer := func(stopped bool, msg string) {
		writeJSON(w, http.StatusOK, map[string]any{"name": name, "phase": string(phase), "stopped": stopped, "message": msg})
	}
	switch {
	case phase.Terminal():
		answer(false, fmt.Sprintf("run %s already ended (%s); nothing to stop", name, phase))
		return
	case run.Spec.Cancel:
		answer(true, fmt.Sprintf("run %s was already asked to stop; the operator stops its pods and it ends Cancelled", name))
		return
	}
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": string(run.UID)},
		{"op": "add", "path": "/spec/cancel", "value": true},
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	target := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: s.Namespace, Name: name}}
	if err := a.Client.Patch(ctx, target, client.RawPatch(types.JSONPatchType, patch)); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "no run %s in environment %s", name, r.PathValue("env"))
			return
		}
		writeAPIError(w, err)
		return
	}
	answer(true, fmt.Sprintf("run %s asked to stop: the operator stops its pods and it ends Cancelled", name))
}

// newestPod is the pod of the latest attempt, the newest of those; nil
// for none. A pod without a readable attempt label counts as attempt -1.
func newestPod(pods []corev1.Pod) *corev1.Pod {
	attempt := func(p *corev1.Pod) int {
		n, err := strconv.Atoi(p.Labels[names.LabelAttempt])
		if err != nil {
			return -1
		}
		return n
	}
	var best *corev1.Pod
	for i := range pods {
		p := &pods[i]
		if best == nil || attempt(p) > attempt(best) ||
			(attempt(p) == attempt(best) && best.CreationTimestamp.Before(&p.CreationTimestamp)) {
			best = p
		}
	}
	return best
}

// --- secrets ---

// secretName checks the Secret name of the request: a DNS subdomain not
// starting with names.ReservedSecretPrefix.
func secretName(w http.ResponseWriter, r *http.Request) (string, bool) {
	name := r.PathValue("name")
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		writeError(w, http.StatusBadRequest, "Secret name %q: %s", name, strings.Join(errs, "; "))
		return "", false
	}
	if strings.HasPrefix(name, names.ReservedSecretPrefix) {
		writeError(w, http.StatusBadRequest, "Secret names starting with %q are Runnel's own", names.ReservedSecretPrefix)
		return "", false
	}
	return name, true
}

// managed is the set of Secret names recorded on b.
func managed(b *v1alpha1.Bundle) []string {
	var out []string
	for _, n := range strings.Split(b.Annotations[names.AnnotationConsoleSecrets], ",") {
		if n = strings.TrimSpace(n); n != "" {
			out = append(out, n)
		}
	}
	return out
}

// listSecrets answers the names of the Secrets the console made in the
// environment (recorded on its Bundle), sorted; never their values.
func (a *api) listSecrets(w http.ResponseWriter, r *http.Request) {
	s, ok := a.resolve(w, r, false)
	if !ok {
		return
	}
	b, err := a.desired(r.Context(), s.Namespace)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	list := managed(b)
	if list == nil {
		list = []string{}
	}
	slices.Sort(list)
	writeJSON(w, http.StatusOK, map[string][]string{"secrets": list})
}

// bundle reads the Bundle of namespace ns; it answers itself when it
// returns false (no Bundle, or one being removed: 409).
func (a *api) bundle(w http.ResponseWriter, ctx context.Context, ns string) (*v1alpha1.Bundle, bool) {
	var b v1alpha1.Bundle
	if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusConflict, "the environment has no Bundle yet; retry")
			return nil, false
		}
		writeAPIError(w, err)
		return nil, false
	}
	if b.Annotations[names.AnnotationRemoving] != "" {
		writeError(w, http.StatusConflict, "the environment is being removed")
		return nil, false
	}
	return &b, true
}

// record adds (add true) or removes name in the Bundle's list of Secrets,
// retrying on a conflict.
func (a *api) record(ctx context.Context, ns, name string, add bool) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var b v1alpha1.Bundle
		if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b); err != nil {
			return err
		}
		list := managed(&b)
		has := slices.Contains(list, name)
		switch {
		case add && !has:
			list = append(list, name)
		case !add && has:
			list = slices.DeleteFunc(list, func(n string) bool { return n == name })
		default:
			return nil
		}
		slices.Sort(list)
		if len(list) == 0 {
			delete(b.Annotations, names.AnnotationConsoleSecrets)
		} else {
			metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationConsoleSecrets, strings.Join(list, ","))
		}
		return a.Client.Update(ctx, &b)
	})
}

// labelTest is the JSON patch operation that fails unless the Secret
// carries the console's managed-by label.
var labelTest = map[string]any{
	"op":    "test",
	"path":  "/metadata/labels/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(names.LabelManagedBy),
	"value": names.ConsoleName,
}

// patchOurs applies the JSON patch (starting with labelTest) to Secret
// name, reading back its metadata only, never its values. A Secret gone
// returns nil and true; one without the console's label answers 409.
func (a *api) patchOurs(w http.ResponseWriter, ctx context.Context, ns, name string, patch []byte) (*metav1.PartialObjectMetadata, bool) {
	m := &metav1.PartialObjectMetadata{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	err := a.Client.Patch(ctx, m, client.RawPatch(types.JSONPatchType, patch))
	switch {
	case err == nil:
		return m, true
	case apierrors.IsNotFound(err):
		return nil, true
	case testFailed(err):
		writeError(w, http.StatusConflict, "Secret %s no longer carries the label %s=%s: runnel-console did not make it and leaves it alone",
			name, names.LabelManagedBy, names.ConsoleName)
		return nil, false
	default:
		writeAPIError(w, err)
		return nil, false
	}
}

// testFailed reports whether err is the API server's answer to a JSON
// patch whose test operation failed: Invalid without field causes (a
// validation failure of the patched object names its fields).
func testFailed(err error) bool {
	var st apierrors.APIStatus
	if !apierrors.IsInvalid(err) || !errors.As(err, &st) {
		return false
	}
	d := st.Status().Details
	return d == nil || len(d.Causes) == 0
}

func (a *api) putSecret(w http.ResponseWriter, r *http.Request) {
	name, ok := secretName(w, r)
	if !ok {
		return
	}
	var body struct {
		Data map[string]string `json:"data"`
	}
	if !decodeQuiet(w, r, maxSecretBody, &body) {
		return
	}
	if len(body.Data) == 0 {
		writeError(w, http.StatusBadRequest, "data needs at least one key")
		return
	}
	data := make(map[string][]byte, len(body.Data))
	for k, v := range body.Data {
		if errs := validation.IsConfigMapKey(k); len(errs) > 0 {
			writeError(w, http.StatusBadRequest, "key %q: %s", k, strings.Join(errs, "; "))
			return
		}
		data[k] = []byte(v)
	}
	s, ok := a.resolve(w, r, true)
	if !ok {
		return
	}
	ctx := r.Context()
	b, ok := a.bundle(w, ctx, s.Namespace)
	if !ok {
		return
	}
	ours := slices.Contains(managed(b), name)
	secret := func() *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: s.Namespace, Name: name,
				Labels: map[string]string{names.LabelManagedBy: names.ConsoleName}},
			Type: corev1.SecretTypeOpaque,
			Data: data,
		}
	}
	// Made first, recorded after: a failure between leaves a Secret the
	// console will not touch, never a record of someone else's.
	err := a.Client.Create(ctx, secret())
	switch {
	case apierrors.IsAlreadyExists(err) && ours:
		// Replaced whole, only while it still carries the console's label:
		// a recorded name may since have been taken by someone else's.
		patch, merr := json.Marshal([]map[string]any{
			labelTest,
			{"op": "add", "path": "/data", "value": data},
		})
		if merr != nil {
			writeError(w, http.StatusInternalServerError, "encode patch")
			return
		}
		if _, ok := a.patchOurs(w, ctx, s.Namespace, name, patch); !ok {
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	case apierrors.IsAlreadyExists(err):
		writeError(w, http.StatusConflict, "a Secret %s exists that runnel-console did not make; it is left alone", name)
		return
	}
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if !ours {
		if err := a.record(ctx, s.Namespace, name, true); err != nil {
			writeError(w, http.StatusInternalServerError, "Secret %s saved but not recorded, so the console cannot replace or delete it: %v", name, err)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) deleteSecret(w http.ResponseWriter, r *http.Request) {
	name, ok := secretName(w, r)
	if !ok {
		return
	}
	s, ok := a.resolve(w, r, true)
	if !ok {
		return
	}
	ctx := r.Context()
	b, ok := a.bundle(w, ctx, s.Namespace)
	if !ok {
		return
	}
	if !slices.Contains(managed(b), name) {
		writeError(w, http.StatusConflict, "runnel-console did not make Secret %s; it deletes only those it made", name)
		return
	}
	// Deleted only while it carries the console's label, and only the one
	// object that was tested (its UID as the precondition).
	patch, _ := json.Marshal([]map[string]any{labelTest})
	m, ok := a.patchOurs(w, ctx, s.Namespace, name, patch)
	if !ok {
		return
	}
	if m != nil {
		uid := m.UID
		err := a.Client.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: s.Namespace, Name: name}},
			client.Preconditions{UID: &uid})
		if err != nil && !apierrors.IsNotFound(err) {
			writeAPIError(w, err)
			return
		}
	}
	if err := a.record(ctx, s.Namespace, name, false); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
