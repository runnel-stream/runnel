package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/test/envtest"
)

const testToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// env is one test's API server, the console's server with the API
// registered, and the admin's client.
type env struct {
	t     *testing.T
	cfg   *rest.Config
	c     client.Client
	h     http.Handler
	clock time.Time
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
	e := &env{t: t, cfg: cfg, c: c, clock: time.Unix(1_800_000_000, 0)}
	Register(s, Config{Client: c, Reader: c, Pods: cs.CoreV1(), Now: func() time.Time { return e.clock }})
	e.h = s.Handler()
	return e
}

// do sends a request through the whole chain with the token and, for a
// body, the JSON content type.
func (e *env) do(method, path, body string) *httptest.ResponseRecorder {
	e.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8081"
	r.Header.Set("Authorization", "Bearer "+testToken)
	if method != http.MethodGet {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	e.h.ServeHTTP(w, r)
	return w
}

func decodeBody[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v), w.Body.String())
	return v
}

func errorOf(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	require.Equal(t, "application/json", w.Header().Get("Content-Type"), w.Body.String())
	return decodeBody[map[string]string](t, w)["error"]
}

func (e *env) project(name string) *v1alpha1.Project {
	e.t.Helper()
	var p v1alpha1.Project
	require.NoError(e.t, e.c.Get(e.t.Context(), client.ObjectKey{Name: name}, &p))
	return &p
}

// readyEnv makes project with environment envName Ready in namespace ns,
// as the project controller would: the namespace, an empty Bundle and the
// Project's status.
func (e *env) readyEnv(project, envName, ns string) {
	e.t.Helper()
	ctx := e.t.Context()
	require.NoError(e.t, e.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	require.NoError(e.t, e.c.Create(ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName}}))
	var p v1alpha1.Project
	err := e.c.Get(ctx, client.ObjectKey{Name: project}, &p)
	if apierrors.IsNotFound(err) {
		p = v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: project}}
		p.Spec.Environments = []v1alpha1.Environment{{Name: envName}}
		require.NoError(e.t, e.c.Create(ctx, &p))
	} else {
		require.NoError(e.t, err)
		p.Spec.Environments = append(p.Spec.Environments, v1alpha1.Environment{Name: envName})
		require.NoError(e.t, e.c.Update(ctx, &p))
	}
	p.Status.Environments = append(p.Status.Environments, v1alpha1.EnvironmentStatus{
		Name: envName, Namespace: ns, Phase: v1alpha1.EnvironmentReady, AppliedRevision: 3})
	require.NoError(e.t, e.c.Status().Update(ctx, &p))
}

type projectJSON struct {
	Name         string `json:"name"`
	Environments []struct {
		Name            string `json:"name"`
		Namespace       string `json:"namespace"`
		Phase           string `json:"phase"`
		Message         string `json:"message"`
		AppliedRevision int64  `json:"appliedRevision"`
	} `json:"environments"`
}

func TestCreateListDeleteProject(t *testing.T) {
	e := start(t)
	w := e.do("GET", "/api/projects", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `[]`, w.Body.String())

	w = e.do("POST", "/api/projects", `{"name":"cinelabs","environments":[{"name":"dev"},{"name":"prod"}]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	p := e.project("cinelabs")
	require.Equal(t, []v1alpha1.Environment{{Name: "dev", Mode: v1alpha1.EnvironmentAuto}, {Name: "prod", Mode: v1alpha1.EnvironmentAuto}}, p.Spec.Environments)

	w = e.do("POST", "/api/projects", `{"name":"cinelabs","environments":[{"name":"dev"}]}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "already exists")

	// The controller's status shows in the list.
	p.Status.Environments = []v1alpha1.EnvironmentStatus{{Name: "dev", Namespace: "cinelabs-dev", Phase: v1alpha1.EnvironmentReady, AppliedRevision: 2}}
	require.NoError(t, e.c.Status().Update(t.Context(), p))
	w = e.do("GET", "/api/projects", "")
	require.Equal(t, http.StatusOK, w.Code)
	list := decodeBody[[]projectJSON](t, w)
	require.Len(t, list, 1)
	require.Equal(t, "cinelabs", list[0].Name)
	require.Len(t, list[0].Environments, 2)
	require.Equal(t, "dev", list[0].Environments[0].Name)
	require.Equal(t, "cinelabs-dev", list[0].Environments[0].Namespace)
	require.Equal(t, "Ready", list[0].Environments[0].Phase)
	require.Equal(t, int64(2), list[0].Environments[0].AppliedRevision)
	require.Equal(t, "prod", list[0].Environments[1].Name)
	require.Empty(t, list[0].Environments[1].Namespace, "not made yet")

	w = e.do("DELETE", "/api/projects/cinelabs", "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.True(t, apierrors.IsNotFound(e.c.Get(t.Context(), client.ObjectKey{Name: "cinelabs"}, &v1alpha1.Project{})))
	require.Equal(t, http.StatusNotFound, e.do("DELETE", "/api/projects/cinelabs", "").Code)
}

// TestRemovedEnvironmentShowsRemoving: an environment taken out of the
// spec but still in the status (the controller has not acted yet) is
// listed as Removing, its namespace and message kept, never as Ready.
func TestRemovedEnvironmentShowsRemoving(t *testing.T) {
	e := start(t)
	w := e.do("POST", "/api/projects", `{"name":"cinelabs","environments":[{"name":"dev"},{"name":"prod"}]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	p := e.project("cinelabs")
	p.Status.Environments = []v1alpha1.EnvironmentStatus{
		{Name: "dev", Namespace: "cinelabs-dev", Phase: v1alpha1.EnvironmentReady, Message: "applied", AppliedRevision: 2},
		{Name: "prod", Namespace: "cinelabs-prod", Phase: v1alpha1.EnvironmentReady},
	}
	require.NoError(t, e.c.Status().Update(t.Context(), p))

	w = e.do("DELETE", "/api/projects/cinelabs/environments/dev", "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	w = e.do("GET", "/api/projects", "")
	require.Equal(t, http.StatusOK, w.Code)
	list := decodeBody[[]projectJSON](t, w)
	require.Len(t, list, 1)
	require.Len(t, list[0].Environments, 2)
	require.Equal(t, "prod", list[0].Environments[0].Name)
	require.Equal(t, "Ready", list[0].Environments[0].Phase)
	dev := list[0].Environments[1]
	require.Equal(t, "dev", dev.Name)
	require.Equal(t, "Removing", dev.Phase)
	require.Equal(t, "cinelabs-dev", dev.Namespace)
	require.Equal(t, "applied", dev.Message)
}

// Review Focus 3: a name the API server refuses comes back as a 400 with
// the server's message, and nothing is made.
func TestCreateProjectInvalid(t *testing.T) {
	e := start(t)
	long := strings.Repeat("a", 70)
	w := e.do("POST", "/api/projects", `{"name":"`+long+`","environments":[{"name":"dev"}]}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "name must be a DNS label of at most 63 characters")

	w = e.do("POST", "/api/projects", `{"name":"cinelabs","environments":[{"name":"Bad_Name"}]}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "spec.environments[0].name")

	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/projects", `{"name":`).Code, "broken JSON")
	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/projects", `{"name":"x","namespace":"kube-system"}`).Code, "unknown field")

	var list v1alpha1.ProjectList
	require.NoError(t, e.c.List(t.Context(), &list))
	require.Empty(t, list.Items)
}

func TestAddRemoveEnvironment(t *testing.T) {
	e := start(t)
	require.Equal(t, http.StatusCreated, e.do("POST", "/api/projects", `{"name":"cinelabs","environments":[{"name":"dev"}]}`).Code)

	w := e.do("POST", "/api/projects/cinelabs/environments", `{"name":"prod"}`)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, []string{"dev", "prod"}, envNames(e.project("cinelabs")))

	w = e.do("POST", "/api/projects/cinelabs/environments", `{"name":"prod"}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	w = e.do("POST", "/api/projects/cinelabs/environments", `{"name":"`+strings.Repeat("x", 60)+`"}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "<project>-<environment> must be at most 63 characters")
	require.Equal(t, http.StatusNotFound, e.do("POST", "/api/projects/nobody/environments", `{"name":"x"}`).Code)

	w = e.do("DELETE", "/api/projects/cinelabs/environments/dev", "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, []string{"prod"}, envNames(e.project("cinelabs")))
	require.Equal(t, http.StatusNotFound, e.do("DELETE", "/api/projects/cinelabs/environments/dev", "").Code)
}

// TestCreateProjectWithNodeClass: POST /api/projects and POST
// /api/projects/{name}/environments take an environment's optional
// nodeClass and store it on the Project. A class that does not exist is
// accepted (the operator checks it at run start).
func TestCreateProjectWithNodeClass(t *testing.T) {
	e := start(t)
	w := e.do("POST", "/api/projects", `{"name":"cinelabs","environments":[{"name":"dev","nodeClass":"spot"},{"name":"prod"}]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	p := e.project("cinelabs")
	require.Equal(t, "spot", p.Spec.Environments[0].NodeClass)
	require.Empty(t, p.Spec.Environments[1].NodeClass)

	w = e.do("POST", "/api/projects/cinelabs/environments", `{"name":"gpu","nodeClass":"gpu-l4-spot"}`)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	p = e.project("cinelabs")
	require.Equal(t, "gpu", p.Spec.Environments[2].Name)
	require.Equal(t, "gpu-l4-spot", p.Spec.Environments[2].NodeClass)

	w = e.do("POST", "/api/projects/cinelabs/environments", `{"name":"bad","nodeClass":"Bad_Class"}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "nodeClass")
}

func envNames(p *v1alpha1.Project) []string {
	var out []string
	for _, e := range p.Spec.Environments {
		out = append(out, e.Name)
	}
	return out
}

type envViewJSON struct {
	Namespace string `json:"namespace"`
	Phase     string `json:"phase"`
	Bundle    struct {
		Revision        int64 `json:"revision"`
		AppliedRevision int64 `json:"appliedRevision"`
		Objects         []struct {
			Kind    string `json:"kind"`
			Name    string `json:"name"`
			Applied bool   `json:"applied"`
			Message string `json:"message"`
		} `json:"objects"`
		Conditions []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"conditions"`
	} `json:"bundle"`
	Pipelines []struct {
		Name    string `json:"name"`
		Valid   bool   `json:"valid"`
		Message string `json:"message"`
		Nodes   []struct {
			ID string `json:"id"`
		} `json:"nodes"`
		Edges []struct {
			From string `json:"from"`
			To   string `json:"to"`
		} `json:"edges"`
	} `json:"pipelines"`
	Queues []struct {
		Name     string `json:"name"`
		Pipeline string `json:"pipeline"`
		Status   struct {
			Waiting int64 `json:"waiting"`
			Running int64 `json:"running"`
			Ready   bool  `json:"ready"`
		} `json:"status"`
	} `json:"queues"`
	Schedules []scheduleViewJSON `json:"schedules"`
	Notifiers []notifierViewJSON `json:"notifiers"`
	Runs      []struct {
		Name       string `json:"name"`
		Pipeline   string `json:"pipeline"`
		Phase      string `json:"phase"`
		Start      string `json:"start"`
		Completion string `json:"completion"`
		Message    string `json:"message"`
		Nodes      []struct {
			ID          string `json:"id"`
			Phase       string `json:"phase"`
			Attempt     int32  `json:"attempt"`
			LastFailure *struct {
				Reason string `json:"reason"`
			} `json:"lastFailure"`
		} `json:"nodes"`
	} `json:"runs"`
}

func pipeline(ns, name string) *v1alpha1.Pipeline {
	return &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: v1alpha1.PipelineSpec{
		Nodes: []v1alpha1.Node{
			{ID: "read", Image: "example.com/read:1", Outputs: []v1alpha1.Output{{Name: "out"}}},
			{ID: "write", Image: "example.com/write:1"},
		},
		Edges: []v1alpha1.Edge{{From: "read", Port: "out", To: "write"}},
	}}
}

func TestEnvironmentView(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	var b v1alpha1.Bundle
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b))
	b.Spec.Revision = 4
	b.Spec.Objects = []runtime.RawExtension{{Raw: []byte(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"etl"}}`)}}
	require.NoError(t, e.c.Update(ctx, &b))
	b.Status.AppliedRevision = 4
	b.Status.Objects = []v1alpha1.BundleObjectStatus{{Kind: "Pipeline", Name: "etl", Applied: false, Message: "nodes: Required value"}}
	meta.SetStatusCondition(&b.Status.Conditions, metav1.Condition{Type: "Applied", Status: metav1.ConditionFalse, Reason: "ObjectsFailed", Message: "1 object failed"})
	require.NoError(t, e.c.Status().Update(ctx, &b))

	p := pipeline(ns, "etl")
	require.NoError(t, e.c.Create(ctx, p))
	meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionValid, Status: metav1.ConditionTrue, Reason: "Valid", Message: "ok"})
	require.NoError(t, e.c.Status().Update(ctx, p))

	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "inbox"},
		Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, e.c.Create(ctx, q))
	q.Status.Waiting, q.Status.Running = 5, 1
	meta.SetStatusCondition(&q.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready"})
	require.NoError(t, e.c.Status().Update(ctx, q))

	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, e.c.Create(ctx, run))
	started := metav1.NewTime(time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC))
	run.Status.Phase = v1alpha1.RunRunning
	run.Status.StartTime = &started
	run.Status.Nodes = []v1alpha1.NodeStatus{
		{ID: "read", Phase: v1alpha1.NodeRunning, Attempt: 2, LastFailure: &v1alpha1.NodeFailure{Attempt: 1, Reason: "OOMKilled", Time: started}},
		{ID: "write", Phase: v1alpha1.NodePending},
	}
	require.NoError(t, e.c.Status().Update(ctx, run))

	w := e.do("GET", "/api/envs/cinelabs/dev", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	v := decodeBody[envViewJSON](t, w)
	require.Equal(t, ns, v.Namespace)
	require.Equal(t, "Ready", v.Phase)
	require.Equal(t, int64(4), v.Bundle.Revision)
	require.Equal(t, int64(4), v.Bundle.AppliedRevision)
	require.Len(t, v.Bundle.Objects, 1)
	require.Equal(t, "nodes: Required value", v.Bundle.Objects[0].Message)
	require.Len(t, v.Bundle.Conditions, 1)
	require.Equal(t, "1 object failed", v.Bundle.Conditions[0].Message)

	require.Len(t, v.Pipelines, 1)
	require.Equal(t, "etl", v.Pipelines[0].Name)
	require.True(t, v.Pipelines[0].Valid)
	require.Len(t, v.Pipelines[0].Nodes, 2)
	require.Equal(t, "read", v.Pipelines[0].Edges[0].From)
	require.Equal(t, "write", v.Pipelines[0].Edges[0].To)

	require.Len(t, v.Queues, 1)
	require.Equal(t, "etl", v.Queues[0].Pipeline)
	require.Equal(t, int64(5), v.Queues[0].Status.Waiting)
	require.True(t, v.Queues[0].Status.Ready)

	require.Len(t, v.Runs, 1)
	r := v.Runs[0]
	require.Equal(t, "etl-1", r.Name)
	require.Equal(t, "etl", r.Pipeline)
	require.Equal(t, "Running", r.Phase)
	require.Equal(t, "2026-12-07T10:00:00Z", r.Start)
	require.Empty(t, r.Completion)
	require.Len(t, r.Nodes, 2)
	require.Equal(t, int32(2), r.Nodes[0].Attempt)
	require.NotNil(t, r.Nodes[0].LastFailure)
	require.Equal(t, "OOMKilled", r.Nodes[0].LastFailure.Reason)
	require.Nil(t, r.Nodes[1].LastFailure)

	// Empty lists are lists, not null.
	e.readyEnv("cinelabs", "prod", "cinelabs-prod")
	w = e.do("GET", "/api/envs/cinelabs/prod", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &raw))
	for _, k := range []string{"pipelines", "queues", "runs"} {
		require.Equal(t, "[]", string(raw[k]), k)
	}
}

// scheduleViewJSON is a schedule of the environment view.
type scheduleViewJSON struct {
	Name             string `json:"name"`
	Pipeline         string `json:"pipeline"`
	Cron             string `json:"cron"`
	TimeZone         string `json:"timeZone"`
	Suspend          bool   `json:"suspend"`
	Overlap          string `json:"overlap"`
	Ready            bool   `json:"ready"`
	Message          string `json:"message"`
	LastScheduleTime string `json:"lastScheduleTime"`
	NextScheduleTime string `json:"nextScheduleTime"`
	LastRun          *struct {
		Name  string `json:"name"`
		Phase string `json:"phase"`
	} `json:"lastRun"`
	LastSkipped *struct {
		Time    string `json:"time"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	} `json:"lastSkipped"`
}

func TestEnvironmentViewSchedules(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	// Made in reverse order: the view sorts by name.
	zeta := &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "zeta"},
		Spec: v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}, Cron: "0 9 * * 1-5",
			TimeZone: "Europe/Berlin", Suspend: true, Overlap: v1alpha1.OverlapAllow}}
	require.NoError(t, e.c.Create(ctx, zeta))
	alpha := &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "alpha"},
		Spec: v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: "load"}, Cron: "*/5 * * * *"}}
	require.NoError(t, e.c.Create(ctx, alpha))
	last := metav1.NewTime(time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC))
	next := metav1.NewTime(time.Date(2026, 12, 16, 10, 5, 0, 0, time.UTC))
	skipped := metav1.NewTime(time.Date(2026, 12, 16, 9, 55, 0, 0, time.UTC))
	meta.SetStatusCondition(&alpha.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionReady,
		Status: metav1.ConditionFalse, Reason: "NoPipeline", Message: "pipeline load does not exist"})
	alpha.Status.LastScheduleTime = &last
	alpha.Status.NextScheduleTime = &next
	alpha.Status.LastRun = &v1alpha1.ScheduleRun{Name: "alpha-29432520", Phase: v1alpha1.RunSucceeded}
	alpha.Status.LastSkipped = &v1alpha1.ScheduleSkip{Time: skipped, Reason: v1alpha1.SkipPreviousRunning,
		Message: "run alpha-29432519 has not ended"}
	require.NoError(t, e.c.Status().Update(ctx, alpha))

	w := e.do("GET", "/api/envs/cinelabs/dev", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	v := decodeBody[struct {
		Schedules []scheduleViewJSON `json:"schedules"`
	}](t, w)
	require.Len(t, v.Schedules, 2)
	a, z := v.Schedules[0], v.Schedules[1]
	require.Equal(t, "alpha", a.Name)
	require.Equal(t, "load", a.Pipeline)
	require.Equal(t, "*/5 * * * *", a.Cron)
	require.Equal(t, "UTC", a.TimeZone, "the CRD's default")
	require.Equal(t, "Skip", a.Overlap, "the CRD's default")
	require.False(t, a.Suspend)
	require.False(t, a.Ready)
	require.Equal(t, "pipeline load does not exist", a.Message)
	require.Equal(t, "2026-12-16T10:00:00Z", a.LastScheduleTime)
	require.Equal(t, "2026-12-16T10:05:00Z", a.NextScheduleTime)
	require.NotNil(t, a.LastRun)
	require.Equal(t, "alpha-29432520", a.LastRun.Name)
	require.Equal(t, "Succeeded", a.LastRun.Phase)
	require.NotNil(t, a.LastSkipped)
	require.Equal(t, "2026-12-16T09:55:00Z", a.LastSkipped.Time)
	require.Equal(t, "PreviousRunning", a.LastSkipped.Reason)
	require.Equal(t, "run alpha-29432519 has not ended", a.LastSkipped.Message)

	require.Equal(t, "zeta", z.Name)
	require.Equal(t, "etl", z.Pipeline)
	require.Equal(t, "Europe/Berlin", z.TimeZone)
	require.True(t, z.Suspend)
	require.Equal(t, "Allow", z.Overlap)
	require.False(t, z.Ready, "no status yet")
	require.Empty(t, z.LastScheduleTime)
	require.Empty(t, z.NextScheduleTime)
	require.Nil(t, z.LastRun)
	require.Nil(t, z.LastSkipped)
	var raw map[string][]map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(`{"s":`+string(mustField(t, w.Body.Bytes(), "schedules"))+`}`), &raw))
	for _, k := range []string{"lastScheduleTime", "nextScheduleTime", "lastRun", "lastSkipped"} {
		require.NotContains(t, raw["s"][1], k, "left out when unset")
	}

	// None: a list, not null.
	e.readyEnv("cinelabs", "prod", "cinelabs-prod")
	w = e.do("GET", "/api/envs/cinelabs/prod", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "[]", string(mustField(t, w.Body.Bytes(), "schedules")))
}

type notifierViewJSON struct {
	Name         string   `json:"name"`
	Events       []string `json:"events"`
	Pipelines    []string `json:"pipelines"`
	Format       string   `json:"format"`
	Secret       string   `json:"secret"`
	URLKey       string   `json:"urlKey"`
	SigningKey   string   `json:"signingKey"`
	Suspend      bool     `json:"suspend"`
	Ready        bool     `json:"ready"`
	Message      string   `json:"message"`
	LastDelivery *struct {
		Time       string `json:"time"`
		Run        string `json:"run"`
		Event      string `json:"event"`
		Delivered  bool   `json:"delivered"`
		HTTPStatus int32  `json:"httpStatus"`
		Message    string `json:"message"`
	} `json:"lastDelivery"`
	Delivered int64 `json:"delivered"`
	Failed    int64 `json:"failed"`
}

func TestEnvironmentViewNotifiers(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	// The Secret the Notifier names: nothing of it reaches the view.
	require.NoError(t, e.c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "hook"},
		StringData: map[string]string{"url": "https://hooks.slack.com/services/T/B/x", "k": "signing-secret"}}))

	// Made in reverse order: the view sorts by name.
	zeta := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "zeta"},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatJSON, Events: []v1alpha1.NotifierEvent{"failed", "succeeded"},
			Pipelines: []string{"etl", "load"}, Suspend: true,
			SecretRef: v1alpha1.NotifierSecretRef{Name: "hook", URLKey: "u", SigningKey: "k"}}}
	require.NoError(t, e.c.Create(ctx, zeta))
	alpha := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "alpha"},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatSlack, SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}
	require.NoError(t, e.c.Create(ctx, alpha))
	meta.SetStatusCondition(&alpha.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionReady,
		Status: metav1.ConditionFalse, Reason: "URLKeyMissing", Message: "Secret hook has no key url"})
	alpha.Status.LastDelivery = &v1alpha1.NotifierDelivery{Time: metav1.NewTime(time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)),
		Run: "etl-x7k2p", Event: "failed", Delivered: false, HTTPStatus: 500, Message: "hooks.slack.com answered 500"}
	alpha.Status.Delivered, alpha.Status.Failed = 7, 2
	require.NoError(t, e.c.Status().Update(ctx, alpha))

	w := e.do("GET", "/api/envs/cinelabs/dev", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "services/T/B/x", "nothing of the Secret")
	require.NotContains(t, w.Body.String(), "signing-secret", "nothing of the Secret")
	v := decodeBody[struct {
		Notifiers []notifierViewJSON `json:"notifiers"`
	}](t, w)
	require.Len(t, v.Notifiers, 2)
	a, z := v.Notifiers[0], v.Notifiers[1]
	require.Equal(t, "alpha", a.Name)
	require.Equal(t, []string{"failed"}, a.Events, "the CRD's default")
	require.Equal(t, []string{}, a.Pipelines, "every Pipeline: a list, not null")
	require.Equal(t, "slack", a.Format)
	require.Equal(t, "hook", a.Secret)
	require.Equal(t, "url", a.URLKey, "the CRD's default")
	require.Empty(t, a.SigningKey)
	require.False(t, a.Suspend)
	require.False(t, a.Ready)
	require.Equal(t, "Secret hook has no key url", a.Message)
	require.NotNil(t, a.LastDelivery)
	require.Equal(t, "2026-12-16T10:00:00Z", a.LastDelivery.Time)
	require.Equal(t, "etl-x7k2p", a.LastDelivery.Run)
	require.Equal(t, "failed", a.LastDelivery.Event)
	require.False(t, a.LastDelivery.Delivered)
	require.Equal(t, int32(500), a.LastDelivery.HTTPStatus)
	require.Equal(t, "hooks.slack.com answered 500", a.LastDelivery.Message)
	require.Equal(t, int64(7), a.Delivered)
	require.Equal(t, int64(2), a.Failed)

	require.Equal(t, "zeta", z.Name)
	require.Equal(t, []string{"failed", "succeeded"}, z.Events)
	require.Equal(t, []string{"etl", "load"}, z.Pipelines)
	require.Equal(t, "json", z.Format)
	require.Equal(t, "u", z.URLKey)
	require.Equal(t, "k", z.SigningKey)
	require.True(t, z.Suspend)
	require.False(t, z.Ready, "no status yet")
	require.Nil(t, z.LastDelivery)
	require.Zero(t, z.Delivered)
	var raw map[string][]map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(`{"n":`+string(mustField(t, w.Body.Bytes(), "notifiers"))+`}`), &raw))
	require.NotContains(t, raw["n"][0], "signingKey", "left out when unset")
	require.NotContains(t, raw["n"][1], "lastDelivery", "left out when unset")

	// None: a list, not null.
	e.readyEnv("cinelabs", "prod", "cinelabs-prod")
	w = e.do("GET", "/api/envs/cinelabs/prod", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "[]", string(mustField(t, w.Body.Bytes(), "notifiers")))
}

// mustField is the raw JSON of the top-level field k of body.
func mustField(t *testing.T, body []byte, k string) json.RawMessage {
	t.Helper()
	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(body, &raw))
	v, ok := raw[k]
	require.True(t, ok, "no field %s in %s", k, body)
	return v
}

func TestStartRun(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	require.NoError(t, e.c.Create(ctx, pipeline(ns, "etl")))

	w := e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl","params":{"day":"2026-12-07"}}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	name := decodeBody[map[string]string](t, w)["name"]
	require.Equal(t, "etl-1800000000", name)
	var run v1alpha1.Run
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &run))
	require.Equal(t, "etl", run.Spec.PipelineRef.Name)
	require.JSONEq(t, `{"day":"2026-12-07"}`, string(run.Spec.Params.Raw))
	require.Equal(t, names.ConsoleName, run.Labels[names.LabelManagedBy])
	require.Equal(t, names.StartedViaConsole, run.Labels[names.StartedViaLabel])

	// The same second again: a suffix.
	w = e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	second := decodeBody[map[string]string](t, w)["name"]
	require.Regexp(t, `^etl-1800000000-[0-9a-f]{4}$`, second)
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: second}, &run))
	require.Nil(t, run.Spec.Params)

	// The MCP tool start_run says so.
	w = e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl","via":"mcp"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: decodeBody[map[string]string](t, w)["name"]}, &run))
	require.Equal(t, names.StartedViaMCP, run.Labels[names.StartedViaLabel])
	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl","via":"queue"}`).Code, "only mcp")

	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"nope"}`).Code, "no such pipeline")
	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl","params":[1]}`).Code, "params not an object")
	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/envs/cinelabs/dev/runs", `{}`).Code, "no pipeline")
}

// TestStartRunParamsOverLimit: params over a config limit are refused
// with the limit named, and no Run is written; at the limit they start.
func TestStartRunParamsOverLimit(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	require.NoError(t, e.c.Create(ctx, pipeline(ns, "etl")))
	// nested is a params object whose objects nest depth deep.
	nested := func(depth int) string {
		return strings.Repeat(`{"a":`, depth-1) + `{}` + strings.Repeat(`}`, depth-1)
	}

	w := e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl","params":`+nested(params.MaxConfigDepth+1)+`}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Equal(t, "params nest objects and arrays more than 32 deep", errorOf(t, w))
	var runs v1alpha1.RunList
	require.NoError(t, e.c.List(ctx, &runs, client.InNamespace(ns)))
	require.Empty(t, runs.Items, "no Run is written")

	w = e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl","params":`+nested(params.MaxConfigDepth)+`}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
}

func TestPutSecretNeverEchoes(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	w := e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"password":"hunter2","user":"app"}}`)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Empty(t, w.Body.String())
	var s corev1.Secret
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "db"}, &s))
	require.Equal(t, map[string][]byte{"password": []byte("hunter2"), "user": []byte("app")}, s.Data)
	require.Equal(t, corev1.SecretTypeOpaque, s.Type)
	require.Equal(t, names.ConsoleName, s.Labels[names.LabelManagedBy])

	// Replaced whole.
	w = e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"password":"correct horse"}}`)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Empty(t, w.Body.String())
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "db"}, &s))
	require.Equal(t, map[string][]byte{"password": []byte("correct horse")}, s.Data)
	var b v1alpha1.Bundle
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b))
	require.Equal(t, "db", b.Annotations[names.AnnotationConsoleSecrets])

	// Never over a Secret it did not make, nor one of Runnel's names.
	require.NoError(t, e.c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "theirs"}, StringData: map[string]string{"k": "v"}}))
	w = e.do("PUT", "/api/envs/cinelabs/dev/secrets/theirs", `{"data":{"k":"mine"}}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "mine")
	w = e.do("PUT", "/api/envs/cinelabs/dev/secrets/runnel-storage", `{"data":{"k":"v"}}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	w = e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"bad key":"s3cret"}}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "s3cret")
	require.Equal(t, http.StatusBadRequest, e.do("PUT", "/api/envs/cinelabs/dev/secrets/Bad_Name", `{"data":{"k":"v"}}`).Code)
	require.Equal(t, http.StatusBadRequest, e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{}}`).Code)

	// Delete: only what it made.
	w = e.do("DELETE", "/api/envs/cinelabs/dev/secrets/theirs", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "theirs"}, &s))
	w = e.do("DELETE", "/api/envs/cinelabs/dev/secrets/db", "")
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.True(t, apierrors.IsNotFound(e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "db"}, &s)))
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b))
	require.Empty(t, b.Annotations[names.AnnotationConsoleSecrets])
}

func TestUnknownEnvironment404(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	for _, path := range []string{"/api/envs/nobody/dev", "/api/envs/cinelabs/prod", "/api/envs/cinelabs/dev/runs/r1/logs?node=a"} {
		w := e.do("GET", path, "")
		require.Equal(t, http.StatusNotFound, w.Code, "%s: %s", path, w.Body.String())
		require.NotEmpty(t, errorOf(t, w), path)
	}
	require.Equal(t, http.StatusNotFound, e.do("POST", "/api/envs/cinelabs/prod/runs", `{"pipeline":"etl"}`).Code)

	// In the spec but not Ready: no view, and writes say why.
	p := e.project("cinelabs")
	p.Spec.Environments = append(p.Spec.Environments, v1alpha1.Environment{Name: "stage"})
	require.NoError(t, e.c.Update(t.Context(), p))
	p = e.project("cinelabs")
	p.Status.Environments = append(p.Status.Environments, v1alpha1.EnvironmentStatus{Name: "stage", Namespace: "cinelabs-stage",
		Phase: v1alpha1.EnvironmentFailed, Message: "namespace cinelabs-stage exists"})
	require.NoError(t, e.c.Status().Update(t.Context(), p))
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/stage", "").Code)
	w := e.do("PUT", "/api/envs/cinelabs/stage/secrets/db", `{"data":{"k":"v"}}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "namespace cinelabs-stage exists")
}

func TestLogsNeedAPod(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}, Params: &apiextensionsv1.JSON{Raw: []byte(`{}`)}}}
	require.NoError(t, e.c.Create(ctx, run))
	w := e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "no pod")
	require.Equal(t, http.StatusBadRequest, e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs", "").Code, "node required")
	require.Equal(t, http.StatusBadRequest, e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&tail=x", "").Code)
}

// newestPod picks the latest attempt, then the newest pod.
func TestNewestPod(t *testing.T) {
	at := func(name, attempt string, sec int64) corev1.Pod {
		return corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{names.LabelAttempt: attempt},
			CreationTimestamp: metav1.Unix(sec, 0)}}
	}
	require.Equal(t, "b", newestPod([]corev1.Pod{at("a", "1", 30), at("b", "2", 10), at("c", "10x", 40)}).Name)
	require.Equal(t, "d", newestPod([]corev1.Pod{at("c", "2", 10), at("d", "2", 20)}).Name)
	require.Nil(t, newestPod(nil))
}

// A Secret of a recorded name that has lost the console's label (deleted
// by hand, then made again by someone) is neither replaced nor deleted.
func TestSecretNameReuseRefused(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	require.Equal(t, http.StatusNoContent, e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"k":"console"}}`).Code)
	require.NoError(t, e.c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "db"}}))
	require.NoError(t, e.c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "db"}, StringData: map[string]string{"k": "user"}}))

	w := e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"k":"console again"}}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "console again")
	w = e.do("DELETE", "/api/envs/cinelabs/dev/secrets/db", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	var s corev1.Secret
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "db"}, &s))
	require.Equal(t, map[string][]byte{"k": []byte("user")}, s.Data)
	require.Empty(t, s.Labels[names.LabelManagedBy])

	// A recorded name whose Secret is gone: DELETE drops the record.
	require.NoError(t, e.c.Delete(ctx, &s))
	require.Equal(t, http.StatusNoContent, e.do("DELETE", "/api/envs/cinelabs/dev/secrets/db", "").Code)
	var b v1alpha1.Bundle
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b))
	require.Empty(t, b.Annotations[names.AnnotationConsoleSecrets])
}

// A Secret body that is not JSON gets a fixed message, quoting nothing.
func TestSecretBadJSONQuotesNothing(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	w := e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"k":hunter2}}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(t, "invalid JSON body", errorOf(t, w))
	w = e.do("PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"k":"v"},"hunter2":1}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(t, "invalid JSON body", errorOf(t, w))
}

// Names client-go would refuse to put in a path are refused first: 404 for
// a name looked up, 400 for one in a body.
func TestNamesClientGoRefuses(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/api/envs/a%2Fb/dev", "", http.StatusNotFound},
		{"GET", "/api/envs/../dev", "", 0}, // cleaned by the mux: a redirect
		{"GET", "/api/envs/cinelabs/a%2Fb", "", http.StatusNotFound},
		{"GET", "/api/envs/%2E%2E/dev", "", http.StatusNotFound},
		{"GET", "/api/envs/cinelabs/dev/runs/%2E%2E/logs?node=a", "", http.StatusNotFound},
		{"GET", "/api/envs/cinelabs/dev/runs/a%2Fb/logs?node=a", "", http.StatusNotFound},
		{"DELETE", "/api/projects/%2E%2E", "", http.StatusNotFound},
		{"DELETE", "/api/projects/a%2Fb", "", http.StatusNotFound},
		{"POST", "/api/projects/%2E%2E/environments", `{"name":"x"}`, http.StatusNotFound},
		{"DELETE", "/api/projects/cinelabs/environments/%2E%2E", "", http.StatusNotFound},
		{"POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":".."}`, http.StatusBadRequest},
		{"POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"a/b"}`, http.StatusBadRequest},
		{"PUT", "/api/envs/cinelabs/dev/secrets/%2E%2E", `{"data":{"k":"v"}}`, http.StatusBadRequest},
	} {
		w := e.do(c.method, c.path, c.body)
		what := c.method + " " + c.path
		require.NotEqual(t, http.StatusInternalServerError, w.Code, "%s: %s", what, w.Body.String())
		if c.want != 0 {
			require.Equal(t, c.want, w.Code, "%s: %s", what, w.Body.String())
		}
	}
}

// makeRun makes Run name of pipeline etl in ns, with params and a label,
// and sets its phase ("" leaves the status empty).
func (e *env) makeRun(ns, name string, phase v1alpha1.RunPhase) *v1alpha1.Run {
	e.t.Helper()
	ctx := e.t.Context()
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{"team": "a"}},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"},
			Params: &apiextensionsv1.JSON{Raw: []byte(`{"day":"2026-12-08"}`)}}}
	require.NoError(e.t, e.c.Create(ctx, run))
	if phase != "" {
		run.Status.Phase = phase
		require.NoError(e.t, e.c.Status().Update(ctx, run))
	}
	return run
}

type stopJSON struct {
	Name    string `json:"name"`
	Phase   string `json:"phase"`
	Stopped bool   `json:"stopped"`
	Message string `json:"message"`
}

// TestStopRun: POST .../runs/{run}/stop sets spec.cancel and nothing else;
// again, it is the same answer; a run that has ended is left alone; a run
// that is not there is 404.
func TestStopRun(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	before := e.makeRun(ns, "etl-1", v1alpha1.RunRunning)

	w := e.do("POST", "/api/envs/cinelabs/dev/runs/etl-1/stop", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got := decodeBody[stopJSON](t, w)
	require.Equal(t, "etl-1", got.Name)
	require.True(t, got.Stopped)
	require.Equal(t, "Running", got.Phase)
	require.Contains(t, got.Message, "Cancelled")

	var after v1alpha1.Run
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "etl-1"}, &after))
	require.True(t, after.Spec.Cancel)
	want := before.Spec
	want.Cancel = true
	require.Equal(t, want, after.Spec, "only spec.cancel changes")
	require.Equal(t, before.Labels, after.Labels)
	require.Equal(t, before.Annotations, after.Annotations)
	require.Equal(t, before.Status, after.Status)

	// Again: the same, nothing more written.
	rv := after.ResourceVersion
	w = e.do("POST", "/api/envs/cinelabs/dev/runs/etl-1/stop", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got = decodeBody[stopJSON](t, w)
	require.True(t, got.Stopped)
	require.Contains(t, got.Message, "already")
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "etl-1"}, &after))
	require.Equal(t, rv, after.ResourceVersion, "a second stop writes nothing")

	// Ended: a no-op, said so.
	for _, phase := range []v1alpha1.RunPhase{v1alpha1.RunSucceeded, v1alpha1.RunFailed, v1alpha1.RunCancelled} {
		name := "done-" + strings.ToLower(string(phase))
		e.makeRun(ns, name, phase)
		w = e.do("POST", "/api/envs/cinelabs/dev/runs/"+name+"/stop", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		got = decodeBody[stopJSON](t, w)
		require.False(t, got.Stopped, name)
		require.Equal(t, string(phase), got.Phase)
		require.Contains(t, got.Message, "already ended", name)
		var r v1alpha1.Run
		require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &r))
		require.False(t, r.Spec.Cancel, name)
	}

	// Not there.
	w = e.do("POST", "/api/envs/cinelabs/dev/runs/nope/stop", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "no run nope")
	require.Equal(t, http.StatusNotFound, e.do("POST", "/api/envs/cinelabs/dev/runs/a%2Fb/stop", "").Code)
	require.Equal(t, http.StatusNotFound, e.do("POST", "/api/envs/cinelabs/prod/runs/etl-1/stop", "").Code)
}

// TestStopRunWhileRemoving: an environment being removed takes no other
// write, but its Runs can be stopped (the removal waits for them), and the
// project list names its live Runs.
func TestStopRunWhileRemoving(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.readyEnv("cinelabs", "prod", "cinelabs-prod")
	e.makeRun(ns, "etl-1", v1alpha1.RunRunning)
	e.makeRun(ns, "etl-2", "")
	e.makeRun(ns, "etl-0", v1alpha1.RunSucceeded)
	e.makeRun("cinelabs-prod", "etl-9", v1alpha1.RunRunning)

	type liveRun struct {
		Name     string `json:"name"`
		Pipeline string `json:"pipeline"`
		Phase    string `json:"phase"`
	}
	type envJSON struct {
		Name     string    `json:"name"`
		Phase    string    `json:"phase"`
		LiveRuns []liveRun `json:"liveRuns"`
	}
	list := func() map[string]envJSON {
		w := e.do("GET", "/api/projects", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		ps := decodeBody[[]struct {
			Environments []envJSON `json:"environments"`
		}](t, w)
		require.Len(t, ps, 1)
		out := map[string]envJSON{}
		for _, en := range ps[0].Environments {
			out[en.Name] = en
		}
		return out
	}
	require.Nil(t, list()["dev"].LiveRuns, "a Ready environment lists none")
	require.NotContains(t, e.do("GET", "/api/projects", "").Body.String(), "liveRuns")

	require.Equal(t, http.StatusAccepted, e.do("DELETE", "/api/projects/cinelabs/environments/dev", "").Code)
	envs := list()
	require.Equal(t, "Removing", envs["dev"].Phase, "listed Removing before the controller acts")
	require.Len(t, envs["dev"].LiveRuns, 2)
	// As the controller then writes it.
	p := e.project("cinelabs")
	p.Status.Environments[0].Phase, p.Status.Environments[0].Message = v1alpha1.EnvironmentRemoving, "waiting for 2 runs to end"
	require.NoError(t, e.c.Status().Update(ctx, p))
	envs = list()
	require.Equal(t, "Removing", envs["dev"].Phase)
	names := []string{}
	for _, r := range envs["dev"].LiveRuns {
		names = append(names, r.Name)
		require.Equal(t, "etl", r.Pipeline)
	}
	require.ElementsMatch(t, []string{"etl-1", "etl-2"}, names)
	require.Nil(t, envs["prod"].LiveRuns)

	// Other writes are refused; stop is not.
	require.Equal(t, http.StatusConflict, e.do("POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl"}`).Code)
	for _, name := range []string{"etl-1", "etl-2"} {
		w := e.do("POST", "/api/envs/cinelabs/dev/runs/"+name+"/stop", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.True(t, decodeBody[stopJSON](t, w).Stopped, name)
		var r v1alpha1.Run
		require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &r))
		require.True(t, r.Spec.Cancel, name)
	}
}
