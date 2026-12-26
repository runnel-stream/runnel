package api

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// credEnv is env with the namespace of credentials' material and the
// audit log captured.
type credEnv struct {
	*env
	audit *syncBuffer
}

func startCreds(t *testing.T) *credEnv {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	cs, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: c})
	e := &credEnv{env: &env{t: t, cfg: cfg, c: c, clock: time.Unix(1_800_000_000, 0)}, audit: &syncBuffer{}}
	Register(s, Config{Client: c, Reader: c, Pods: cs.CoreV1(), Now: func() time.Time { return e.clock },
		Audit: slog.New(slog.NewTextHandler(e.audit, nil))})
	e.h = s.Handler()
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.CredentialsNamespace}}))
	return e
}

func (e *credEnv) secret(name string) (*corev1.Secret, error) {
	var s corev1.Secret
	err := e.c.Get(e.t.Context(), client.ObjectKey{Namespace: names.CredentialsNamespace, Name: names.CredentialSecretPrefix + name}, &s)
	return &s, err
}

func (e *credEnv) credential(name string) *v1alpha1.Credential {
	e.t.Helper()
	var c v1alpha1.Credential
	require.NoError(e.t, e.c.Get(e.t.Context(), client.ObjectKey{Name: name}, &c))
	return &c
}

func material(t *testing.T, values map[string]string) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"values": values})
	require.NoError(t, err)
	return string(b)
}

const saKey = `{"type":"service_account","project_id":"p","client_email":"sa@p.iam.gserviceaccount.com","private_key":"-----BEGIN PRIVATE KEY-----\nTOPSECRETKEY\n-----END PRIVATE KEY-----\n"}`

func TestCredentialsAPI(t *testing.T) {
	e := startCreds(t)
	w := e.do("PUT", "/api/credentials/aws-prod",
		`{"kind":"aws","source":{"type":"aws-keys","region":"eu-west-1"},"projects":["cinelabs","other"],"defaultFor":["cinelabs"],"description":"prod account"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	c := e.credential("aws-prod")
	require.Equal(t, names.CredentialSecretPrefix+"aws-prod", c.Spec.SecretName)
	require.Equal(t, []string{"cinelabs", "other"}, c.Spec.Projects)
	require.Contains(t, e.audit.String(), "credential put aws-prod")

	w = e.do("PUT", "/api/credentials/aws-prod",
		`{"kind":"aws","source":{"type":"aws-keys"},"projects":["cinelabs"],"description":"prod"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	c = e.credential("aws-prod")
	require.Equal(t, "prod", c.Spec.Description)
	require.Empty(t, c.Spec.DefaultFor)

	// The kind never changes; unknown fields and invalid specs are refused.
	w = e.do("PUT", "/api/credentials/aws-prod", `{"kind":"gcp","source":{"type":"gcp-key"}}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "immutable")
	w = e.do("PUT", "/api/credentials/aws-prod", `{"kind":"aws","source":{"type":"aws-keys"},"secretName":"elsewhere"}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	w = e.do("PUT", "/api/credentials/bad", `{"kind":"aws","source":{"type":"aws-keys"},"projects":["a"],"defaultFor":["b"]}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	w = e.do("PUT", "/api/credentials/Bad_Name", `{"kind":"static","source":{"type":"static"}}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())

	// Material: written, 204, never echoed or logged.
	w = e.do("PUT", "/api/credentials/aws-prod/material", material(t, map[string]string{
		"accessKeyId": "AKIAEXAMPLEID", "secretAccessKey": "topsecretvalue"}))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Empty(t, w.Body.String())
	s, err := e.secret("aws-prod")
	require.NoError(t, err)
	require.Equal(t, "aws-prod", s.Labels[names.LabelCredential])
	require.Equal(t, "topsecretvalue", string(s.Data["secretAccessKey"]))
	require.Contains(t, e.audit.String(), "credential material aws-prod")
	require.Contains(t, e.audit.String(), "secretAccessKey")
	require.NotContains(t, e.audit.String(), "topsecretvalue")
	require.NotContains(t, e.audit.String(), "AKIAEXAMPLEID")

	// Rotation replaces the Secret whole.
	w = e.do("PUT", "/api/credentials/aws-prod/material", material(t, map[string]string{
		"accessKeyId": "AKIANEWID", "secretAccessKey": "newsecretvalue"}))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	s, err = e.secret("aws-prod")
	require.NoError(t, err)
	require.Equal(t, "newsecretvalue", string(s.Data["secretAccessKey"]))

	// GET: names, kinds, projects, status and the warning; never values.
	c = e.credential("aws-prod")
	failed := metav1.NewTime(time.Unix(1_800_000_100, 0))
	c.Status.LastFailure, c.Status.LastFailureTime = "access denied", &failed
	require.NoError(t, e.c.Status().Update(t.Context(), c))
	w = e.do("PUT", "/api/credentials/gcp-dev",
		`{"kind":"gcp","source":{"type":"gcp-impersonate","serviceAccount":"sa@p.iam.gserviceaccount.com"},"projects":["cinelabs"]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Empty(t, e.credential("gcp-dev").Spec.SecretName, "impersonation without material uses the broker's identity")

	w = e.do("GET", "/api/credentials", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	for _, v := range []string{"AKIA", "topsecretvalue", "newsecretvalue"} {
		require.NotContains(t, w.Body.String(), v)
	}
	list := decodeBody[[]map[string]any](t, w)
	require.Len(t, list, 2)
	aws := list[0]
	require.Equal(t, "aws-prod", aws["name"])
	require.Equal(t, "aws", aws["kind"])
	require.Equal(t, "aws-keys", aws["source"].(map[string]any)["type"])
	require.Equal(t, []any{"cinelabs"}, aws["projects"])
	require.Equal(t, []any{}, aws["defaultFor"])
	require.Equal(t, "prod", aws["description"])
	require.Equal(t, "plain keys: sessions cannot be narrowed to the node's permissions", aws["warning"])
	require.Equal(t, "access denied", aws["status"].(map[string]any)["lastFailure"])
	gcp := list[1]
	require.Equal(t, "gcp-dev", gcp["name"])
	require.NotContains(t, gcp, "warning")
	require.Equal(t, "sa@p.iam.gserviceaccount.com", gcp["source"].(map[string]any)["serviceAccount"])
}

// Writes from a browser page of another origin are refused like every
// write of the API.
func TestCredentialWritesSameOrigin(t *testing.T) {
	e := startCreds(t)
	for _, c := range []struct{ method, path, body string }{
		{"PUT", "/api/credentials/tok", `{"kind":"static","source":{"type":"static"}}`},
		{"PUT", "/api/credentials/tok/material", `{"values":{"token":"x"}}`},
		{"DELETE", "/api/credentials/tok", ""},
	} {
		r := newRequest(c.method, c.path, c.body)
		r.Header.Set("Origin", "https://evil.example")
		require.Equal(t, http.StatusForbidden, serve(e.h, r).Code, c.method+" "+c.path)
	}
	err := e.c.Get(t.Context(), client.ObjectKey{Name: "tok"}, &v1alpha1.Credential{})
	require.True(t, apierrors.IsNotFound(err), "%v", err)
}

func TestCredentialMaterialKeys(t *testing.T) {
	e := startCreds(t)
	for name, body := range map[string]string{
		"gk":  `{"kind":"gcp","source":{"type":"gcp-key"},"projects":["p"]}`,
		"gi":  `{"kind":"gcp","source":{"type":"gcp-impersonate","serviceAccount":"sa@p.iam.gserviceaccount.com"}}`,
		"ak":  `{"kind":"aws","source":{"type":"aws-keys"}}`,
		"ar":  `{"kind":"aws","source":{"type":"aws-assume-role","roleARN":"arn:aws:iam::1:role/r"}}`,
		"st":  `{"kind":"static","source":{"type":"static"}}`,
		"st2": `{"kind":"static","source":{"type":"static"}}`,
	} {
		w := e.do("PUT", "/api/credentials/"+name, body)
		require.Equal(t, http.StatusCreated, w.Code, "%s: %s", name, w.Body.String())
	}
	big := strings.Repeat("a", 600<<10)
	for _, c := range []struct {
		name   string
		values map[string]string
		want   int
		says   string // in the error
	}{
		{"gk", map[string]string{}, http.StatusBadRequest, "key.json"},
		{"gk", map[string]string{"key.json": "not json hunter2"}, http.StatusBadRequest, "service-account"},
		{"gk", map[string]string{"key.json": `{"type":"authorized_user","client_email":"hunter2"}`}, http.StatusBadRequest, "service-account"},
		{"gk", map[string]string{"key.json": saKey, "extra": "hunter2"}, http.StatusBadRequest, "extra"},
		{"gk", map[string]string{"key.json": saKey}, http.StatusNoContent, ""},
		{"gi", map[string]string{"other": "hunter2"}, http.StatusBadRequest, "other"},
		{"gi", map[string]string{"key.json": saKey}, http.StatusNoContent, ""},
		{"ak", map[string]string{"accessKeyId": "hunter2"}, http.StatusBadRequest, "secretAccessKey"},
		{"ak", map[string]string{"accessKeyId": "a", "secretAccessKey": ""}, http.StatusBadRequest, "secretAccessKey"},
		{"ar", map[string]string{"accessKeyId": "a", "secretAccessKey": "b", "sessionToken": "hunter2"}, http.StatusBadRequest, "sessionToken"},
		{"ar", map[string]string{"accessKeyId": "a", "secretAccessKey": "b"}, http.StatusNoContent, ""},
		{"st", map[string]string{}, http.StatusBadRequest, "at least one"},
		{"st", map[string]string{"token": "hunter2", "bad/key": "x"}, http.StatusBadRequest, "bad/key"},
		{"st", map[string]string{"token": big}, http.StatusBadRequest, "512 KiB"},
		{"st", map[string]string{"token": "abc", "user.name": "me"}, http.StatusNoContent, ""},
		{"nosuch", map[string]string{"token": "abc"}, http.StatusNotFound, "nosuch"},
	} {
		w := e.do("PUT", "/api/credentials/"+c.name+"/material", material(t, c.values))
		what := fmt.Sprintf("%s %v", c.name, len(c.values))
		require.Equal(t, c.want, w.Code, "%s: %s", what, w.Body.String())
		require.NotContains(t, w.Body.String(), "hunter2", what)
		require.NotContains(t, w.Body.String(), "TOPSECRETKEY", what)
		if c.says != "" {
			require.Contains(t, errorOf(t, w), c.says, what)
		}
	}
	require.NotContains(t, e.audit.String(), "hunter2")
	require.NotContains(t, e.audit.String(), "TOPSECRETKEY")
	// Impersonation with a key: the Credential now points at its Secret.
	require.Equal(t, names.CredentialSecretPrefix+"gi", e.credential("gi").Spec.SecretName)

	// Bodies: over 1 MiB, unknown fields, bad JSON: refused, quoting nothing.
	w := e.do("PUT", "/api/credentials/st2/material", material(t, map[string]string{"a": strings.Repeat("x", 1<<20)}))
	require.Equal(t, http.StatusBadRequest, w.Code)
	w = e.do("PUT", "/api/credentials/st2/material", `{"values":{"k":"hunter2"},"x":1}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.NotContains(t, w.Body.String(), "hunter2")
	w = e.do("PUT", "/api/credentials/st2/material", `{"values":{"k":hunter2}}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.NotContains(t, w.Body.String(), "hunter2")
	_, err := e.secret("st2")
	require.True(t, apierrors.IsNotFound(err), "%v", err)
}

// usingRun makes a Run in ns whose node froze credential cred, in phase.
func (e *credEnv) usingRun(ns, name, cred string, phase v1alpha1.RunPhase) *v1alpha1.Run {
	e.t.Helper()
	run := e.makeRun(ns, name, "")
	run.Status.Phase = phase
	run.Status.Resolved = []v1alpha1.ResolvedNode{
		{ID: "plain", Image: "example.com/a:1"},
		{ID: "a", Image: "example.com/a:1", Credentials: []v1alpha1.ResolvedCredential{{Kind: "static", Credential: cred}}},
	}
	require.NoError(e.t, e.c.Status().Update(e.t.Context(), run))
	return run
}

func TestCredentialDeleteRefusedWhileUsed(t *testing.T) {
	e := startCreds(t)
	ctx := t.Context()
	w := e.do("PUT", "/api/credentials/tok", `{"kind":"static","source":{"type":"static"},"projects":["cinelabs"]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Equal(t, http.StatusNoContent, e.do("PUT", "/api/credentials/tok/material", material(t, map[string]string{"token": "abc"})).Code)
	for _, ns := range []string{"team-dev", "team-prod"} {
		require.NoError(t, e.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	}
	var runs []*v1alpha1.Run
	runs = append(runs, e.usingRun("team-dev", "etl-1", "tok", v1alpha1.RunRunning))
	e.usingRun("team-dev", "etl-0", "tok", v1alpha1.RunSucceeded) // ended: no matter
	e.usingRun("team-dev", "other", "someone-else", v1alpha1.RunRunning)

	w = e.do("DELETE", "/api/credentials/tok", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	body := decodeBody[map[string]any](t, w)
	require.Contains(t, body["error"], "team-dev/etl-1")
	require.NotContains(t, body["error"], "etl-0")
	require.NotContains(t, body["error"], "other")
	require.Equal(t, []any{"team-dev/etl-1"}, body["runs"])

	// Many: ten are named, and how many more.
	for i := range 11 {
		runs = append(runs, e.usingRun("team-prod", fmt.Sprintf("load-%02d", i), "tok", v1alpha1.RunPending))
	}
	w = e.do("DELETE", "/api/credentials/tok", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	body = decodeBody[map[string]any](t, w)
	msg := body["error"].(string)
	require.Len(t, body["runs"], 10)
	require.Contains(t, msg, "team-dev/etl-1")
	require.Contains(t, msg, "and 2 more")
	require.Equal(t, 10, strings.Count(msg, "team-"), msg)

	for _, r := range runs {
		r.Status.Phase = v1alpha1.RunCancelled
		require.NoError(t, e.c.Status().Update(ctx, r))
	}
	w = e.do("DELETE", "/api/credentials/tok", "")
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Contains(t, e.audit.String(), "credential delete tok")
	err := e.c.Get(ctx, client.ObjectKey{Name: "tok"}, &v1alpha1.Credential{})
	require.True(t, apierrors.IsNotFound(err), "%v", err)
	_, err = e.secret("tok")
	require.True(t, apierrors.IsNotFound(err), "the material goes with it: %v", err)
	require.Equal(t, http.StatusNotFound, e.do("DELETE", "/api/credentials/tok", "").Code)

	// A credential that never had material deletes without a Secret.
	require.Equal(t, http.StatusCreated, e.do("PUT", "/api/credentials/bare", `{"kind":"static","source":{"type":"static"}}`).Code)
	require.Equal(t, http.StatusNoContent, e.do("DELETE", "/api/credentials/bare", "").Code)
}

// A valid Pipeline whose node's aws need lists actions but no resources
// (or the resource "*"), or whose gcp need lists no scopes, comes back with a warning: the
// broker grants all resources for those actions, or the full
// cloud-platform scope. A rill's needs count, narrowed by the node's.
func TestPipelineBroadNeedsWarn(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.runApplier(ns)
	e.fakeOperator(ns)
	require.NoError(t, e.c.Create(ctx, &v1alpha1.Rill{ObjectMeta: metav1.ObjectMeta{Name: "gcs-read"},
		Spec: v1alpha1.RillSpec{Registry: "starter", Versions: []v1alpha1.RillVersion{{Version: "1.0.0",
			Image:      "reg.example.com/org/gcs-read@" + digest('a'),
			Descriptor: apiextensionsv1.JSON{Raw: []byte(`{"name":"gcs-read","version":"1.0.0","category":"source","needs":[{"kind":"gcp"}]}`)},
			Installed:  metav1.NewTime(time.Unix(1_800_000_000, 0))}}}}))

	body := `{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"etl"},"spec":{"nodes":[` +
		`{"id":"a","image":"example.com/a:1","needs":[{"kind":"aws","permissions":{"actions":["s3:GetObject"]}}]},` +
		`{"id":"b","image":"example.com/b:1","needs":[{"kind":"aws","permissions":{"actions":["s3:GetObject"],"resources":["arn:aws:s3:::b/*"]}},` +
		`{"kind":"gcp","scopes":["https://www.googleapis.com/auth/devstorage.read_only"]}]},` +
		`{"id":"c","rill":"gcs-read@1.0.0"},` +
		`{"id":"d","rill":"gcs-read@1.0.0","needs":[{"kind":"gcp","scopes":["https://www.googleapis.com/auth/devstorage.read_only"]}]},` +
		`{"id":"e","image":"example.com/e:1","needs":[{"kind":"aws","permissions":{"actions":["s3:GetObject"],"resources":["arn:aws:s3:::e/*","*"]}}]},` +
		`{"id":"f","image":"example.com/f:1","needs":[{"kind":"gcp","optional":true}],"credentials":{"gcp":""}}]}}`
	w := e.do("PUT", "/api/envs/cinelabs/dev/bundle/pipeline/etl", body)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	res := decodeBody[putResult](t, w)
	require.NotNil(t, res.Valid, res.Message)
	require.True(t, *res.Valid)
	require.Equal(t, `warning: node "a": its aws permissions name actions but no resources: the session allows all resources for these actions; `+
		`warning: node "c": its gcp need names no scopes: it gets the full cloud-platform scope; `+
		`warning: node "e": its aws permissions name the resource "*": the session allows all resources for these actions`, res.ValidMessage)

	// Node f's empty name (no default) reaches the Bundle and the Pipeline.
	w = e.do("GET", "/api/envs/cinelabs/dev/bundle", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"credentials":{"gcp":""}`)
	var p v1alpha1.Pipeline
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "etl"}, &p))
	require.Equal(t, map[string]v1alpha1.CredentialName{"gcp": ""}, p.Spec.Nodes[5].Credentials)
}

// Material left under cred-<name> by another owner (an earlier Credential
// of that name) is not adopted: writing material makes the new Credential
// its only owner, as controller, without blockOwnerDeletion. A PUT that
// changes the source type says to write the material again.
func TestCredentialMaterialOwned(t *testing.T) {
	e := startCreds(t)
	ctx := t.Context()
	f := false
	require.NoError(t, e.c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: names.CredentialsNamespace,
		Name: names.CredentialSecretPrefix + "gcp", OwnerReferences: []metav1.OwnerReference{{APIVersion: "runnel.stream/v1alpha1",
			Kind: "Credential", Name: "gcp", UID: "old-uid", BlockOwnerDeletion: &f}}},
		StringData: map[string]string{"key.json": "old"}}))
	w := e.do("PUT", "/api/credentials/gcp", `{"kind":"gcp","source":{"type":"gcp-key"},"projects":["p"]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "note")
	uid := e.credential("gcp").UID

	require.Equal(t, http.StatusNoContent, e.do("PUT", "/api/credentials/gcp/material", material(t, map[string]string{"key.json": saKey})).Code)
	s, err := e.secret("gcp")
	require.NoError(t, err)
	require.Len(t, s.OwnerReferences, 1)
	o := s.OwnerReferences[0]
	require.Equal(t, uid, o.UID)
	require.Equal(t, "Credential", o.Kind)
	require.Equal(t, "runnel.stream/v1alpha1", o.APIVersion)
	require.True(t, *o.Controller)
	require.False(t, *o.BlockOwnerDeletion)
	require.Equal(t, saKey, string(s.Data["key.json"]))

	w = e.do("PUT", "/api/credentials/gcp", `{"kind":"gcp","source":{"type":"gcp-impersonate","serviceAccount":"sa@p.iam.gserviceaccount.com"},"projects":["p"]}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "source type changed: write material again", decodeBody[map[string]any](t, w)["note"])
	w = e.do("PUT", "/api/credentials/gcp", `{"kind":"gcp","source":{"type":"gcp-impersonate","serviceAccount":"sa@p.iam.gserviceaccount.com"},"projects":["p","q"]}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "note")
}
