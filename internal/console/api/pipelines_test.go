package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

type pipelineGetJSON struct {
	Object          map[string]any `json:"object"`
	Valid           *bool          `json:"valid"`
	Message         string         `json:"message"`
	Revision        int64          `json:"revision"`
	AppliedRevision int64          `json:"appliedRevision"`
}

func TestGetPipeline(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	b := e.getBundle(ns)
	b.Spec.Revision = 7
	b.Spec.Objects = []runtime.RawExtension{
		{Raw: []byte(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Queue","metadata":{"name":"etl"},"spec":{"maxConcurrent":2}}`)},
		{Raw: []byte(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"etl"},"spec":{"nodes":[{"id":"read","image":"example.com/read:1"}]}}`)},
		{Raw: []byte(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"fresh"},"spec":{"nodes":[{"id":"x","image":"example.com/x:1"}]}}`)},
	}
	require.NoError(t, e.c.Update(ctx, b))
	b.Status.AppliedRevision = 6
	require.NoError(t, e.c.Status().Update(ctx, b))

	p := pipeline(ns, "etl")
	require.NoError(t, e.c.Create(ctx, p))
	meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionValid, Status: metav1.ConditionFalse, Reason: "Invalid", Message: "edge to nowhere"})
	require.NoError(t, e.c.Status().Update(ctx, p))

	// Found, with the operator's verdict; the object as written in the Bundle.
	w := e.do("GET", "/api/envs/cinelabs/dev/pipelines/etl", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	v := decodeBody[pipelineGetJSON](t, w)
	require.Equal(t, "Pipeline", v.Object["kind"])
	nodes := v.Object["spec"].(map[string]any)["nodes"].([]any)
	require.Len(t, nodes, 1, "the Bundle's object, not the live Pipeline")
	require.NotNil(t, v.Valid)
	require.False(t, *v.Valid)
	require.Equal(t, "edge to nowhere", v.Message)
	require.Equal(t, int64(7), v.Revision)
	require.Equal(t, int64(6), v.AppliedRevision)

	// Not applied yet: valid null.
	w = e.do("GET", "/api/envs/cinelabs/dev/pipelines/fresh", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &raw))
	require.Equal(t, "null", string(raw["valid"]))
	require.Equal(t, `""`, string(raw["message"]))

	// Missing from the Bundle (a Queue of the name does not count): 404.
	w = e.do("GET", "/api/envs/cinelabs/dev/pipelines/nope", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "nope")

	// A live Pipeline not in the Bundle is still 404.
	require.NoError(t, e.c.Create(ctx, pipeline(ns, "stray")))
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/pipelines/stray", "").Code)

	// Bad name: 400.
	w = e.do("GET", "/api/envs/cinelabs/dev/pipelines/Bad_Name", "")
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())

	// Unknown environment: 404.
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/qa/pipelines/etl", "").Code)
}

func TestListSecrets(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)

	// None: an empty list, not null.
	w := e.do("GET", "/api/envs/cinelabs/dev/secrets", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"secrets":[]}`, w.Body.String())

	for _, s := range []string{"zeta", "alpha"} {
		w = e.do("PUT", "/api/envs/cinelabs/dev/secrets/"+s, `{"data":{"password":"hunter2-`+s+`"}}`)
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	}
	w = e.do("GET", "/api/envs/cinelabs/dev/secrets", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"secrets":["alpha","zeta"]}`, w.Body.String())
	require.NotContains(t, w.Body.String(), "hunter2")
	require.NotContains(t, w.Body.String(), "password")

	// Sorted even when the annotation is not.
	var b v1alpha1.Bundle
	require.NoError(t, e.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b))
	metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationConsoleSecrets, "mid, alpha,zeta")
	require.NoError(t, e.c.Update(ctx, &b))
	w = e.do("GET", "/api/envs/cinelabs/dev/secrets", "")
	require.JSONEq(t, `{"secrets":["alpha","mid","zeta"]}`, w.Body.String())

	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/qa/secrets", "").Code)
}
