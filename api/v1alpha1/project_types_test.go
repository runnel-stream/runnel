package v1alpha1_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

func newProject(name string, envs ...v1.Environment) *v1.Project {
	return &v1.Project{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1.ProjectSpec{Environments: envs}}
}

// TestProjectAccepted: a Project with one environment is created and its
// mode reads back as auto, the default.
func TestProjectAccepted(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	p := newProject("cinelabs", v1.Environment{Name: "dev"})
	require.NoError(t, c.Create(ctx, p))

	var got v1.Project
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(p), &got))
	require.Len(t, got.Spec.Environments, 1)
	require.Equal(t, "dev", got.Spec.Environments[0].Name)
	require.Equal(t, v1.EnvironmentAuto, got.Spec.Environments[0].Mode)
	require.Empty(t, got.Spec.Environments[0].Namespace)
}

// TestProjectRejectsGitops: gitops is a later version; the enum refuses it.
func TestProjectRejectsGitops(t *testing.T) {
	_, c := envtest.Start(t)
	err := c.Create(context.Background(), newProject("cinelabs", v1.Environment{Name: "dev", Mode: "gitops"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "mode")
}

// TestProjectRejectsDuplicateEnvironment: environment names are unique in
// a Project.
func TestProjectRejectsDuplicateEnvironment(t *testing.T) {
	_, c := envtest.Start(t)
	err := c.Create(context.Background(), newProject("cinelabs", v1.Environment{Name: "dev"}, v1.Environment{Name: "dev"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "Duplicate value")
}

// TestProjectRejectsLongNamespace: <project>-<environment> must fit in 63
// characters when no namespace overrides it; an override is checked as a
// DNS label in its own right.
func TestProjectRejectsLongNamespace(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()
	long := strings.Repeat("p", 60)

	err := c.Create(ctx, newProject(long, v1.Environment{Name: "dev"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "<project>-<environment> must be at most 63 characters")

	// 60 + 1 + 2 = 63 fits.
	require.NoError(t, c.Create(ctx, newProject(long, v1.Environment{Name: "dv"})))
	// An override lifts the rule for that environment.
	require.NoError(t, c.Create(ctx, newProject(strings.Repeat("q", 60), v1.Environment{Name: "dev", Namespace: "short"})))
	// The override itself must be a DNS label.
	require.Error(t, c.Create(ctx, newProject("bad-override", v1.Environment{Name: "dev", Namespace: "Not_A_Label"})))
	require.Error(t, c.Create(ctx, newProject("long-override", v1.Environment{Name: "dev", Namespace: strings.Repeat("n", 64)})))
}

// TestProjectRejectsBadEnvironmentName: an environment name is a DNS label.
func TestProjectRejectsBadEnvironmentName(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()
	require.Error(t, c.Create(ctx, newProject("a", v1.Environment{Name: "Dev"})))
	require.Error(t, c.Create(ctx, newProject("b", v1.Environment{Name: "-dev"})))
	require.Error(t, c.Create(ctx, newProject("c", v1.Environment{Name: ""})))
}

// TestBundleKeepsUnknownFields: an object in a Bundle round-trips as the
// same JSON; the schema prunes nothing inside it.
func TestBundleKeepsUnknownFields(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	obj := `{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"ingest"},"spec":{"nodes":[{"name":"a","image":"x:1","unknownField":{"deep":[1,2,3]}}]}}`
	b := &v1.Bundle{
		ObjectMeta: metav1.ObjectMeta{Name: "runnel", Namespace: ns},
		Spec:       v1.BundleSpec{Revision: 7, Objects: []runtime.RawExtension{{Raw: []byte(obj)}}},
	}
	require.NoError(t, c.Create(ctx, b))

	var got v1.Bundle
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(b), &got))
	require.Equal(t, int64(7), got.Spec.Revision)
	require.Len(t, got.Spec.Objects, 1)
	require.JSONEq(t, obj, string(got.Spec.Objects[0].Raw))

	// The same through an unstructured read, independent of the Go type.
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(v1.GroupVersion.WithKind("Bundle"))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(b), u))
	objs, ok, err := unstructured.NestedSlice(u.Object, "spec", "objects")
	require.NoError(t, err)
	require.True(t, ok)
	raw, err := json.Marshal(objs[0])
	require.NoError(t, err)
	require.JSONEq(t, obj, string(raw))
}

// TestBundleMustBeNamedRunnel: one Bundle per environment namespace, named
// runnel; the CRD refuses any other name.
func TestBundleMustBeNamedRunnel(t *testing.T) {
	_, c := envtest.Start(t)
	err := c.Create(context.Background(), &v1.Bundle{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: ns}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "a Bundle must be named runnel (one per environment namespace)")
}
