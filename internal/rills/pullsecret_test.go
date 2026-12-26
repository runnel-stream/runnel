package rills

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

func TestURLHost(t *testing.T) {
	for in, want := range map[string]string{
		"ghcr.io/runnel-stream":          "ghcr.io",
		"https://GHCR.io/runnel-stream/": "ghcr.io",
		"localhost:5000":                 "localhost:5000",
		"http://127.0.0.1:5000/a/b":      "127.0.0.1:5000",
	} {
		require.Equal(t, want, URLHost(in), in)
	}
}

func TestNewPullSecret(t *testing.T) {
	reg := &v1alpha1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "starter"},
		Spec: v1alpha1.RillRegistrySpec{URL: "ghcr.io/runnel-stream"}}
	s := NewPullSecret(reg, []byte(`{"auths":{}}`))
	require.Equal(t, "starter-pull", s.Name)
	require.Equal(t, names.RegistriesNamespace, s.Namespace)
	require.Equal(t, corev1.SecretTypeDockerConfigJson, s.Type)
	require.Equal(t, "starter", s.Labels[names.LabelRillRegistry])
	require.Equal(t, "ghcr.io", s.Annotations[names.AnnotationRegistryHost])
	require.Equal(t, []byte(`{"auths":{}}`), s.Data[corev1.DockerConfigJsonKey])
}

// TestPullSecretHost: a pull secret written for another host (registry X
// deleted, X made again with another URL, the old X-pull left behind), or
// one without the host annotation, is refused by Install and PullSecret;
// one written for the registry's host is read.
func TestPullSecretHost(t *testing.T) {
	e := newInstallEnv(t, "reg-host")
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.RegistriesNamespace}}
	if err := e.c.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		require.NoError(t, err)
	}
	var reg v1alpha1.RillRegistry
	require.NoError(t, e.c.Get(ctx, types.NamespacedName{Name: e.name}, &reg))
	reg.Spec.PullSecretName = e.name + names.PullSecretSuffix
	require.NoError(t, e.c.Update(ctx, &reg))

	other := reg.DeepCopy()
	other.Spec.URL = "old.example.com/org"
	s := NewPullSecret(other, []byte(`{"auths":{}}`))
	require.NoError(t, e.c.Create(ctx, s))
	t.Cleanup(func() { _ = e.c.Delete(context.Background(), s) })

	e.push(t, "tools/shaper:1.0.0", label("", "1.0.0"))
	_, err := Install(ctx, e.c, newResolver(), e.name, "tools/shaper", "1.0.0")
	require.ErrorContains(t, err, "was written for old.example.com")
	_, err = PullSecret(ctx, e.c, &reg)
	require.ErrorContains(t, err, "was written for old.example.com")

	delete(s.Annotations, names.AnnotationRegistryHost)
	require.NoError(t, e.c.Update(ctx, s))
	_, err = PullSecret(ctx, e.c, &reg)
	require.ErrorContains(t, err, "has no "+names.AnnotationRegistryHost)

	fresh := NewPullSecret(&reg, []byte(`{"auths":{}}`))
	s.Annotations = fresh.Annotations
	require.NoError(t, e.c.Update(ctx, s))
	got, err := PullSecret(ctx, e.c, &reg)
	require.NoError(t, err)
	require.Equal(t, []byte(`{"auths":{}}`), got)
	e.cleanupRill(t, "shaper")
	_, err = Install(ctx, e.c, newResolver(), e.name, "tools/shaper", "1.0.0")
	require.NoError(t, err)
}
