package credential

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// The material is deleted before the Credential: when that fails, the
// Credential stays (no material is left without one) and deleting it
// again completes.
func TestDeleteMaterialFirst(t *testing.T) {
	t.Parallel()
	cfg, admin := envtest.Start(t)
	ww, err := client.NewWithWatch(cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.CredentialsNamespace}}))
	cred := &v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: "tok"},
		Spec: v1alpha1.CredentialSpec{Kind: "static", Source: v1alpha1.CredentialSource{Type: SourceStatic}, SecretName: SecretName("tok")}}
	require.NoError(t, admin.Create(ctx, cred))
	require.NoError(t, WriteSecret(ctx, admin, NewSecret(cred, map[string][]byte{"token": []byte("abc")})))

	fail := true
	c := interceptor.NewClient(ww, interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Secret); ok && fail {
				return errors.New("the API server is away")
			}
			return cl.Delete(ctx, obj, opts...)
		},
	})
	err = Delete(ctx, c, admin, cred)
	require.ErrorContains(t, err, "the credential is kept")
	require.NoError(t, admin.Get(ctx, client.ObjectKey{Name: "tok"}, &v1alpha1.Credential{}), "the credential stays")

	fail = false
	require.NoError(t, Delete(ctx, c, admin, cred))
	require.True(t, apierrors.IsNotFound(admin.Get(ctx, client.ObjectKey{Name: "tok"}, &v1alpha1.Credential{})))
	err = admin.Get(ctx, client.ObjectKey{Namespace: names.CredentialsNamespace, Name: SecretName("tok")}, &corev1.Secret{})
	require.True(t, apierrors.IsNotFound(err), "%v", err)
}
