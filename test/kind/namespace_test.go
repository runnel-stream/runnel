package kind

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
)

// accountClient is a fake client whose ServiceAccount appears on the
// appearsOn-th Get (never when 0); gets counts the Gets.
func accountClient(t *testing.T, appearsOn int, gets *int) client.Client {
	t.Helper()
	scheme, err := kube.NewScheme()
	require.NoError(t, err)
	return fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			*gets++
			if *gets == appearsOn {
				sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}
				require.NoError(t, c.Create(ctx, sa))
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
}

func TestWaitServiceAccountAppears(t *testing.T) {
	var gets int
	c := accountClient(t, 3, &gets)
	err := WaitServiceAccount(t.Context(), c, "ns", names.DefaultServiceAccount, time.Minute, time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, 3, gets, "two NotFound reads, then found")
}

func TestWaitServiceAccountTimesOut(t *testing.T) {
	var gets int
	c := accountClient(t, 0, &gets)
	err := WaitServiceAccount(t.Context(), c, "ns", names.DefaultServiceAccount, 50*time.Millisecond, 5*time.Millisecond)
	require.ErrorContains(t, err, "ServiceAccount ns/default does not exist after 50ms")
	require.Greater(t, gets, 1)
}
