package kind

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// WaitServiceAccount polls every interval until the ServiceAccount name
// exists in namespace, and fails after timeout. The service-account
// controller creates a namespace's default account shortly after the
// namespace; until then admission refuses pods that run as it.
func WaitServiceAccount(ctx context.Context, c client.Reader, namespace, name string, timeout, every time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var sa corev1.ServiceAccount
		err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &sa)
		if err == nil {
			return nil
		}
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("reading ServiceAccount %s/%s: %w", namespace, name, err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("ServiceAccount %s/%s does not exist after %v", namespace, name, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(every):
		}
	}
}
