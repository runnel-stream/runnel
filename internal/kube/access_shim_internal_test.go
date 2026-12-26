package kube

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// newStreamAuthz and authorize are the names the stream authorizer's
// internal tests knew before it became one face of an Access.
func newStreamAuthz(c client.Client, audience string, ttl time.Duration, now func() time.Time) *Access {
	return NewAccess(c, audience, ttl, now)
}

func (a *Access) authorize(ctx context.Context, token, namespace, run string) error {
	return a.streams(ctx, token, namespace, run)
}
