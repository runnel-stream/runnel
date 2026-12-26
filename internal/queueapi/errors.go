// Package queueapi serves the queues of a project over HTTP: pushing items,
// reading them, requeueing and dropping them. Who may do what is decided
// by an Authorizer, and which Queues exist by Queues; this package knows
// HTTP only.
package queueapi

import (
	"context"
	"errors"
	"time"
)

var (
	ErrUnauthenticated = errors.New("queueapi: not authenticated")
	ErrForbidden       = errors.New("queueapi: forbidden")
	ErrNoQueue         = errors.New("queueapi: no such queue")
	// ErrBusy is what an Authorizer returns when it would have to review
	// the caller afresh but has no room for that now; the request is
	// refused with 503 and Retry-After, not queued.
	ErrBusy = errors.New("queueapi: authorization busy")
)

// QueueInfo is what the API needs of a Queue: the UID its storage is kept
// under, and how long a dropped item is remembered (spec.keepFinished).
type QueueInfo struct {
	UID          string
	KeepFinished time.Duration
}

// Queues finds a Queue by namespace and name.
type Queues interface {
	// Lookup returns what the API needs of the Queue name in namespace,
	// ErrNoQueue when there is none, or an error wrapping
	// coord.ErrUnavailable when that cannot be told now (the cache has not
	// synced).
	Lookup(ctx context.Context, namespace, name string) (QueueInfo, error)
}

// Authorizer decides whether the bearer of token may do verb (create, get,
// update or delete) on the items of the Queue named queue in namespace. It
// returns nil, ErrUnauthenticated, ErrForbidden, ErrBusy, or an error
// wrapping coord.ErrUnavailable.
type Authorizer func(ctx context.Context, token, namespace, queue, verb string) error
