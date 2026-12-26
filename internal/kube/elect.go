package kube

import (
	"context"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// Defaults of ElectOptions: a singleton job that is not in a hurry needs
// few renewals.
const (
	DefaultElectDuration = 60 * time.Second
	DefaultElectRenew    = 40 * time.Second
	DefaultElectRetry    = 10 * time.Second
)

// ElectOptions configures Elect.
type ElectOptions struct {
	Namespace, Name string // the Lease
	Identity        string // this replica, its pod name
	// Duration, Renew and Retry are the leader election's LeaseDuration,
	// RenewDeadline and RetryPeriod; zero for the defaults.
	Duration, Renew, Retry time.Duration
}

// Elect runs fn while this replica holds the Lease o.Name, until ctx
// ends: it campaigns, runs fn with a context that ends when the Lease is
// lost, waits for fn to return, and campaigns again. The Lease is given
// up when ctx ends. cfg should have a rate limiter of its own (see
// LeaseConfig), so that renewals never wait behind other requests.
func Elect(ctx context.Context, cfg *rest.Config, o ElectOptions, fn func(ctx context.Context)) error {
	if o.Duration <= 0 {
		o.Duration = DefaultElectDuration
	}
	if o.Renew <= 0 {
		o.Renew = DefaultElectRenew
	}
	if o.Retry <= 0 {
		o.Retry = DefaultElectRetry
	}
	c, err := coordinationv1client.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("kube: lease client: %w", err)
	}
	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Namespace: o.Namespace, Name: o.Name},
		Client:     c,
		LockConfig: resourcelock.ResourceLockConfig{Identity: o.Identity},
	}
	for ctx.Err() == nil {
		// The elector starts fn in a goroutine and does not wait for it
		// once the Lease is lost: running waits for it, so that fn never
		// runs twice at once in this replica, and a goroutine that starts
		// only after the elector returned (over) does not call fn.
		var (
			mu      sync.Mutex
			over    bool
			running sync.WaitGroup
		)
		le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			LeaseDuration:   o.Duration,
			RenewDeadline:   o.Renew,
			RetryPeriod:     o.Retry,
			ReleaseOnCancel: true,
			Name:            o.Name,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(ctx context.Context) {
					mu.Lock()
					if over {
						mu.Unlock()
						return
					}
					running.Add(1)
					mu.Unlock()
					defer running.Done()
					fn(ctx)
				},
				OnStoppedLeading: func() {},
			},
		})
		if err != nil {
			return fmt.Errorf("kube: leader election %s: %w", o.Name, err)
		}
		le.Run(ctx)
		mu.Lock()
		over = true
		mu.Unlock()
		running.Wait()
	}
	return nil
}
