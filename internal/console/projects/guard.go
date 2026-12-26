package projects

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/names"
)

// GuardInterval is how often the console looks again whether the namespace
// guard is installed.
const GuardInterval = 5 * time.Minute

// Guard tells whether the admission policy names.ConsoleNamespaceGuard and
// its binding are installed. Only where they are do the owner labels of a
// Namespace prove that the console made it: the policy reserves them to the
// console's service account. Without it, anyone who may create namespaces
// could label one as a project's, and the controller would remove it as a
// leftover; so while the guard is missing, leftover namespaces are found
// only from the Project's status (and its spec while it is deleting).
//
// Separately, for the operator's information only, Guard reports (in its
// log and ScopeInstalled) whether names.ConsoleScopePolicy is installed.
// The scope policy has no part in label trust or in what the controller
// does: only the namespace guard decides those.
//
// The check is of existence only (and that the binding names the policy and
// denies): a binding narrowed by matchResources, or a policy whose rules
// were edited, still counts as installed. Only cluster admins can make
// either change, and they are trusted with the cluster anyway.
//
// Guard is a manager Runnable: it checks at start and every Interval.
type Guard struct {
	// Reader reads the policy and its binding; uncached (the manager's API
	// reader), so the console needs only get on the two objects by name.
	Reader client.Reader
	// Log receives one line per change of state.
	Log logr.Logger
	// Interval between checks; 0 means GuardInterval.
	Interval time.Duration
	// OnInstalled, if set, is called when a check finds the guard
	// installed after one found it missing, so that every Project is
	// looked at again.
	OnInstalled func(context.Context)

	mu        sync.Mutex
	checked   bool
	installed bool
	scope     bool
}

// ScopeInstalled tells whether the last check found the policy
// names.ConsoleScopePolicy and its binding (denying) installed. It is
// reported only: label discovery depends on the namespace guard alone.
func (g *Guard) ScopeInstalled() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.scope
}

// Installed is the state the last check found; false before the first.
func (g *Guard) Installed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.installed
}

// installedOrCheck is Installed, checking first if no check has run yet.
func (g *Guard) installedOrCheck(ctx context.Context) bool {
	g.mu.Lock()
	checked := g.checked
	g.mu.Unlock()
	if !checked {
		return g.Check(ctx)
	}
	return g.Installed()
}

// Check reads the policy and its binding and returns whether the guard is
// installed: both exist and the binding names the policy and denies. A
// read that fails counts as missing.
func (g *Guard) Check(ctx context.Context) bool {
	ok, err := g.read(ctx, names.ConsoleNamespaceGuard)
	scope, scopeErr := g.read(ctx, names.ConsoleScopePolicy)
	g.mu.Lock()
	was, wasScope, first := g.installed, g.scope, !g.checked
	g.checked, g.installed, g.scope = true, ok, scope
	g.mu.Unlock()
	if first || wasScope != scope {
		g.logScope(scope, scopeErr)
	}
	if !first && was == ok {
		return ok
	}
	if ok {
		g.Log.Info("namespace guard " + names.ConsoleNamespaceGuard + " installed: leftover namespaces are also found by their owner labels")
		if !first && g.OnInstalled != nil {
			g.OnInstalled(ctx)
		}
		return ok
	}
	kv := []any{}
	if err != nil {
		kv = append(kv, "error", err.Error())
	}
	g.Log.Info("namespace guard "+names.ConsoleNamespaceGuard+" not installed: leftover namespaces are found only from project status", kv...)
	return ok
}

// logScope says whether the scope policy is installed.
func (g *Guard) logScope(ok bool, err error) {
	if ok {
		g.Log.Info("console scope policy " + names.ConsoleScopePolicy + " installed")
		return
	}
	kv := []any{}
	if err != nil {
		kv = append(kv, "error", err.Error())
	}
	g.Log.Info("console scope policy "+names.ConsoleScopePolicy+" not installed: the console's writes are not confined to its namespaces", kv...)
}

// read tells whether the policy name and its binding of the same name
// exist, and the binding names the policy and denies.
func (g *Guard) read(ctx context.Context, name string) (bool, error) {
	key := client.ObjectKey{Name: name}
	var p admissionregistrationv1.ValidatingAdmissionPolicy
	if err := g.Reader.Get(ctx, key, &p); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	var b admissionregistrationv1.ValidatingAdmissionPolicyBinding
	if err := g.Reader.Get(ctx, key, &b); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return b.Spec.PolicyName == name &&
		slices.Contains(b.Spec.ValidationActions, admissionregistrationv1.Deny), nil
}

// Start checks now and every Interval until ctx ends.
func (g *Guard) Start(ctx context.Context) error {
	interval := g.Interval
	if interval <= 0 {
		interval = GuardInterval
	}
	g.Check(ctx)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			g.Check(ctx)
		}
	}
}
