package projects

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// lines collects what a logger writes.
type lines struct {
	mu  sync.Mutex
	all []string
}

func (l *lines) logger() logr.Logger {
	return funcr.New(func(prefix, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.all = append(l.all, prefix+" "+args)
	}, funcr.Options{})
}

func (l *lines) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range l.all {
		if strings.Contains(s, sub) {
			n++
		}
	}
	return n
}

const notInstalled = "namespace guard runnel-console-namespace-guard not installed: leftover namespaces are found only from project status"

// The guard counts as installed only while the policy and a binding that
// denies both exist; the state is logged once per change.
func TestGuardCheck(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(envtest.Scheme).Build()
	var log lines
	g := &Guard{Reader: c, Log: log.logger()}

	require.False(t, g.Installed(), "not installed before the first check")
	require.False(t, g.Check(ctx))
	require.False(t, g.Check(ctx))
	require.Equal(t, 1, log.count(notInstalled), "logged once per state change")

	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleNamespaceGuard}}
	require.NoError(t, c.Create(ctx, policy))
	require.False(t, g.Check(ctx), "the binding is missing")

	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleNamespaceGuard},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        names.ConsoleNamespaceGuard,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Warn},
		},
	}
	require.NoError(t, c.Create(ctx, binding))
	require.False(t, g.Check(ctx), "a binding that only warns enforces nothing")

	binding.Spec.ValidationActions = []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}
	binding.Spec.PolicyName = "something-else"
	require.NoError(t, c.Update(ctx, binding))
	require.False(t, g.Check(ctx), "a binding of another policy")
	require.Equal(t, 1, log.count(notInstalled))

	binding.Spec.PolicyName = names.ConsoleNamespaceGuard
	require.NoError(t, c.Update(ctx, binding))
	require.True(t, g.Check(ctx))
	require.True(t, g.Installed())
	require.True(t, g.Check(ctx))
	require.Equal(t, 1, log.count("namespace guard "+names.ConsoleNamespaceGuard+" installed"))

	require.NoError(t, c.Delete(ctx, policy))
	require.False(t, g.Check(ctx))
	require.False(t, g.Installed())
	require.Equal(t, 2, log.count(notInstalled))
}

// Turning installed calls OnInstalled, so that the Projects are looked at
// again; turning uninstalled or staying does not.
func TestGuardOnInstalled(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(envtest.Scheme).Build()
	calls := 0
	g := &Guard{Reader: c, Log: logr.Discard(), OnInstalled: func(context.Context) { calls++ }}
	g.Check(ctx)
	installGuard(t, ctx, c)
	g.Check(ctx)
	g.Check(ctx)
	require.Equal(t, 1, calls)
	require.NoError(t, c.Delete(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleNamespaceGuard}}))
	g.Check(ctx)
	require.Equal(t, 1, calls)
}

const scopeMissing = "console scope policy runnel-console-scope not installed: the console's writes are not confined to its namespaces"

// The guard also reports whether runnel-console-scope is installed, once
// per change; label discovery depends on the namespace guard alone.
func TestGuardReportsScope(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(envtest.Scheme).Build()
	var log lines
	g := &Guard{Reader: c, Log: log.logger()}
	g.Check(ctx)
	g.Check(ctx)
	require.False(t, g.ScopeInstalled())
	require.Equal(t, 1, log.count(scopeMissing))

	require.NoError(t, c.Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleScopePolicy}}))
	require.NoError(t, c.Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleScopePolicy},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        names.ConsoleScopePolicy,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}))
	require.False(t, g.Check(ctx), "the namespace guard alone decides")
	require.True(t, g.ScopeInstalled())
	g.Check(ctx)
	require.Equal(t, 1, log.count("console scope policy "+names.ConsoleScopePolicy+" installed"))
	require.Equal(t, 1, log.count(notInstalled))

	installGuard(t, ctx, c)
	require.True(t, g.Check(ctx))
	require.NoError(t, c.Delete(ctx, &admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleScopePolicy}}))
	require.True(t, g.Check(ctx), "the scope policy does not affect label discovery")
	require.False(t, g.ScopeInstalled())
	require.Equal(t, 2, log.count(scopeMissing))
}
