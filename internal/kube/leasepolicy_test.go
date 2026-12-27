package kube_test

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
	"runnel.stream/runnel/test/kind"
)

// coordinatorUser is the coordinator's service account as the API server
// authenticates it.
const coordinatorUser = "system:serviceaccount:" + names.SystemNamespace + ":" + names.CoordinatorName

// policyKinds are the kinds of the rendered deploy/base that confine the
// coordinator's Leases.
var policyKinds = []string{"Namespace", "ServiceAccount", "Role", "RoleBinding",
	"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"}

func refused(err error) bool { return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) }

func lease(name string, member bool) *coordinationv1.Lease {
	l := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: names.SystemNamespace},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To(name)},
	}
	if member {
		l.Labels = map[string]string{names.LabelMember: "true"}
	}
	return l
}

// TestCoordinatorCannotTouchOtherLeases: with the rendered Role and the
// admission policy, the coordinator's service account writes only
// membership Leases in the system namespace.
func TestCoordinatorCannotTouchOtherLeases(t *testing.T) {
	cfg, admin := envtest.StartAs(t, coordinatorUser,
		"system:serviceaccounts", "system:serviceaccounts:"+names.SystemNamespace)
	ctx := t.Context()
	root, err := envtest.RepoRoot()
	require.NoError(t, err)
	objs, err := kind.Render(filepath.Join(root, "deploy", "base"))
	require.NoError(t, err)
	for _, o := range objs {
		if slices.Contains(policyKinds, o.GetKind()) {
			require.NoError(t, admin.Create(ctx, o), "%s %s", o.GetKind(), o.GetName())
		}
	}
	coordinator, err := client.New(cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	require.NoError(t, admin.Create(ctx, lease(names.OperatorName, false)))

	get := func(name string) *coordinationv1.Lease {
		l := &coordinationv1.Lease{}
		require.NoError(t, admin.Get(ctx, client.ObjectKey{Namespace: names.SystemNamespace, Name: name}, l))
		return l
	}
	// The policy takes a moment to become active.
	require.Eventually(t, func() bool {
		l := get(names.OperatorName)
		l.Spec.HolderIdentity = ptr.To("coordinator-x")
		return refused(coordinator.Update(ctx, l))
	}, 30*time.Second, 100*time.Millisecond, "the update of the operator's Lease was never refused")

	op := get(names.OperatorName)
	require.True(t, refused(coordinator.Delete(ctx, op)), "delete of the operator's Lease")
	op.Labels = map[string]string{names.LabelMember: "true"}
	require.True(t, refused(coordinator.Update(ctx, op)), "labelling the operator's Lease")
	require.True(t, refused(coordinator.Create(ctx, lease("unlabelled", false))), "create of an unlabelled Lease")
	get(names.OperatorName) // still there

	// The name must carry the prefix of the coordinator's pods: with the
	// operator's Lease absent, the coordinator cannot take its name.
	require.NoError(t, admin.Delete(ctx, op))
	require.True(t, refused(coordinator.Create(ctx, lease(names.OperatorName, true))), "create of a labelled runnel-operator")
	require.True(t, refused(coordinator.Create(ctx, lease("other-thing", true))), "create of a labelled Lease without the prefix")

	m := lease(names.CoordinatorPodPrefix+"abc", true)
	require.NoError(t, coordinator.Create(ctx, m))
	m.Spec.HolderIdentity = ptr.To(names.CoordinatorPodPrefix + "abc2")
	require.NoError(t, coordinator.Update(ctx, m))
	unlabelled := m.DeepCopy()
	unlabelled.Labels = nil
	require.True(t, refused(coordinator.Update(ctx, unlabelled)), "removing the label")
	require.NoError(t, coordinator.Delete(ctx, m))

	// A labelled Lease without the prefix, made by someone else, stays out
	// of the coordinator's reach.
	require.NoError(t, admin.Create(ctx, lease("labelled-other", true)))
	other := get("labelled-other")
	other.Spec.HolderIdentity = ptr.To("x")
	require.True(t, refused(coordinator.Update(ctx, other)), "update of a labelled Lease without the prefix")
	require.True(t, refused(coordinator.Delete(ctx, other)), "delete of a labelled Lease without the prefix")
	get("labelled-other") // still there

	// The membership itself works under the policy, for a pod of the
	// coordinator's Deployment.
	pod := names.CoordinatorPodPrefix + "7d9f-a"
	a := kube.NewLeaseMembers(coordinator, kube.LeaseOptions{
		Namespace: names.SystemNamespace, PodName: pod, PodUID: "uid-a",
		Self: self(pod), Now: newClock().Now,
	})
	tick(t, a)
	requireMembers(t, a, pod)
	leaveNow(t, a)
	_, err = getLease(t, admin, pod)
	require.True(t, apierrors.IsNotFound(err), "Lease left behind: %v", err)

	// A pod named otherwise is told why, by the policy's refusal.
	stray := kube.NewLeaseMembers(coordinator, kube.LeaseOptions{
		Namespace: names.SystemNamespace, PodName: "stray-pod", PodUID: "uid-s",
		Self: self("stray-pod"), Now: newClock().Now,
	})
	err = stray.Tick(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), names.CoordinatorLeasePolicy)
	require.Contains(t, err.Error(), "start with "+names.CoordinatorPodPrefix)

	// The history compactor's Lease, unlabelled, is elected under the
	// policy, given up at the end, and never deleted.
	electCtx, stopElect := context.WithCancel(ctx)
	led := make(chan struct{})
	elected := make(chan error, 1)
	go func() {
		elected <- kube.Elect(electCtx, cfg, kube.ElectOptions{
			Namespace: names.SystemNamespace, Name: names.HistoryCompactorLease, Identity: pod,
			Duration: 3 * time.Second, Renew: 2 * time.Second, Retry: 500 * time.Millisecond,
		}, func(ctx context.Context) {
			close(led)
			<-ctx.Done()
		})
	}()
	select {
	case <-led:
	case <-time.After(30 * time.Second):
		t.Fatal("the compactor's Lease was never acquired")
	}
	require.Equal(t, pod, ptr.Deref(get(names.HistoryCompactorLease).Spec.HolderIdentity, ""))
	stopElect()
	require.NoError(t, <-elected)
	require.Empty(t, ptr.Deref(get(names.HistoryCompactorLease).Spec.HolderIdentity, ""), "given up")

	// A renewal that lands after the elector's release leaves the Lease
	// held: Elect then gives it up itself, under the same policy.
	held := get(names.HistoryCompactorLease)
	held.Spec.HolderIdentity = ptr.To(pod)
	require.NoError(t, coordinator.Update(ctx, held))
	require.NoError(t, kube.GiveUp(cfg, kube.ElectOptions{Namespace: names.SystemNamespace, Name: names.HistoryCompactorLease, Identity: pod}))
	require.Empty(t, ptr.Deref(get(names.HistoryCompactorLease).Spec.HolderIdentity, ""), "given up after a late renewal")
	// Another holder's Lease is left alone.
	held = get(names.HistoryCompactorLease)
	held.Spec.HolderIdentity = ptr.To("someone-else")
	require.NoError(t, admin.Update(ctx, held))
	require.NoError(t, kube.GiveUp(cfg, kube.ElectOptions{Namespace: names.SystemNamespace, Name: names.HistoryCompactorLease, Identity: pod}))
	require.Equal(t, "someone-else", ptr.Deref(get(names.HistoryCompactorLease).Spec.HolderIdentity, ""))
	require.True(t, refused(coordinator.Delete(ctx, get(names.HistoryCompactorLease))), "delete of the compactor's Lease")
}
