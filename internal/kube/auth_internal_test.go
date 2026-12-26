package kube

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
)

// TestReplicaLabelValues: every replica label value, including those the
// API server would not store, is read as a canonical decimal slot or
// refused for good with a message naming the label.
func TestReplicaLabelValues(t *testing.T) {
	pod := func(replica *string) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "p", Namespace: "ns", UID: "pod-uid",
			Labels: map[string]string{names.LabelRunUID: "run-uid", names.LabelNode: "embed", names.LabelAttempt: "1"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1.GroupVersion.String(), Kind: "Run",
				Name: "r", UID: "run-uid", Controller: ptr.To(true)}},
		}}
		if replica != nil {
			p.Labels[names.LabelReplica] = *replica
		}
		return p
	}
	id, _, err := podIdentity(pod(nil), "pod-uid")
	require.NoError(t, err)
	require.Equal(t, -1, id.Slot)
	for label, slot := range map[string]int{"0": 0, "7": 7, "63": 63, "1000000": 1_000_000} {
		id, _, err := podIdentity(pod(&label), "pod-uid")
		require.NoError(t, err, label)
		require.Equal(t, coord.Identity{Namespace: "ns", RunUID: "run-uid", Node: "embed", Attempt: 1, Slot: slot}, id)
	}
	for _, bad := range []string{"", "-1", "+1", "01", " 1", "1 ", "x", "03x", "1000001", "99999999999999999999", "0x1", "1e3"} {
		_, _, err := podIdentity(pod(&bad), "pod-uid")
		require.Error(t, err, "replica %q", bad)
		require.False(t, errors.Is(err, coord.ErrUnavailable), "replica %q", bad)
		require.ErrorContains(t, err, names.LabelReplica, "replica %q", bad)
	}
}
