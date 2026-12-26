package v1alpha1_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

// TestNodeClassValidation: a NodeClass is cluster-scoped and named by a DNS
// label; nodeClass on an environment and on a Pipeline node is a DNS label
// of at most 63 characters.
func TestNodeClassValidation(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	spot := &v1.NodeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot"},
		Spec: v1.NodeClassSpec{
			Description:  "CPU work on spot machines",
			NodeSelector: map[string]string{"cloud.google.com/gke-spot": "true"},
			Tolerations: []corev1.Toleration{{
				Key: "cloud.google.com/gke-spot", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule,
			}},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
			},
		},
	}
	require.NoError(t, c.Create(ctx, spot))
	var got v1.NodeClass
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(spot), &got))
	require.Empty(t, got.Namespace)
	require.Equal(t, "true", got.Spec.NodeSelector["cloud.google.com/gke-spot"])
	require.Len(t, got.Spec.Tolerations, 1)
	require.Equal(t, "CPU work on spot machines", got.Spec.Description)

	// The name is a DNS label.
	err := c.Create(ctx, &v1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: "Bad_Name"}})
	require.Error(t, err)
	// A dotted name passes the API server's own name check (a DNS
	// subdomain) and is refused by the class's rule.
	err = c.Create(ctx, &v1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: "a.b"}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "DNS label")
	// The description is short.
	require.Error(t, c.Create(ctx, &v1.NodeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "long"},
		Spec:       v1.NodeClassSpec{Description: strings.Repeat("d", 501)},
	}))

	// An environment's nodeClass is a DNS label of at most 63 characters.
	err = c.Create(ctx, newProject("p1", v1.Environment{Name: "dev", NodeClass: "Bad"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "nodeClass")
	require.Error(t, c.Create(ctx, newProject("p2", v1.Environment{Name: "dev", NodeClass: strings.Repeat("a", 64)})))
	require.NoError(t, c.Create(ctx, newProject("p3", v1.Environment{Name: "dev", NodeClass: "spot"})))

	// A Pipeline node's nodeClass likewise; a class that does not exist is
	// not the CRD's business.
	pl := func(name, class string) *v1.Pipeline {
		return &v1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       v1.PipelineSpec{Nodes: []v1.Node{{ID: "train", Image: "x:1", NodeClass: class}}},
		}
	}
	require.NoError(t, c.Create(ctx, pl("gpu", "gpu-l4-spot")))
	err = c.Create(ctx, pl("bad", "Bad"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "nodeClass")
}
