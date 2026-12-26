package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

func TestListNodeClasses(t *testing.T) {
	e := start(t)
	w := e.do("GET", "/api/nodeclasses", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"nodeClasses":[],"otherNodes":0,"nodesAsOf":"2027-01-15T08:00:00Z"}`, w.Body.String())

	for _, nc := range []*v1alpha1.NodeClass{
		{ObjectMeta: metav1.ObjectMeta{Name: "spot"}, Spec: v1alpha1.NodeClassSpec{
			Description:  "CPU on spot VMs",
			NodeSelector: map[string]string{"cloud.google.com/gke-spot": "true"},
		}},
		{ObjectMeta: metav1.ObjectMeta{Name: "gpu-l4-spot"}, Spec: v1alpha1.NodeClassSpec{
			Description:  "one L4 GPU on spot VMs",
			NodeSelector: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"},
			Tolerations:  []corev1.Toleration{{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("1"),
			}},
		}},
	} {
		require.NoError(t, e.c.Create(t.Context(), nc))
	}

	w = e.do("GET", "/api/nodeclasses", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "nodeSelector")
	require.NotContains(t, w.Body.String(), "tolerations")
	require.NotContains(t, w.Body.String(), "gke-")
	require.JSONEq(t, `{"nodeClasses":[
		{"name":"gpu-l4-spot","description":"one L4 GPU on spot VMs","resources":{"limits":{"nvidia.com/gpu":"1"}},
			"nodes":0,"ready":0,"gpus":0,"oldestNodeCreatedAt":null,"busyNodes":0,"idleSince":null},
		{"name":"spot","description":"CPU on spot VMs","resources":{},
			"nodes":0,"ready":0,"gpus":0,"oldestNodeCreatedAt":null,"busyNodes":0,"idleSince":null}],
		"otherNodes":0,"nodesAsOf":"2027-01-15T08:00:00Z"}`, w.Body.String())

	// On a real API server: a node of the class, one of none, a Run's pod.
	e.readyEnv("p", "dev", "p-dev")
	for name, lbls := range map[string]map[string]string{
		"g1": {"cloud.google.com/gke-accelerator": "nvidia-l4"}, "sys": nil} {
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls}}
		require.NoError(t, e.c.Create(t.Context(), n))
		n.Status.Allocatable = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		require.NoError(t, e.c.Status().Update(t.Context(), n))
	}
	require.NoError(t, e.c.Create(t.Context(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "p-dev", Name: "train", Labels: map[string]string{names.LabelRunUID: "u1"}},
		Spec:       corev1.PodSpec{NodeName: "g1", Containers: []corev1.Container{{Name: "c", Image: "example.com/a:1"}}}}))
	e.clock = e.clock.Add(nodeCountsTTL)
	w = e.do("GET", "/api/nodeclasses", "")
	require.NotContains(t, w.Body.String(), "gke-")
	got := readClasses(t, w)
	require.Empty(t, got.NodesMessage)
	require.Equal(t, 1, *got.OtherNodes)
	gpu := got.class["gpu-l4-spot"]
	require.Equal(t, 1, gpu.Nodes)
	require.Equal(t, 1, gpu.Ready)
	require.EqualValues(t, 1, gpu.GPUs)
	require.Equal(t, 1, *gpu.BusyNodes)
	require.NotNil(t, gpu.OldestNodeCreatedAt)
}

func TestProjectShowsEnvironmentNodeClass(t *testing.T) {
	e := start(t)
	w := e.do("POST", "/api/projects", `{"name":"cinelabs","environments":[{"name":"dev","nodeClass":"spot"},{"name":"prod"}]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	type envJSON map[string]any
	created := decodeBody[struct {
		Environments []envJSON `json:"environments"`
	}](t, w)
	require.Equal(t, "spot", created.Environments[0]["nodeClass"])
	require.NotContains(t, created.Environments[1], "nodeClass", "omitted when empty")

	w = e.do("GET", "/api/projects", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	list := decodeBody[[]struct {
		Environments []envJSON `json:"environments"`
	}](t, w)
	require.Len(t, list, 1)
	require.Equal(t, "spot", list[0].Environments[0]["nodeClass"])
	require.NotContains(t, list[0].Environments[1], "nodeClass")
}
