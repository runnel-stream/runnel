package operator

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/imagemirror"
	"runnel.stream/runnel/internal/names"
)

// The test's nodes and its shim (registry.test/shim:1) are all under the
// mirrored path.
const (
	mirroredFrom  = "registry.test"
	mirrorTo      = "mirror.test/copies"
	mirroredImage = mirroredFrom + "/tools/cat:1"
	mirrorImage   = mirrorTo + "/tools/cat:1"
)

// mirrorSpec is inlineSpec on mirroredImage, dst parallel.
func mirrorSpec() v1alpha1.PipelineSpec {
	spec := inlineSpec()
	for i := range spec.Nodes {
		spec.Nodes[i].Image = mirroredImage
	}
	spec.Nodes[1].Recovery, spec.Nodes[1].Parallel = "", &v1alpha1.Parallel{MaxReplicas: 4}
	return spec
}

func newMirrorEnv(t *testing.T, mirrors imagemirror.Mirrors) *supEnv {
	t.Helper()
	s := newSupEnvOf(t, mirrorSpec(), "", func(e *testEnv) { e.cfg.ImageMirrors = mirrors })
	s.passOK()
	s.passOK()
	return s
}

// With a mirror every node pod, a replica's too, pulls from it; the shim's
// image, though under the same path, and the run's status do not change.
func TestImageMirrorPods(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		mirrors imagemirror.Mirrors
		image   string
		of      string
	}{
		"mirror":      {imagemirror.Mirrors{{From: mirroredFrom, To: mirrorTo}}, mirrorImage, mirroredImage},
		"no mirror":   {nil, mirroredImage, ""},
		"other image": {imagemirror.Mirrors{{From: "registry.test/tool", To: mirrorTo}}, mirroredImage, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newMirrorEnv(t, c.mirrors)
			seen := map[string]bool{}
			for _, p := range s.pods() {
				_, replica := p.Labels[names.LabelReplica]
				require.Equal(t, p.Labels[names.LabelNode] == dstNode, replica)
				seen[p.Labels[names.LabelNode]] = true
				require.Len(t, p.Spec.Containers, 1)
				require.Equal(t, c.image, p.Spec.Containers[0].Image, p.Name)
				require.Len(t, p.Spec.InitContainers, 1)
				require.Equal(t, "registry.test/shim:1", p.Spec.InitContainers[0].Image, p.Name)
				of, ok := p.Annotations[names.AnnotationMirrorOf]
				require.Equal(t, c.of != "", ok)
				require.Equal(t, c.of, of)
			}
			require.Equal(t, map[string]bool{srcNode: true, dstNode: true}, seen)
			for _, n := range s.getRun(runName).Status.Resolved {
				require.Equal(t, mirroredImage, n.Image, "status keeps the image the pipeline names")
			}
		})
	}
}

// A mirror without the image fails the run at the pull deadline, naming
// what was pulled and what it mirrors; nothing falls back to the original.
func TestImageMirrorPullFailure(t *testing.T) {
	t.Parallel()
	s := newMirrorEnv(t, imagemirror.Mirrors{{From: mirroredFrom, To: mirrorTo}})
	s.setStatus(srcNode, 1, corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(s.clock.Now())}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: names.NodeContainer, Image: s.pod(srcNode, 1).Spec.Containers[0].Image,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}}}},
	})
	start := s.clock.Now()
	woken := s.wakeUntil(func() bool {
		if p := s.pod(srcNode, 1); p != nil {
			require.Equal(t, mirrorImage, p.Spec.Containers[0].Image)
		}
		return s.getRun(runName).Status.Phase != v1alpha1.RunRunning
	})
	require.Equal(t, start.Add(s.cfg.PullDeadline+time.Millisecond), woken)
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
	want := "image " + mirrorImage + " (mirror of " + mirroredImage + "): ErrImagePull"
	require.Contains(t, run.Status.Message, want)
	require.Equal(t, want, nodeOf(run.Status, srcNode).LastFailure.Message)
	require.EqualValues(t, 1, nodeOf(run.Status, srcNode).Attempt)
}

// Only the node's own image is called a mirror: the shim's never is one.
func TestClassifyMirrorOfShim(t *testing.T) {
	waiting := func(name, image string) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: name, Image: image,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}}}
	}
	pod := podWith(corev1.PodPending, []corev1.ContainerStatus{waiting(names.ShimInitContainer, "registry.test/shim:1")},
		waiting(names.NodeContainer, mirrorImage))
	pod.Annotations = map[string]string{names.AnnotationMirrorOf: mirroredImage}
	v := Classify(pod, 1, 1, t0.Add(6*time.Minute), pullDeadline)
	require.Equal(t, Permanent, v.Outcome)
	require.Equal(t, "image registry.test/shim:1: ErrImagePull", v.Message)
}
