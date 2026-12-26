//go:build kind

package kind

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "runnel.stream/runnel/api/v1alpha1"
)

// TestSharedMemoryOnKind: a node with sharedMemory can write 100 MiB to
// /dev/shm, beyond the container runtime's 64 MiB, and its pod carries
// the memory volume; the same program without sharedMemory fails.
func TestSharedMemoryOnKind(t *testing.T) {
	ns := newNamespace(t)
	fill := []string{"sh", "-c", "dd if=/dev/zero of=/dev/shm/fill bs=1M count=100 && echo done"}

	with := source("big", busybox, v1.RecoveryReplay, fill...)
	yes := true
	with.SharedMemory = &yes
	run := startRun(t, ns, "shm-on", v1.PipelineSpec{Nodes: []v1.Node{with}}, "", nil)
	var mounted bool
	r := waitRun(t, run, 3*time.Minute, "a terminal phase", func(r *v1.Run) bool {
		for _, p := range runPods(t, run) {
			for _, v := range p.Spec.Volumes {
				if v.EmptyDir != nil && v.EmptyDir.Medium == "Memory" && v.Name == "shm" {
					mounted = true
				}
			}
		}
		return terminal(r)
	})
	requirePhase(t, v1.RunSucceeded, r)
	require.True(t, mounted, "no pod of the run carried the memory volume shm")

	zero := int32(0)
	without := source("small", busybox, v1.RecoveryReplay, fill...)
	run = startRun(t, ns, "shm-off", v1.PipelineSpec{Nodes: []v1.Node{without}}, "", &zero)
	requirePhase(t, v1.RunFailed, waitFinished(t, run, 3*time.Minute))
}
