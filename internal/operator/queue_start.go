package operator

import (
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	"runnel.stream/runnel/api/v1alpha1"
)

// queueControllerName names the dispatcher's controller in logs and
// metrics.
const queueControllerName = "queue"

// newQueueStarter is the gatedStarter of the dispatcher (gated_start.go):
// its controller runs on the leader once Queues are servable, checked every
// r.StartCheck (zero: 10 s), so that an operator whose deploy/base lacks
// Queues still becomes ready and reconciles Runs.
func newQueueStarter(mgr ctrl.Manager, r *QueueReconciler, concurrency int) *gatedStarter {
	return &gatedStarter{
		mgr:   mgr,
		name:  queueControllerName,
		list:  func() client.ObjectList { return &v1alpha1.QueueList{} },
		obj:   &v1alpha1.Queue{},
		build: func(m ctrl.Manager) (controller.Controller, error) { return r.newController(m, concurrency) },
		every: r.StartCheck,
	}
}
