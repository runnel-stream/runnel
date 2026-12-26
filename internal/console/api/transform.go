package api

import (
	"reflect"

	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
)

// CacheTransforms are the cache transforms of the kinds only the event
// stream reads from the cache, keyed as cache.Options.ByObject: the cache
// holds every Run, Pipeline, Queue, Schedule and Notifier in the cluster, so each keeps only
// what view reads. A Run loses its managed fields, its parameters (spec
// and status), its notification entries and its frozen pipeline spec and
// topology; a Pipeline, a
// Queue, a Schedule and a Notifier lose their managed fields (view reads a Pipeline's nodes and
// edges).
func CacheTransforms() map[client.Object]toolscache.TransformFunc {
	return map[client.Object]toolscache.TransformFunc{
		&v1alpha1.Run{}:      TrimRun,
		&v1alpha1.Pipeline{}: trimManagedFields,
		&v1alpha1.Queue{}:    trimManagedFields,
		&v1alpha1.Schedule{}: trimManagedFields,
		&v1alpha1.Notifier{}: trimManagedFields,
	}
}

// AddCacheTransforms sets CacheTransforms on o, keeping what o already
// says of each kind.
func AddCacheTransforms(o *cache.Options) {
	if o.ByObject == nil {
		o.ByObject = map[client.Object]cache.ByObject{}
	}
	for obj, t := range CacheTransforms() {
		var by cache.ByObject
		for k, v := range o.ByObject {
			if reflect.TypeOf(k) == reflect.TypeOf(obj) {
				by = v
				delete(o.ByObject, k)
				break
			}
		}
		by.Transform = t
		o.ByObject[obj] = by
	}
}

// TrimRun drops from a Run what the console never reads from its cache:
// managed fields, spec.params, status.params, status.pipelineSpec,
// status.notifications (up to 32 delivery entries per Run), and of
// status.resolved all but each node's id, image and rill (the view shows
// the image a rill node resolved to). Before it drops them, it masks the
// Run's message, labels and node failures by its sensitive config values
// (history.MaskLive), which only the full Run can tell. Anything else is
// returned as it is.
func TrimRun(obj any) (any, error) {
	if r, ok := obj.(*v1alpha1.Run); ok {
		history.MaskLive(r)
		r.ManagedFields = nil
		r.Spec.Params = nil
		r.Status.Params = nil
		r.Status.PipelineSpec = nil
		r.Status.Notifications = nil
		var resolved []v1alpha1.ResolvedNode
		for _, n := range r.Status.Resolved {
			if n.Rill != "" {
				resolved = append(resolved, v1alpha1.ResolvedNode{ID: n.ID, Image: n.Image, Rill: n.Rill})
			}
		}
		r.Status.Resolved = resolved
	}
	return obj, nil
}

// trimManagedFields drops an object's managed fields.
func trimManagedFields(obj any) (any, error) {
	if o, ok := obj.(client.Object); ok {
		o.SetManagedFields(nil)
	}
	return obj, nil
}
