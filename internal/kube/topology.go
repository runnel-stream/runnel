package kube

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/stream"
)

// RunUIDIndex is the field index on Runs whose value is the Run's UID.
const RunUIDIndex = "metadata.uid"

// cacheWait is how long Get waits for a run to appear, resolved, in the
// cache; cachePoll is how often it looks.
const (
	cacheWait = 5 * time.Second
	cachePoll = 100 * time.Millisecond
)

// crdMaxRestarts is the CRD's default of Run.spec.maxRestarts, for a Run
// that lacks it (an API server with an old CRD).
const crdMaxRestarts = 3

// IndexRunUID registers RunUIDIndex on Runs with idx.
func IndexRunUID(ctx context.Context, idx client.FieldIndexer) error {
	return idx.IndexField(ctx, &v1.Run{}, RunUIDIndex, func(o client.Object) []string {
		return []string{string(o.GetUID())}
	})
}

// NewTopology reads Run.status.resolved. r must have Runs indexed by RunUIDIndex.
func NewTopology(r client.Reader) coord.Topology { return runTopology{r: r} }

type runTopology struct{ r client.Reader }

// Get finds the run by UID in namespace. A run that is missing or not yet
// resolved is waited for up to cacheWait, or until ctx ends; then the error
// wraps coord.ErrUnavailable.
func (t runTopology) Get(ctx context.Context, namespace, runUID string) (coord.RunTopology, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheWait)
	defer cancel()
	tick := time.NewTicker(cachePoll)
	defer tick.Stop()
	for {
		run, err := t.find(ctx, namespace, runUID)
		switch {
		case err != nil:
			return coord.RunTopology{}, err
		case run != nil && len(run.Status.Resolved) > 0:
			return topologyOf(run)
		}
		select {
		case <-ctx.Done():
			state := "not found"
			if run != nil {
				state = "not resolved yet"
			}
			return coord.RunTopology{}, fmt.Errorf("kube: run %s/%s %s: %w", namespace, runUID, state, coord.ErrUnavailable)
		case <-tick.C:
		}
	}
}

// find returns the run with runUID in namespace, or nil.
func (t runTopology) find(ctx context.Context, namespace, runUID string) (*v1.Run, error) {
	var runs v1.RunList
	if err := t.r.List(ctx, &runs, client.InNamespace(namespace), client.MatchingFields{RunUIDIndex: runUID}); err != nil {
		return nil, fmt.Errorf("kube: list runs in %s: %v: %w", namespace, err, coord.ErrUnavailable)
	}
	for i := range runs.Items {
		if r := &runs.Items[i]; r.Namespace == namespace && string(r.UID) == runUID {
			return r, nil
		}
	}
	return nil, nil
}

// runByName returns the run name in namespace from r, or nil when there is
// none. A failed read wraps coord.ErrUnavailable.
func runByName(ctx context.Context, r client.Reader, namespace, name string) (*v1.Run, error) {
	var run v1.Run
	if err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("kube: get run %s/%s: %v: %w", namespace, name, err, coord.ErrUnavailable)
	}
	return &run, nil
}

// topologyOf maps a resolved run to its topology. A topology that is not a
// valid DAG description is a plain error naming the run. A parallel node's
// MaxFailures is spec.maxRestarts + 1: a batch fails exactly that often
// before the run fails.
func topologyOf(run *v1.Run) (coord.RunTopology, error) {
	fail := func(format string, args ...any) (coord.RunTopology, error) {
		return coord.RunTopology{}, fmt.Errorf("kube: run %s/%s (%s): %s", run.Namespace, run.Name, run.UID, fmt.Sprintf(format, args...))
	}
	ports := map[string]map[string]bool{}
	for _, n := range run.Status.Resolved {
		if n.ID == "" {
			return fail("node without an id")
		}
		if ports[n.ID] != nil {
			return fail("node %q appears twice", n.ID)
		}
		ports[n.ID] = map[string]bool{}
		for _, p := range n.Outputs {
			if !pipeline.ValidPortName(p.Name) {
				return fail("node %q: output port %q is not a valid port name (%s)", n.ID, p.Name, pipeline.PortNamePattern)
			}
			ports[n.ID][p.Name] = true
		}
	}

	rt := coord.RunTopology{Namespace: run.Namespace, RunUID: string(run.UID), Run: run.Name,
		Pipeline: run.Spec.PipelineRef.Name, Ended: run.Status.Phase.Terminal()}
	if ps := run.Status.PipelineSpec; ps != nil && ps.Retention != nil && ps.Retention.TrimConsumed {
		// recordBytes counts only when trimming: 256Mi when unset.
		rt.TrimConsumed, rt.RecordBytes = true, v1.DefaultRecordBytes
		if q := ps.Retention.RecordBytes; q != nil {
			// Resolve refuses a negative or fractional value; an object
			// stored before that check keeps nothing rather than fail.
			b, ok := q.AsInt64()
			rt.RecordBytes = 0
			if ok && b > 0 {
				rt.RecordBytes = uint64(b)
			}
		}
	}
	maxRestarts := crdMaxRestarts
	if m := run.Spec.MaxRestarts; m != nil {
		maxRestarts = max(v1.CappedMaxRestarts(*m), 0) // the CRD's minimum is 0; an old object may lie above its maximum
	}
	for _, n := range run.Status.Resolved {
		var spec coord.NodeSpec
		if p := n.Parallel; p != nil {
			// A parallel node has no mode of its own.
			if n.Mode != "" {
				return fail("node %q: a parallel node has no mode, got %q", n.ID, n.Mode)
			}
			ps, err := parallelSpec(p)
			if err != nil {
				return fail("node %q: %v", n.ID, err)
			}
			ps.MaxFailures = maxRestarts + 1
			spec = coord.NodeSpec{ID: n.ID, Parallel: ps}
		} else {
			mode, ok := modeOf(n.Mode)
			if !ok {
				return fail("node %q: unknown mode %q", n.ID, n.Mode)
			}
			spec = coord.NodeSpec{ID: n.ID, Mode: mode}
		}
		for _, p := range n.Outputs {
			spec.Outputs = append(spec.Outputs, p.Name)
		}
		if in := n.Input; in != nil {
			if !ports[in.Node][in.Port] {
				return fail("node %q reads %s.%s, which does not exist", n.ID, in.Node, in.Port)
			}
			spec.Input = &coord.EdgeRef{Node: in.Node, Port: in.Port}
			if in.LagLimit != nil {
				if *in.LagLimit < 0 {
					return fail("node %q: negative lag limit %d", n.ID, *in.LagLimit)
				}
				lag := uint64(*in.LagLimit)
				spec.Input.LagLimit = &lag
			}
		}
		rt.Nodes = append(rt.Nodes, spec)
	}
	return rt, nil
}

// parallelSpec maps a resolved parallel block, refusing settings outside the
// bounds the resolver enforces: status.resolved may have been written by
// anyone allowed to write runs/status.
func parallelSpec(p *v1.ResolvedParallel) (*coord.ParallelSpec, error) {
	if p.MaxReplicas < names.ParallelMinReplicas || p.MaxReplicas > names.ParallelMaxReplicas {
		return nil, fmt.Errorf("parallel maxReplicas %d is outside %d..%d", p.MaxReplicas, names.ParallelMinReplicas, names.ParallelMaxReplicas)
	}
	if p.BatchBytes < names.ParallelMinBatchBytes || p.BatchBytes > names.ParallelMaxBatchBytes {
		return nil, fmt.Errorf("parallel batchBytes %d is outside %d..%d", p.BatchBytes, names.ParallelMinBatchBytes, names.ParallelMaxBatchBytes)
	}
	switch p.Process {
	case v1.ProcessBatch, v1.ProcessWorker:
	default:
		return nil, fmt.Errorf("parallel process %q is not one of %s, %s", p.Process, v1.ProcessBatch, v1.ProcessWorker)
	}
	if p.BatchTimeoutSeconds < 0 || p.BatchTimeoutSeconds > names.ParallelMaxBatchTimeoutSeconds {
		return nil, fmt.Errorf("parallel batchTimeoutSeconds %d is outside 0..%d", p.BatchTimeoutSeconds, names.ParallelMaxBatchTimeoutSeconds)
	}
	return &coord.ParallelSpec{
		MaxReplicas:  int(p.MaxReplicas),
		BatchBytes:   uint64(p.BatchBytes),
		Process:      string(p.Process),
		BatchTimeout: time.Duration(p.BatchTimeoutSeconds) * time.Second,
	}, nil
}

func modeOf(m v1.RecoveryMode) (stream.Mode, bool) {
	switch m {
	case v1.RecoveryReplay:
		return stream.ModeReplay, true
	case v1.RecoveryCheckpoint:
		return stream.ModeCheckpoint, true
	case v1.RecoveryAtomic:
		return stream.ModeAtomic, true
	}
	return "", false
}

// NewRunCache returns the coordinator's cache of Runs, indexed by
// RunUIDIndex and trimmed by TrimRun, and of Queues (NewQueueLookup,
// NewSweepQueues). Start it before use.
//
// Its WaitForCacheSync waits for the Runs alone, as it did before Queues
// were cached: the run paths, the retention sweeps and readiness never
// wait on Queues. QueuesSynced tells, apart, whether the Queues have
// synced; a Queue informer that cannot list (a ClusterRole without
// queues, after an upgrade that forgot the manifest) keeps retrying in the
// background and only keeps the queue API unavailable. It blocks neither
// Start nor shutdown.
func NewRunCache(ctx context.Context, cfg *rest.Config, scheme *runtime.Scheme) (*RunCache, error) {
	ca, err := cache.New(cfg, cache.Options{Scheme: scheme, DefaultTransform: TrimRun})
	if err != nil {
		return nil, err
	}
	// Registering the index and the Queue informer before Start makes
	// Runs and Queues the only types cached.
	if err := IndexRunUID(ctx, ca); err != nil {
		return nil, err
	}
	runs, err := ca.GetInformer(ctx, &v1.Run{})
	if err != nil {
		return nil, err
	}
	queues, err := ca.GetInformer(ctx, &v1.Queue{})
	if err != nil {
		return nil, err
	}
	return &RunCache{Cache: ca, runs: runs, queues: queues}, nil
}

// RunCache is the cache of NewRunCache.
type RunCache struct {
	cache.Cache
	runs, queues cache.Informer
}

// WaitForCacheSync waits until the Runs have synced or ctx ends, and
// reports whether they have. It does not wait for the Queues.
func (c *RunCache) WaitForCacheSync(ctx context.Context) bool {
	return toolscache.WaitForCacheSync(ctx.Done(), c.runs.HasSynced)
}

// QueuesSynced reports whether the Queues have synced: the synced of
// NewQueueLookup and NewSweepQueues.
func (c *RunCache) QueuesSynced() bool { return c.queues.HasSynced() }

// TrimRun is the Run cache's transform: it keeps only what the topology
// and retention need (name, namespace, UID, resourceVersion,
// spec.pipelineRef, which labels the run's metrics, spec.maxRestarts,
// which bounds a parallel node's batch failures, status.resolved,
// status.phase, which tells an ended run, status.retention, and the
// retention block of status.pipelineSpec), so the cache of every
// namespace's Runs holds no frozen pipeline specs or parameters. Anything
// that is not a Run is returned as it is.
func TrimRun(obj any) (any, error) {
	run, ok := obj.(*v1.Run)
	if !ok {
		return obj, nil
	}
	out := &v1.Run{
		TypeMeta: run.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{Name: run.Name, Namespace: run.Namespace, UID: run.UID,
			ResourceVersion: run.ResourceVersion},
		Spec: v1.RunSpec{PipelineRef: run.Spec.PipelineRef, MaxRestarts: run.Spec.MaxRestarts},
		Status: v1.RunStatus{Resolved: run.Status.Resolved, Phase: run.Status.Phase,
			Retention: run.Status.Retention},
	}
	if ps := run.Status.PipelineSpec; ps != nil && ps.Retention != nil {
		out.Status.PipelineSpec = &v1.PipelineSpec{Retention: ps.Retention}
	}
	return out, nil
}
