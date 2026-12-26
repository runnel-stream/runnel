package queue

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// The rules by which the stand-in ends a Run, read from its params' "rule".
const (
	ruleOK         = "ok"          // Succeeded
	ruleAlwaysFail = "always-fail" // Failed, msgNoFace
	ruleFailOnce   = "fail-once"   // Failed on try 1, then Succeeded
	ruleStartFail  = "start-fail"  // Failed at its start: no pod
	ruleSlow       = "slow"        // runs until cancelled or deleted
)

const (
	msgNoFace     = "no face found"
	msgBadParams  = "params do not validate: face is required"
	labelStandRun = "test.runnel.stream/run" // the name of the pod's Run
	// The work of a Run takes workMin..workMax.
	workMin = 5 * time.Millisecond
	workMax = 50 * time.Millisecond
	// A pod that outlives its Run (a cancelled, deleted or replaced Run)
	// is deleted lingerMin..lingerMax after the stand-in first sees that.
	lingerMin = 100 * time.Millisecond
	lingerMax = 300 * time.Millisecond
)

// standIn is the stand-in for the Run controller, a reconciler of Runs in
// a manager of its own (so it lives on across restarts of the dispatcher's
// manager; it is never restarted itself). For each Run of the namespace
// without a final phase and not being deleted it creates one pod, named
// from the Run's UID (so a second create of it is AlreadyExists: never two
// pods for one Run) and labelled as the real controller labels the pods
// of a queue's Run; after a random 5–50 ms it marks the pod Succeeded or
// Failed, writes the Run's phase as the rule of its params says, then
// deletes the pod. A cancelled Run is marked Cancelled first and its pod
// deleted only after a linger, and so is the pod of a deleted or replaced
// Run: those pods stay alive after their Run ended, as pods do on a real
// cluster, and only the dispatcher's overlap rule keeps the next attempt
// of their item from starting beside them. A Run failing at its start gets
// no pod. With SetLingerShare, some Runs that end by their rule also
// leave their pod alive, to be retired after a linger. The stand-in never
// touches a finalizer.
type standIn struct {
	client.Client // the manager's, cached
	api           client.Reader

	mu  sync.Mutex
	rng *rand.Rand
	// runs is what the stand-in did with each Run, by UID.
	runs map[types.UID]*simRun
	// linger holds, by pod UID, when a pod that outlives its Run goes.
	linger map[types.UID]time.Time
	// pods counts the pods created.
	pods int
	// lingerShare: one Run in lingerShare that ends by its rule leaves
	// its pod alive (0: none).
	lingerShare int
}

// SetLingerShare makes one Run in n that ends by its rule leave its pod
// alive after its final phase, until its linger has passed (0: none).
func (s *standIn) SetLingerShare(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lingerShare = n
}

// simRun is the stand-in's memory of one Run.
type simRun struct {
	started time.Time
	work    time.Duration
	// ended: the stand-in wrote the Run's final phase.
	ended bool
	// linger: its pod outlives its end (lingerShare).
	linger bool
}

func startStandIn(t *testing.T, ctx context.Context, ns string) *standIn {
	t.Helper()
	mgr := newManager(t, ns)
	s := &standIn{Client: mgr.GetClient(), api: mgr.GetAPIReader(), rng: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 7)),
		runs: map[types.UID]*simRun{}, linger: map[types.UID]time.Time{}}
	require.NoError(t, ctrl.NewControllerManagedBy(mgr).
		Named("standin").
		For(&v1alpha1.Run{}).
		Owns(&corev1.Pod{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: 32}).
		Complete(s))
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("stand-in manager: %v", err)
		}
	})
	return s
}

func (s *standIn) between(lo, hi time.Duration) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return lo + time.Duration(s.rng.Int64N(int64(hi-lo)))
}

func finalPhase(p v1alpha1.RunPhase) bool {
	return p == v1alpha1.RunSucceeded || p == v1alpha1.RunFailed || p == v1alpha1.RunCancelled
}

func podAlive(p *corev1.Pod) bool {
	return p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed
}

// runParams are the params of a Run as the stand-in reads them.
type runParams struct {
	Rule string `json:"rule"`
	// WorkMS, when positive, is how long the Run works in milliseconds,
	// instead of a random workMin..workMax.
	WorkMS int `json:"work"`
}

// paramsOf reads a Run's params; rule ok when it has none.
func paramsOf(run *v1alpha1.Run) runParams {
	var p runParams
	if run.Spec.Params != nil {
		_ = json.Unmarshal(run.Spec.Params.Raw, &p)
	}
	if p.Rule == "" {
		p.Rule = ruleOK
	}
	return p
}

// outcome is how a Run of rule on its try ends.
func outcome(rule string, try int) (phase v1alpha1.RunPhase, msg string, atStart bool) {
	switch rule {
	case ruleAlwaysFail:
		return v1alpha1.RunFailed, msgNoFace, false
	case ruleFailOnce:
		if try == 1 {
			return v1alpha1.RunFailed, msgNoFace, false
		}
	case ruleStartFail:
		return v1alpha1.RunFailed, msgBadParams, true
	}
	return v1alpha1.RunSucceeded, "", false
}

func soonest(a, b time.Duration) time.Duration {
	if a <= 0 || (b > 0 && b < a) {
		return b
	}
	return a
}

func after(d time.Duration) (ctrl.Result, error) {
	return ctrl.Result{RequeueAfter: d}, nil
}

func (s *standIn) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var run v1alpha1.Run
	err := s.Get(ctx, req.NamespacedName, &run)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	exists := err == nil
	working := exists && run.DeletionTimestamp == nil && !finalPhase(run.Status.Phase)

	// The pods of this Run name: the current Run's, and any of a Run of
	// this name that is gone, being deleted or ended (they linger).
	var pods corev1.PodList
	if err := s.List(ctx, &pods, client.InNamespace(req.Namespace), client.MatchingLabels{labelStandRun: req.Name}); err != nil {
		return ctrl.Result{}, err
	}
	var mine *corev1.Pod
	var wait time.Duration
	for i := range pods.Items {
		p := &pods.Items[i]
		if working && p.Labels[names.LabelRunUID] == string(run.UID) {
			mine = p
			continue
		}
		d, err := s.retire(ctx, p)
		if err != nil {
			return ctrl.Result{}, err
		}
		wait = soonest(wait, d)
	}
	if !working {
		return after(wait)
	}

	s.mu.Lock()
	sr := s.runs[run.UID]
	s.mu.Unlock()
	if sr != nil && sr.ended {
		// The cache has not caught up with the phase written.
		return after(soonest(wait, 50*time.Millisecond))
	}
	rp := paramsOf(&run)
	rule := rp.Rule
	if sr == nil {
		sr = &simRun{started: time.Now(), work: s.between(workMin, workMax)}
		if rp.WorkMS > 0 {
			sr.work = time.Duration(rp.WorkMS) * time.Millisecond
		}
		s.mu.Lock()
		sr.linger = s.lingerShare > 0 && s.rng.IntN(s.lingerShare) == 0
		s.mu.Unlock()
		if rule != ruleStartFail {
			p, err := s.createPod(ctx, &run, mine)
			if err != nil {
				return ctrl.Result{}, err
			}
			sr.started = p.CreationTimestamp.Time
			mine = p
		}
		s.mu.Lock()
		s.runs[run.UID] = sr
		s.mu.Unlock()
	} else if mine == nil && rule != ruleStartFail {
		// Created, but the cache has not seen it yet.
		var p corev1.Pod
		if err := s.api.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: "sim-" + string(run.UID)}, &p); err == nil {
			mine = &p
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}

	if run.Spec.Cancel {
		// Cancelled at once; the pod lingers and is retired later.
		if ok, err := s.end(ctx, &run, sr, v1alpha1.RunCancelled, "cancelled", false); !ok {
			return after(20 * time.Millisecond)
		} else if err != nil {
			return ctrl.Result{}, err
		}
		return after(lingerMin)
	}
	if rule == ruleSlow {
		return after(wait) // until a cancel or delete wakes it
	}
	if left := time.Until(sr.started.Add(sr.work)); left > 0 {
		return after(soonest(wait, left))
	}
	try, _ := strconv.Atoi(run.Annotations[names.AnnotationQueueTry])
	phase, msg, atStart := outcome(rule, try)
	if sr.linger {
		// The Run ends; its pod lives on until it is retired.
		mine = nil
	}
	if mine != nil {
		if err := s.finishPod(ctx, mine, phase); err != nil {
			if apierrors.IsConflict(err) {
				return after(20 * time.Millisecond)
			}
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	if ok, err := s.end(ctx, &run, sr, phase, msg, atStart); !ok {
		return after(20 * time.Millisecond)
	} else if err != nil {
		return ctrl.Result{}, err
	}
	if mine != nil {
		zero := int64(0)
		if err := s.Delete(ctx, mine, &client.DeleteOptions{GracePeriodSeconds: &zero}); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
	}
	if sr.linger {
		return after(lingerMin)
	}
	return after(wait)
}

// createPod creates the one pod of run, or adopts it: the pod's name comes
// from the Run's UID, so an existing one is found, never doubled.
func (s *standIn) createPod(ctx context.Context, run *v1alpha1.Run, cached *corev1.Pod) (*corev1.Pod, error) {
	if cached != nil {
		return cached, nil
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sim-" + string(run.UID),
			Namespace: run.Namespace,
			Labels: map[string]string{
				labelStandRun:        run.Name,
				names.LabelRunUID:    string(run.UID),
				names.LabelQueueUID:  run.Labels[names.LabelQueueUID],
				names.LabelQueueItem: run.Labels[names.LabelQueueItem],
			},
			Annotations: map[string]string{
				names.AnnotationQueueAttempt: run.Annotations[names.AnnotationQueueAttempt],
				names.AnnotationQueueLife:    run.Annotations[names.AnnotationQueueLife],
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(run, v1alpha1.GroupVersion.WithKind("Run"))},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "work", Image: "busybox:1.36"}}},
	}
	err := s.Create(ctx, pod)
	switch {
	case err == nil:
		s.mu.Lock()
		s.pods++
		s.mu.Unlock()
		return pod, nil
	case apierrors.IsAlreadyExists(err):
		var existing corev1.Pod
		if err := s.api.Get(ctx, client.ObjectKeyFromObject(pod), &existing); err != nil {
			return nil, err
		}
		return &existing, nil
	}
	return nil, err
}

// finishPod marks pod Succeeded (the Run succeeded) or Failed, as its
// containers would have ended, through the status subresource.
func (s *standIn) finishPod(ctx context.Context, pod *corev1.Pod, phase v1alpha1.RunPhase) error {
	var fresh corev1.Pod
	if err := s.api.Get(ctx, client.ObjectKeyFromObject(pod), &fresh); err != nil {
		return err
	}
	if !podAlive(&fresh) {
		return nil
	}
	fresh.Status.Phase = corev1.PodFailed
	if phase == v1alpha1.RunSucceeded {
		fresh.Status.Phase = corev1.PodSucceeded
	}
	return s.Status().Update(ctx, &fresh)
}

// end writes run's final phase; ok false: the write met a newer Run (the
// caller looks again shortly).
func (s *standIn) end(ctx context.Context, run *v1alpha1.Run, sr *simRun, phase v1alpha1.RunPhase, msg string, atStart bool) (bool, error) {
	now := metav1.Now()
	run.Status.Phase, run.Status.Message, run.Status.FailedAtStart, run.Status.CompletionTime = phase, msg, atStart, &now
	switch err := s.Status().Update(ctx, run); {
	case apierrors.IsConflict(err):
		return false, nil
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil:
		return true, err
	}
	s.mu.Lock()
	sr.ended = true
	s.mu.Unlock()
	return true, nil
}

// retire deletes a pod that outlives its Run: at once when it is no
// longer alive, else once its linger (chosen when first seen) has passed.
// It returns when to look again, zero when the pod is gone.
func (s *standIn) retire(ctx context.Context, p *corev1.Pod) (time.Duration, error) {
	if podAlive(p) {
		s.mu.Lock()
		at, ok := s.linger[p.UID]
		if !ok {
			at = time.Now().Add(lingerMin + time.Duration(s.rng.Int64N(int64(lingerMax-lingerMin))))
			s.linger[p.UID] = at
		}
		s.mu.Unlock()
		if left := time.Until(at); left > 0 {
			return left, nil
		}
	}
	zero := int64(0)
	uid := p.UID
	err := s.Delete(ctx, p, &client.DeleteOptions{GracePeriodSeconds: &zero, Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return 0, err
	}
	s.mu.Lock()
	delete(s.linger, p.UID)
	s.mu.Unlock()
	return 0, nil
}
