package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/internal/names"
)

// MaxRestartsLimit is the largest RunSpec.MaxRestarts (the CRD's maximum).
// It also bounds how many failure records one batch of a parallel node
// collects (maxRestarts + 1).
const MaxRestartsLimit = 1000

// CappedMaxRestarts is m capped to MaxRestartsLimit.
func CappedMaxRestarts(m int32) int { return int(min(m, MaxRestartsLimit)) }

// RunSpec is one execution of a pipeline. Everything but cancel is fixed at
// creation; cancel can only change from false to true.
//
// +kubebuilder:validation:XValidation:rule="self.pipelineRef == oldSelf.pipelineRef",message="pipelineRef is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.params) == has(oldSelf.params) && (!has(self.params) || self.params == oldSelf.params)",message="params is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.parentRun) == has(oldSelf.parentRun) && (!has(self.parentRun) || self.parentRun == oldSelf.parentRun)",message="parentRun is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.maxRestarts) == has(oldSelf.maxRestarts) && (!has(self.maxRestarts) || self.maxRestarts == oldSelf.maxRestarts)",message="maxRestarts is immutable"
// +kubebuilder:validation:XValidation:rule="!(has(oldSelf.cancel) && oldSelf.cancel) || (has(self.cancel) && self.cancel)",message="cancel cannot be undone"
type RunSpec struct {
	PipelineRef corev1.LocalObjectReference `json:"pipelineRef"`

	// Params are the run parameters, validated against the pipeline's schema.
	// +kubebuilder:validation:Type=object
	// +optional
	Params *apiextensionsv1.JSON `json:"params,omitempty"`

	// ParentRun names the run that started this one, for lineage.
	// +kubebuilder:validation:MinLength=1
	// +optional
	ParentRun string `json:"parentRun,omitempty"`

	// MaxRestarts is the number of counted restarts allowed per node, at
	// most 1000 (MaxRestartsLimit). A Run stored before that maximum existed
	// with a higher value behaves as 1000.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	// +optional
	MaxRestarts *int32 `json:"maxRestarts,omitempty"`

	// Cancel stops the run's pods.
	// +optional
	Cancel bool `json:"cancel,omitempty"`
}

// RunPhase is the phase of a run.
// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed;Cancelled
type RunPhase string

const (
	RunPending   RunPhase = "Pending"
	RunRunning   RunPhase = "Running"
	RunSucceeded RunPhase = names.PhaseSucceeded
	RunFailed    RunPhase = names.PhaseFailed
	RunCancelled RunPhase = names.PhaseCancelled
)

// NodePhase is the phase of one node of a run.
// +kubebuilder:validation:Enum=Pending;Running;Backoff;Succeeded;Failed
type NodePhase string

const (
	NodePending   NodePhase = "Pending"
	NodeRunning   NodePhase = "Running"
	NodeBackoff   NodePhase = "Backoff"
	NodeSucceeded NodePhase = "Succeeded"
	NodeFailed    NodePhase = "Failed"
)

// RunStatus is written only by the operator. It holds everything the
// operator needs to continue after a restart.
type RunStatus struct {
	// +optional
	Phase RunPhase `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`

	// FailedAtStart marks a Failed run that failed before any pod was
	// created: the pipeline is missing or invalid, the params do not
	// validate, a node's config does not validate against its image, or an
	// image cannot be resolved for good. Repeating such a run cannot help;
	// a queue sets its item aside at once.
	// +optional
	FailedAtStart bool `json:"failedAtStart,omitempty"`

	// PipelineSpec is the pipeline spec frozen at start.
	// +optional
	PipelineSpec *PipelineSpec `json:"pipelineSpec,omitempty"`

	// PipelineGeneration is the metadata.generation of the Pipeline whose
	// spec was frozen at start.
	// +optional
	PipelineGeneration int64 `json:"pipelineGeneration,omitempty"`

	// Params are the effective parameters frozen at start.
	// +optional
	Params *apiextensionsv1.JSON `json:"params,omitempty"`

	// Resolved is the topology the coordinator serves, frozen at start.
	// +optional
	Resolved []ResolvedNode `json:"resolved,omitempty"`

	// +listType=map
	// +listMapKey=id
	// +optional
	Nodes []NodeStatus `json:"nodes,omitempty"`

	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
	// +optional
	ProgressTime *metav1.Time `json:"progressTime,omitempty"`

	// CoordinatorReleased is set once the coordinator has dropped the run.
	// +optional
	CoordinatorReleased bool `json:"coordinatorReleased,omitempty"`

	// Retention is when the run's data is due for deletion (no
	// deleteAfter: kept). The operator writes it before its first release
	// call, so it can be present while CoordinatorReleased is still false.
	// +optional
	Retention *RetentionStatus `json:"retention,omitempty"`

	// History is what the operator has sent to the run history.
	// +optional
	History *HistoryStatus `json:"history,omitempty"`

	// Notifications are the Notifiers that serve this ended Run, one entry
	// each, written by the operator's delivery controller: what was sent
	// and what is still to try. At most 32; further matching Notifiers are
	// not served.
	// +listType=map
	// +listMapKey=notifier
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Notifications []RunNotification `json:"notifications,omitempty"`
}

// HistoryStatus records the run records the coordinator acknowledged.
type HistoryStatus struct {
	// FinalRecorded is set once the final run record (final: true) is
	// acknowledged.
	// +optional
	FinalRecorded bool `json:"finalRecorded,omitempty"`
	// LastRecorded is when the newest acknowledged run record was made.
	// +optional
	LastRecorded *metav1.Time `json:"lastRecorded,omitempty"`
}

// RetentionStatus records when a finished run's data is due.
type RetentionStatus struct {
	// DeleteAfter is max(completionTime, the operator's first release
	// attempt) + spec.retention.afterEnd of the frozen pipeline spec,
	// rounded up to the second. Absent when the frozen spec sets no
	// afterEnd: the run's data is kept. The operator writes it before its
	// first release call and sends it with every release; a value already
	// present (written by an earlier attempt, or by a person to postpone
	// the deletion) is kept. The run's objects are deleted by the first
	// sweep after it.
	// +optional
	DeleteAfter *metav1.Time `json:"deleteAfter,omitempty"`
}

// Terminal reports whether p is a phase a run never leaves.
func (p RunPhase) Terminal() bool {
	switch p {
	case RunSucceeded, RunFailed, RunCancelled:
		return true
	}
	return false
}

// ResolvedNode is a node as the coordinator sees it.
type ResolvedNode struct {
	ID string `json:"id"`
	// Image is pinned to a digest when it was looked up.
	Image string `json:"image"`
	// Rill is the node's <name>@<version> when it names a rill, frozen
	// alongside the pinned image.
	// +optional
	Rill string `json:"rill,omitempty"`
	// PullSecret is the operator's copy of the rill registry's pull
	// secret in the run's namespace (runnel-pull-<registry>), frozen with
	// the image; its pods list it in imagePullSecrets. Empty for an image
	// node and for a rill from a public registry.
	// +optional
	PullSecret string `json:"pullSecret,omitempty"`
	// Argv is the program's argv, without the shim prefix, before parameter
	// rendering.
	// +optional
	Argv []string `json:"argv,omitempty"`
	// ImageArgc is how many leading elements of Argv come from the image
	// (entrypoint and cmd, by the Kubernetes rule always a prefix). They are
	// passed to the process exactly as the image declares them. A run
	// resolved before this field existed has 0 and keeps the earlier
	// behaviour (every element rendered as author text) for its whole life.
	// +optional
	ImageArgc int32 `json:"imageArgc,omitempty"`
	// Mode is empty for a parallel node.
	// +optional
	Mode RecoveryMode `json:"mode,omitempty"`
	// +optional
	Outputs []ResolvedPort `json:"outputs,omitempty"`
	// +optional
	Input *ResolvedInput `json:"input,omitempty"`
	// Parallel is set for a parallel node, with every default applied.
	// +optional
	Parallel *ResolvedParallel `json:"parallel,omitempty"`
	// Placement is the node class the node's pods are placed by, unset
	// when neither the node nor its environment names one.
	// +optional
	Placement *NodeClassPlacement `json:"placement,omitempty"`
	// Credentials are the node's credential choices, one per kind it
	// needs, frozen at the Run's start; the broker mints only these.
	// +optional
	Credentials []ResolvedCredential `json:"credentials,omitempty"`
	// SensitiveConfig lists the locations in the node's config whose values
	// are sensitive by its config schema, as JSON pointers ("*" matches every
	// array element; "" is the whole config). Frozen at start.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=1024
	SensitiveConfig []string `json:"sensitiveConfig,omitempty"`
	// SharedMemory is whether the node's pods get a memory volume at
	// /dev/shm. Frozen at start.
	// +optional
	SharedMemory bool `json:"sharedMemory,omitempty"`
	// StartAfterInput is whether the node's program starts only when the
	// node's input has ended (Node.StartAfterInput). Frozen at start.
	// +optional
	StartAfterInput bool `json:"startAfterInput,omitempty"`
}

// ResolvedCredential is a node's frozen choice of credential for one kind,
// with what its need asks of it.
type ResolvedCredential struct {
	Kind string `json:"kind"`
	// Credential names the Credential.
	Credential string `json:"credential"`
	// +optional
	Scopes []string `json:"scopes,omitempty"`
	// +optional
	Permissions *AWSPermissions `json:"permissions,omitempty"`
	// +optional
	Optional bool `json:"optional,omitempty"`
}

// ResolvedParallel is the parallel block of a resolved node, sizes in
// bytes.
type ResolvedParallel struct {
	MaxReplicas    int32       `json:"maxReplicas"`
	BatchBytes     int64       `json:"batchBytes"`
	ScaleAtBacklog int64       `json:"scaleAtBacklog"`
	Process        ProcessMode `json:"process"`
	// BatchTimeoutSeconds is 0 when batches have no time limit.
	// +optional
	BatchTimeoutSeconds int64 `json:"batchTimeoutSeconds,omitempty"`
	DrainSeconds        int32 `json:"drainSeconds"`
	// AnnouncesReady: the worker announces ready (Parallel.AnnouncesReady).
	// +optional
	AnnouncesReady bool `json:"announcesReady,omitempty"`
}

// ResolvedPort is an output port of a resolved node.
type ResolvedPort struct {
	Name string `json:"name"`
	// +optional
	MediaType string `json:"mediaType,omitempty"`
}

// ResolvedInput is the upstream port a resolved node reads.
type ResolvedInput struct {
	Node string `json:"node"`
	Port string `json:"port"`
	// +optional
	LagLimit *int64 `json:"lagLimit,omitempty"`
}

// NodeStatus is the state of one node of a run.
type NodeStatus struct {
	ID string `json:"id"`
	// +optional
	Phase NodePhase `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`

	// StartTime is when the node's first attempt started (for a parallel
	// node, its first replica): set once, kept across restarts.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// CompletionTime is when the node succeeded or failed, or, for a node
	// that started and had not ended, when the run ended.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// Attempt is the newest attempt a pod was created for.
	// +optional
	Attempt int32 `json:"attempt,omitempty"`

	// ConsecutiveFailures, FailureProgress and UncountedStreak hold the
	// restart tracker's state.
	// +optional
	ConsecutiveFailures int32 `json:"consecutiveFailures,omitempty"`
	// FailureProgress is the highest progress seen at any counted failure
	// of the node: the high-water mark a later failure must exceed to count
	// as progress. Progress is the sum of released output bytes, or the
	// input position for a sink (a node no other node reads from).
	// +optional
	FailureProgress int64 `json:"failureProgress,omitempty"`
	// +optional
	UncountedStreak int32 `json:"uncountedStreak,omitempty"`

	// +optional
	NextAttemptTime *metav1.Time `json:"nextAttemptTime,omitempty"`
	// +optional
	LastFailure *NodeFailure `json:"lastFailure,omitempty"`

	// +optional
	Ports []PortStatus `json:"ports,omitempty"`
	// +optional
	InputBytes *int64 `json:"inputBytes,omitempty"`
	// +optional
	LagBytes *int64 `json:"lagBytes,omitempty"`
	// +optional
	LastCheckpoint *metav1.Time `json:"lastCheckpoint,omitempty"`

	// The fields below are set for a parallel node only.

	// Replicas is the number of replicas the node should run.
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	// ScaleDownAfter is the earliest time the replica count may drop to a
	// lower desired number (operator flag --scale-down-delay).
	// +optional
	ScaleDownAfter *metav1.Time `json:"scaleDownAfter,omitempty"`
	// BacklogBytes is the released input that no committed batch covers.
	// +optional
	BacklogBytes *int64 `json:"backlogBytes,omitempty"`
	// +optional
	Batches *BatchCounts `json:"batches,omitempty"`
	// FailedBatch is, while the node runs, its uncommitted batch with the
	// most failures, if any batch has failed; once the node failed on a
	// batch, that batch, with the count the node's message states.
	// +optional
	FailedBatch *FailedBatch `json:"failedBatch,omitempty"`
	// Slots is the state of each replica, by slot number.
	// +listType=map
	// +listMapKey=slot
	// +optional
	Slots []SlotStatus `json:"slots,omitempty"`

	// The field below is set for a node that is not parallel only; a
	// parallel node's slots have their own.

	// PullFailingSince is when the newest attempt's image was first seen
	// failing to pull, unset while it is not; kept as it was when the node
	// ended. The operator's pull deadline counts from it.
	// +optional
	PullFailingSince *metav1.Time `json:"pullFailingSince,omitempty"`
}

// BatchCounts counts the batches of a parallel node.
type BatchCounts struct {
	Committed int64 `json:"committed"`
	Running   int64 `json:"running"`
	// OldestRunningSeconds is the age of the oldest running batch.
	// +optional
	OldestRunningSeconds int64 `json:"oldestRunningSeconds,omitempty"`
}

// FailedBatch is a batch of a parallel node that has failed: the worst one
// while the node runs, the one the node failed on afterwards.
type FailedBatch struct {
	// InputOffset is where the batch starts in the node's input.
	InputOffset int64 `json:"inputOffset"`
	Failures    int32 `json:"failures"`
	// +optional
	Message string `json:"message,omitempty"`
}

// SlotStatus is the state of one replica slot of a parallel node. Attempts
// are numbered per slot.
type SlotStatus struct {
	Slot int32 `json:"slot"`
	// +optional
	Attempt int32 `json:"attempt,omitempty"`
	// +optional
	Phase NodePhase `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// +optional
	NextAttemptTime *metav1.Time `json:"nextAttemptTime,omitempty"`
	// +optional
	LastFailure *NodeFailure `json:"lastFailure,omitempty"`
	// ConsecutiveEndings counts the slot's endings, counted or not, since
	// the node's committed batches last exceeded LastFailure.Progress. It
	// sets the slot's restart backoff; only counted endings feed the node's
	// failure counter.
	// +optional
	ConsecutiveEndings int32 `json:"consecutiveEndings,omitempty"`
	// Busy is whether the slot's replica held a batch at the coordinator's
	// last reading; false while the slot has no live pod. Written at the
	// progress interval.
	// +optional
	Busy bool `json:"busy,omitempty"`
	// PullFailingSince is when the newest attempt's image was first seen
	// failing to pull, unset while it is not; kept as it was when the node
	// ended. The operator's pull deadline counts from it.
	// +optional
	PullFailingSince *metav1.Time `json:"pullFailingSince,omitempty"`
}

// NodeFailure records how an attempt ended.
type NodeFailure struct {
	Attempt int32 `json:"attempt"`
	// +optional
	ExitCode int32 `json:"exitCode,omitempty"`
	// +optional
	Reason string `json:"reason,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// Counted is whether the failure counted against maxRestarts.
	// +optional
	Counted bool `json:"counted,omitempty"`
	// Progress is the highest progress seen at the node's failures up to
	// and including this one, counted or not: a high-water mark, never
	// lowered by an unknown or stale reading. The uncounted streak starts
	// again when a failure exceeds it.
	// +optional
	Progress int64       `json:"progress,omitempty"`
	Time     metav1.Time `json:"time"`
}

// PortStatus is the recorded length of an output port.
type PortStatus struct {
	Name string `json:"name"`
	// +optional
	Bytes int64 `json:"bytes,omitempty"`
	// +optional
	Sealed bool `json:"sealed,omitempty"`
	// Trimmed is the offset below which the stream was trimmed: its bytes
	// below were consumed by every consumer and deleted
	// (retention.trimConsumed). Zero or absent: untrimmed.
	// +optional
	Trimmed int64 `json:"trimmed,omitempty"`
}

// Run is one execution of a pipeline.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mrun
// +kubebuilder:printcolumn:name="Pipeline",type=string,JSONPath=`.spec.pipelineRef.name`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Run struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RunSpec   `json:"spec"`
	Status RunStatus `json:"status,omitempty"`
}

// RunList is a list of Runs.
// +kubebuilder:object:root=true
type RunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Run `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Run{}, &RunList{})
}
