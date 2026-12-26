package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// QueueSpec is what a queue's items run and the limits they run under.
// Every field can be changed at any time; a change applies to attempts that
// start after it.
type QueueSpec struct {
	// PipelineRef names the pipeline every item starts a Run of. A queue
	// without one is valid: its items wait until one is set.
	// +optional
	PipelineRef *corev1.LocalObjectReference `json:"pipelineRef,omitempty"`

	// MaxConcurrent is how many runs are in progress at once; 0 pauses the
	// queue. Default 1, at most 1000.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	// +optional
	MaxConcurrent *int32 `json:"maxConcurrent,omitempty"`

	// MaxAttempts is how many runs an item gets before it is set aside.
	// Default 3, 1 to 100.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxAttempts *int32 `json:"maxAttempts,omitempty"`

	// RetryBackoff is the wait before attempt n+1; default 10s to 10m.
	// +kubebuilder:default={min:"10s",max:"10m"}
	// +optional
	RetryBackoff *RetryBackoff `json:"retryBackoff,omitempty"`

	// ItemTimeout cancels a run older than this; it counts as a failed
	// attempt. Default 0, no limit. A Go duration (DurationPattern).
	// +kubebuilder:default="0s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration that fits in 2562047h"
	// +optional
	ItemTimeout *metav1.Duration `json:"itemTimeout,omitempty"`

	// MaxRestarts is copied to every Run: the restarts allowed per node
	// inside one run. Default 3, at most 1000 (MaxRestartsLimit).
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	// +optional
	MaxRestarts *int32 `json:"maxRestarts,omitempty"`

	// KeepFinished is how long a done or failed item is remembered.
	// Default 720h. A Go duration (DurationPattern).
	// +kubebuilder:default="720h"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration that fits in 2562047h"
	// +optional
	KeepFinished *metav1.Duration `json:"keepFinished,omitempty"`

	// KeepRuns is how long the Run object of a finished attempt is kept.
	// Default 24h. A Go duration (DurationPattern).
	// +kubebuilder:default="24h"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration that fits in 2562047h"
	// +optional
	KeepRuns *metav1.Duration `json:"keepRuns,omitempty"`
}

// RetryBackoff is the wait before attempt n+1 of an item: Min doubled per
// failure, capped at Max.
// +kubebuilder:validation:XValidation:rule="duration(self.max) >= duration(self.min)",message="max must not be less than min"
type RetryBackoff struct {
	// Min is the wait after the first failure; default 10s. A Go duration
	// (DurationPattern).
	// +kubebuilder:default="10s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration that fits in 2562047h"
	// +optional
	Min *metav1.Duration `json:"min,omitempty"`

	// Max caps the wait; default 10m. A Go duration (DurationPattern).
	// +kubebuilder:default="10m"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration that fits in 2562047h"
	// +optional
	Max *metav1.Duration `json:"max,omitempty"`
}

// ConditionReady is the condition of a Queue that is false, with a
// message, while the queue cannot dispatch: the namespace is not enrolled,
// the pipeline is missing or invalid, or the coordinator cannot be reached.
const ConditionReady = "Ready"

// QueueStatus is written only by the operator, at a rationed interval.
type QueueStatus struct {
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Waiting counts items pushed that have no run yet.
	Waiting int64 `json:"waiting"`
	// Retrying counts items that failed at least once and wait for the
	// backoff.
	Retrying int64 `json:"retrying"`
	// Running counts items with a run in progress.
	Running int64 `json:"running"`
	// Done counts items one of whose runs succeeded.
	Done int64 `json:"done"`
	// Failed counts items set aside.
	Failed int64 `json:"failed"`
	// OldestWaitingSeconds is the age of the oldest waiting item.
	OldestWaitingSeconds int64 `json:"oldestWaitingSeconds"`
}

// Queue holds items, each of which becomes one Run of the queue's
// pipeline, retried up to MaxAttempts. Its name is a DNS label of at most
// 63 characters.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mq
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:printcolumn:name="Pipeline",type=string,JSONPath=`.spec.pipelineRef.name`
// +kubebuilder:printcolumn:name="Waiting",type=integer,JSONPath=`.status.waiting`
// +kubebuilder:printcolumn:name="Running",type=integer,JSONPath=`.status.running`
// +kubebuilder:printcolumn:name="Done",type=integer,JSONPath=`.status.done`
// +kubebuilder:printcolumn:name="Failed",type=integer,JSONPath=`.status.failed`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Queue struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:default={}
	// +optional
	Spec QueueSpec `json:"spec,omitempty"`
	// +optional
	Status QueueStatus `json:"status,omitempty"`
}

// QueueList is a list of Queues.
// +kubebuilder:object:root=true
type QueueList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Queue `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Queue{}, &QueueList{})
}
