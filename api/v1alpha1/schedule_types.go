package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ScheduleOverlap says what a fire does while a Run of the same Schedule
// has not ended.
// +kubebuilder:validation:Enum=Skip;Allow
type ScheduleOverlap string

const (
	// OverlapSkip skips the fire and records it (SkipPreviousRunning).
	OverlapSkip ScheduleOverlap = "Skip"
	// OverlapAllow starts the Run anyway.
	OverlapAllow ScheduleOverlap = "Allow"
)

// ScheduleSpec is when a Schedule starts a Run of its pipeline and what the
// Run gets. Every field can be changed at any time; a change of cron or
// timeZone, or a resume from suspend, never fires for a time before it.
// +kubebuilder:validation:XValidation:rule="size(self.pipelineRef.name) > 0",message="pipelineRef.name is required"
type ScheduleSpec struct {
	// PipelineRef names the pipeline every fire starts a Run of.
	PipelineRef corev1.LocalObjectReference `json:"pipelineRef"`

	// Cron is a standard five-field cron expression (minute hour
	// day-of-month month day-of-week), read in TimeZone. No seconds, no
	// @ macros; the operator refuses what it cannot parse (Ready false).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Cron string `json:"cron"`

	// TimeZone is the IANA name the cron is read in. Default UTC; the
	// operator embeds the time zone database.
	// +kubebuilder:default="UTC"
	// +kubebuilder:validation:MaxLength=64
	// +optional
	TimeZone string `json:"timeZone,omitempty"`

	// Params are passed to every Run, validated against the pipeline's
	// schema when the Run starts.
	// +kubebuilder:validation:Type=object
	// +optional
	Params *apiextensionsv1.JSON `json:"params,omitempty"`

	// FireParams are params whose value comes from the fire: a param's
	// name to what it is given, the fire time (time), its date (date) or
	// the date of the day before (previousDate). They are added to Params
	// for each Run, and win over a param of the same name there. The time
	// is the fire time the cron names, not when the Run was made.
	// +kubebuilder:validation:MaxProperties=16
	// +optional
	FireParams map[string]ScheduleFireValue `json:"fireParams,omitempty"`

	// Suspend, when true, stops every fire. Default false. Lifting it
	// never fires for a time before the resume.
	// +kubebuilder:default=false
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// Overlap says what a fire does while a Run of this Schedule has not
	// ended: Skip (the default) or Allow.
	// +kubebuilder:default=Skip
	// +optional
	Overlap ScheduleOverlap `json:"overlap,omitempty"`

	// StartingDeadline is how late a fire may still start a Run; a later
	// one is skipped (SkipMissedDeadline). Only the latest missed fire is
	// considered: no catch-up. Default 10m, 1m to 24h. A Go duration
	// (DurationPattern).
	// +kubebuilder:default="10m"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('24h')",message="must be between 1m and 24h"
	// +optional
	StartingDeadline *metav1.Duration `json:"startingDeadline,omitempty"`

	// MaxRestarts is copied to every Run: the restarts allowed per node
	// inside one run. Unset leaves the Run's own default; at most 1000
	// (MaxRestartsLimit).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	// +optional
	MaxRestarts *int32 `json:"maxRestarts,omitempty"`
}

// ScheduleFireValue is what a param of FireParams is given.
// +kubebuilder:validation:Enum=time;date;previousDate
type ScheduleFireValue string

const (
	// FireTime is the fire time in RFC 3339, UTC: 2026-12-27T02:00:00Z.
	FireTime ScheduleFireValue = "time"
	// FireDate is the fire time's date in the Schedule's time zone:
	// 2026-12-27.
	FireDate ScheduleFireValue = "date"
	// FirePreviousDate is the date of the day before FireDate.
	FirePreviousDate ScheduleFireValue = "previousDate"
)

// ScheduleRun is the last Run a Schedule started.
type ScheduleRun struct {
	// Name is the Run's name: the Schedule's name and the fire time.
	Name string `json:"name"`
	// Phase is copied from the Run's status; empty until the Run
	// controller sets one.
	// +optional
	Phase RunPhase `json:"phase,omitempty"`
}

// The reasons of ScheduleSkip.
const (
	// SkipMissedDeadline: the fire was found later than startingDeadline.
	SkipMissedDeadline = "MissedDeadline"
	// SkipPreviousRunning: overlap Skip and a Run of the Schedule had not
	// ended.
	SkipPreviousRunning = "PreviousRunning"
)

// ScheduleSkip is the last fire a Schedule skipped.
type ScheduleSkip struct {
	// Time is the fire time skipped.
	Time metav1.Time `json:"time"`
	// Reason is SkipMissedDeadline or SkipPreviousRunning.
	Reason string `json:"reason"`
	// +optional
	Message string `json:"message,omitempty"`
}

// ScheduleAnchor is how the operator remembers the base fires count from:
// the time of the Schedule's creation, of the last change of cron or
// timeZone, or of the last resume, with the values seen then.
type ScheduleAnchor struct {
	// Time is when the base last moved: creation, change or resume.
	Time metav1.Time `json:"time"`
	// Cron is the cron the operator saw at Time.
	Cron string `json:"cron"`
	// TimeZone is the time zone (defaulted) the operator saw at Time.
	TimeZone string `json:"timeZone"`
	// +optional
	Suspended bool `json:"suspended,omitempty"`
}

// ScheduleStatus is written only by the operator. ConditionReady is false,
// with a message, while the Schedule cannot fire: the namespace is not
// enrolled, the cron or time zone is invalid, the pipeline is missing, or
// the Run name of a fire is taken.
type ScheduleStatus struct {
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// LastScheduleTime is the last fire time acted on, fired or skipped.
	// +optional
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"`

	// NextScheduleTime is the next fire time; absent while suspended or
	// not Ready.
	// +optional
	NextScheduleTime *metav1.Time `json:"nextScheduleTime,omitempty"`

	// +optional
	LastRun *ScheduleRun `json:"lastRun,omitempty"`

	// +optional
	LastSkipped *ScheduleSkip `json:"lastSkipped,omitempty"`

	// +optional
	Anchor *ScheduleAnchor `json:"anchor,omitempty"`
}

// Schedule starts a Run of its pipeline at each fire time of its cron,
// never twice for one fire time and never in a burst after downtime. Its
// Runs have no owner reference to it. Its name is a DNS label of at most
// 63 characters.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=sched
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:printcolumn:name="Pipeline",type=string,JSONPath=`.spec.pipelineRef.name`
// +kubebuilder:printcolumn:name="Cron",type=string,JSONPath=`.spec.cron`
// +kubebuilder:printcolumn:name="TimeZone",type=string,JSONPath=`.spec.timeZone`
// +kubebuilder:printcolumn:name="Suspend",type=boolean,JSONPath=`.spec.suspend`
// +kubebuilder:printcolumn:name="Last",type=date,JSONPath=`.status.lastScheduleTime`
// +kubebuilder:printcolumn:name="Next",type=date,JSONPath=`.status.nextScheduleTime`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Schedule struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec ScheduleSpec `json:"spec"`
	// +optional
	Status ScheduleStatus `json:"status,omitempty"`
}

// ScheduleList is a list of Schedules.
// +kubebuilder:object:root=true
type ScheduleList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Schedule `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Schedule{}, &ScheduleList{})
}
