package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// NotifierEvent is how a Run ended, as a Notifier reports it.
// +kubebuilder:validation:Enum=failed;succeeded
type NotifierEvent string

const (
	// NotifierEventFailed: the Run ended Failed, a failure at start
	// included. Cancelled is not a failure and is never reported.
	NotifierEventFailed NotifierEvent = "failed"
	// NotifierEventSucceeded: the Run ended Succeeded.
	NotifierEventSucceeded NotifierEvent = "succeeded"
)

// NotifierFormat is the body a Notifier posts.
// +kubebuilder:validation:Enum=slack;json
type NotifierFormat string

const (
	// NotifierFormatSlack posts {"text": ...}, one plain line, to a Slack
	// incoming webhook.
	NotifierFormatSlack NotifierFormat = "slack"
	// NotifierFormatJSON posts Runnel's own JSON body, signed when the
	// Secret holds a signing key.
	NotifierFormatJSON NotifierFormat = "json"
)

// NotifierSecretRef names the Secret, in the Notifier's namespace, that
// holds the webhook URL and, for json, the signing key. It must be a Secret
// set in the console. The URL is never written anywhere else: not in the
// Bundle, a status, an event or a log.
type NotifierSecretRef struct {
	// Name is the Secret's name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// URLKey is the key of the webhook URL in the Secret. Default url.
	// +kubebuilder:default="url"
	// +kubebuilder:validation:MaxLength=253
	// +optional
	URLKey string `json:"urlKey,omitempty"`

	// SigningKey is the key of the HMAC secret in the Secret; with it, a
	// json body is signed (X-Runnel-Signature). For format json only.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	SigningKey string `json:"signingKey,omitempty"`
}

// NotifierSpec is which ended Runs of its namespace a Notifier reports and
// where it posts them. Every field can be changed at any time.
// +kubebuilder:validation:XValidation:rule="!has(self.secretRef.signingKey) || self.format == 'json'",message="secretRef.signingKey is for format json only"
type NotifierSpec struct {
	// Events are the endings reported: failed, succeeded or both. Default
	// [failed].
	// +kubebuilder:default={"failed"}
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=2
	// +optional
	Events []NotifierEvent `json:"events,omitempty"`

	// Pipelines limits the Runs reported to those of these Pipelines.
	// Empty: every Pipeline of the environment.
	// +listType=set
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MaxLength=253
	// +optional
	Pipelines []string `json:"pipelines,omitempty"`

	// Format is the body posted: slack or json.
	Format NotifierFormat `json:"format"`

	// SecretRef names the Secret with the webhook URL.
	SecretRef NotifierSecretRef `json:"secretRef"`

	// Suspend, when true, reports nothing. Default false. Runs that ended
	// while suspended are never reported, not even after a resume.
	// +kubebuilder:default=false
	// +optional
	Suspend bool `json:"suspend,omitempty"`
}

// NotifierDelivery is the last final outcome of a Notifier's deliveries: a
// Run's (delivered, or given up on) or a test's.
type NotifierDelivery struct {
	// Time is when the outcome was known.
	Time metav1.Time `json:"time"`
	// Run is the Run reported; empty for a test.
	// +optional
	Run string `json:"run,omitempty"`
	// Event is failed, succeeded or test.
	Event string `json:"event"`
	// Delivered: the receiver answered 2xx.
	Delivered bool `json:"delivered"`
	// HTTPStatus is the receiver's answer, when there was one.
	// +optional
	HTTPStatus int32 `json:"httpStatus,omitempty"`
	// Message says why it was not delivered. It names the host at most:
	// it never holds the URL.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Message string `json:"message,omitempty"`
}

// NotifierTest is the outcome of the last test delivery the console asked
// for with the test-delivery annotation.
type NotifierTest struct {
	// Token is the annotation's value the test answered.
	// +kubebuilder:validation:MaxLength=64
	Token string `json:"token"`
	// Time is when the test try ended.
	Time metav1.Time `json:"time"`
	// Delivered: the receiver answered 2xx.
	Delivered bool `json:"delivered"`
	// +optional
	HTTPStatus int32 `json:"httpStatus,omitempty"`
	// Message says why it was not delivered; it never holds the URL.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Message string `json:"message,omitempty"`
}

// NotifierStatus is written only by the operator. ConditionReady is false,
// with a message that never holds the URL, while the Notifier cannot
// deliver: the namespace is not enrolled, the Secret or a key is missing,
// the Secret was not set in the console, or the URL is not acceptable.
type NotifierStatus struct {
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// +optional
	LastDelivery *NotifierDelivery `json:"lastDelivery,omitempty"`

	// +optional
	LastTest *NotifierTest `json:"lastTest,omitempty"`

	// Delivered counts the Runs reported, Failed those given up on. Test
	// deliveries count in neither.
	// +optional
	Delivered int64 `json:"delivered,omitempty"`
	// +optional
	Failed int64 `json:"failed,omitempty"`
}

// Notifier posts to a webhook when a Run of its namespace ends: a top-level
// Run, or a queue item's last attempt, that failed (or succeeded, when
// asked). It reports each Run at most once per Notifier, at least once, and
// never a Run that ended before it was made. Its name is a DNS label of at
// most 63 characters.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=notif
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:printcolumn:name="Format",type=string,JSONPath=`.spec.format`
// +kubebuilder:printcolumn:name="Events",type=string,JSONPath=`.spec.events`
// +kubebuilder:printcolumn:name="Suspend",type=boolean,JSONPath=`.spec.suspend`
// +kubebuilder:printcolumn:name="Delivered",type=integer,JSONPath=`.status.delivered`
// +kubebuilder:printcolumn:name="Failed",type=integer,JSONPath=`.status.failed`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Notifier struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec NotifierSpec `json:"spec"`
	// +optional
	Status NotifierStatus `json:"status,omitempty"`
}

// NotifierList is a list of Notifiers.
// +kubebuilder:object:root=true
type NotifierList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Notifier `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Notifier{}, &NotifierList{})
}

// NotificationState is where a Notifier's report of one Run stands.
// +kubebuilder:validation:Enum=Pending;Delivered;Failed;Skipped
type NotificationState string

const (
	// NotificationPending: not yet delivered nor given up on.
	NotificationPending NotificationState = "Pending"
	// NotificationDelivered: the receiver answered 2xx.
	NotificationDelivered NotificationState = "Delivered"
	// NotificationFailed: given up on, after the last try or at once.
	NotificationFailed NotificationState = "Failed"
	// NotificationSkipped: not sent, since the Notifier was suspended,
	// deleted or recreated.
	NotificationSkipped NotificationState = "Skipped"
)

// RunNotification is one Notifier's report of an ended Run. The entry is
// written, Pending, before the first try, so the Notifiers that serve a
// Run are fixed at the first pass and a restart never sends a served one
// again. Served means any state but Pending.
type RunNotification struct {
	// Notifier is the Notifier's name, in the Run's namespace.
	Notifier string `json:"notifier"`
	// NotifierUID is the Notifier's UID when the entry was written; a
	// Notifier recreated under the name does not send it.
	NotifierUID types.UID `json:"notifierUID"`
	// Event is failed or succeeded.
	Event string `json:"event"`
	// State is Pending until the entry is served.
	State NotificationState `json:"state"`
	// Tries made so far.
	// +optional
	Tries int32 `json:"tries,omitempty"`
	// NextTryTime is when a Pending entry is tried again.
	// +optional
	NextTryTime *metav1.Time `json:"nextTryTime,omitempty"`
	// HTTPStatus is the receiver's last answer, when there was one.
	// +optional
	HTTPStatus int32 `json:"httpStatus,omitempty"`
	// Message says why the last try failed or the entry was skipped. It
	// names the host at most: it never holds the URL.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Message string `json:"message,omitempty"`
}
