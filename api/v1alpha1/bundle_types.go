package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// BundleSpec is the desired Pipelines, Queues and Schedules of one environment.
type BundleSpec struct {
	// Revision counts the writes of the spec; the applier reports the one
	// it applied in status.appliedRevision.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Revision int64 `json:"revision,omitempty"`

	// Objects are whole objects, each a Pipeline, a Queue or a Schedule of
	// runnel.stream/v1alpha1 in the Bundle's namespace. The API server
	// checks nothing inside them; the applier refuses, object by object,
	// what it may not apply and reports why in status.objects. Each item
	// is type object with x-kubernetes-preserve-unknown-fields (controller-gen
	// gives RawExtension that schema), so nothing inside is pruned.
	// +optional
	Objects []runtime.RawExtension `json:"objects,omitempty"`
}

// BundleObjectStatus is the outcome of one object of the spec.
type BundleObjectStatus struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	// Applied is true when the object was applied at AppliedRevision.
	Applied bool `json:"applied"`
	// Message says why the object was not applied.
	// +optional
	Message string `json:"message,omitempty"`
}

// BundleStatus is written only by the applier.
type BundleStatus struct {
	// AppliedRevision is the spec revision last processed (objects that
	// failed keep their previous version; see Objects).
	// +optional
	AppliedRevision int64 `json:"appliedRevision,omitempty"`
	// +listType=atomic
	// +optional
	Objects []BundleObjectStatus `json:"objects,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Bundle is the desired Pipelines, Queues and Schedules of one environment namespace,
// applied there by the namespace's applier. There is one per environment,
// named runnel (names.BundleName).
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Revision",type=integer,JSONPath=`.spec.revision`
// +kubebuilder:printcolumn:name="Applied",type=integer,JSONPath=`.status.appliedRevision`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'runnel'",message="a Bundle must be named runnel (one per environment namespace)"
type Bundle struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:default={}
	// +optional
	Spec BundleSpec `json:"spec,omitempty"`
	// +optional
	Status BundleStatus `json:"status,omitempty"`
}

// BundleList is a list of Bundles.
// +kubebuilder:object:root=true
type BundleList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Bundle `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Bundle{}, &BundleList{})
}
