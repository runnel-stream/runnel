package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NodeClassSpec says where the pods of a node of this class run and what
// they ask for by default. Runnel creates no machines: the nodeSelector and
// tolerations are what the cluster's autoscaler (GKE node auto-provisioning
// or a compute class) turns into nodes.
type NodeClassSpec struct {
	// Description is shown to whoever picks a class, the agent included.
	// +kubebuilder:validation:MaxLength=500
	// +optional
	Description string `json:"description,omitempty"`

	// NodeSelector is added to a pod's own; the node's key wins on
	// conflict.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are added to a pod's own.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Resources are defaults merged under the node's own, per resource
	// name across requests and limits: a name the node sets in either is
	// the node's alone; for any other name the class's request and limit
	// both apply.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

// NodeClass is a named placement for pipeline pods, written by the
// installation's admin. An environment names its default class; a Pipeline
// node may name another. Its name is a DNS label.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:printcolumn:name="Description",type=string,JSONPath=`.spec.description`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type NodeClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +optional
	Spec NodeClassSpec `json:"spec,omitempty"`
}

// NodeClassList is a list of NodeClasses.
// +kubebuilder:object:root=true
type NodeClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NodeClass `json:"items"`
}

// NodeClassPlacement is the class a resolved node's pods are placed by,
// frozen into the Run at its start: the class's name and its settings as
// they were then.
type NodeClassPlacement struct {
	Class string `json:"class"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

func init() {
	SchemeBuilder.Register(&NodeClass{}, &NodeClassList{})
}
