package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EnvironmentMode is how an environment's Pipelines and Queues are set.
// Only auto is accepted in this version; gitops comes later.
// +kubebuilder:validation:Enum=auto
type EnvironmentMode string

const (
	// EnvironmentAuto: the console writes the environment's Bundle and the
	// applier in its namespace applies it.
	EnvironmentAuto EnvironmentMode = "auto"
)

// Environment is one namespace of a project.
type Environment struct {
	// Name is a DNS label, unique in the project. The environment's
	// namespace is <project>-<name> unless Namespace overrides it.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Mode is how the environment's objects are set; default auto.
	// +kubebuilder:default=auto
	// +optional
	Mode EnvironmentMode `json:"mode,omitempty"`

	// Namespace overrides the environment's namespace; a DNS label.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Namespace string `json:"namespace,omitempty"`

	// NodeClass names the NodeClass the environment's pipeline pods run
	// on unless their node names another; a DNS label. Without one, pods
	// are placed by their node's own settings alone.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	NodeClass string `json:"nodeClass,omitempty"`
}

// ProjectSpec is the environments of a project.
type ProjectSpec struct {
	// Environments each become a namespace.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Environments []Environment `json:"environments,omitempty"`
}

// EnvironmentPhase is where an environment's namespace stands.
type EnvironmentPhase string

const (
	EnvironmentCreating EnvironmentPhase = "Creating"
	EnvironmentReady    EnvironmentPhase = "Ready"
	EnvironmentFailed   EnvironmentPhase = "Failed"
	EnvironmentRemoving EnvironmentPhase = "Removing"
)

// EnvironmentStatus is the state of one environment, including one removed
// from the spec whose namespace is still being removed.
type EnvironmentStatus struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	// +optional
	Phase EnvironmentPhase `json:"phase,omitempty"`
	// Message says why the environment is not Ready.
	// +optional
	Message string `json:"message,omitempty"`
	// AppliedRevision is the Bundle revision the applier last applied.
	// +optional
	AppliedRevision int64 `json:"appliedRevision,omitempty"`
}

// ProjectStatus is written only by the console.
type ProjectStatus struct {
	// +listType=map
	// +listMapKey=name
	// +optional
	Environments []EnvironmentStatus `json:"environments,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// Project is a set of environments, each a namespace. Its name is a DNS
// label; with an environment's name it makes the environment's namespace,
// which must be a DNS label of at most 63 characters.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:validation:XValidation:rule="!has(self.spec) || !has(self.spec.environments) || self.spec.environments.all(e, has(e.__namespace__) || size(self.metadata.name) + 1 + size(e.name) <= 63)",message="<project>-<environment> must be at most 63 characters; shorten the names or set the environment's namespace"
// +kubebuilder:printcolumn:name="Environments",type=string,JSONPath=`.spec.environments[*].name`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Project struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:default={}
	// +optional
	Spec ProjectSpec `json:"spec,omitempty"`
	// +optional
	Status ProjectStatus `json:"status,omitempty"`
}

// ProjectList is a list of Projects.
// +kubebuilder:object:root=true
type ProjectList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Project `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Project{}, &ProjectList{})
}
