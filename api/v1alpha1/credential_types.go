package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CredentialSpec is a cloud or static credential the broker mints
// short-lived credentials from for the nodes of granted projects. Its
// long-lived material lives in the Secret SecretName in the namespace
// runnel-credentials, which only the broker reads and the console writes.
// +kubebuilder:validation:XValidation:rule="self.kind == 'gcp' ? self.source.type in ['gcp-key', 'gcp-impersonate'] : self.kind == 'aws' ? self.source.type in ['aws-keys', 'aws-assume-role'] : self.source.type == 'static'",message="source.type must match kind: gcp-key or gcp-impersonate for gcp, aws-keys or aws-assume-role for aws, static for static"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultFor) || self.defaultFor.all(p, has(self.projects) && p in self.projects)",message="defaultFor may name only projects listed in projects"
// +kubebuilder:validation:XValidation:rule="self.source.type == 'gcp-impersonate' || (has(self.secretName) && size(self.secretName) > 0)",message="secretName is required unless the source is gcp-impersonate"
type CredentialSpec struct {
	// Kind is the kind of credential a node's need names.
	// +kubebuilder:validation:Enum=gcp;aws;static
	Kind string `json:"kind"`

	// Source is where the broker gets its short-lived credentials from.
	Source CredentialSource `json:"source"`

	// Projects are the projects whose Runs may use the credential.
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +listType=set
	// +optional
	Projects []string `json:"projects,omitempty"`

	// DefaultFor are the projects, of Projects, where the credential is the
	// one a node gets for its kind when it names none.
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +listType=set
	// +optional
	DefaultFor []string `json:"defaultFor,omitempty"`

	// SecretName names the Secret in runnel-credentials that holds the
	// long-lived material; optional only for gcp-impersonate, where the
	// broker may use its own identity.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	// +optional
	SecretName string `json:"secretName,omitempty"`

	// Description says what the credential is for, in words.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Description string `json:"description,omitempty"`
}

// CredentialSource is how the broker turns the long-lived material into
// short-lived credentials.
// +kubebuilder:validation:XValidation:rule="self.type != 'aws-assume-role' || (has(self.roleARN) && size(self.roleARN) > 0)",message="roleARN is required for aws-assume-role"
// +kubebuilder:validation:XValidation:rule="self.type != 'gcp-impersonate' || (has(self.serviceAccount) && size(self.serviceAccount) > 0)",message="serviceAccount is required for gcp-impersonate"
type CredentialSource struct {
	// +kubebuilder:validation:Enum=gcp-key;gcp-impersonate;aws-keys;aws-assume-role;static
	Type string `json:"type"`

	// ServiceAccount is the e-mail of the Google service account
	// gcp-impersonate impersonates.
	// +kubebuilder:validation:MaxLength=320
	// +optional
	ServiceAccount string `json:"serviceAccount,omitempty"`

	// RoleARN is the role aws-assume-role assumes.
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:Pattern=`^arn:`
	// +optional
	RoleARN string `json:"roleARN,omitempty"`

	// ExternalID is the external id aws-assume-role presents, if the
	// role's trust policy asks for one.
	// +kubebuilder:validation:MaxLength=1224
	// +optional
	ExternalID string `json:"externalID,omitempty"`

	// Region is the AWS region the STS calls go to; empty for the global
	// endpoint.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Region string `json:"region,omitempty"`
}

// CredentialStatus is what the broker last did with the credential.
type CredentialStatus struct {
	// LastMint is when the broker last minted from the credential.
	// +optional
	LastMint *metav1.Time `json:"lastMint,omitempty"`
	// LastFailure is the last failure of the source, in words; never
	// secret material.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	LastFailure string `json:"lastFailure,omitempty"`
	// +optional
	LastFailureTime *metav1.Time `json:"lastFailureTime,omitempty"`
}

// Credential is a credential nodes of granted projects may use, written by
// the console. Cluster-scoped, named by a DNS label (a node's credentials
// map names it).
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:printcolumn:name="Kind",type=string,JSONPath=`.spec.kind`
// +kubebuilder:printcolumn:name="Source",type=string,JSONPath=`.spec.source.type`
// +kubebuilder:printcolumn:name="Projects",type=string,JSONPath=`.spec.projects`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Credential struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec CredentialSpec `json:"spec"`
	// +optional
	Status CredentialStatus `json:"status,omitempty"`
}

// CredentialList is a list of Credentials.
// +kubebuilder:object:root=true
type CredentialList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Credential `json:"items"`
}

// AWSPermissions is what an aws need asks of its credential: the session
// policy of an AssumeRole session. Same JSON as the descriptor's.
type AWSPermissions struct {
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MaxLength=256
	// +optional
	Actions []string `json:"actions,omitempty"`
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MaxLength=2048
	// +optional
	Resources []string `json:"resources,omitempty"`
}

// NodeNeed is one credential kind a node uses, declared inline in the shape
// of the descriptor's needs (internal/pipeline.Need, same JSON): an image
// node declares its needs so, and a rill node narrows or adds to its
// rill's.
// +kubebuilder:validation:XValidation:rule="!has(self.scopes) || size(self.scopes) == 0 || self.kind == 'gcp'",message="scopes are only for kind gcp"
// +kubebuilder:validation:XValidation:rule="!has(self.permissions) || self.kind == 'aws'",message="permissions are only for kind aws"
type NodeNeed struct {
	// +kubebuilder:validation:Enum=gcp;aws;static
	// +kubebuilder:validation:MaxLength=6
	Kind string `json:"kind"`
	// Name is the label shown in the credentials panel.
	// +kubebuilder:validation:MaxLength=128
	// +optional
	Name string `json:"name,omitempty"`
	// +optional
	Optional bool `json:"optional,omitempty"`
	// Scopes are OAuth scopes; only for gcp.
	// +kubebuilder:validation:MaxItems=50
	// +kubebuilder:validation:items:MaxLength=512
	// +optional
	Scopes []string `json:"scopes,omitempty"`
	// Permissions are IAM actions and resources; only for aws.
	// +optional
	Permissions *AWSPermissions `json:"permissions,omitempty"`
}

func init() {
	SchemeBuilder.Register(&Credential{}, &CredentialList{})
}
