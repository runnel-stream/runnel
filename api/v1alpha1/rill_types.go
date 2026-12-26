package v1alpha1

import (
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RillRegistrySpec is a container registry location whose repositories are
// scanned for rills: images that carry the descriptor label. A scan reads
// manifests, configs and the label only; it never pulls or runs an image.
// +kubebuilder:validation:XValidation:rule="self.?insecure.orValue(false) == oldSelf.?insecure.orValue(false)",message="insecure is immutable: add another registry instead"
type RillRegistrySpec struct {
	// URL is the registry and the path under it, such as
	// ghcr.io/runnel-stream. Immutable, so that the registry's pull secret
	// can never be pointed at another host: make another registry instead.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="url is immutable: add another registry instead"
	// +kubebuilder:validation:XValidation:rule="!self.contains('://')",message="url has no scheme: write host/path, such as ghcr.io/runnel-stream"
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	URL string `json:"url"`

	// Insecure lets the console read the registry over plain HTTP, its
	// credentials included. Without it every request goes over HTTPS,
	// even to a private address. Immutable, as URL is. The nodes'
	// container runtime must be configured for plain HTTP separately.
	// +optional
	Insecure bool `json:"insecure,omitempty"`

	// PullSecretName names a Secret of type kubernetes.io/dockerconfigjson
	// in the namespace runnel-registries that holds the registry's
	// credentials; empty for a public registry, else <registry>-pull (the
	// name the console writes it under). The operator copies it into
	// an environment namespace as runnel-pull-<registry> for the pods of
	// rill nodes.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	PullSecretName string `json:"pullSecretName,omitempty"`

	// Repositories are the repositories under URL to scan, when the
	// registry cannot list them; empty scans what the registry lists.
	// +kubebuilder:validation:MaxItems=500
	// +kubebuilder:validation:items:MaxLength=255
	// +optional
	Repositories []string `json:"repositories,omitempty"`

	// Hidden are repositories a scan skips.
	// +kubebuilder:validation:MaxItems=500
	// +kubebuilder:validation:items:MaxLength=255
	// +optional
	Hidden []string `json:"hidden,omitempty"`
}

// RillRegistryStatus is the outcome of the registry's last scan.
type RillRegistryStatus struct {
	// +optional
	LastScan *metav1.Time `json:"lastScan,omitempty"`
	// Outcome is what the last scan came to, in words.
	// +optional
	Outcome string `json:"outcome,omitempty"`
	// Repositories is how many repositories the last scan read.
	// +optional
	Repositories int32 `json:"repositories,omitempty"`
	// Rills is how many of them carry a descriptor.
	// +optional
	Rills int32 `json:"rills,omitempty"`
}

// RillRegistry is a registry location rills are found in, written by the
// console. Cluster-scoped: every environment uses the same rills.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.pullSecretName) || self.spec.pullSecretName == self.metadata.name + '-pull'",message="pullSecretName must be <registry>-pull"
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.spec.url`
// +kubebuilder:printcolumn:name="Rills",type=integer,JSONPath=`.status.rills`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type RillRegistry struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec RillRegistrySpec `json:"spec"`
	// +optional
	Status RillRegistryStatus `json:"status,omitempty"`
}

// RillRegistryList is a list of RillRegistries.
// +kubebuilder:object:root=true
type RillRegistryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RillRegistry `json:"items"`
}

// RillSpec is an installed rill: the registry it came from and the versions
// installed, each pinned to a digest. A Pipeline node names one version as
// rill: <name>@<version>.
type RillSpec struct {
	// Registry is the name of the RillRegistry the rill was found in;
	// immutable (a rill of the same name from another registry is another
	// rill: remove this one first).
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="registry is immutable"
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Registry string `json:"registry"`

	// Versions are the installed versions, one per version string. An
	// update may add or remove versions; an installed version never
	// changes.
	// +kubebuilder:validation:MaxItems=200
	// +listType=map
	// +listMapKey=version
	// +optional
	Versions []RillVersion `json:"versions,omitempty"`
}

// RillVersion is one installed version of a rill: everything the operator
// needs for a rill node without calling the registry. Immutable once
// installed: the list is a map keyed by version, so the rule compares the
// entry of the same version before and after an update.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="an installed rill version is immutable: image, entrypoint, cmd and descriptor stay as installed; install another version instead"
type RillVersion struct {
	// Version is the image tag's semver, as tagged (an optional leading v,
	// pre-release allowed, no build metadata).
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^v?\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$`
	Version string `json:"version"`

	// Image is the image pinned to its digest, repo@sha256:<hex>.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^[^@\s]+@sha256:[a-f0-9]{64}$`
	Image string `json:"image"`

	// Entrypoint and Cmd are the image config's.
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=255
	// +optional
	Entrypoint []string `json:"entrypoint,omitempty"`
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=255
	// +optional
	Cmd []string `json:"cmd,omitempty"`

	// Descriptor is the image's descriptor label, parsed.
	Descriptor apiextensionsv1.JSON `json:"descriptor"`

	// Installed is when the version was installed.
	Installed metav1.Time `json:"installed"`
}

// Rill is an installed rill, written by the console. Cluster-scoped, named
// by the rill's name.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="name must be a DNS label of at most 63 characters"
// +kubebuilder:printcolumn:name="Registry",type=string,JSONPath=`.spec.registry`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Rill struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec RillSpec `json:"spec"`
}

// RillList is a list of Rills.
// +kubebuilder:object:root=true
type RillList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Rill `json:"items"`
}

func init() {
	SchemeBuilder.Register(&RillRegistry{}, &RillRegistryList{}, &Rill{}, &RillList{})
}
