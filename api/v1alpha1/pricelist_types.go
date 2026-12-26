package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachinePrice prices the machines whose labels hold every entry of its
// nodeSelector.
type MachinePrice struct {
	// Name names the group of machines this entry prices, as shown in the
	// console and kept with each cost point.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// NodeSelector says which machines the entry prices: a machine matches
	// when its labels hold every key with the same value.
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=10
	NodeSelector map[string]string `json:"nodeSelector"`

	// PerHour is the price of one machine for one hour, a decimal string of
	// zero or more with at most six decimals.
	// +kubebuilder:validation:Pattern=`^[0-9]{1,6}(\.[0-9]{1,6})?$`
	PerHour string `json:"perHour"`

	// Shared says the machine also runs pods that are not Runnel's.
	// +kubebuilder:default=false
	// +optional
	Shared bool `json:"shared,omitempty"`
}

// PriceListSpec holds the prices of the cluster's machines.
type PriceListSpec struct {
	// Currency is a label only; nothing is converted.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=8
	// +kubebuilder:default=USD
	// +optional
	Currency string `json:"currency,omitempty"`

	// Machines are tried in order; a machine takes the first entry whose
	// nodeSelector all match its labels. A machine no entry matches is
	// unpriced.
	// +kubebuilder:validation:MaxItems=200
	// +listType=map
	// +listMapKey=name
	// +optional
	Machines []MachinePrice `json:"machines,omitempty"`
}

// PriceList holds what the cluster's machines cost, written by the
// installation's admin. There is one, named default.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'default'",message="the PriceList must be named default"
// +kubebuilder:printcolumn:name="Currency",type=string,JSONPath=`.spec.currency`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type PriceList struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +optional
	Spec PriceListSpec `json:"spec,omitempty"`
}

// PriceListList is a list of PriceLists.
// +kubebuilder:object:root=true
type PriceListList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PriceList `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PriceList{}, &PriceListList{})
}
