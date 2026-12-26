// Package v1alpha1 holds the Runnel API types: Pipeline, Run, Queue,
// Project and Bundle.
//
// +kubebuilder:object:generate=true
// +groupName=runnel.stream
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"

	"runnel.stream/runnel/internal/names"
)

var (
	// GroupVersion is the API group and version of these types.
	GroupVersion = schema.GroupVersion{Group: names.APIGroup, Version: "v1alpha1"}

	// SchemeBuilder registers these types with a scheme.
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	// AddToScheme adds these types to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)
