// Package v1alpha1 contains the Cello API types.
//
// +kubebuilder:object:generate=true
// +groupName=cello.dev
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion identifies the API group and version of the Cello resources.
	GroupVersion = schema.GroupVersion{Group: "cello.dev", Version: "v1alpha1"}

	// SchemeBuilder registers the Cello types with a runtime.Scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds the Cello types to a runtime.Scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &Pipeline{}, &PipelineList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
