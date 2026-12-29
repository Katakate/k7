// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
// +kubebuilder:object:generate=true
// +groupName=k7.katakate.org
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	GroupVersion  = schema.GroupVersion{Group: "k7.katakate.org", Version: "v1alpha1"}
	SchemeBuilder = &Builder{groupVersion: GroupVersion}
	AddToScheme   = SchemeBuilder.AddToScheme
)

// +kubebuilder:object:generate=false
type Builder struct {
	groupVersion schema.GroupVersion
	types        []runtime.Object
}

func (b *Builder) Register(objs ...runtime.Object) {
	b.types = append(b.types, objs...)
}
func (b *Builder) AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(b.groupVersion, b.types...)
	metav1.AddToGroupVersion(s, b.groupVersion)
	return nil
}
