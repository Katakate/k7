// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type SnapshotClassSpec struct {
	// +kubebuilder:validation:MinLength=1
	Provisioner string `json:"provisioner"`
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Provisioner",type=string,JSONPath=`.spec.provisioner`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type SnapshotClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SnapshotClassSpec `json:"spec,omitempty"`
}

// +kubebuilder:object:root=true
type SnapshotClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SnapshotClass `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SnapshotClass{}, &SnapshotClassList{})
}
