// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:validation:Enum=None;Namespace;Cluster
type MemorySharing string

const (
	MemorySharingNone      MemorySharing = "None"
	MemorySharingNamespace MemorySharing = "Namespace"
	MemorySharingCluster   MemorySharing = "Cluster"
)

// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=32
// +kubebuilder:validation:Enum=reseedRNG;regenerateMachineID;regenerateSSHHostKeys;hook
type PostForkFixup string
type RuntimeProfileSpec struct {
	// +kubebuilder:validation:MinLength=1
	Driver string `json:"driver"`
	// +optional
	// +kubebuilder:default=Namespace
	// +kubebuilder:validation:Enum=None;Namespace;Cluster
	MemorySharing MemorySharing `json:"memorySharing,omitempty"`
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=4
	RequirePostFork []PostForkFixup `json:"requirePostFork,omitempty"`
	// +optional
	DefaultSnapshotClass string `json:"defaultSnapshotClass,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Driver",type=string,JSONPath=`.spec.driver`
// +kubebuilder:printcolumn:name="MemorySharing",type=string,JSONPath=`.spec.memorySharing`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type RuntimeProfile struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              RuntimeProfileSpec `json:"spec,omitempty"`
}

// +kubebuilder:object:root=true
type RuntimeProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RuntimeProfile `json:"items"`
}

func init() {
	SchemeBuilder.Register(&RuntimeProfile{}, &RuntimeProfileList{})
}
