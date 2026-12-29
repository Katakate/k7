// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ConditionGrouped           = "Grouped"
	ReasonGrouped              = "Grouped"
	ReasonGroupProtocolMissing = "GroupProtocolMissing"
)

type SandboxGroupSpec struct {
	// +kubebuilder:validation:Required
	Source ForkSource `json:"source"`
	// +kubebuilder:validation:Minimum=1
	Count int32 `json:"count"`
	// +kubebuilder:validation:MinLength=1
	NameTemplate string `json:"nameTemplate"`
	// +optional
	Protocol string `json:"protocol,omitempty"`
}
type SandboxGroupStatus struct {
	// +optional
	// +listType=atomic
	Members []string `json:"members,omitempty"`
	// +optional
	Node string `json:"node,omitempty"`
	// +optional
	CutAt *metav1.Time `json:"cutAt,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="Protocol",type=string,JSONPath=`.spec.protocol`
// +kubebuilder:printcolumn:name="Count",type=integer,JSONPath=`.spec.count`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type SandboxGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SandboxGroupSpec   `json:"spec,omitempty"`
	Status            SandboxGroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type SandboxGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SandboxGroup `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SandboxGroup{}, &SandboxGroupList{})
}
