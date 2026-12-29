// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:validation:Enum=SameNode;AnyWarmNode;Spread
type ForkPlacement string

const (
	ForkPlacementSameNode    ForkPlacement = "SameNode"
	ForkPlacementAnyWarmNode ForkPlacement = "AnyWarmNode"
	ForkPlacementSpread      ForkPlacement = "Spread"
)
const (
	AnnotationForkedFromKind   = "k7.katakate.org/forked-from-kind"
	AnnotationForkedFromName   = "k7.katakate.org/forked-from-name"
	AnnotationForkOf           = "k7.katakate.org/fork-of"
	ConditionForked            = "Forked"
	ReasonForked               = "Forked"
	ReasonPlacementNotSameNode = "PlacementNotSameNode"
	ReasonPostForkRequired     = "PostForkRequired"
	ReasonPostForkNotApplied   = "PostForkNotApplied"
	ReasonWaitingForPods       = "WaitingForPods"
)

// +kubebuilder:validation:XValidation:rule="(has(self.source.sandboxRef) && !has(self.source.snapshotRef)) || (!has(self.source.sandboxRef) && has(self.source.snapshotRef))",message="source must set exactly one of sandboxRef or snapshotRef"
type SandboxForkSpec struct {
	// +kubebuilder:validation:Required
	Source ForkSource `json:"source"`
	// +kubebuilder:validation:Minimum=1
	Count int32 `json:"count"`
	// +kubebuilder:validation:MinLength=1
	NameTemplate string `json:"nameTemplate"`
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=SameNode;AnyWarmNode;Spread
	Placement ForkPlacement `json:"placement"`
	// +optional
	PostFork *PostFork `json:"postFork,omitempty"`
	// +optional
	// +kubebuilder:validation:MinLength=1
	NodeName string `json:"nodeName,omitempty"`
}
type ForkSource struct {
	// +optional
	SandboxRef *corev1.LocalObjectReference `json:"sandboxRef,omitempty"`
	// +optional
	SnapshotRef *corev1.LocalObjectReference `json:"snapshotRef,omitempty"`
}
type PostFork struct {
	// +optional
	ReseedRNG bool `json:"reseedRNG,omitempty"`
	// +optional
	RegenerateMachineID bool `json:"regenerateMachineID,omitempty"`
	// +optional
	RegenerateSSHHostKeys bool `json:"regenerateSSHHostKeys,omitempty"`
	// +optional
	Hook bool `json:"hook,omitempty"`
}
type SandboxForkStatus struct {
	// +optional
	// +listType=atomic
	Sandboxes []string `json:"sandboxes,omitempty"`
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
// +kubebuilder:selectablefield:JSONPath=".spec.nodeName"
// +kubebuilder:printcolumn:name="Count",type=integer,JSONPath=`.spec.count`
// +kubebuilder:printcolumn:name="Placement",type=string,JSONPath=`.spec.placement`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type SandboxFork struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SandboxForkSpec   `json:"spec,omitempty"`
	Status            SandboxForkStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type SandboxForkList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SandboxFork `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SandboxFork{}, &SandboxForkList{})
}
