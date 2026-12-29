// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	AnnotationRestoreCluster = "k7.katakate.org/restore-cluster"
	AnnotationRestored       = "k7.katakate.org/restored"
	AnnotationRestoreStatus  = "k7.katakate.org/restore-status"
	// AnnotationCopyTo names nodes, separated by commas, that get a copy of a
	// snapshot in object storage.
	AnnotationCopyTo     = "k7.katakate.org/copy-to"
	AnnotationExportPlan = "k7.katakate.org/export-plan"
)

// +kubebuilder:validation:Enum=Suspend;Fork
type SnapshotPurpose string

const (
	SnapshotPurposeSuspend SnapshotPurpose = "Suspend"
	SnapshotPurposeFork    SnapshotPurpose = "Fork"
)

// +kubebuilder:validation:Enum=Pending;Ready;Failed;Deleting
type SnapshotPhase string

const (
	SnapshotPhasePending  SnapshotPhase = "Pending"
	SnapshotPhaseReady    SnapshotPhase = "Ready"
	SnapshotPhaseFailed   SnapshotPhase = "Failed"
	SnapshotPhaseDeleting SnapshotPhase = "Deleting"
)

type SandboxSnapshotSpec struct {
	// +kubebuilder:validation:Required
	Source SandboxSnapshotSource `json:"source"`
	// +optional
	// +kubebuilder:validation:Enum=Suspend;Fork
	// Purpose is set on a snapshot that k7 takes to suspend or to fork a sandbox.
	Purpose SnapshotPurpose `json:"purpose,omitempty"`
	// +kubebuilder:validation:MinLength=1
	SnapshotClassName string `json:"snapshotClassName"`
	// +optional
	Export bool `json:"export,omitempty"`
	// +optional
	TTL *metav1.Duration `json:"ttl,omitempty"`
	// +optional
	// +kubebuilder:validation:MinLength=1
	NodeName string `json:"nodeName,omitempty"`
}
type SandboxSnapshotSource struct {
	// +kubebuilder:validation:Required
	SandboxRef corev1.LocalObjectReference `json:"sandboxRef"`
}
type ExportedStatus struct {
	// +kubebuilder:validation:MinLength=1
	Location string      `json:"location"`
	At       metav1.Time `json:"at"`
}
type SandboxSnapshotStatus struct {
	// +optional
	// +kubebuilder:validation:Enum=Pending;Ready;Failed;Deleting
	Phase SnapshotPhase `json:"phase,omitempty"`
	// +optional
	KeyframeID string `json:"keyframeID,omitempty"`
	// +optional
	ContentDigest string `json:"contentDigest,omitempty"`
	// +optional
	MemoryBytes int64 `json:"memoryBytes,omitempty"`
	// +optional
	DiskBytes int64 `json:"diskBytes,omitempty"`
	// +optional
	CPUPool string `json:"cpuPool,omitempty"`
	// +optional
	// +listType=set
	AvailableOn []string `json:"availableOn,omitempty"`
	// +optional
	Exported *ExportedStatus `json:"exported,omitempty"`
	// +optional
	ReadyAt *metav1.Time `json:"readyAt,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:selectablefield:JSONPath=".spec.nodeName"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type SandboxSnapshot struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SandboxSnapshotSpec   `json:"spec,omitempty"`
	Status            SandboxSnapshotStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type SandboxSnapshotList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SandboxSnapshot `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SandboxSnapshot{}, &SandboxSnapshotList{})
}
