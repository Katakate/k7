// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:validation:Enum=Running;Paused
type SandboxState string

const (
	SandboxStateRunning SandboxState = "Running"
	SandboxStatePaused  SandboxState = "Paused"
)
const (
	ConditionReady                 = "Ready"
	ReasonCapabilitiesPublished    = "CapabilitiesPublished"
	ReasonCapabilitiesNotPublished = "CapabilitiesNotPublished"
	ReasonPodNotFound              = "PodNotFound"
	ReasonPodNotScheduled          = "PodNotScheduled"
	ReasonPodNotReady              = "PodNotReady"
	ConditionPaused                = "Paused"
	ReasonPaused                   = "Paused"
	ReasonPausing                  = "Pausing"
	ReasonRunning                  = "Running"
	ReasonCapabilityMissing        = "CapabilityMissing"
	ConditionRolledBack            = "RolledBack"
	ReasonRolledBack               = "RolledBack"
	ReasonSnapshotNotReady         = "SnapshotNotReady"
	ReasonSnapshotNotLocal         = "SnapshotNotLocal"
	ConditionReplicated            = "Replicated"
	ConditionMigrated              = "Migrated"
	ReasonSecondNodeRequired       = "SecondNodeRequired"
	ReasonNotRunning               = "NotRunning"
	AnnotationMigrateTo            = "k7.katakate.org/migrate-to"
	AnnotationSuspendRequested     = "k7.katakate.org/suspend-requested"
	AnnotationSuspendPod           = "k7.katakate.org/suspend-pod"
	AnnotationSuspendNode          = "k7.katakate.org/suspend-node"
	AnnotationSuspendPaused        = "k7.katakate.org/suspend-paused"
	AnnotationResumeOn             = "k7.katakate.org/resume-on"
	AnnotationResumeFrom           = "k7.katakate.org/resume-from"
	AnnotationResume               = "k7.katakate.org/resume"
	AnnotationRestoredSnapshot     = "k7.katakate.org/restored-snapshot"
	AnnotationExportDigest         = "k7.katakate.org/export-digest"
	AnnotationPodNetns             = "k7.katakate.org/pod-netns"
	AnnotationGuest                = "k7.katakate.org/guest"
	AnnotationCRISandboxID         = "io.kubernetes.cri.sandbox-id"
)

type SandboxRuntimeSpec struct {
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=Running;Paused
	State SandboxState `json:"state"`
	// +optional
	Replication *ReplicationSpec `json:"replication,omitempty"`
	// +optional
	EgressPolicyRef *corev1.LocalObjectReference `json:"egressPolicyRef,omitempty"`
	// +optional
	// +kubebuilder:validation:MinLength=1
	NodeName string `json:"nodeName,omitempty"`
	// +optional
	// +kubebuilder:validation:MinLength=1
	PodName string `json:"podName,omitempty"`
	// +optional
	RollbackTo *corev1.LocalObjectReference `json:"rollbackTo,omitempty"`
}
type ReplicationSpec struct {
	// +kubebuilder:validation:Minimum=0
	Replicas int32 `json:"replicas"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxDeltaMiB int32 `json:"maxDeltaMiB"`
	// +kubebuilder:validation:Minimum=1
	MaxAgeSeconds int32 `json:"maxAgeSeconds"`
}
type ObjectReference struct {
	// +kubebuilder:validation:MinLength=1
	Kind string `json:"kind"`
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}
type ReplicaStatus struct {
	// +kubebuilder:validation:MinLength=1
	Node string `json:"node"`
	// +kubebuilder:validation:MinLength=1
	Keyframe    string      `json:"keyframe"`
	DeltaMiB    int32       `json:"deltaMiB"`
	RefreshedAt metav1.Time `json:"refreshedAt"`
}
type SandboxRuntimeStatus struct {
	// +optional
	Node string `json:"node,omitempty"`
	// +optional
	RuntimeClass string `json:"runtimeClass,omitempty"`
	// +optional
	Driver string `json:"driver,omitempty"`
	// +optional
	// +listType=set
	Capabilities []string `json:"capabilities,omitempty"`
	// +optional
	ForkedFrom *ObjectReference `json:"forkedFrom,omitempty"`
	// +optional
	// SuspendIndex is the cycle counter n in the snapshot name suspend-<uid>-<n>.
	SuspendIndex int32 `json:"suspendIndex,omitempty"`
	// +optional
	// SuspendSince is RFC3339Nano when the current suspend request was accepted.
	SuspendSince string `json:"suspendSince,omitempty"`
	// +optional
	// SuspendSnapshot names the ready SandboxSnapshot for operatingMode Suspended.
	SuspendSnapshot string `json:"suspendSnapshot,omitempty"`
	// +optional
	// +listType=atomic
	Replicas []ReplicaStatus `json:"replicas,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:selectablefield:JSONPath=".spec.nodeName"
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.spec.state`
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.status.node`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type SandboxRuntime struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SandboxRuntimeSpec   `json:"spec,omitempty"`
	Status            SandboxRuntimeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type SandboxRuntimeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SandboxRuntime `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SandboxRuntime{}, &SandboxRuntimeList{})
}
