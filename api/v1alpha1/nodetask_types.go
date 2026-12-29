// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type NodeTaskSpec struct {
	// +kubebuilder:validation:MinLength=1
	NodeName string `json:"nodeName"`
	// +kubebuilder:validation:MinLength=1
	Op       string               `json:"op"`
	Deadline metav1.Time          `json:"deadline,omitempty"`
	Args     runtime.RawExtension `json:"args,omitempty"`
}
type NodeTaskStatus struct {
	Started  *metav1.Time         `json:"started,omitempty"`
	Complete bool                 `json:"complete,omitempty"`
	Error    string               `json:"error,omitempty"`
	Code     int32                `json:"code,omitempty"`
	Body     runtime.RawExtension `json:"body,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:selectablefield:JSONPath=".spec.nodeName"
type NodeTask struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              NodeTaskSpec   `json:"spec,omitempty"`
	Status            NodeTaskStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type NodeTaskList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NodeTask `json:"items"`
}

func init() { SchemeBuilder.Register(&NodeTask{}, &NodeTaskList{}) }
