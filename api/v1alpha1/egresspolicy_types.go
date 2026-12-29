// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:validation:Enum=cilium;ovn-kubernetes;networkpolicy;driver
type EgressBackend string

const (
	EgressBackendCilium        EgressBackend = "cilium"
	EgressBackendOVNKubernetes EgressBackend = "ovn-kubernetes"
	EgressBackendNetworkPolicy EgressBackend = "networkpolicy"
	EgressBackendDriver        EgressBackend = "driver"
)
const (
	FinalizerEgress          = "k7.katakate.org/egress"
	AnnotationEgressHold     = "k7.katakate.org/egress-hold"
	AnnotationEgressHoldMode = "k7.katakate.org/egress-hold-mode"
	AnnotationEgressPaused   = "k7.katakate.org/egress-paused"
	AnnotationStartGated     = "k7.katakate.org/start-gated"
	ReasonCompiled           = "Compiled"
	ReasonUnsupported        = "Unsupported"
	ReasonInvalid            = "Invalid"
)

type EgressPolicySpec struct {
	// +kubebuilder:validation:Required
	SandboxSelector metav1.LabelSelector `json:"sandboxSelector"`
	// +kubebuilder:validation:Required
	DefaultDeny *bool `json:"defaultDeny"`
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Allow []EgressAllow `json:"allow,omitempty"`
}

// +kubebuilder:validation:Minimum=1
// +kubebuilder:validation:Maximum=65535
type EgressPort int32

// +kubebuilder:validation:XValidation:rule="has(self.cidr) != has(self.fqdn)",message="exactly one of cidr or fqdn"
type EgressAllow struct {
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=43
	CIDR string `json:"cidr,omitempty"`
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	FQDN string `json:"fqdn,omitempty"`
	// +kubebuilder:validation:Enum=TCP;UDP;Both
	// +kubebuilder:default=TCP
	// An empty protocol stays TCP: the CRD default applies only on write, and userPorts maps "" to TCP.
	Protocol string `json:"protocol,omitempty"`
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +listType=set
	Ports []EgressPort `json:"ports"`
}
type EgressPolicyStatus struct {
	// +optional
	// +kubebuilder:validation:Enum=cilium;ovn-kubernetes;networkpolicy;driver
	Backend EgressBackend `json:"backend,omitempty"`
	// +optional
	// +listType=atomic
	Unsupported []string `json:"unsupported,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="Backend",type=string,JSONPath=`.status.backend`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type EgressPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              EgressPolicySpec   `json:"spec,omitempty"`
	Status            EgressPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type EgressPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EgressPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&EgressPolicy{}, &EgressPolicyList{})
}
