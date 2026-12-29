// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package sandboxruntime

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func scheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := k7v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := sandboxv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func sandbox(name, class string) *sandboxv1.Sandbox {
	sb := &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("uid-" + name)},
		Spec: sandboxv1.SandboxSpec{
			SandboxBlueprint: sandboxv1.SandboxBlueprint{
				PodTemplate: sandboxv1.PodTemplate{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "pause", Image: "registry.k8s.io/pause:3.10"}},
					},
				},
			},
		},
	}
	if class != "" {
		sb.Spec.PodTemplate.Spec.RuntimeClassName = &class
	}
	return sb
}

func profile(name, driver string) *k7v1.RuntimeProfile {
	return &k7v1.RuntimeProfile{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       k7v1.RuntimeProfileSpec{Driver: driver, MemorySharing: k7v1.MemorySharingNamespace},
	}
}

func newReconciler(t *testing.T, objs ...client.Object) (*Reconciler, client.Client) {
	t.Helper()
	s := scheme(t)
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&k7v1.SandboxRuntime{}).
		WithIndex(&corev1.Pod{}, podNodeNameIndex, indexPodNodeName).
		WithObjects(objs...).
		Build()
	return &Reconciler{Client: c, Scheme: s}, c
}

func TestCreatesRuntimeWhenProfileExists(t *testing.T) {
	r, c := newReconciler(t, sandbox("sb", "k7-fc"), profile("k7-fc", "fake"))
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "sb"}, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Spec.State != k7v1.SandboxStateRunning {
		t.Fatalf("state: %s", rt.Spec.State)
	}
	if len(rt.OwnerReferences) != 1 || rt.OwnerReferences[0].Kind != "Sandbox" || rt.OwnerReferences[0].UID != "uid-sb" {
		t.Fatalf("owner: %+v", rt.OwnerReferences)
	}
	if ready := condition(&rt, k7v1.ConditionReady); ready == nil || ready.Reason != k7v1.ReasonPodNotFound {
		t.Fatalf("condition: %+v", rt.Status.Conditions)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
}

func TestSkipsSandboxWithoutProfile(t *testing.T) {
	r, c := newReconciler(t, sandbox("sb", "k7-fc"))
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "sb"}, &rt); err == nil {
		t.Fatal("runtime created without a profile")
	}
}

func TestSkipsSandboxWithoutRuntimeClass(t *testing.T) {
	r, c := newReconciler(t, sandbox("sb", ""), profile("k7-fc", "fake"))
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "sb"}, &rt); err == nil {
		t.Fatal("runtime created without a runtime class")
	}
}

func TestRejectsUnownedRuntime(t *testing.T) {
	existing := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStatePaused},
	}
	r, _ := newReconciler(t, sandbox("sb", "k7-fc"), profile("k7-fc", "fake"), existing)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err == nil {
		t.Fatal("unowned runtime must be an error")
	}
}

func TestAssignsNodeFromScheduledPod(t *testing.T) {
	sb := sandbox("sb", "k7-fc")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox",
				Name: sb.Name, UID: sb.UID, Controller: boolPtr(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "pause", Image: "pause"}}},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
	r, c := newReconciler(t, sb, profile("k7-fc", "fake"), pod, node)
	key := types.NamespacedName{Namespace: "ns", Name: "sb"}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), key, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Spec.NodeName != "node-a" {
		t.Fatalf("nodeName %q", rt.Spec.NodeName)
	}
}

func TestProfileCreateEnqueuesMatchingSandboxes(t *testing.T) {
	r, _ := newReconciler(t, sandbox("one", "k7-fc"), sandbox("two", "gvisor"), sandbox("three", ""))
	reqs := r.requestsForProfile(context.Background(), profile("k7-fc", "fake"))
	if len(reqs) != 1 || reqs[0].Name != "one" {
		t.Fatalf("requests: %+v", reqs)
	}
}

func TestStatusFromNodeLabels(t *testing.T) {
	pause, err := agent.CapabilityLabel("k7-fc", "pause")
	if err != nil {
		t.Fatal(err)
	}
	snap, err := agent.CapabilityLabel("k7-fc", "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	sb := sandbox("sb", "k7-fc")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sb",
			Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       "sb",
				UID:        sb.UID,
				Controller: boolPtr(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type:   corev1.PodReady,
			Status: corev1.ConditionTrue,
		}}},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-a",
		Labels: map[string]string{
			pause:              "true",
			snap:               "true",
			agent.CPUPoolLabel: "fake",
		},
	}}
	r, c := newReconciler(t, sb, profile("k7-fc", "fake"), pod, node)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "sb"}, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.Node != "node-a" || rt.Status.RuntimeClass != "k7-fc" || rt.Status.Driver != "fake" {
		t.Fatalf("status: %+v", rt.Status)
	}
	if len(rt.Status.Capabilities) != 2 || rt.Status.Capabilities[0] != "pause" || rt.Status.Capabilities[1] != "snapshot" {
		t.Fatalf("capabilities: %v", rt.Status.Capabilities)
	}
	ready := condition(&rt, k7v1.ConditionReady)
	if ready == nil || ready.Status != metav1.ConditionTrue || ready.Reason != k7v1.ReasonCapabilitiesPublished {
		t.Fatalf("condition: %+v", rt.Status.Conditions)
	}

	reqs := r.requestsForNode(context.Background(), node)
	if len(reqs) != 1 || reqs[0].Name != "sb" {
		t.Fatalf("node requests: %+v", reqs)
	}
}

func TestReconcileKeepsPausedCondition(t *testing.T) {
	sb := sandbox("sb", "k7-fc")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       "sb",
				UID:        sb.UID,
				Controller: boolPtr(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue,
		}}},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "node-a",
		Labels: map[string]string{agent.CPUPoolLabel: "fake"},
	}}
	paused := metav1.Condition{Type: k7v1.ConditionPaused, Status: metav1.ConditionTrue, Reason: k7v1.ReasonPaused, Message: "guest memory is parked"}
	existing := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       "sb",
				UID:        sb.UID,
				Controller: boolPtr(true),
			}},
		},
		Spec: k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStatePaused},
		Status: k7v1.SandboxRuntimeStatus{
			Node: "node-a", RuntimeClass: "k7-fc", Driver: "fake", Conditions: []metav1.Condition{paused},
		},
	}
	pauseLabel, err := agent.CapabilityLabel("k7-fc", "pause")
	if err != nil {
		t.Fatal(err)
	}
	node.Labels[pauseLabel] = "true"
	r, c := newReconciler(t, sb, profile("k7-fc", "fake"), pod, node, existing)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "sb"}, &rt); err != nil {
		t.Fatal(err)
	}
	if got := condition(&rt, k7v1.ConditionPaused); got == nil || got.Status != metav1.ConditionTrue || got.Reason != k7v1.ReasonPaused {
		t.Fatalf("paused condition was dropped: %+v", rt.Status.Conditions)
	}
	if rt.Spec.State != k7v1.SandboxStatePaused {
		t.Fatalf("state was reset: %s", rt.Spec.State)
	}
}

func TestRejectsUnownedPod(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"}}
	r, _ := newReconciler(t, sandbox("sb", "k7-fc"), profile("k7-fc", "fake"), pod)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err == nil {
		t.Fatal("a pod that the sandbox does not own must be an error")
	}
}

func TestStatusWhenCapabilitiesAreMissing(t *testing.T) {
	sb := sandbox("sb", "k7-fc")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sb",
			Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       "sb",
				UID:        sb.UID,
				Controller: boolPtr(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
	r, c := newReconciler(t, sb, profile("k7-fc", "fake"), pod, node)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "sb"}, &rt); err != nil {
		t.Fatal(err)
	}
	ready := condition(&rt, k7v1.ConditionReady)
	if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != k7v1.ReasonCapabilitiesNotPublished {
		t.Fatalf("condition: %+v", rt.Status.Conditions)
	}
	if rt.Status.Node != "node-a" || len(rt.Status.Capabilities) != 0 {
		t.Fatalf("status: %+v", rt.Status)
	}
}

func TestForkedFromAnnotations(t *testing.T) {
	sb := sandbox("sb", "k7-fc")
	sb.Annotations = map[string]string{
		k7v1.AnnotationForkedFromKind: "SandboxSnapshot",
		k7v1.AnnotationForkedFromName: "base-1",
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       "sb",
				UID:        sb.UID,
				Controller: boolPtr(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue,
		}}},
	}
	pause, err := agent.CapabilityLabel("k7-fc", "pause")
	if err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-a",
		Labels: map[string]string{
			pause:              "true",
			agent.CPUPoolLabel: "fake",
		},
	}}
	r, c := newReconciler(t, sb, profile("k7-fc", "fake"), pod, node)
	key := types.NamespacedName{Namespace: "ns", Name: "sb"}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), key, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.ForkedFrom == nil || rt.Status.ForkedFrom.Kind != "SandboxSnapshot" || rt.Status.ForkedFrom.Name != "base-1" {
		t.Fatalf("forkedFrom: %+v", rt.Status.ForkedFrom)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), key, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.ForkedFrom == nil || rt.Status.ForkedFrom.Kind != "SandboxSnapshot" || rt.Status.ForkedFrom.Name != "base-1" {
		t.Fatalf("forkedFrom after a second reconcile: %+v", rt.Status.ForkedFrom)
	}

	plain := sandbox("plain", "k7-fc")
	kept := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name: "plain", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       "plain",
				UID:        plain.UID,
				Controller: boolPtr(true),
			}},
		},
		Status: k7v1.SandboxRuntimeStatus{
			ForkedFrom: &k7v1.ObjectReference{Kind: "Sandbox", Name: "earlier"},
		},
	}
	r, c = newReconciler(t, plain, profile("k7-fc", "fake"), kept)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "plain"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "plain"}, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.ForkedFrom == nil || rt.Status.ForkedFrom.Kind != "Sandbox" || rt.Status.ForkedFrom.Name != "earlier" {
		t.Fatalf("forkedFrom was cleared: %+v", rt.Status.ForkedFrom)
	}

	half := sandbox("half", "k7-fc")
	half.Annotations = map[string]string{k7v1.AnnotationForkedFromKind: "Sandbox"}
	r, _ = newReconciler(t, half, profile("k7-fc", "fake"))
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "half"}}); err == nil {
		t.Fatal("one forked-from annotation must be an error")
	}
}

func condition(rt *k7v1.SandboxRuntime, typ string) *metav1.Condition {
	for i := range rt.Status.Conditions {
		if rt.Status.Conditions[i].Type == typ {
			return &rt.Status.Conditions[i]
		}
	}
	return nil
}

func boolPtr(v bool) *bool {
	return &v
}
