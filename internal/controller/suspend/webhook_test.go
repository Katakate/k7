// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package suspend

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func TestSuspendedWithoutASnapshotIsDenied(t *testing.T) {
	class := "k7-fc"
	sb := sandboxWithClass(class)
	profile := &k7v1.RuntimeProfile{ObjectMeta: metav1.ObjectMeta{Name: class}, Spec: k7v1.RuntimeProfileSpec{Driver: "fake", DefaultSnapshotClass: "local"}}
	since := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	rt := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning, NodeName: "node-a", PodName: "sb"},
		Status:     k7v1.SandboxRuntimeStatus{RuntimeClass: class, Capabilities: []string{"snapshot", "suspend"}},
	}
	c := newClient(t, profile, sb, rt)
	v := &Validator{Client: c}
	old := sb.DeepCopy()
	next := sb.DeepCopy()
	next.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	_, err := v.ValidateUpdate(context.Background(), old, next)
	if err == nil || !strings.Contains(err.Error(), "create the snapshot first") {
		t.Fatalf("missing snapshot: %v", err)
	}
	rt.Status.SuspendSnapshot = "missing"
	rt.Status.SuspendSince = since
	if err := c.Status().Update(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	if _, err := v.ValidateUpdate(context.Background(), old, next); err == nil || !strings.Contains(err.Error(), "create the snapshot first") {
		t.Fatalf("absent snapshot object: %v", err)
	}
	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns", CreationTimestamp: metav1.Now()},
		Spec:       k7v1.SandboxSnapshotSpec{Source: k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: "sb"}}, SnapshotClassName: "local", Purpose: k7v1.SnapshotPurposeSuspend},
		Status:     k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhasePending},
	}
	if err := c.Create(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	rt.Status.SuspendSnapshot = snap.Name
	if err := c.Status().Update(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	if _, err := v.ValidateUpdate(context.Background(), old, next); err == nil || !strings.Contains(err.Error(), "create the snapshot first") {
		t.Fatalf("pending snapshot: %v", err)
	}
	snap.Status.Phase = k7v1.SnapshotPhaseReady
	snap.Status.KeyframeID = "kf-1"
	if err := c.Status().Update(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	if _, err := v.ValidateUpdate(context.Background(), old, next); err == nil || !strings.Contains(err.Error(), "Paused") {
		t.Fatalf("runtime not paused: %v", err)
	}
	rt.Spec.State = k7v1.SandboxStatePaused
	if err := c.Update(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(rt), rt); err != nil {
		t.Fatal(err)
	}
	rt.Status.SuspendSnapshot = snap.Name
	rt.Status.SuspendSince = since
	rt.Status.Capabilities = []string{"snapshot", "suspend"}
	rt.Status.Conditions = []metav1.Condition{{Type: k7v1.ConditionPaused, Status: metav1.ConditionTrue, Reason: k7v1.ReasonPaused}}
	if err := c.Status().Update(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	if _, err := v.ValidateUpdate(context.Background(), old, next); err == nil || !strings.Contains(err.Error(), "pod template") {
		t.Fatalf("template not marked: %v", err)
	}
	next.Spec.PodTemplate.Spec.NodeName = "node-a"
	next.Spec.PodTemplate.ObjectMeta.Annotations = map[string]string{k7v1.AnnotationForkOf: "kf-1", k7v1.AnnotationResume: "kf-1"}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(rt), rt); err != nil {
		t.Fatal(err)
	}
	rt.Status.Capabilities = []string{"snapshot"}
	if err := c.Status().Update(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	_, err = v.ValidateUpdate(context.Background(), old, next)
	if err == nil || !strings.Contains(err.Error(), "not proven to survive destruction of the pod sandbox on k7d") {
		t.Fatalf("missing suspend capability: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(rt), rt); err != nil {
		t.Fatal(err)
	}
	rt.Status.Capabilities = []string{"snapshot", "suspend"}
	if err := c.Status().Update(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	if _, err := v.ValidateUpdate(context.Background(), old, next); err != nil {
		t.Fatal(err)
	}
	other := sandboxWithClass("runc")
	other.Name = "plain"
	otherNext := other.DeepCopy()
	otherNext.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	if _, err := v.ValidateUpdate(context.Background(), other, otherNext); err != nil {
		t.Fatalf("non-k7 sandbox: %v", err)
	}
}

func sandboxWithClass(class string) *sandboxv1.Sandbox {
	return &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns", UID: "uid-sb"},
		Spec: sandboxv1.SandboxSpec{SandboxBlueprint: sandboxv1.SandboxBlueprint{PodTemplate: sandboxv1.PodTemplate{
			Spec: corev1.PodSpec{RuntimeClassName: &class, Containers: []corev1.Container{{Name: "pause", Image: "registry.k8s.io/pause:3.10"}}},
		}}},
	}
}

func newClient(t *testing.T, objs ...client.Object) client.Client {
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
	return fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&k7v1.SandboxRuntime{}, &k7v1.SandboxSnapshot{}).WithObjects(objs...).Build()
}
