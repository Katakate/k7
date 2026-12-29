// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package placement

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
)

func TestAssignsSnapshotToRuntimeNode(t *testing.T) {
	s := runtime.NewScheme()
	if err := k7v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	rt := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning, NodeName: "node-a", PodName: "sb"},
	}
	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: "sb"}},
			SnapshotClassName: "local",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(rt, snap).Build()
	r := &Reconciler{Client: c}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}); err != nil {
		t.Fatal(err)
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(snap), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.NodeName != "node-a" {
		t.Fatalf("nodeName %q", got.Spec.NodeName)
	}
	// The sandbox moves. The files of its finished snapshot do not.
	got.Status.KeyframeID, rt.Spec.NodeName = "snap-1", "node-b"
	for _, obj := range []client.Object{&got, rt} {
		if err := c.Update(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(snap), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.NodeName != "node-a" {
		t.Fatalf("after the move: nodeName %q", got.Spec.NodeName)
	}
}

func TestWaitsUntilRuntimeHasNode(t *testing.T) {
	s := runtime.NewScheme()
	if err := k7v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	rt := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning},
	}
	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: "sb"}},
			SnapshotClassName: "local",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(rt, snap).Build()
	r := &Reconciler{Client: c}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}); err != nil {
		t.Fatal(err)
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(snap), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.NodeName != "" {
		t.Fatalf("nodeName %q", got.Spec.NodeName)
	}
}
