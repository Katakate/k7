// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package fork

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func TestGroupOfThreeSharesOneCut(t *testing.T) {
	drv := &stubDriver{}
	r, c := newGroupReconciler(t, drv, liveObjects("fork-live")...)
	group := newGroup("team", "private", 3)
	if err := c.Create(context.Background(), group); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "team"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 1 || drv.last.GetCount() != 3 || drv.last.GetPodUid() != "pod-src" {
		t.Fatalf("prepare=%d count=%d uid=%s", drv.prepare, drv.last.GetCount(), drv.last.GetPodUid())
	}
	var got k7v1.SandboxGroup
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.Members) != 3 || got.Status.Node != "node-a" || got.Status.CutAt == nil {
		t.Fatalf("status: %+v", got.Status)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionGrouped)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != k7v1.ReasonGrouped {
		t.Fatalf("grouped: %+v", got.Status.Conditions)
	}
	for i, name := range got.Status.Members {
		if name != fmt.Sprintf("team-%d", i) {
			t.Fatalf("member %d: %s", i, name)
		}
		var child sandboxv1.Sandbox
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: name}, &child); err != nil {
			t.Fatal(err)
		}
		if child.Spec.PodTemplate.ObjectMeta.Annotations["k7.katakate.org/group-protocol"] != "private" {
			t.Fatalf("protocol: %v", child.Spec.PodTemplate.ObjectMeta.Annotations)
		}
		if child.Spec.PodTemplate.ObjectMeta.Annotations["k7.katakate.org/fork-index"] != fmt.Sprintf("%d", i) {
			t.Fatalf("index: %v", child.Spec.PodTemplate.ObjectMeta.Annotations)
		}
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 1 {
		t.Fatalf("second pass cut again: %d", drv.prepare)
	}
}

func TestMissingGroupProtocolFailsInStatus(t *testing.T) {
	drv := &stubDriver{}
	r, c := newGroupReconciler(t, drv, liveObjects("fork-live")...)
	group := newGroup("bare", "", 3)
	if err := c.Create(context.Background(), group); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "bare"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 0 {
		t.Fatalf("driver was called for a group with no protocol: %d", drv.prepare)
	}
	var got k7v1.SandboxGroup
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionGrouped)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != k7v1.ReasonGroupProtocolMissing {
		t.Fatalf("status: %+v", got.Status.Conditions)
	}
	if len(got.Status.Members) != 0 {
		t.Fatalf("members were created: %v", got.Status.Members)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "bare-0"}, &sandboxv1.Sandbox{}); err == nil {
		t.Fatal("missing protocol still created a sandbox")
	}
}

func newGroupReconciler(t *testing.T, drv Driver, objs ...client.Object) (*GroupReconciler, client.Client) {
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
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&k7v1.SandboxGroup{}).WithObjects(objs...).Build()
	return &GroupReconciler{Reconciler: Reconciler{Client: c, Driver: drv, NodeName: "node-a", StagingDir: t.TempDir(), RPCTimeout: time.Second}}, c
}

func newGroup(name, protocol string, count int32) *k7v1.SandboxGroup {
	return &k7v1.SandboxGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec: k7v1.SandboxGroupSpec{
			Source:       k7v1.ForkSource{SandboxRef: &corev1.LocalObjectReference{Name: "src"}},
			Count:        count,
			NameTemplate: name + "-{{.Index}}",
			Protocol:     protocol,
		},
	}
}
