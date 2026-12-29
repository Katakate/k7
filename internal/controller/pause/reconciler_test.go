// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package pause

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

type stubDriver struct {
	pause, resume, rollback int
	duringPause             func()
	pauseErr                error
}

func (s *stubDriver) Pause(context.Context, string) error {
	s.pause++
	if s.duringPause != nil {
		s.duringPause()
	}
	return s.pauseErr
}

func (s *stubDriver) Resume(context.Context, string) error {
	s.resume++
	return nil
}

func (s *stubDriver) Rollback(context.Context, string, string) error {
	s.rollback++
	return nil
}

func TestPauseAndResumeCallTheDriverOnce(t *testing.T) {
	drv := &stubDriver{}
	r, c := newPauseReconciler(t, drv, runtimeObject(k7v1.SandboxStatePaused))
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.pause != 1 || drv.resume != 0 {
		t.Fatalf("calls pause=%d resume=%d", drv.pause, drv.resume)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.pause != 1 {
		t.Fatalf("pause called again: %d", drv.pause)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), req.NamespacedName, &rt); err != nil {
		t.Fatal(err)
	}
	if got := findCond(rt.Status.Conditions, k7v1.ConditionPaused); got == nil || got.Status != metav1.ConditionTrue || got.Reason != k7v1.ReasonPaused {
		t.Fatalf("paused: %+v", rt.Status.Conditions)
	}

	rt.Spec.State = k7v1.SandboxStateRunning
	if err := c.Update(context.Background(), &rt); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.resume != 1 {
		t.Fatalf("resume calls: %d", drv.resume)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.resume != 1 {
		t.Fatalf("resume called again: %d", drv.resume)
	}
	if err := c.Get(context.Background(), req.NamespacedName, &rt); err != nil {
		t.Fatal(err)
	}
	if got := findCond(rt.Status.Conditions, k7v1.ConditionPaused); got == nil || got.Status != metav1.ConditionFalse || got.Reason != k7v1.ReasonRunning {
		t.Fatalf("running: %+v", rt.Status.Conditions)
	}
}

// The VM is parked, but the record of it is lost. Going back to Running
// must still resume the VM instead of only reporting Running.
func TestRunningAfterALostPauseResultResumes(t *testing.T) {
	ctx := context.Background()
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	setRunning := func(t *testing.T, c client.Client) {
		t.Helper()
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, req.NamespacedName, &rt); err != nil {
			t.Fatal(err)
		}
		rt.Spec.State = k7v1.SandboxStateRunning
		if err := c.Update(ctx, &rt); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name     string
		pauseErr error
		loseTrue bool
	}{
		{name: "pause timed out after it took effect", pauseErr: context.DeadlineExceeded},
		{name: "status write conflicted", loseTrue: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			drv := &stubDriver{pauseErr: tc.pauseErr}
			r, c := newPauseReconciler(t, drv, runtimeObject(k7v1.SandboxStatePaused))
			lose := false
			r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if lose {
						return errors.New("conflict")
					}
					return cl.SubResource(sub).Update(ctx, obj, opts...)
				},
			})
			drv.duringPause = func() { lose = tc.loseTrue; setRunning(t, c) }
			if _, err := r.Reconcile(ctx, req); err == nil {
				t.Fatal("the lost pause result was not reported")
			}
			lose = false
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatal(err)
			}
			if drv.pause != 1 || drv.resume != 1 {
				t.Fatalf("calls pause=%d resume=%d", drv.pause, drv.resume)
			}
		})
	}
}

func TestPauseIsNotCalledWhenItCannotBeRecorded(t *testing.T) {
	drv := &stubDriver{}
	r, c := newPauseReconciler(t, drv, runtimeObject(k7v1.SandboxStatePaused))
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			return errors.New("conflict")
		},
	})
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	if _, err := r.Reconcile(context.Background(), req); err == nil || drv.pause != 0 {
		t.Fatalf("err=%v pause calls=%d", err, drv.pause)
	}
}

func TestPauseWithoutCapabilityDoesNotCallTheDriver(t *testing.T) {
	drv := &stubDriver{}
	rt := runtimeObject(k7v1.SandboxStatePaused)
	rt.Status.Capabilities = []string{"snapshot"}
	r, c := newPauseReconciler(t, drv, rt)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.pause != 0 {
		t.Fatalf("pause calls: %d", drv.pause)
	}
	var got k7v1.SandboxRuntime
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionPaused)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != k7v1.ReasonCapabilityMissing {
		t.Fatalf("condition: %+v", got.Status.Conditions)
	}
}

func TestRollbackClearsTheRequest(t *testing.T) {
	drv := &stubDriver{}
	rt := runtimeObject(k7v1.SandboxStateRunning)
	rt.Spec.RollbackTo = &corev1.LocalObjectReference{Name: "cut"}
	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Status: k7v1.SandboxSnapshotStatus{
			Phase:       k7v1.SnapshotPhaseReady,
			KeyframeID:  "kf-1",
			AvailableOn: []string{"node-a"},
		},
	}
	r, c := newPauseReconciler(t, drv, rt, snap)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.rollback != 1 {
		t.Fatalf("rollback calls: %d", drv.rollback)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.rollback != 1 {
		t.Fatalf("rollback called again: %d", drv.rollback)
	}
	var got k7v1.SandboxRuntime
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.RollbackTo != nil {
		t.Fatalf("rollbackTo was not cleared: %+v", got.Spec.RollbackTo)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionRolledBack)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != k7v1.ReasonRolledBack {
		t.Fatalf("rolled back: %+v", got.Status.Conditions)
	}
}

func TestRollbackRefusesASnapshotOnAnotherNode(t *testing.T) {
	drv := &stubDriver{}
	rt := runtimeObject(k7v1.SandboxStateRunning)
	rt.Spec.RollbackTo = &corev1.LocalObjectReference{Name: "cut"}
	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Status: k7v1.SandboxSnapshotStatus{
			Phase:       k7v1.SnapshotPhaseReady,
			KeyframeID:  "kf-1",
			AvailableOn: []string{"node-b"},
		},
	}
	r, c := newPauseReconciler(t, drv, rt, snap)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.rollback != 0 {
		t.Fatalf("rollback calls: %d", drv.rollback)
	}
	var got k7v1.SandboxRuntime
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionRolledBack)
	if cond == nil || cond.Reason != k7v1.ReasonSnapshotNotLocal {
		t.Fatalf("condition: %+v", got.Status.Conditions)
	}
	if got.Spec.RollbackTo == nil {
		t.Fatal("a refused rollback must keep the request")
	}
}

func newPauseReconciler(t *testing.T, drv Driver, objs ...client.Object) (*Reconciler, client.Client) {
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
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&k7v1.SandboxRuntime{}, &k7v1.SandboxSnapshot{}).
		WithObjects(append(objs, sandboxObject(), podObject())...).
		Build()
	return &Reconciler{Client: c, Driver: drv, NodeName: "node-a", RPCTimeout: time.Second}, c
}

func runtimeObject(state k7v1.SandboxState) *k7v1.SandboxRuntime {
	return &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: state, NodeName: "node-a", PodName: "sb"},
		Status: k7v1.SandboxRuntimeStatus{
			Node:         "node-a",
			RuntimeClass: "k7-fc",
			Driver:       "fake",
			Capabilities: []string{"pause", "snapshot", "rollback"},
		},
	}
}

func sandboxObject() *sandboxv1.Sandbox {
	return &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns", UID: "uid-sb"},
	}
}

func podObject() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb", Namespace: "ns", UID: "pod-1",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       "sb",
				UID:        "uid-sb",
				Controller: boolPtr(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
	}
}

func findCond(list []metav1.Condition, typ string) *metav1.Condition {
	for i := range list {
		if list[i].Type == typ {
			return &list[i]
		}
	}
	return nil
}

func boolPtr(v bool) *bool { return &v }
