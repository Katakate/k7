// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package pause

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
)

// writeCondition decides the Paused condition from the copy the reconcile
// read, then writes it onto a second copy re-read from the cache. The
// resourceVersion check is therefore against the second copy, so a pause
// decided for generation 1 lands on a runtime that already moved to
// generation 2 and overwrites the condition written for it.
func TestWriteConditionKeepsAConditionWrittenForANewerGeneration(t *testing.T) {
	ctx := context.Background()
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	drv := &stubDriver{}
	r, c := newPauseReconciler(t, drv, runtimeObject(k7v1.SandboxStatePaused))
	// The copy this reconcile decides from is generation 1.
	var first k7v1.SandboxRuntime
	if err := c.Get(ctx, req.NamespacedName, &first); err != nil {
		t.Fatal(err)
	}
	first.Generation = 1
	if err := c.Update(ctx, &first); err != nil {
		t.Fatal(err)
	}
	drv.duringPause = func() {
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, req.NamespacedName, &rt); err != nil {
			t.Fatal(err)
		}
		rt.Spec.State = k7v1.SandboxStateRunning
		rt.Generation = 2
		if err := c.Update(ctx, &rt); err != nil {
			t.Fatal(err)
		}
		rt.Status.Conditions = []metav1.Condition{{
			Type: k7v1.ConditionPaused, Status: metav1.ConditionFalse, Reason: k7v1.ReasonRunning,
			Message: "sandbox is running", ObservedGeneration: 2,
		}}
		if err := c.Status().Update(ctx, &rt); err != nil {
			t.Fatal(err)
		}
	}
	// A fixed reconciler refuses a write whose copy has moved on with a
	// conflict, so a conflict is not a failure of the test.
	if _, err := r.Reconcile(ctx, req); err != nil && !apierrors.IsConflict(err) {
		t.Fatal(err)
	}

	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, req.NamespacedName, &rt); err != nil {
		t.Fatal(err)
	}
	cond := findCond(rt.Status.Conditions, k7v1.ConditionPaused)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != k7v1.ReasonRunning || cond.ObservedGeneration != 2 {
		t.Fatalf("the pause decided for generation 1 overwrote the condition written for generation 2: %+v", rt.Status.Conditions)
	}
}
