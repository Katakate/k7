// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

//go:build e2e

package e2e

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestOtherRuntimeClassIsCreatedWhileTheControllerIsDown(t *testing.T) {
	if os.Getenv("K7_E2E") != "1" {
		t.Fatal("K7_E2E=1 is required; run test/e2e/kind.sh")
	}
	ctx := context.Background()
	c := e2eClient(t)
	sys := os.Getenv("K7_NAMESPACE")
	if sys == "" {
		t.Fatal("K7_NAMESPACE is required")
	}
	key := types.NamespacedName{Namespace: sys, Name: "k7-controller"}
	var pdb policyv1.PodDisruptionBudget
	if err := c.Get(ctx, key, &pdb); err != nil {
		t.Fatal(err)
	}
	if pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntValue() != 1 {
		t.Fatalf("controller disruption limit: %+v", pdb.Spec)
	}
	waitUntil(t, 60*time.Second, "both controller pods serve the webhook", func() (bool, error) {
		return controllerServing(ctx, c, key, 2)
	})

	t.Cleanup(func() {
		scaleController(t, c, key, 2)
		waitUntil(t, 180*time.Second, "controller restored", func() (bool, error) {
			return controllerServing(context.Background(), c, key, 2)
		})
	})
	scaleController(t, c, key, 0)
	waitUntil(t, 90*time.Second, "controller stopped", func() (bool, error) {
		return controllerServing(ctx, c, key, 0)
	})

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "k7-webhook-down-"}}
	if err := c.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), ns); err != nil {
			t.Errorf("delete namespace: %v", err)
		}
	})
	other := "gvisor"
	if err := c.Create(ctx, newSandbox("other-runtime", ns.Name, &other)); err != nil {
		t.Fatalf("sandbox with runtime class %s: %v", other, err)
	}
	k7fc := "k7-fc"
	err := c.Create(ctx, newSandbox("k7-down", ns.Name, &k7fc))
	if err == nil || !strings.Contains(err.Error(), "k7") {
		t.Fatalf("k7-fc sandbox while the controller is down: %v", err)
	}
}

func scaleController(t *testing.T, c client.Client, key types.NamespacedName, replicas int32) {
	t.Helper()
	retryUpdate(t, func() error {
		var deploy appsv1.Deployment
		if err := c.Get(context.Background(), key, &deploy); err != nil {
			return err
		}
		deploy.Spec.Replicas = &replicas
		return c.Update(context.Background(), &deploy)
	})
}

func controllerServing(ctx context.Context, c client.Client, key types.NamespacedName, want int32) (bool, error) {
	var deploy appsv1.Deployment
	if err := c.Get(ctx, key, &deploy); err != nil {
		return false, err
	}
	if deploy.Spec.Replicas == nil || *deploy.Spec.Replicas != want || deploy.Status.ReadyReplicas != want {
		return false, nil
	}
	var ep corev1.Endpoints
	if err := c.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: "k7-webhook"}, &ep); err != nil {
		return false, err
	}
	ready := 0
	for _, subset := range ep.Subsets {
		ready += len(subset.Addresses)
	}
	if want == 0 {
		return deploy.Status.Replicas == 0 && ready == 0, nil
	}
	return int32(ready) == want, nil
}
