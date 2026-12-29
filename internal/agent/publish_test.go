// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package agent

import (
	"context"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/Katakate/k7/internal/driverapi"
)

func TestPublishSetsLabelsAndDropsStaleOnes(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	stale, err := CapabilityLabel("k7-fc", "migrate")
	if err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "node-a",
		Labels: map[string]string{stale: "true"},
	}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()
	resp := &driverapi.GetCapabilitiesResponse{Runtimes: []*driverapi.RuntimeCapabilities{{
		RuntimeClass: "k7-fc",
		CpuPool:      "fake",
		Capabilities: []string{"pause", "snapshot"},
	}}}
	changed, err := Publish(context.Background(), c, "node-a", resp)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("expected a label change")
	}
	var got corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: "node-a"}, &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got.Labels[stale]; ok {
		t.Fatalf("stale label kept: %v", got.Labels)
	}
	pause, err := CapabilityLabel("k7-fc", "pause")
	if err != nil {
		t.Fatal(err)
	}
	if got.Labels[pause] != "true" || got.Labels[CPUPoolLabel] != "fake" {
		t.Fatalf("labels: %v", got.Labels)
	}
	changed, err = Publish(context.Background(), c, "node-a", resp)
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Fatal("second publish must be a no-op")
	}
}

func Publish(ctx context.Context, c client.Client, nodeName string, resp *driverapi.GetCapabilitiesResponse) (bool, error) {
	desired, err := labelsOf(resp)
	if err != nil {
		return false, err
	}
	return publishMap(ctx, c, nodeName, desired)
}
