// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package snapshot

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/driverapi"
)

// nodeKeyframes is a driver whose node keeps the keyframes CreateSnapshot
// makes. CreateSnapshot takes a new keyframe on every call, as k7d does, and a
// call can complete on the node and still be reported as failed to the
// controller, as one that timed out after it landed is.
type nodeKeyframes struct {
	stubDriver
	mu        sync.Mutex
	onNode    []string
	made      int
	during    func()
	createErr error
}

func (d *nodeKeyframes) CreateSnapshot(context.Context, string) (*driverapi.CreateSnapshotResponse, error) {
	d.create++
	d.mu.Lock()
	d.made++
	id := fmt.Sprintf("kf-%d", d.made)
	d.onNode = append(d.onNode, id)
	d.mu.Unlock()
	if d.during != nil {
		d.during()
	}
	if d.createErr != nil {
		return nil, d.createErr
	}
	return &driverapi.CreateSnapshotResponse{
		KeyframeId:    id,
		ContentDigest: d.resp.GetContentDigest(),
		MemoryBytes:   d.resp.GetMemoryBytes(),
		DiskBytes:     d.resp.GetDiskBytes(),
		CpuPool:       d.resp.GetCpuPool(),
	}, nil
}

func (d *nodeKeyframes) DeleteSnapshot(_ context.Context, keyframe string) error {
	d.del++
	d.mu.Lock()
	defer d.mu.Unlock()
	for i, id := range d.onNode {
		if id == keyframe {
			d.onNode = append(d.onNode[:i], d.onNode[i+1:]...)
			return nil
		}
	}
	return status.Error(codes.NotFound, "keyframe "+keyframe+" not found")
}

// put records a keyframe another writer made on the node.
func (d *nodeKeyframes) put(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.onNode = append(d.onNode, id)
}

func (d *nodeKeyframes) keyframes() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.onNode...)
}

// unrecorded returns the keyframes on the node that no SandboxSnapshot names.
func unrecorded(t *testing.T, c client.Client, drv *nodeKeyframes) []string {
	t.Helper()
	ctx := context.Background()
	var list k7v1.SandboxSnapshotList
	if err := c.List(ctx, &list); err != nil {
		t.Fatal(err)
	}
	named := map[string]struct{}{}
	for i := range list.Items {
		if id := list.Items[i].Status.KeyframeID; id != "" {
			named[id] = struct{}{}
		}
	}
	var out []string
	for _, id := range drv.keyframes() {
		if _, ok := named[id]; !ok {
			out = append(out, id)
		}
	}
	return out
}

// ready decides the snapshot's status from the copy the reconcile read, then
// writes it onto a second copy from the cache. A keyframe another writer
// records meanwhile is overwritten by the older decision and left with no
// object naming it.
func TestReadyDoesNotOverwriteAKeyframeRecordedAfterTheDecision(t *testing.T) {
	ctx := context.Background()
	drv := &nodeKeyframes{stubDriver: stubDriver{resp: readySnapshot()}}
	r, c := newSnapshotReconciler(t, drv, snapshotObject())
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	// The finalizer is stored first.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	// While this reconcile's CreateSnapshot runs, another writer records a
	// keyframe of its own: a newer state than the copy this one decided from.
	drv.during = func() {
		drv.during = nil
		var got k7v1.SandboxSnapshot
		if err := c.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatal(err)
		}
		drv.put("kf-2")
		now := metav1.Now()
		got.Status.Phase = k7v1.SnapshotPhaseReady
		got.Status.KeyframeID = "kf-2"
		got.Status.ContentDigest = "sha256:two"
		got.Status.ReadyAt = &now
		if err := c.Status().Update(ctx, &got); err != nil {
			t.Fatal(err)
		}
	}
	// A fixed reconciler refuses a write whose copy has moved on with a
	// conflict, so a conflict is not a failure of the test.
	if _, err := r.Reconcile(ctx, req); err != nil && !apierrors.IsConflict(err) {
		t.Fatal(err)
	}

	var got k7v1.SandboxSnapshot
	if err := c.Get(ctx, req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.KeyframeID != "kf-2" {
		t.Fatalf("ready decided from a copy from before kf-2 was recorded and replaced it with %q, leaving %v on the node with no object naming it", got.Status.KeyframeID, unrecorded(t, c, drv))
	}
}

// A CreateSnapshot that times out in the controller but completes on the node
// leaves a keyframe that no object records: the reconcile returns the error
// without deleting it, and every retry makes another one.
func TestATimedOutCreateSnapshotLeavesNoUnrecordedKeyframe(t *testing.T) {
	// The keyframe's id is only in the reply that was lost.
	t.Skip("needs a decision: CreateSnapshotRequest must carry a name for the keyframe")
	ctx := context.Background()
	drv := &nodeKeyframes{
		stubDriver: stubDriver{resp: readySnapshot()},
		createErr:  status.Error(codes.DeadlineExceeded, "CreateSnapshot: rpc error: code = DeadlineExceeded desc = context deadline exceeded"),
	}
	r, c := newSnapshotReconciler(t, drv, snapshotObject())
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	// The call landed on the node and the controller gave up on it; every
	// retry makes another keyframe.
	for range 2 {
		_, _ = r.Reconcile(ctx, req)
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(ctx, req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.KeyframeID != "" || got.Status.Phase == k7v1.SnapshotPhaseReady {
		t.Fatalf("premise: the snapshot recorded keyframe %q", got.Status.KeyframeID)
	}
	if left := unrecorded(t, c, drv); len(left) != 0 {
		t.Fatalf("a CreateSnapshot that timed out in the controller and completed on the node left %d keyframe(s) that no object records: %v", len(left), left)
	}
}
