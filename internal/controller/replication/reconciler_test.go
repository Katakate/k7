// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package replication

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

type stubDriver struct {
	add    int
	delta  int
	target string
}

func (s *stubDriver) ReplicaAdd(_ context.Context, podUID, stagingDir, targetNode string) (string, string, error) {
	s.add++
	s.target = targetNode
	if podUID == "" || stagingDir == "" || targetNode == "" {
		return "", "", fmt.Errorf("ReplicaAdd: pod uid, staging dir, and target node are required")
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "replica-add.json"), []byte("bundle"), 0o644); err != nil {
		return "", "", err
	}
	return "kf-1", "sha256:add", nil
}

func (s *stubDriver) ReplicaDelta(_ context.Context, podUID, keyframeID, stagingDir string) (int64, string, error) {
	s.delta++
	if podUID == "" || keyframeID == "" || stagingDir == "" {
		return 0, "", fmt.Errorf("ReplicaDelta: pod uid, keyframe id, and staging dir are required")
	}
	payload := []byte("delta:" + keyframeID)
	if err := os.WriteFile(filepath.Join(stagingDir, "delta.bin"), payload, 0o644); err != nil {
		return 0, "", err
	}
	return int64(len(payload)), "sha256:delta", nil
}

func TestReplicationStagesOnceAndDoesNotInventANode(t *testing.T) {
	drv := &stubDriver{}
	r, c := newReconciler(t, drv, baseObjects()...)
	rt := runtimeWith(k7v1.SandboxStateRunning, &k7v1.ReplicationSpec{Replicas: 1, MaxDeltaMiB: 1, MaxAgeSeconds: 1})
	if err := c.Create(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.add != 1 || drv.delta != 1 || drv.target != "node-a" {
		t.Fatalf("driver add=%d delta=%d target=%s", drv.add, drv.delta, drv.target)
	}
	var got k7v1.SandboxRuntime
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionReplicated)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != k7v1.ReasonSecondNodeRequired || !strings.Contains(cond.Message, "second node") || !strings.Contains(cond.Message, "delta") {
		t.Fatalf("condition: %+v", cond)
	}
	if len(got.Status.Replicas) != 0 {
		t.Fatalf("replicas: %+v", got.Status.Replicas)
	}
}

func TestReplicationWithoutCapabilityDoesNotCallTheDriver(t *testing.T) {
	drv := &stubDriver{}
	r, c := newReconciler(t, drv, baseObjects()...)
	rt := runtimeWith(k7v1.SandboxStateRunning, &k7v1.ReplicationSpec{Replicas: 1, MaxDeltaMiB: 1, MaxAgeSeconds: 1})
	rt.Status.Capabilities = []string{"pause"}
	if err := c.Create(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	if drv.add != 0 || drv.delta != 0 {
		t.Fatalf("driver was called: add=%d delta=%d", drv.add, drv.delta)
	}
}

func TestMigrateRefusesAMissingNodeAndKeepsTheSandbox(t *testing.T) {
	drv := &stubDriver{}
	objs := baseObjects()
	sb := objs[0].(*sandboxv1.Sandbox)
	sb.Annotations = map[string]string{k7v1.AnnotationMigrateTo: "node-b"}
	r, c := newReconciler(t, drv, objs...)
	if err := c.Create(context.Background(), runtimeWith(k7v1.SandboxStateRunning, nil)); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.add != 1 {
		t.Fatalf("migrate did not stage: add=%d", drv.add)
	}
	var got k7v1.SandboxRuntime
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionMigrated)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != k7v1.ReasonSecondNodeRequired || !strings.Contains(cond.Message, "node-b") {
		t.Fatalf("condition: %+v", cond)
	}
	var still sandboxv1.Sandbox
	if err := c.Get(context.Background(), req.NamespacedName, &still); err != nil {
		t.Fatal(err)
	}
	if !still.DeletionTimestamp.IsZero() {
		t.Fatal("migrate deleted the source")
	}
}

func TestPausedSandboxDoesNotReplicate(t *testing.T) {
	drv := &stubDriver{}
	r, c := newReconciler(t, drv, baseObjects()...)
	if err := c.Create(context.Background(), runtimeWith(k7v1.SandboxStatePaused, &k7v1.ReplicationSpec{Replicas: 1, MaxDeltaMiB: 1, MaxAgeSeconds: 1})); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "sb"}}); err != nil {
		t.Fatal(err)
	}
	if drv.add != 0 {
		t.Fatal("paused sandbox called the driver")
	}
}

func newReconciler(t *testing.T, drv Driver, objs ...client.Object) (*Reconciler, client.Client) {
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
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&k7v1.SandboxRuntime{}).WithObjects(objs...).Build()
	return &Reconciler{Client: c, Driver: drv, NodeName: "node-a", StagingDir: t.TempDir(), RPCTimeout: time.Second}, c
}

func baseObjects() []client.Object {
	sb := &sandboxv1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns", UID: "uid-sb"}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "sb", Namespace: "ns", UID: "pod-1",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: "uid-sb", Controller: boolPtr(true),
		}},
	}, Spec: corev1.PodSpec{NodeName: "node-a"}}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"k7.katakate.org/cpu-pool": "fake"}}}
	return []client.Object{sb, pod, node}
}

func runtimeWith(state k7v1.SandboxState, repl *k7v1.ReplicationSpec) *k7v1.SandboxRuntime {
	return &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: state, Replication: repl},
		Status: k7v1.SandboxRuntimeStatus{
			Node: "node-a", RuntimeClass: "k7-fc", Driver: "fake", Capabilities: []string{"replicate", "fork-cross-node"},
		},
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
