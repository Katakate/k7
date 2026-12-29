// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package fork

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/driverapi"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

type stubDriver struct {
	prepare  int
	post     int
	add      int
	delta    int
	last     *driverapi.PrepareForkRequest
	target   string
	mismatch bool
	refuse   bool
	node     string
}

func (s *stubDriver) PrepareFork(_ context.Context, req *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error) {
	s.prepare++
	s.last = req
	node := s.node
	if node == "" {
		node = "node-a"
	}
	patches := make([]*driverapi.PodPatch, req.GetCount())
	for i := range patches {
		patches[i] = &driverapi.PodPatch{
			Name:        fmt.Sprintf("fork-%d", i),
			NodeName:    node,
			Annotations: stubForkAnnotations(req, i),
		}
	}
	cut := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	return &driverapi.PrepareForkResponse{Patches: patches, CutAt: timestamppb.New(cut)}, nil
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

func (s *stubDriver) PostFork(context.Context, string, *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error) {
	s.post++
	if s.refuse {
		return nil, status.Error(codes.FailedPrecondition, "op post_fork: daemon has no post_fork")
	}
	if s.mismatch {
		return &driverapi.PostForkFixups{}, nil
	}
	return &driverapi.PostForkFixups{Hook: true}, nil
}

func stubForkAnnotations(req *driverapi.PrepareForkRequest, index int) map[string]string {
	anns := map[string]string{"k7.katakate.org/fork-index": fmt.Sprintf("%d", index), k7v1.AnnotationResume: "kf-live"}
	fix := req.GetPostFork()
	if fix.GetReseedRng() {
		anns["k7.katakate.org/reseed-rng"] = "true"
	}
	if fix.GetRegenerateMachineId() {
		anns["k7.katakate.org/regenerate-machine-id"] = "true"
	}
	if fix.GetRegenerateSshHostKeys() {
		anns["k7.katakate.org/regenerate-ssh-host-keys"] = "true"
	}
	return anns
}

func TestSameNodeBatchSharesOneCut(t *testing.T) {
	drv := &stubDriver{}
	r, c := newForkReconciler(t, drv, liveObjects("fork-live")...)
	fork := newFork("batch", 8, k7v1.ForkPlacementSameNode, &k7v1.PostFork{ReseedRNG: true}, &corev1.LocalObjectReference{Name: "src"}, nil)
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "batch"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 1 || drv.post != 0 {
		t.Fatalf("before pods prepare=%d post=%d", drv.prepare, drv.post)
	}
	if drv.last.GetPodUid() != "pod-src" || drv.last.GetKeyframeId() != "" {
		t.Fatalf("live source: %+v", drv.last)
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.Sandboxes) != 8 || got.Status.CutAt == nil {
		t.Fatalf("status: %+v", got.Status)
	}
	seen := map[string]struct{}{}
	for i, name := range got.Status.Sandboxes {
		if name != fmt.Sprintf("batch-%d", i) {
			t.Fatalf("name %d: %s", i, name)
		}
		if _, dup := seen[name]; dup {
			t.Fatalf("duplicate %s", name)
		}
		seen[name] = struct{}{}
		var child sandboxv1.Sandbox
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: name}, &child); err != nil {
			t.Fatal(err)
		}
		if child.Spec.PodTemplate.Spec.NodeName != "node-a" {
			t.Fatalf("node: %s", child.Spec.PodTemplate.Spec.NodeName)
		}
		if child.Annotations[k7v1.AnnotationForkedFromKind] != "Sandbox" || child.Annotations[k7v1.AnnotationForkedFromName] != "src" {
			t.Fatalf("lineage: %v", child.Annotations)
		}
		anns := child.Spec.PodTemplate.ObjectMeta.Annotations
		if anns["k7.katakate.org/fork-index"] != fmt.Sprintf("%d", i) || anns["k7.katakate.org/reseed-rng"] != "true" {
			t.Fatalf("patch: %v", anns)
		}
	}
	var cut k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "fork-" + string(got.UID)}, &cut); err != nil {
		t.Fatalf("the snapshot that the fork took has no object: %v", err)
	}
	if cut.Status.KeyframeID != "kf-live" || cut.Status.Phase != k7v1.SnapshotPhaseReady || cut.Status.AvailableOn[0] != "node-a" || cut.Spec.Purpose != k7v1.SnapshotPurposeFork || len(cut.Finalizers) != 1 {
		t.Fatalf("fork snapshot: %+v", cut)
	}
	// Kubernetes deletes it after the last of these.
	if len(cut.OwnerReferences) != 9 || cut.OwnerReferences[0].Kind != "SandboxFork" || cut.OwnerReferences[8].Name != "batch-7" {
		t.Fatalf("owners: %+v", cut.OwnerReferences)
	}
	for i, name := range got.Status.Sandboxes {
		var child sandboxv1.Sandbox
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: name}, &child); err != nil {
			t.Fatal(err)
		}
		pod := ownedPod(name, child.UID)
		pod.UID = types.UID(fmt.Sprintf("pod-%d", i))
		if err := c.Create(context.Background(), pod); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	// The driver changes the identity of a copy only in PostFork.
	if drv.post != 8 {
		t.Fatalf("PostFork ran for %d of 8 copies", drv.post)
	}
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != k7v1.ReasonForked || got.Status.CutAt == nil {
		t.Fatalf("forked: %+v cut=%v", got.Status.Conditions, got.Status.CutAt)
	}
}

func TestSnapshotForkPassesTheKeyframe(t *testing.T) {
	drv := &stubDriver{}
	objs := liveObjects("fork-snapshot")
	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: "src"}},
			SnapshotClassName: "local",
		},
		Status: k7v1.SandboxSnapshotStatus{
			Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-a"},
		},
	}
	objs = append(objs, snap)
	r, c := newForkReconciler(t, drv, objs...)
	fork := newFork("from-snap", 1, k7v1.ForkPlacementSameNode, nil, nil, &corev1.LocalObjectReference{Name: "cut"})
	fork.Spec.NameTemplate = "from-snap"
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "from-snap"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 1 || drv.last.GetKeyframeId() != "kf-1" || drv.last.GetPodUid() != "" {
		t.Fatalf("prepare=%d request=%+v", drv.prepare, drv.last)
	}
	if drv.post != 0 {
		t.Fatalf("postfork calls: %d", drv.post)
	}
	var child sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "from-snap"}, &child); err != nil {
		t.Fatal(err)
	}
	if child.Annotations[k7v1.AnnotationForkedFromKind] != "SandboxSnapshot" || child.Annotations[k7v1.AnnotationForkedFromName] != "cut" {
		t.Fatalf("lineage: %v", child.Annotations)
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("forked: %+v", got.Status.Conditions)
	}
}

func TestASnapshotForkRunsOnTheNodeItNames(t *testing.T) {
	ctx := context.Background()
	drv := &stubDriver{node: "node-b"}
	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Spec:       k7v1.SandboxSnapshotSpec{Source: k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: "src"}}, SnapshotClassName: "local", NodeName: "node-a"},
		Status:     k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-a"}},
	}
	r, c := newForkReconciler(t, drv, append(liveObjects("fork-snapshot"), snap)...)
	r.NodeName = ""
	fork := newFork("there", 1, k7v1.ForkPlacementSameNode, nil, nil, &corev1.LocalObjectReference{Name: "cut"})
	fork.Spec.NodeName = "node-b"
	if err := c.Create(ctx, fork); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "there"}}
	if _, err := r.Reconcile(ctx, req); err != nil || drv.prepare != 0 {
		t.Fatalf("forked before the snapshot was on node-b: %d %v", drv.prepare, err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(snap), snap); err != nil {
		t.Fatal(err)
	}
	snap.Status.AvailableOn = append(snap.Status.AvailableOn, "node-b")
	if err := c.Status().Update(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	var child sandboxv1.Sandbox
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "there-0"}, &child); err != nil {
		t.Fatal(err)
	}
	if child.Spec.PodTemplate.Spec.NodeName != "node-b" {
		t.Fatalf("node %q", child.Spec.PodTemplate.Spec.NodeName)
	}
}

func TestCrossNodeForkStagesThenRefuses(t *testing.T) {
	drv := &stubDriver{}
	r, c := newForkReconciler(t, drv, append(liveObjects("fork-cross-node"), nodeObject("node-a", "fake"))...)
	fork := newFork("spread", 1, k7v1.ForkPlacementAnyWarmNode, nil, &corev1.LocalObjectReference{Name: "src"}, nil)
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "spread"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 0 || drv.post != 0 || drv.add != 1 || drv.delta != 1 || drv.target != "node-a" {
		t.Fatalf("calls prepare=%d post=%d add=%d delta=%d target=%s", drv.prepare, drv.post, drv.add, drv.delta, drv.target)
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != k7v1.ReasonSecondNodeRequired || got.Status.Sandboxes != nil {
		t.Fatalf("condition: %+v sandboxes=%v", got.Status.Conditions, got.Status.Sandboxes)
	}
	var child sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "spread-0"}, &child); err == nil {
		t.Fatal("cross-node fork created a sandbox on this node")
	}
}

func TestCrossNodeForkDoesNotReachAnotherNode(t *testing.T) {
	drv := &stubDriver{}
	other := nodeObject("node-b", "fake")
	other.Labels["k7.katakate.org/cap.k7-fc.fork-cross-node"] = "true"
	r, c := newForkReconciler(t, drv, append(liveObjects("fork-cross-node"), nodeObject("node-a", "fake"), other)...)
	fork := newFork("away", 1, k7v1.ForkPlacementSpread, nil, &corev1.LocalObjectReference{Name: "src"}, nil)
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "away"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 0 {
		t.Fatal("PrepareFork ran for a node this process cannot reach")
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Reason != k7v1.ReasonSecondNodeRequired || !strings.Contains(cond.Message, "node-b") {
		t.Fatalf("condition: %+v", cond)
	}
}

func TestMissingCapabilityDoesNotCallTheDriver(t *testing.T) {
	drv := &stubDriver{}
	r, c := newForkReconciler(t, drv, liveObjects("snapshot")...)
	fork := newFork("live", 1, k7v1.ForkPlacementSameNode, nil, &corev1.LocalObjectReference{Name: "src"}, nil)
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "live"}}); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 0 {
		t.Fatalf("prepare calls: %d", drv.prepare)
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "live"}, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Reason != k7v1.ReasonCapabilityMissing {
		t.Fatalf("condition: %+v", got.Status.Conditions)
	}
}

func TestRequirePostForkRefusesBeforeTheDriver(t *testing.T) {
	drv := &stubDriver{}
	objs := liveObjects("fork-live")
	for _, obj := range objs {
		profile, ok := obj.(*k7v1.RuntimeProfile)
		if ok {
			profile.Spec.RequirePostFork = []k7v1.PostForkFixup{"reseedRNG"}
		}
	}
	r, c := newForkReconciler(t, drv, objs...)
	fork := newFork("need", 1, k7v1.ForkPlacementSameNode, nil, &corev1.LocalObjectReference{Name: "src"}, nil)
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "need"}}); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 0 {
		t.Fatalf("prepare calls: %d", drv.prepare)
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "need"}, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Reason != k7v1.ReasonPostForkRequired {
		t.Fatalf("condition: %+v", got.Status.Conditions)
	}
}

func TestDuplicateNamesFail(t *testing.T) {
	drv := &stubDriver{}
	r, c := newForkReconciler(t, drv)
	fork := newFork("dup", 2, k7v1.ForkPlacementSameNode, nil, &corev1.LocalObjectReference{Name: "src"}, nil)
	fork.Spec.NameTemplate = "same"
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "dup"}}); err != nil {
		t.Fatal(err)
	}
	if drv.prepare != 0 {
		t.Fatalf("prepare calls: %d", drv.prepare)
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "dup"}, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidName" {
		t.Fatalf("condition: %+v", got.Status.Conditions)
	}
}

func TestPostForkMismatchDoesNotRetry(t *testing.T) {
	for _, drv := range []*stubDriver{{mismatch: true}, {refuse: true}} {
		postForkFailsOnce(t, drv)
	}
}

func postForkFailsOnce(t *testing.T, drv *stubDriver) {
	t.Helper()
	r, c := newForkReconciler(t, drv, liveObjects("fork-live")...)
	fork := newFork("bad", 1, k7v1.ForkPlacementSameNode, &k7v1.PostFork{Hook: true}, &corev1.LocalObjectReference{Name: "src"}, nil)
	fork.Spec.NameTemplate = "bad"
	if err := c.Create(context.Background(), fork); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "bad"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var child sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "bad"}, &child); err != nil {
		t.Fatal(err)
	}
	pod := ownedPod("bad", child.UID)
	pod.UID = "pod-bad"
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.post != 1 {
		t.Fatalf("post calls: %d", drv.post)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.post != 1 || drv.prepare != 1 {
		t.Fatalf("retried prepare=%d post=%d", drv.prepare, drv.post)
	}
	var got k7v1.SandboxFork
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond := findCond(got.Status.Conditions, k7v1.ConditionForked)
	if cond == nil || cond.Reason != k7v1.ReasonPostForkNotApplied || (drv.refuse && !strings.Contains(cond.Message, "post_fork")) {
		t.Fatalf("condition: %+v", got.Status.Conditions)
	}
	// The plan is stored before the condition; a lost condition write must
	// be rewritten from the plan without calling PostFork again.
	want := cond.Message
	got.Status.Conditions = nil
	if err := c.Status().Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	cond = findCond(got.Status.Conditions, k7v1.ConditionForked)
	if drv.post != 1 || cond == nil || cond.Reason != k7v1.ReasonPostForkNotApplied || cond.Message != want {
		t.Fatalf("post=%d after a lost condition write: %+v", drv.post, got.Status.Conditions)
	}
}

func newForkReconciler(t *testing.T, drv Driver, objs ...client.Object) (*Reconciler, client.Client) {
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
		WithStatusSubresource(&k7v1.SandboxFork{}, &k7v1.SandboxSnapshot{}).
		WithObjects(objs...).
		Build()
	return &Reconciler{Client: c, Driver: drv, NodeName: "node-a", StagingDir: t.TempDir(), RPCTimeout: time.Second}, c
}

func nodeObject(name, pool string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		"k7.katakate.org/cpu-pool": pool,
	}}}
}

func liveObjects(capability string) []client.Object {
	class := "k7-fc"
	sb := &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "src", Namespace: "ns", UID: "uid-src"},
		Spec: sandboxv1.SandboxSpec{SandboxBlueprint: sandboxv1.SandboxBlueprint{PodTemplate: sandboxv1.PodTemplate{
			Spec: corev1.PodSpec{
				RuntimeClassName: &class,
				Containers:       []corev1.Container{{Name: "pause", Image: "registry.k8s.io/pause:3.10"}},
			},
		}}},
	}
	pod := ownedPod("src", sb.UID)
	pod.UID = "pod-src"
	rt := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "src", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning, NodeName: "node-a", PodName: "src"},
		Status: k7v1.SandboxRuntimeStatus{
			Node: "node-a", RuntimeClass: class, Driver: "fake", Capabilities: []string{capability},
		},
	}
	profile := &k7v1.RuntimeProfile{
		ObjectMeta: metav1.ObjectMeta{Name: class},
		Spec:       k7v1.RuntimeProfileSpec{Driver: "fake", MemorySharing: k7v1.MemorySharingNamespace},
	}
	return []client.Object{sb, pod, rt, profile}
}

func newFork(name string, count int32, placement k7v1.ForkPlacement, post *k7v1.PostFork, sandboxRef, snapshotRef *corev1.LocalObjectReference) *k7v1.SandboxFork {
	return &k7v1.SandboxFork{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec: k7v1.SandboxForkSpec{
			Source:       k7v1.ForkSource{SandboxRef: sandboxRef, SnapshotRef: snapshotRef},
			Count:        count,
			NameTemplate: name + "-{{.Index}}",
			Placement:    placement,
			NodeName:     "node-a",
			PostFork:     post,
		},
	}
}

func ownedPod(name string, owner types.UID) *corev1.Pod {
	yes := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(),
				Kind:       "Sandbox",
				Name:       name,
				UID:        owner,
				Controller: &yes,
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
