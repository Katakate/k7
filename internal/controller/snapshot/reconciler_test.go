// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/mover"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

type stubDriver struct {
	create, del, export, imp int
	resp                     *driverapi.CreateSnapshotResponse
	delNodes                 []string
	delErr                   error
	delNoDeadline            bool
	createErr                error
}

func (s *stubDriver) CreateSnapshot(context.Context, string) (*driverapi.CreateSnapshotResponse, error) {
	s.create++
	return s.resp, s.createErr
}

func (s *stubDriver) DeleteSnapshot(ctx context.Context, _ string) error {
	s.del++
	if _, ok := ctx.Deadline(); !ok {
		s.delNoDeadline = true
	}
	s.delNodes = append(s.delNodes, agent.NodeOf(ctx))
	return s.delErr
}

func (s *stubDriver) ExportBundle(_ context.Context, keyframe, dir string) (string, int64, error) {
	s.export++
	if s.resp == nil || keyframe == "" || dir == "" {
		return "", 0, context.Canceled
	}
	body, err := json.Marshal(map[string]string{"keyframeID": keyframe, "digest": s.resp.GetContentDigest(), "cpuPool": s.resp.GetCpuPool()})
	if err != nil {
		return "", 0, err
	}
	if err := os.WriteFile(filepath.Join(dir, "bundle.json"), body, 0o644); err != nil {
		return "", 0, err
	}
	return s.resp.GetContentDigest(), int64(len(body)), nil
}

func (s *stubDriver) Mkdir(_ context.Context, path string) error {
	return os.MkdirAll(path, 0o755)
}
func (s *stubDriver) Copy(_ context.Context, src, dst string) (int64, error) {
	return mover.Copy(src, dst, "node-a", "node-a")
}
func (s *stubDriver) ImportBundle(_ context.Context, dir, digest string) (string, string, error) {
	s.imp++
	raw, err := os.ReadFile(filepath.Join(dir, "bundle.json"))
	if err != nil {
		return "", "", err
	}
	var body struct {
		KeyframeID string `json:"keyframeID"`
		Digest     string `json:"digest"`
		CPUPool    string `json:"cpuPool"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return "", "", err
	}
	if body.Digest != digest || body.KeyframeID == "" || body.CPUPool == "" {
		return "", "", context.Canceled
	}
	return body.KeyframeID, body.CPUPool, nil
}

func TestCreateSnapshotOnce(t *testing.T) {
	drv := &stubDriver{resp: &driverapi.CreateSnapshotResponse{
		KeyframeId: "kf-1", ContentDigest: "sha256:abc", MemoryBytes: 4096, DiskBytes: 8192, CpuPool: "fake",
	}}
	r, c := newSnapshotReconciler(t, drv, snapshotObject())
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.create != 0 {
		t.Fatal("create ran before the finalizer was stored")
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.create != 1 {
		t.Fatalf("create calls: %d", drv.create)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.create != 1 {
		t.Fatalf("create called again: %d", drv.create)
	}
	var snap k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Status.Phase != k7v1.SnapshotPhaseReady || snap.Status.KeyframeID != "kf-1" || snap.Status.ContentDigest != "sha256:abc" {
		t.Fatalf("status: %+v", snap.Status)
	}
	if snap.Status.MemoryBytes != 4096 || snap.Status.DiskBytes != 8192 || snap.Status.CPUPool != "fake" {
		t.Fatalf("sizes: %+v", snap.Status)
	}
	if len(snap.Status.AvailableOn) != 1 || snap.Status.AvailableOn[0] != "node-a" || snap.Status.ReadyAt == nil {
		t.Fatalf("local copy: %+v", snap.Status)
	}
}

// The node call is refused without a deadline, so the cleanup needs one.
func TestUnrecordedSnapshotIsDeletedWithADeadline(t *testing.T) {
	drv := &stubDriver{resp: &driverapi.CreateSnapshotResponse{KeyframeId: "kf-1", ContentDigest: "sha256:abc", CpuPool: "fake"}}
	r, c := newSnapshotReconciler(t, drv, snapshotObject())
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			return errors.New("conflict")
		},
	})
	if _, err := r.Reconcile(context.Background(), req); err == nil {
		t.Fatal("the lost status write was not reported")
	}
	if drv.create != 1 || drv.del != 1 || drv.delNoDeadline {
		t.Fatalf("create=%d delete=%d without deadline=%v", drv.create, drv.del, drv.delNoDeadline)
	}
}

func TestExportIsRefused(t *testing.T) {
	drv := &stubDriver{resp: &driverapi.CreateSnapshotResponse{KeyframeId: "kf-1", ContentDigest: "sha256:abc", CpuPool: "fake"}}
	snap := snapshotObject()
	snap.Spec.Export = true
	r, c := newSnapshotReconciler(t, drv, snap)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.create != 0 {
		t.Fatalf("export called the driver: %d", drv.create)
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != k7v1.SnapshotPhaseFailed || got.Status.KeyframeID != "" || !strings.Contains(got.Status.Message, "transport") {
		t.Fatalf("status: %+v", got.Status)
	}
}

func TestFileExportRestoresOnThisCluster(t *testing.T) {
	drv := &stubDriver{resp: readySnapshot()}
	dir := t.TempDir()
	snap := snapshotObject()
	snap.Spec.Export = true
	snap.Spec.SnapshotClassName = "files"
	r, c := newSnapshotReconciler(t, drv, snap, fileClass(dir), poolNode("fake"))
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	for range 3 {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatal(err)
		}
	}
	if drv.create != 1 || drv.export != 1 {
		t.Fatalf("driver create=%d export=%d", drv.create, drv.export)
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != k7v1.SnapshotPhaseReady || got.Status.Exported == nil || !strings.HasPrefix(got.Status.Exported.Location, "file://") {
		t.Fatalf("export status: %+v", got.Status)
	}
	got.Annotations = map[string]string{k7v1.AnnotationRestoreCluster: "k7"}
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.imp != 1 {
		t.Fatalf("import calls: %d", drv.imp)
	}
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[k7v1.AnnotationRestored] != "k7" || !strings.Contains(got.Status.Message, "restored") {
		t.Fatalf("restore: message=%s annotations=%v", got.Status.Message, got.Annotations)
	}
}

// storeDriver stands for drivers that share one bucket.
type storeDriver struct {
	stubDriver
	stored string
	nodes  []string
}

func (s *storeDriver) ExportBundle(_ context.Context, keyframe, dir string) (string, int64, error) {
	s.stored = dir
	return s.resp.GetContentDigest(), 1, nil
}
func (s *storeDriver) ImportBundle(ctx context.Context, dir, digest string) (string, string, error) {
	if dir != s.stored || digest != s.resp.GetContentDigest() {
		return "", "", errors.New("s3 object is missing")
	}
	s.nodes = append(s.nodes, agent.NodeOf(ctx))
	return filepath.Base(dir), "pool", nil
}

// The write of an export plan is refused when the snapshot has changed since
// it was read. The next attempt takes another one, so the first must go.
func TestARefusedExportPlanLeavesNoSnapshot(t *testing.T) {
	ctx := context.Background()
	class := &k7v1.SnapshotClass{ObjectMeta: metav1.ObjectMeta{Name: "s3"}, Spec: k7v1.SnapshotClassSpec{Provisioner: "fake", Parameters: map[string]string{"transport": "s3"}}}
	snap := snapshotObject()
	snap.Spec.Export, snap.Spec.SnapshotClassName, snap.Finalizers = true, "s3", []string{Finalizer}
	drv := &storeDriver{stubDriver: stubDriver{resp: readySnapshot()}}
	r, c := newSnapshotReconciler(t, drv, snap, class)
	r.Storage = "s3://bucket/k7"
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if o.GetAnnotations()[k7v1.AnnotationExportPlan] == "" {
				return c.Update(ctx, o, opts...)
			}
			return errors.New("conflict")
		},
	})
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)}
	if _, err := r.Reconcile(ctx, req); err == nil {
		t.Fatal("the refused write was not reported")
	}
	if drv.create != 1 || drv.del != 1 || drv.delNoDeadline {
		t.Fatalf("create=%d delete=%d without deadline=%v", drv.create, drv.del, drv.delNoDeadline)
	}
}

// Between the export plan and the status, only the plan names the snapshot.
func TestDeletingAnUnfinishedExportDeletesItsSnapshot(t *testing.T) {
	drv := &stubDriver{}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Finalizers, snap.DeletionTimestamp = []string{Finalizer}, &now
	snap.Annotations = map[string]string{k7v1.AnnotationExportPlan: `{"keyframe":"kf-1"}`}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
	r, _ := newSnapshotReconciler(t, drv, snap, node)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)}); err != nil {
		t.Fatal(err)
	}
	if drv.del != 1 {
		t.Fatalf("deletes = %d", drv.del)
	}
}

func TestS3ExportAndCopies(t *testing.T) {
	ctx := context.Background()
	class := &k7v1.SnapshotClass{ObjectMeta: metav1.ObjectMeta{Name: "s3"}, Spec: k7v1.SnapshotClassSpec{Provisioner: "fake", Parameters: map[string]string{"transport": "s3"}}}
	snap := snapshotObject()
	snap.Spec.Export = true
	snap.Spec.SnapshotClassName = "s3"
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)}
	run := func(storage string) (*Reconciler, client.Client, *storeDriver, *k7v1.SandboxSnapshot) {
		t.Helper()
		drv := &storeDriver{stubDriver: stubDriver{resp: readySnapshot()}}
		r, c := newSnapshotReconciler(t, drv, snap.DeepCopy(), class)
		r.Storage = storage
		for range 3 {
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatal(err)
			}
		}
		var got k7v1.SandboxSnapshot
		if err := c.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatal(err)
		}
		return r, c, drv, &got
	}
	if _, _, drv, got := run(""); got.Status.Phase != k7v1.SnapshotPhaseFailed || !strings.Contains(got.Status.Message, "not stored") || drv.stored != "" {
		t.Fatalf("without object storage: %+v", got.Status)
	}
	r, c, drv, got := run("s3://bucket/k7")
	id := drv.resp.GetKeyframeId()
	if got.Status.Phase != k7v1.SnapshotPhaseReady || got.Status.Exported == nil || got.Status.Exported.Location != "s3://bucket/k7/tenants/"+id || drv.stored != "/var/lib/k7d/exports/"+id {
		t.Fatalf("export: %+v stored %s", got.Status, drv.stored)
	}
	got.Annotations[k7v1.AnnotationCopyTo] = "node-a,node-b,node-c"
	if err := c.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(drv.nodes, []string{"node-b", "node-c"}) || !slices.Equal(got.Status.AvailableOn, []string{"node-a", "node-b", "node-c"}) {
		t.Fatalf("copies ran on %v, status %v", drv.nodes, got.Status.AvailableOn)
	}
	drv.stored = ""
	got.Annotations[k7v1.AnnotationCopyTo] = "node-d"
	if err := c.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err == nil {
		t.Fatal("a failed copy was not retried")
	}
	if err := c.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got.Status.Message, "node-d") || got.Status.Phase != k7v1.SnapshotPhaseReady {
		t.Fatalf("failed copy: %+v", got.Status)
	}
}

func TestDeletingSkipsANodeThatLeftTheCluster(t *testing.T) {
	ctx := context.Background()
	drv := &stubDriver{delErr: errors.New("no agent on this node")}
	snap := snapshotObject()
	snap.Finalizers = []string{Finalizer}
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf", AvailableOn: []string{"node-old"}}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-old"}}
	r, c := newSnapshotReconciler(t, drv, snap, node)
	r.NodeName = ""
	if err := c.Delete(ctx, snap); err != nil {
		t.Fatal(err)
	}
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)}
	if _, err := r.Reconcile(ctx, req); err == nil {
		t.Fatal("gave up on a node that is still in the cluster")
	}
	if err := c.Delete(ctx, node); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, req.NamespacedName, snap); !apierrors.IsNotFound(err) {
		t.Fatalf("snapshot still there: %v", err)
	}
}

func TestAForkSnapshotIsLeftToTheForkController(t *testing.T) {
	drv := &stubDriver{resp: readySnapshot()}
	snap := snapshotObject()
	snap.Spec.Purpose = k7v1.SnapshotPurposeFork
	snap.Finalizers = []string{Finalizer}
	r, _ := newSnapshotReconciler(t, drv, snap)
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)}); err != nil || drv.create != 0 {
		t.Fatalf("create=%d %v", drv.create, err)
	}
}

func TestRestoreRefusesAnotherClusterAndCPUPoolBeforeImport(t *testing.T) {
	drv := &stubDriver{}
	other := readyExported("other-cluster")
	r, c := newSnapshotReconciler(t, drv, other)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.imp != 0 {
		t.Fatal("import ran for another cluster")
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got.Status.Message, "second cluster") {
		t.Fatalf("message: %s", got.Status.Message)
	}

	mismatch := readyExported("k7")
	mismatch.Name = "pool"
	r, c = newSnapshotReconciler(t, drv, mismatch, poolNode("other"))
	req.Name = "pool"
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.imp != 0 {
		t.Fatal("import ran before the cpu pool check")
	}
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got.Status.Message, "refused before download") {
		t.Fatalf("message: %s", got.Status.Message)
	}
}

func TestDeleteSnapshotCallsTheDriver(t *testing.T) {
	drv := &stubDriver{}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-a"}}
	r, c := newSnapshotReconciler(t, drv, snap)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.del != 1 {
		t.Fatalf("delete calls: %d", drv.del)
	}
	var got k7v1.SandboxSnapshot
	err := c.Get(context.Background(), req.NamespacedName, &got)
	if err == nil && len(got.Finalizers) != 0 {
		t.Fatalf("finalizer still present: %v", got.Finalizers)
	}
}

func TestDeleteSkipsACopyOnAnotherNode(t *testing.T) {
	drv := &stubDriver{}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-b"}}
	r, c := newSnapshotReconciler(t, drv, snap)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.del != 0 {
		t.Fatalf("delete calls: %d", drv.del)
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Finalizers) != 1 || got.Finalizers[0] != Finalizer {
		t.Fatalf("finalizer dropped while node-b still holds the snapshot: %v", got.Finalizers)
	}
}

func TestDeleteWhenSpecNodeIsNotInAvailableOn(t *testing.T) {
	drv := &stubDriver{}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Spec.NodeName = "node-b"
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-a"}}
	r, c := newSnapshotReconciler(t, drv, snap)
	r.NodeName = ""
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.del != 1 || len(drv.delNodes) != 1 || drv.delNodes[0] != "node-a" {
		t.Fatalf("delete calls=%d nodes=%v", drv.del, drv.delNodes)
	}
	var got k7v1.SandboxSnapshot
	err := c.Get(context.Background(), req.NamespacedName, &got)
	if err == nil && len(got.Finalizers) != 0 {
		t.Fatalf("finalizer still present: %v", got.Finalizers)
	}
}

func TestDeleteKeepsFinalizerWhenHolderDeleteFails(t *testing.T) {
	drv := &stubDriver{delErr: context.DeadlineExceeded}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Spec.NodeName = "node-b"
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-a"}}
	r, c := newSnapshotReconciler(t, drv, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}, snap)
	r.NodeName = ""
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err == nil {
		t.Fatal("delete succeeded after the holder refused")
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Finalizers) != 1 || got.Finalizers[0] != Finalizer {
		t.Fatalf("finalizer dropped after a failed delete: %v", got.Finalizers)
	}
}

func TestDeleteKeepsFinalizerWhenExportHoldRemains(t *testing.T) {
	drv := &stubDriver{delErr: errors.New("snapshot kf-1 has an export hold; snapshot_export_release it first")}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-a"}}
	r, c := newSnapshotReconciler(t, drv, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}, snap)
	r.NodeName = ""
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err == nil {
		t.Fatal("delete succeeded while the export hold remained")
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Finalizers) != 1 || got.Finalizers[0] != Finalizer {
		t.Fatalf("finalizer dropped while the export hold remained: %v", got.Finalizers)
	}
}

func TestDeleteRemovesFinalizerWhenNoKeyframeIsRecorded(t *testing.T) {
	drv := &stubDriver{}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	r, c := newSnapshotReconciler(t, drv, snap)
	r.NodeName = ""
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.del != 0 {
		t.Fatalf("delete calls: %d", drv.del)
	}
	var got k7v1.SandboxSnapshot
	err := c.Get(context.Background(), req.NamespacedName, &got)
	if err == nil && len(got.Finalizers) != 0 {
		t.Fatalf("finalizer still present: %v", got.Finalizers)
	}
}

func TestDeleteProvesAbsenceOnEveryNodeWhenAvailableOnIsEmpty(t *testing.T) {
	drv := &stubDriver{}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Spec.NodeName = "node-b"
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1"}
	r, c := newSnapshotReconciler(t, drv, snap, poolNode("fake"), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}})
	r.NodeName = ""
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if drv.del != 2 {
		t.Fatalf("delete calls: %d nodes=%v", drv.del, drv.delNodes)
	}
	var got k7v1.SandboxSnapshot
	err := c.Get(context.Background(), req.NamespacedName, &got)
	if err == nil && len(got.Finalizers) != 0 {
		t.Fatalf("finalizer still present: %v", got.Finalizers)
	}
}

func TestDeleteRefusesWhenNoNodeCanProveTheSnapshotIsGone(t *testing.T) {
	drv := &stubDriver{}
	now := metav1.Now()
	snap := snapshotObject()
	snap.Finalizers = []string{Finalizer}
	snap.DeletionTimestamp = &now
	snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1"}
	r, c := newSnapshotReconciler(t, drv, snap)
	r.NodeName = ""
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "cut"}}
	if _, err := r.Reconcile(context.Background(), req); err == nil {
		t.Fatal("finalizer dropped without a node list")
	}
	if drv.del != 0 {
		t.Fatalf("delete calls: %d", drv.del)
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Finalizers) != 1 || got.Finalizers[0] != Finalizer {
		t.Fatalf("finalizer dropped without proof: %v", got.Finalizers)
	}
}

func newSnapshotReconciler(t *testing.T, drv Driver, objs ...client.Object) (*Reconciler, client.Client) {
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
		WithObjects(append(objs, runtimeObject(), sandboxObject(), podObject(), classObject())...).
		Build()
	return &Reconciler{Client: c, Driver: drv, NodeName: "node-a", ClusterName: "k7", StagingDir: t.TempDir(), RPCTimeout: time.Second}, c
}

func snapshotObject() *k7v1.SandboxSnapshot {
	return &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: "sb"}},
			SnapshotClassName: "local",
			NodeName:          "node-a",
		},
	}
}

func runtimeObject() *k7v1.SandboxRuntime {
	return &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning, NodeName: "node-a", PodName: "sb"},
		Status: k7v1.SandboxRuntimeStatus{
			Node: "node-a", RuntimeClass: "k7-fc", Driver: "fake",
			Capabilities: []string{"pause", "snapshot", "rollback", "snapshot-export"},
		},
	}
}

func sandboxObject() *sandboxv1.Sandbox {
	return &sandboxv1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns", UID: "uid-sb"}}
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

func classObject() *k7v1.SnapshotClass {
	return &k7v1.SnapshotClass{
		ObjectMeta: metav1.ObjectMeta{Name: "local"},
		Spec:       k7v1.SnapshotClassSpec{Provisioner: "fake"},
	}
}

func boolPtr(v bool) *bool { return &v }

func readySnapshot() *driverapi.CreateSnapshotResponse {
	return &driverapi.CreateSnapshotResponse{
		KeyframeId: "kf-1", ContentDigest: "sha256:abc", MemoryBytes: 4096, DiskBytes: 8192, CpuPool: "fake",
	}
}

func fileClass(path string) *k7v1.SnapshotClass {
	return &k7v1.SnapshotClass{
		ObjectMeta: metav1.ObjectMeta{Name: "files"},
		Spec:       k7v1.SnapshotClassSpec{Provisioner: "fake", Parameters: map[string]string{"transport": "file", "path": path}},
	}
}

func poolNode(pool string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"k7.katakate.org/cpu-pool": pool}}}
}

func readyExported(cluster string) *k7v1.SandboxSnapshot {
	snap := snapshotObject()
	snap.Finalizers = []string{Finalizer}
	snap.Annotations = map[string]string{k7v1.AnnotationRestoreCluster: cluster}
	snap.Status = k7v1.SandboxSnapshotStatus{
		Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", ContentDigest: "sha256:abc", CPUPool: "fake",
		Exported: &k7v1.ExportedStatus{Location: "file:///tmp/missing/bundle.json", At: metav1.Now()},
	}
	return snap
}

func TestTheClassSetsTheDefaultTTL(t *testing.T) {
	for _, tt := range []struct {
		name, class string
		own         *metav1.Duration
		purpose     k7v1.SnapshotPurpose
		deleted     bool
		bad         bool
	}{
		{name: "expired", class: "1h", deleted: true},
		{name: "not yet", class: "3h"},
		{name: "none", class: ""},
		{name: "its own ttl wins", class: "1h", own: &metav1.Duration{Duration: 3 * time.Hour}},
		{name: "suspend", class: "1h", purpose: k7v1.SnapshotPurposeSuspend},
		{name: "wrong", class: "soon", bad: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ready := metav1.NewTime(time.Now().Add(-2 * time.Hour))
			snap := snapshotObject()
			snap.Spec.TTL, snap.Spec.Purpose = tt.own, tt.purpose
			snap.Finalizers = []string{Finalizer}
			snap.Status = k7v1.SandboxSnapshotStatus{Phase: k7v1.SnapshotPhaseReady, KeyframeID: "kf-1", AvailableOn: []string{"node-a"}, ReadyAt: &ready}
			r, c := newSnapshotReconciler(t, &stubDriver{}, snap)
			var class k7v1.SnapshotClass
			if err := c.Get(context.Background(), types.NamespacedName{Name: "local"}, &class); err != nil {
				t.Fatal(err)
			}
			class.Spec.Parameters = map[string]string{"ttl": tt.class}
			if err := c.Update(context.Background(), &class); err != nil {
				t.Fatal(err)
			}
			key := types.NamespacedName{Namespace: "ns", Name: "cut"}
			if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key}); (err != nil) != tt.bad {
				t.Fatal(err)
			}
			var got k7v1.SandboxSnapshot
			err := c.Get(context.Background(), key, &got)
			if gone := err != nil || got.DeletionTimestamp != nil; gone != tt.deleted {
				t.Fatalf("deleted = %v, want %v", gone, tt.deleted)
			}
		})
	}
}

func TestARefusedSnapshotSaysWhy(t *testing.T) {
	drv := &stubDriver{createErr: errors.New("per-node limit reached")}
	r, c := newSnapshotReconciler(t, drv, snapshotObject())
	key := types.NamespacedName{Namespace: "ns", Name: "cut"}
	for range 3 {
		_, _ = r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
	}
	var got k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != "" || got.Status.Message != "retrying: per-node limit reached" {
		t.Fatalf("status %+v", got.Status)
	}
}
