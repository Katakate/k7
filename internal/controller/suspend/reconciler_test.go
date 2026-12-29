// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package suspend

import (
	"context"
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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/controller/pause"
	"github.com/Katakate/k7/internal/controller/snapshot"
	driverfake "github.com/Katakate/k7/internal/driver/fake"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/resume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

type driverWrap struct{ server *driverfake.Server }

func (d driverWrap) CreateSnapshot(ctx context.Context, id string) (*driverapi.CreateSnapshotResponse, error) {
	return d.server.CreateSnapshot(ctx, &driverapi.CreateSnapshotRequest{PodUid: id})
}
func (d driverWrap) PrepareFork(ctx context.Context, req *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error) {
	resp, err := d.server.PrepareFork(ctx, req)
	if err != nil {
		return nil, err
	}
	if node := agent.NodeOf(ctx); node != "" {
		for _, patch := range resp.GetPatches() {
			patch.NodeName = node
		}
	}
	return resp, nil
}
func (d driverWrap) DeleteSnapshot(ctx context.Context, id string) error {
	_, err := d.server.DeleteSnapshot(ctx, &driverapi.DeleteSnapshotRequest{KeyframeId: id})
	return err
}
func (d driverWrap) Pause(ctx context.Context, id string) error {
	_, err := d.server.Pause(ctx, &driverapi.PauseRequest{PodUid: id})
	return err
}
func (d driverWrap) Resume(ctx context.Context, id string) error {
	_, err := d.server.Resume(ctx, &driverapi.ResumeRequest{PodUid: id})
	return err
}
func (d driverWrap) Rollback(ctx context.Context, podUID, keyframeID string) error {
	_, err := d.server.Rollback(ctx, &driverapi.RollbackRequest{PodUid: podUID, KeyframeId: keyframeID})
	return err
}
func (d driverWrap) ExportBundle(ctx context.Context, key, dir string) (string, int64, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", 0, err
	}
	resp, err := d.server.ExportBundle(ctx, &driverapi.ExportBundleRequest{KeyframeId: key, StagingDir: dir})
	if err != nil {
		return "", 0, err
	}
	return resp.GetContentDigest(), resp.GetBytes(), nil
}
func (d driverWrap) ImportBundle(ctx context.Context, dir, digest string) (string, string, error) {
	resp, err := d.server.ImportBundle(ctx, &driverapi.ImportBundleRequest{StagingDir: dir, ContentDigest: digest})
	if err != nil {
		return "", "", err
	}
	return resp.GetKeyframeId(), resp.GetCpuPool(), nil
}
func (d driverWrap) Mkdir(_ context.Context, path string) error { return os.MkdirAll(path, 0o755) }
func (d driverWrap) Copy(context.Context, string, string) (int64, error) {
	return 0, errors.New("not used")
}
func (d driverWrap) ReplicateFork(ctx context.Context, key, sandboxID, podUID, ns, netns string) error {
	_, err := d.server.ReplicateFork(ctx, &driverapi.ReplicateForkRequest{KeyframeId: key, SandboxId: sandboxID, PodUid: podUID, PodNamespace: ns, PodNetns: netns})
	return err
}
func (d driverWrap) PodIdentity(ctx context.Context, podUID string) (string, string, error) {
	resp, err := d.server.PodIdentity(ctx, &driverapi.PodIdentityRequest{PodUid: podUID})
	if err != nil {
		return "", "", err
	}
	return resp.GetSandboxId(), resp.GetPodNetns(), nil
}
func (d driverWrap) PostFork(ctx context.Context, podUID string, fixups *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error) {
	resp, err := d.server.PostFork(ctx, &driverapi.PostForkRequest{PodUid: podUID, Fixups: fixups})
	if err != nil {
		return nil, err
	}
	return resp.GetApplied(), nil
}

func TestAnnotateSnapshotSuspendedRunningRestoresMemory(t *testing.T) {
	ctx := context.Background()
	drv, c, sus, snaps, pauses, sb := newSuspendFixture(t)
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	yes := true
	cycles := []struct {
		podUID string
		pid    int
		memory string
	}{
		{podUID: "pod-1", pid: 4242, memory: "kept-value"},
		{podUID: "pod-2", pid: 4343, memory: "value-two"},
	}
	if err := drv.SetGuest(cycles[0].podUID, cycles[0].pid, cycles[0].memory); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, &pod); err != nil {
		t.Fatal(err)
	}
	for i, cycle := range cycles {
		if i > 0 {
			if err := drv.SetGuest(cycle.podUID, cycle.pid, cycle.memory); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, &pod); err != nil {
				t.Fatal(err)
			}
		}
		podBase := pod.DeepCopy()
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[k7v1.AnnotationGuest] = cycle.memory
		if err := c.Patch(ctx, &pod, client.MergeFrom(podBase)); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, sb); err != nil {
			t.Fatal(err)
		}
		sbBase := sb.DeepCopy()
		if sb.Annotations == nil {
			sb.Annotations = map[string]string{}
		}
		sb.Annotations[k7v1.AnnotationSuspendRequested] = "true"
		if err := c.Patch(ctx, sb, client.MergeFrom(sbBase)); err != nil {
			t.Fatal(err)
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		if rt.Spec.State != k7v1.SandboxStatePaused || rt.Annotations[k7v1.AnnotationSuspendPaused] != "true" {
			t.Fatalf("cycle %d did not pause: state=%s annotations=%v", i+1, rt.Spec.State, rt.Annotations)
		}
		if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		if rt.Status.SuspendIndex < 1 || rt.Status.SuspendSince == "" || rt.Status.SuspendSnapshot != "" {
			t.Fatalf("cycle %d opened wrong: %+v", i+1, rt.Status)
		}
		name := "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)
		if i == 0 {
			stale := &k7v1.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour))},
				Spec: k7v1.SandboxSnapshotSpec{
					Source: k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: "sb"}}, Purpose: k7v1.SnapshotPurposeSuspend, SnapshotClassName: "local", NodeName: "node-a",
				},
			}
			if err := c.Create(ctx, stale); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: name}, stale); err != nil {
				t.Fatal(err)
			}
			if !stale.CreationTimestamp.Time.Before(time.Now().Add(-time.Minute)) {
				t.Fatalf("fake client did not keep the old creation time: %s", stale.CreationTimestamp)
			}
			if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err == nil || !strings.Contains(err.Error(), "before the suspend request") {
				t.Fatalf("old snapshot: %v", err)
			}
			if err := c.Get(ctx, box, &rt); err != nil {
				t.Fatal(err)
			}
			if rt.Status.SuspendIndex != 2 {
				t.Fatalf("refused snapshot did not advance the index: %d", rt.Status.SuspendIndex)
			}
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		snapKey := types.NamespacedName{Namespace: "ns", Name: rt.Status.SuspendSnapshot}
		if rt.Status.SuspendSnapshot == "" {
			snapKey.Name = "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)
		}
		var cut k7v1.SandboxSnapshot
		if err := c.Get(ctx, snapKey, &cut); err != nil {
			t.Fatal(err)
		}
		if cut.Spec.Purpose != k7v1.SnapshotPurposeSuspend {
			t.Fatalf("purpose %s", cut.Spec.Purpose)
		}
		if rt.Status.SuspendSnapshot != "" {
			t.Fatalf("suspendSnapshot was written before the snapshot was Ready: %s", rt.Status.SuspendSnapshot)
		}
		snapReq := reconcile.Request{NamespacedName: snapKey}
		if _, err := snaps.Reconcile(ctx, snapReq); err != nil {
			t.Fatal(err)
		}
		if _, err := snaps.Reconcile(ctx, snapReq); err != nil {
			t.Fatal(err)
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, sb); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, snapKey, &cut); err != nil {
			t.Fatal(err)
		}
		if rt.Status.SuspendSnapshot != "" || !resume.TemplateMarked(sb, "node-a", cut.Status.KeyframeID) {
			t.Fatalf("cycle %d wrote suspendSnapshot before the template was marked: status=%+v template=%v", i+1, rt.Status, sb.Spec.PodTemplate.ObjectMeta.Annotations)
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, sb); err != nil {
			t.Fatal(err)
		}
		if rt.Status.SuspendSnapshot != snapKey.Name || !resume.TemplateMarked(sb, "node-a", cut.Status.KeyframeID) || cut.Annotations[k7v1.AnnotationGuest] != cycle.memory {
			t.Fatalf("cycle %d did not mark then record: status=%+v template=%s guest=%s", i+1, rt.Status, sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf], cut.Annotations[k7v1.AnnotationGuest])
		}
		old := sb.DeepCopy()
		sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
		if _, err := (&Validator{Client: c}).ValidateUpdate(ctx, old, sb); err != nil {
			t.Fatal(err)
		}
		if err := c.Update(ctx, sb); err != nil {
			t.Fatal(err)
		}
		if err := c.Delete(ctx, &pod); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, sb); err != nil {
			t.Fatal(err)
		}
		sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
		if err := c.Update(ctx, sb); err != nil {
			t.Fatal(err)
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		nextUID := "pod-2"
		if i == 1 {
			nextUID = "pod-3"
		}
		if err := c.Get(ctx, box, sb); err != nil {
			t.Fatal(err)
		}
		restored := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "sb", Namespace: "ns", UID: types.UID(nextUID),
			Annotations: sb.Spec.PodTemplate.ObjectMeta.Annotations,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
			}},
		}, Spec: corev1.PodSpec{NodeName: sb.Spec.PodTemplate.Spec.NodeName}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
		if err := c.Create(ctx, restored); err != nil {
			t.Fatal(err)
		}
		if err := drv.Boot(nextUID, restored.Annotations); err != nil {
			t.Fatal(err)
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		if _, err := snaps.Reconcile(ctx, snapReq); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		if rt.Status.SuspendSnapshot != "" || rt.Status.SuspendSince != "" || rt.Spec.State != k7v1.SandboxStateRunning || rt.Annotations[k7v1.AnnotationSuspendPaused] != "" {
			t.Fatalf("cycle %d was not cleared: state=%s status=%+v annotations=%v", i+1, rt.Spec.State, rt.Status, rt.Annotations)
		}
		if err := c.Get(ctx, box, sb); err != nil {
			t.Fatal(err)
		}
		if sb.Annotations[k7v1.AnnotationSuspendRequested] != "" || resume.TemplateMarked(sb, "node-a", cut.Status.KeyframeID) || sb.Spec.PodTemplate.Spec.NodeName != "" {
			t.Fatalf("cycle %d left the template marked: annotations=%v node=%s", i+1, sb.Spec.PodTemplate.ObjectMeta.Annotations, sb.Spec.PodTemplate.Spec.NodeName)
		}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, restored); err != nil {
			t.Fatal(err)
		}
		if restored.Annotations[k7v1.AnnotationGuest] != cycle.memory {
			t.Fatalf("cycle %d restored guest %q", i+1, restored.Annotations[k7v1.AnnotationGuest])
		}
		gotPID, gotMemory, ok := drv.Guest(nextUID)
		if !ok || gotPID != cycle.pid || gotMemory != cycle.memory {
			t.Fatalf("cycle %d vm pid=%d memory=%q ok=%v", i+1, gotPID, gotMemory, ok)
		}
		if err := c.Get(ctx, snapKey, &cut); !apierrors.IsNotFound(err) {
			t.Fatalf("cycle %d snapshot remained: %v phase=%s", i+1, err, cut.Status.Phase)
		}
		pod = *restored
	}
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	plain := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "sb", Namespace: "ns", UID: "pod-4",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
		}},
	}, Spec: corev1.PodSpec{NodeName: "node-a"}}
	if err := c.Create(ctx, plain); err != nil {
		t.Fatal(err)
	}
	if plain.Annotations[k7v1.AnnotationForkOf] != "" || plain.Annotations[k7v1.AnnotationResume] != "" {
		t.Fatalf("replacement pod is a restore target: %v", plain.Annotations)
	}
}

func TestWithdrawnSuspendRequestResumesAndDeletesTheSnapshot(t *testing.T) {
	ctx := context.Background()
	_, c, sus, _, pauses, sb := newSuspendFixture(t)
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	delete(sb.Annotations, k7v1.AnnotationSuspendRequested)
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Spec.State != k7v1.SandboxStateRunning || rt.Status.SuspendSince != "" || rt.Annotations[k7v1.AnnotationSuspendPaused] != "" {
		t.Fatalf("withdrawal left the runtime paused: state=%s status=%+v annotations=%v", rt.Spec.State, rt.Status, rt.Annotations)
	}
	var cut k7v1.SandboxSnapshot
	err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "suspend-uid-sb-1"}, &cut)
	if err == nil && cut.DeletionTimestamp.IsZero() {
		t.Fatal("withdrawal left the snapshot")
	}
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
}

func newSuspendFixture(t *testing.T) (*driverfake.Server, client.Client, *Reconciler, *snapshot.Reconciler, *pause.Reconciler, *sandboxv1.Sandbox) {
	t.Helper()
	drv, err := driverfake.New(driverfake.Config{
		RuntimeClass: "k7-fc", CPUPool: "fake", NodeName: "node-a",
		Capabilities: []string{"pause", "snapshot", "rollback", "fork-snapshot", "suspend"},
	})
	if err != nil {
		t.Fatal(err)
	}
	class := "k7-fc"
	yes := true
	sb := sandboxWithClass(class)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "sb", Namespace: "ns", UID: "pod-1",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
		}},
	}, Spec: corev1.PodSpec{NodeName: "node-a"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	rt := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning, NodeName: "node-a", PodName: "sb"},
		Status: k7v1.SandboxRuntimeStatus{
			RuntimeClass: class, Driver: "fake", Capabilities: []string{"pause", "snapshot", "fork-snapshot", "suspend"},
		},
	}
	profile := &k7v1.RuntimeProfile{ObjectMeta: metav1.ObjectMeta{Name: class}, Spec: k7v1.RuntimeProfileSpec{Driver: "fake", DefaultSnapshotClass: "local"}}
	snapClass := &k7v1.SnapshotClass{ObjectMeta: metav1.ObjectMeta{Name: "local"}, Spec: k7v1.SnapshotClassSpec{Provisioner: "fake"}}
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
	c := stampingClient{fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&k7v1.SandboxRuntime{}, &k7v1.SandboxSnapshot{}, &corev1.Pod{}).WithObjects(sb, pod, rt, profile, snapClass).Build()}
	wrap := driverWrap{server: drv}
	sus := &Reconciler{Client: c, Scheme: s, Driver: wrap, ExportRoot: t.TempDir(), RPCTimeout: time.Second}
	snaps := &snapshot.Reconciler{Client: c, Driver: wrap, NodeName: "node-a", ClusterName: "k7", StagingDir: t.TempDir(), RPCTimeout: time.Second}
	pauses := &pause.Reconciler{Client: c, Driver: wrap, NodeName: "node-a", RPCTimeout: time.Second}
	return drv, c, sus, snaps, pauses, sb
}

type stampingClient struct{ client.Client }

func (s stampingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if obj.GetCreationTimestamp().Time.IsZero() {
		obj.SetCreationTimestamp(metav1.Now())
	}
	return s.Client.Create(ctx, obj, opts...)
}

// answeringClient writes a Sandbox after every patch of it, as agent-sandbox does.
type answeringClient struct{ client.Client }

func (a answeringClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	err := a.Client.Patch(ctx, obj, patch, opts...)
	sb := &sandboxv1.Sandbox{}
	if _, ok := obj.(*sandboxv1.Sandbox); !ok || err != nil {
		return err
	}
	if err := a.Get(ctx, client.ObjectKeyFromObject(obj), sb); err != nil {
		return err
	}
	if sb.Labels == nil {
		sb.Labels = map[string]string{}
	}
	sb.Labels["answered"] = sb.ResourceVersion
	return a.Update(ctx, sb)
}

func TestCrossNodeResumeImportsTheExportedBundle(t *testing.T) {
	ctx := context.Background()
	drv, c, sus, snaps, pauses, sb := newSuspendFixture(t)
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	yes := true
	if err := drv.SetGuest("pod-1", 4242, "kept-value"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	snapKey := types.NamespacedName{Namespace: "ns", Name: "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var cut k7v1.SandboxSnapshot
	if err := c.Get(ctx, snapKey, &cut); err != nil {
		t.Fatal(err)
	}
	if cut.Annotations[k7v1.AnnotationExportDigest] == "" {
		t.Fatal("suspend snapshot was not exported")
	}
	src := filepath.Join(sus.ExportRoot, cut.Status.KeyframeID)
	dst := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(src, "bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "bundle.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
	if sb.Annotations == nil {
		sb.Annotations = map[string]string{}
	}
	sb.Annotations[k7v1.AnnotationResumeOn] = "node-b"
	sb.Annotations[k7v1.AnnotationResumeFrom] = dst
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	if sb.Spec.PodTemplate.Spec.NodeName != "node-b" {
		t.Fatalf("resume template node %s", sb.Spec.PodTemplate.Spec.NodeName)
	}
	if sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf] == "" || sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume] != sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf] {
		t.Fatalf("resume template annotations %v", sb.Spec.PodTemplate.ObjectMeta.Annotations)
	}
	restored := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "sb", Namespace: "ns", UID: "pod-2",
		Annotations: sb.Spec.PodTemplate.ObjectMeta.Annotations,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
		}},
	}, Spec: corev1.PodSpec{NodeName: "node-b"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if err := c.Create(ctx, restored); err != nil {
		t.Fatal(err)
	}
	if restored.Annotations[k7v1.AnnotationResume] != restored.Annotations[k7v1.AnnotationForkOf] || restored.Annotations[k7v1.AnnotationResume] == "" {
		t.Fatalf("created resume pod annotations %v", restored.Annotations)
	}
	if err := c.Get(ctx, snapKey, &cut); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cut.Status.AvailableOn, []string{"node-a", "node-b"}) {
		t.Fatalf("the snapshot would be deleted only on %v", cut.Status.AvailableOn)
	}
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	rt.Spec.NodeName = "node-b"
	rt.Generation++ // the API server counts a change of spec
	if err := c.Update(ctx, &rt); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err == nil || !strings.Contains(err.Error(), "sandbox id") {
		t.Fatalf("missing sandbox id: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, restored); err != nil {
		t.Fatal(err)
	}
	base := restored.DeepCopy()
	if restored.Annotations == nil {
		restored.Annotations = map[string]string{}
	}
	restored.Annotations[k7v1.AnnotationCRISandboxID] = "sandbox-2"
	restored.Annotations[k7v1.AnnotationPodNetns] = "/var/run/netns/pod-2"
	if err := c.Patch(ctx, restored, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	if err := drv.Boot("pod-2", restored.Annotations); err != nil {
		t.Fatal(err)
	}
	sus.Client = answeringClient{c}
	pauses.NodeName = "node-b"
	for range 5 {
		reconcilePause(t, pauses, box)
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil && !apierrors.IsConflict(err) {
			t.Fatal(err)
		}
	}
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.SuspendSnapshot != "" || rt.Spec.State != k7v1.SandboxStateRunning {
		t.Fatalf("cross-node resume left suspend state: %+v", rt.Status)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	if sb.Annotations[k7v1.AnnotationResumeOn] != "" || sb.Annotations[k7v1.AnnotationResumeFrom] != "" {
		t.Fatalf("resume annotations remained: %v", sb.Annotations)
	}
	if resume.TemplateMarked(sb, "node-b", restored.Annotations[k7v1.AnnotationResume]) || sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf] != "" || sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume] != "" {
		t.Fatalf("restore left the template marked: %v", sb.Spec.PodTemplate.ObjectMeta.Annotations)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, restored); err != nil {
		t.Fatal(err)
	}
	base = restored.DeepCopy()
	delete(restored.Annotations, k7v1.AnnotationForkOf)
	delete(restored.Annotations, k7v1.AnnotationResume)
	if err := c.Patch(ctx, restored, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, restored); err != nil {
		t.Fatal(err)
	}
	if restored.Status.Phase != corev1.PodRunning || restored.Spec.NodeName != "node-b" {
		t.Fatalf("dropping create-time restore annotations disturbed the guest: phase=%s node=%s", restored.Status.Phase, restored.Spec.NodeName)
	}
}

func TestSlowExportBundleOutlivesTheRPCTimeout(t *testing.T) {
	ctx := context.Background()
	drv, c, sus, snaps, pauses, sb := newSuspendFixture(t)
	sus.RPCTimeout = 80 * time.Millisecond
	drv.ExportDelay = 350 * time.Millisecond
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	if err := drv.SetGuest("pod-1", 4242, "kept-value"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	snapKey := types.NamespacedName{Namespace: "ns", Name: "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var cut k7v1.SandboxSnapshot
	if err := c.Get(ctx, snapKey, &cut); err != nil {
		t.Fatal(err)
	}
	if cut.Annotations[k7v1.AnnotationExportDigest] == "" {
		t.Fatal("slow export did not record a digest")
	}
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.SuspendSnapshot == "" {
		t.Fatal("suspend snapshot was not recorded")
	}
}

func TestSlowImportBundleOutlivesTheRPCTimeout(t *testing.T) {
	ctx := context.Background()
	drv, c, sus, snaps, pauses, sb := newSuspendFixture(t)
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	if err := drv.SetGuest("pod-1", 4242, "kept-value"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	snapKey := types.NamespacedName{Namespace: "ns", Name: "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var cut k7v1.SandboxSnapshot
	if err := c.Get(ctx, snapKey, &cut); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(sus.ExportRoot, cut.Status.KeyframeID)
	dst := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(src, "bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "bundle.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
	if sb.Annotations == nil {
		sb.Annotations = map[string]string{}
	}
	sb.Annotations[k7v1.AnnotationResumeOn] = "node-b"
	sb.Annotations[k7v1.AnnotationResumeFrom] = dst
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	sus.RPCTimeout = 80 * time.Millisecond
	drv.ImportDelay = 350 * time.Millisecond
	// The in-process fake returns still-running on a short RPC timeout.
	// A real gRPC client instead surfaces DeadlineExceeded after RST_STREAM.
	sus.Driver = deadlineImport{Driver: sus.Driver}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	if sb.Spec.PodTemplate.Spec.NodeName != "node-b" {
		t.Fatalf("slow import resume template node %s", sb.Spec.PodTemplate.Spec.NodeName)
	}
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Annotations[k7v1.AnnotationRestoredSnapshot] == "" {
		t.Fatal("slow import did not record a restored snapshot")
	}
}

type deadlineImport struct{ Driver }

func (d deadlineImport) ImportBundle(ctx context.Context, dir, digest string) (string, string, error) {
	id, pool, err := d.Driver.ImportBundle(ctx, dir, digest)
	if err != nil && (strings.Contains(err.Error(), "still running") || errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded) {
		return "", "", status.Error(codes.DeadlineExceeded, "ImportBundle: rpc error: code = DeadlineExceeded desc = stream terminated by RST_STREAM with error code: CANCEL")
	}
	return id, pool, err
}

func TestCrossNodeResumeDeletesAPodThatStartedTooEarly(t *testing.T) {
	ctx := context.Background()
	drv, c, sus, snaps, pauses, sb := newSuspendFixture(t)
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	yes := true
	if err := drv.SetGuest("pod-1", 4242, "kept-value"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	snapKey := types.NamespacedName{Namespace: "ns", Name: "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var cut k7v1.SandboxSnapshot
	if err := c.Get(ctx, snapKey, &cut); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(sus.ExportRoot, cut.Status.KeyframeID)
	dst := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(src, "bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "bundle.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	if sb.Annotations == nil {
		sb.Annotations = map[string]string{}
	}
	sb.Annotations[k7v1.AnnotationResumeOn] = "node-b"
	sb.Annotations[k7v1.AnnotationResumeFrom] = dst
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	if sb.Spec.PodTemplate.Spec.NodeName != "node-b" {
		t.Fatalf("suspended resume left the template on %s", sb.Spec.PodTemplate.Spec.NodeName)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	// One on the source node, one on the target that started before the
	// template named the imported keyframe.
	for node, anns := range map[string]map[string]string{
		"node-a": sb.Spec.PodTemplate.ObjectMeta.Annotations,
		"node-b": {k7v1.AnnotationForkOf: "snap-source", k7v1.AnnotationResume: "snap-source"},
	} {
		wrong := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "sb", Namespace: "ns", UID: "pod-wrong", Annotations: anns,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
			}},
		}, Spec: corev1.PodSpec{NodeName: node}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
		if err := c.Create(ctx, wrong); err != nil {
			t.Fatal(err)
		}
		if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
			t.Fatal(err)
		}
		err = c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, wrong)
		if err == nil {
			t.Fatalf("the wrong pod on %s stayed", node)
		}
		if !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
	}
}

func TestCrossNodeResumePinsTheTemplateBeforeTheReplacementStarts(t *testing.T) {
	ctx := context.Background()
	drv, c, sus, snaps, pauses, sb := newSuspendFixture(t)
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	yes := true
	if err := drv.SetGuest("pod-1", 4242, "kept-value"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Annotations[k7v1.AnnotationSuspendNode] != "node-a" {
		t.Fatalf("suspend node %q", rt.Annotations[k7v1.AnnotationSuspendNode])
	}
	snapKey := types.NamespacedName{Namespace: "ns", Name: "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var cut k7v1.SandboxSnapshot
	if err := c.Get(ctx, snapKey, &cut); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(sus.ExportRoot, cut.Status.KeyframeID)
	dst := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(src, "bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "bundle.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	if sb.Spec.PodTemplate.Spec.NodeName != "node-a" {
		t.Fatalf("suspend left the template on %s", sb.Spec.PodTemplate.Spec.NodeName)
	}
	if sb.Annotations == nil {
		sb.Annotations = map[string]string{}
	}
	sb.Annotations[k7v1.AnnotationResumeOn] = "node-b"
	sb.Annotations[k7v1.AnnotationResumeFrom] = dst
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	wrong := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "sb", Namespace: "ns", UID: "pod-wrong",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
		}},
	}, Spec: corev1.PodSpec{NodeName: "node-a"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if err := c.Create(ctx, wrong); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	if sb.Spec.PodTemplate.Spec.NodeName != "node-b" {
		t.Fatalf("resume left the template on %s", sb.Spec.PodTemplate.Spec.NodeName)
	}
	err = c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, wrong)
	if err == nil {
		t.Fatalf("replacement started on the source node %s", wrong.Spec.NodeName)
	}
	if !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
}

func TestResumeFillsIdentityFromTheDriverAndFailsWhenItIsMissing(t *testing.T) {
	ctx := context.Background()
	drv, c, sus, snaps, pauses, sb := newSuspendFixture(t)
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	yes := true
	if err := drv.SetGuest("pod-1", 4242, "kept-value"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := pauses.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	snapKey := types.NamespacedName{Namespace: "ns", Name: "suspend-" + string(sb.UID) + "-" + itoa(rt.Status.SuspendIndex)}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := snaps.Reconcile(ctx, reconcile.Request{NamespacedName: snapKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	var cut k7v1.SandboxSnapshot
	if err := c.Get(ctx, snapKey, &cut); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(sus.ExportRoot, cut.Status.KeyframeID)
	dst := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(src, "bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "bundle.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
	if sb.Annotations == nil {
		sb.Annotations = map[string]string{}
	}
	sb.Annotations[k7v1.AnnotationResumeOn] = "node-b"
	sb.Annotations[k7v1.AnnotationResumeFrom] = dst
	if err := c.Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, sb); err != nil {
		t.Fatal(err)
	}
	restored := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "sb", Namespace: "ns", UID: "pod-2",
		Annotations: sb.Spec.PodTemplate.ObjectMeta.Annotations,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
		}},
	}, Spec: corev1.PodSpec{NodeName: "node-b"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if err := c.Create(ctx, restored); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	rt.Spec.NodeName = "node-b"
	if err := c.Update(ctx, &rt); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err == nil || !strings.Contains(err.Error(), "sandbox id") {
		t.Fatalf("missing identity: %v", err)
	}
	if err := drv.Boot("pod-2", restored.Annotations); err != nil {
		t.Fatal(err)
	}
	if _, err := sus.Reconcile(ctx, reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "sb"}, restored); err != nil {
		t.Fatal(err)
	}
	if restored.Annotations[k7v1.AnnotationCRISandboxID] == "" || restored.Annotations[k7v1.AnnotationPodNetns] == "" {
		t.Fatalf("driver identity was not written: %v", restored.Annotations)
	}
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.SuspendSnapshot != "" || rt.Spec.State != k7v1.SandboxStateRunning {
		t.Fatalf("resume with driver identity left suspend state: %+v", rt.Status)
	}
}

func itoa(n int32) string {
	if n < 0 || n > 9 {
		return "out-of-range"
	}
	return string(rune('0' + n))
}

// A pod that replaces a suspended one is not paused for the suspend, but an
// egress hold still pauses it.
func TestAnEgressHoldPausesARestoredPod(t *testing.T) {
	ctx := context.Background()
	for _, hold := range []bool{false, true} {
		_, c, _, _, pauses, sb := newSuspendFixture(t)
		box := client.ObjectKeyFromObject(sb)
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		rt.Spec.State = k7v1.SandboxStatePaused
		rt.Annotations = map[string]string{k7v1.AnnotationSuspendPod: "pod-0"}
		if hold {
			rt.Annotations[k7v1.AnnotationEgressPaused] = "true"
		}
		if err := c.Update(ctx, &rt); err != nil {
			t.Fatal(err)
		}
		reconcilePause(t, pauses, box)
		if err := c.Get(ctx, box, &rt); err != nil {
			t.Fatal(err)
		}
		if got := resume.DriverPaused(&rt); got != hold {
			t.Fatalf("egress hold %v: paused %v", hold, got)
		}
	}
}
