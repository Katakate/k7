// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package suspend

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/conditions"
	"github.com/Katakate/k7/internal/driver/exportwait"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/podref"
	"github.com/Katakate/k7/internal/resume"
)

const WebhookPath = "/validate-k7-suspend"

type Driver interface {
	PrepareFork(ctx context.Context, req *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error)
	PostFork(ctx context.Context, podUID string, fixups *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error)
	ExportBundle(ctx context.Context, keyframeID, stagingDir string) (string, int64, error)
	ImportBundle(ctx context.Context, stagingDir, digest string) (string, string, error)
	ReplicateFork(ctx context.Context, keyframeID, sandboxID, podUID, podNamespace, podNetns string) error
	PodIdentity(ctx context.Context, podUID string) (string, string, error)
}
type Reconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	Driver     Driver
	ExportRoot string
	RPCTimeout time.Duration
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Scheme == nil || r.Driver == nil || r.RPCTimeout <= 0 || r.ExportRoot == "" {
		return ctrl.Result{}, fmt.Errorf("suspend reconciler requires scheme, driver, staging dir, and rpc timeout")
	}
	var sb sandboxv1.Sandbox
	if err := r.Get(ctx, req.NamespacedName, &sb); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !sb.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	class, ok := resume.RuntimeClass(&sb)
	if !ok {
		return ctrl.Result{}, nil
	}
	var profile k7v1.RuntimeProfile
	if err := r.Get(ctx, types.NamespacedName{Name: class}, &profile); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("get runtime profile %s: %w", class, err)
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, req.NamespacedName, &rt); err != nil {
		if apierrors.IsNotFound(err) {
			if sb.Annotations[k7v1.AnnotationSuspendRequested] != "" {
				return ctrl.Result{}, fmt.Errorf("sandbox %s/%s has suspend-requested and no sandboxruntime", sb.Namespace, sb.Name)
			}
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	requested := sb.Annotations[k7v1.AnnotationSuspendRequested] != ""
	suspended := sb.Spec.OperatingMode == sandboxv1.SandboxOperatingModeSuspended
	gone, err := resume.SourceGone(ctx, r.Client, &sb, &rt)
	if err != nil {
		return ctrl.Result{}, err
	}
	if suspended {
		if requested && rt.Status.SuspendSnapshot == "" {
			return ctrl.Result{}, r.capture(ctx, &sb, &rt, &profile)
		}
		if sb.Annotations[k7v1.AnnotationResumeOn] != "" || sb.Annotations[k7v1.AnnotationResumeFrom] != "" {
			return ctrl.Result{}, r.prepareResume(ctx, &sb, &rt)
		}
		return ctrl.Result{}, nil
	}
	if requested && !gone {
		return ctrl.Result{}, r.capture(ctx, &sb, &rt, &profile)
	}
	if rt.Status.SuspendSnapshot != "" || rt.Status.SuspendSince != "" || rt.Annotations[k7v1.AnnotationSuspendPaused] == "true" {
		return ctrl.Result{}, r.release(ctx, &sb, &rt, gone)
	}
	return ctrl.Result{}, nil
}
func (r *Reconciler) capture(ctx context.Context, sb *sandboxv1.Sandbox, rt *k7v1.SandboxRuntime, profile *k7v1.RuntimeProfile) error {
	if profile.Spec.DefaultSnapshotClass == "" {
		return fmt.Errorf("runtime profile %s has no defaultSnapshotClass", profile.Name)
	}
	if rt.Spec.NodeName == "" || (rt.Annotations[k7v1.AnnotationSuspendNode] != "" && rt.Annotations[k7v1.AnnotationSuspendNode] != rt.Spec.NodeName) {
		return fmt.Errorf("sandboxruntime %s/%s suspend node is %q", rt.Namespace, rt.Name, rt.Spec.NodeName)
	}
	if err := r.saveAnn(ctx, rt, k7v1.AnnotationSuspendNode, rt.Spec.NodeName); err != nil {
		return err
	}
	if _, err := podref.ForSandbox(ctx, r.Client, sb); err != nil {
		return fmt.Errorf("suspend request: %w", err)
	}
	if !resume.DriverPaused(rt) {
		if rt.Spec.State != k7v1.SandboxStatePaused {
			return r.markPaused(ctx, rt)
		}
		return nil
	}
	if rt.Status.SuspendSince == "" || rt.Status.SuspendIndex < 1 {
		return r.openCycle(ctx, rt)
	}
	name, err := resume.CycleName(sb, rt.Status.SuspendIndex)
	if err != nil {
		return err
	}
	key := types.NamespacedName{Namespace: sb.Namespace, Name: name}
	var snap k7v1.SandboxSnapshot
	err = r.Get(ctx, key, &snap)
	if apierrors.IsNotFound(err) {
		snap = k7v1.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: sb.Namespace},
			Spec: k7v1.SandboxSnapshotSpec{
				Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: sb.Name}},
				Purpose:           k7v1.SnapshotPurposeSuspend,
				SnapshotClassName: profile.Spec.DefaultSnapshotClass,
				NodeName:          rt.Spec.NodeName,
			},
		}
		if err := controllerutil.SetControllerReference(sb, &snap, r.Scheme); err != nil {
			return fmt.Errorf("own suspend snapshot: %w", err)
		}
		if err := r.Create(ctx, &snap); err != nil {
			return fmt.Errorf("create suspend snapshot %s/%s: %w", snap.Namespace, snap.Name, err)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if snap.Spec.Purpose != k7v1.SnapshotPurposeSuspend || snap.Spec.Source.SandboxRef.Name != sb.Name {
		return fmt.Errorf("snapshot %s/%s is not the suspend snapshot for %s", snap.Namespace, snap.Name, sb.Name)
	}
	since, err := time.Parse(time.RFC3339Nano, rt.Status.SuspendSince)
	if err != nil {
		return fmt.Errorf("sandboxruntime %s/%s suspendSince %q: %w", rt.Namespace, rt.Name, rt.Status.SuspendSince, err)
	}
	if resume.SnapshotBeforeRequest(snap.CreationTimestamp.Time, since) {
		return r.refuse(ctx, rt, &snap, since)
	}
	if snap.Status.Phase == k7v1.SnapshotPhaseFailed {
		return fmt.Errorf("suspend snapshot %s/%s failed: %s", snap.Namespace, snap.Name, snap.Status.Message)
	}
	if snap.Status.Phase != k7v1.SnapshotPhaseReady || snap.Status.KeyframeID == "" {
		return nil
	}
	pod, err := podref.ForSandbox(ctx, r.Client, sb)
	if err != nil {
		return fmt.Errorf("suspend snapshot %s/%s: %w", snap.Namespace, snap.Name, err)
	}
	if err := r.saveAnn(ctx, rt, k7v1.AnnotationSuspendPod, string(pod.UID)); err != nil {
		return err
	}
	if guest, ok := pod.Annotations[k7v1.AnnotationGuest]; ok {
		if err := r.saveAnn(ctx, &snap, k7v1.AnnotationGuest, guest); err != nil {
			return err
		}
	}
	if !resume.TemplateMarked(sb, rt.Spec.NodeName, snap.Status.KeyframeID) {
		return r.markTemplate(ctx, sb, rt.Spec.NodeName, snap.Status.KeyframeID)
	}
	if err := r.exportBundle(ctx, &snap, rt.Spec.NodeName); err != nil {
		return err
	}
	return r.writeSnapshot(ctx, rt, snap.Name)
}
func (r *Reconciler) markPaused(ctx context.Context, rt *k7v1.SandboxRuntime) error {
	base := rt.DeepCopy()
	if rt.Annotations == nil {
		rt.Annotations = map[string]string{}
	}
	rt.Annotations[k7v1.AnnotationSuspendPaused] = "true"
	rt.Spec.State = k7v1.SandboxStatePaused
	if err := r.Patch(ctx, rt, resume.Locked(base)); err != nil {
		return fmt.Errorf("pause sandboxruntime %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	return nil
}
func (r *Reconciler) openCycle(ctx context.Context, rt *k7v1.SandboxRuntime) error {
	if rt.Status.SuspendSince == "" {
		rt.Status.SuspendSince = time.Now().UTC().Format(time.RFC3339Nano)
		rt.Status.SuspendIndex++
	}
	if rt.Status.SuspendIndex < 1 {
		rt.Status.SuspendIndex = 1
	}
	if err := r.Status().Update(ctx, rt); err != nil {
		return fmt.Errorf("open suspend cycle on %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	return nil
}
func (r *Reconciler) refuse(ctx context.Context, rt *k7v1.SandboxRuntime, snap *k7v1.SandboxSnapshot, since time.Time) error {
	rt.Status.SuspendIndex++
	if err := r.Status().Update(ctx, rt); err != nil {
		return fmt.Errorf("refuse snapshot %s: %w", snap.Name, err)
	}
	return fmt.Errorf("snapshot %s/%s was created at %s, before the suspend request at %s", snap.Namespace, snap.Name, snap.CreationTimestamp.UTC().Format(time.RFC3339Nano), since.UTC().Format(time.RFC3339Nano))
}
func (r *Reconciler) writeSnapshot(ctx context.Context, rt *k7v1.SandboxRuntime, name string) error {
	if rt.Status.SuspendSnapshot == name {
		return nil
	}
	rt.Status.SuspendSnapshot = name
	if err := r.Status().Update(ctx, rt); err != nil {
		return fmt.Errorf("set suspendSnapshot on %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	log.FromContext(ctx).Info("Suspend snapshot ready", "sandbox", rt.Name, "namespace", rt.Namespace, "snapshot", name)
	return nil
}
func (r *Reconciler) release(ctx context.Context, sb *sandboxv1.Sandbox, rt *k7v1.SandboxRuntime, gone bool) error {
	var snap *k7v1.SandboxSnapshot
	if rt.Status.SuspendSnapshot != "" {
		var got k7v1.SandboxSnapshot
		err := r.Get(ctx, types.NamespacedName{Namespace: sb.Namespace, Name: rt.Status.SuspendSnapshot}, &got)
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("get suspend snapshot %s: %w", rt.Status.SuspendSnapshot, err)
		}
		if err == nil {
			snap = &got
		}
	}
	if gone && snap != nil {
		node := rt.Spec.NodeName
		keyframe := snap.Status.KeyframeID
		target, dir, err := resume.Target(sb, rt)
		if err != nil {
			return err
		}
		if target != "" {
			if err := resume.PinTemplate(ctx, r.Client, sb, target); err != nil {
				return err
			}
			id, err := r.importBundle(ctx, rt, snap, target, dir)
			if err != nil {
				return err
			}
			node = target
			keyframe = id
			if !resume.TemplateMarked(sb, node, keyframe) {
				return r.markTemplate(ctx, sb, node, keyframe)
			}
			if dropped, err := r.dropWrongPod(ctx, sb, target, keyframe); dropped || err != nil {
				return err
			}
		}
		pod, err := podref.ForSandbox(ctx, r.Client, sb)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if pod.Status.Phase != corev1.PodRunning {
			return nil
		}
		if target != "" {
			if err := r.fillIdentity(ctx, node, pod); err != nil {
				return err
			}
			if err := r.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
				return err
			}
			if err := resume.RequireIdentity(pod); err != nil {
				return err
			}
			if err := r.replicateFork(ctx, node, keyframe, pod); err != nil {
				return err
			}
		}
		if err := r.adopt(ctx, sb, pod, snap, node, keyframe); err != nil {
			return err
		}
		if target != "" {
			if err := r.postFork(ctx, node, pod); err != nil {
				return err
			}
		}
		return r.finish(ctx, sb, rt, snap.Name, true)
	}
	name := ""
	if rt.Status.SuspendIndex >= 1 {
		var err error
		name, err = resume.CycleName(sb, rt.Status.SuspendIndex)
		if err != nil {
			return err
		}
	}
	return r.finish(ctx, sb, rt, name, false)
}
func (r *Reconciler) exportBundle(ctx context.Context, snap *k7v1.SandboxSnapshot, node string) error {
	if snap.Annotations[k7v1.AnnotationExportDigest] != "" {
		return nil
	}
	if snap.Status.KeyframeID == "" || snap.Status.ContentDigest == "" {
		return fmt.Errorf("suspend snapshot %s/%s has no keyframe or digest", snap.Namespace, snap.Name)
	}
	// The driver's own bundle, which goes when the snapshot is deleted.
	dir := filepath.Join(r.ExportRoot, snap.Status.KeyframeID)
	ctx = agent.WithNode(ctx, node)
	digest, n, err := exportwait.Poll(ctx, r.RPCTimeout, exportwait.Limit(r.RPCTimeout, snap.Status.MemoryBytes+snap.Status.DiskBytes), func(callCtx context.Context) (string, int64, error) {
		return r.Driver.ExportBundle(callCtx, snap.Status.KeyframeID, dir)
	})
	if err != nil {
		return err
	}
	if digest == "" || n <= 0 {
		return fmt.Errorf("ExportBundle for %s/%s is missing a digest or bytes", snap.Namespace, snap.Name)
	}
	return r.saveAnn(ctx, snap, k7v1.AnnotationExportDigest, digest)
}
func (r *Reconciler) importBundle(ctx context.Context, rt *k7v1.SandboxRuntime, snap *k7v1.SandboxSnapshot, target, dir string) (string, error) {
	if id := rt.Annotations[k7v1.AnnotationRestoredSnapshot]; id != "" {
		return id, nil
	}
	if slices.Contains(snap.Status.AvailableOn, target) {
		return snap.Status.KeyframeID, r.saveAnn(ctx, rt, k7v1.AnnotationRestoredSnapshot, snap.Status.KeyframeID)
	}
	if dir == "" {
		dir = filepath.Join(r.ExportRoot, snap.Status.KeyframeID)
	}
	digest := snap.Annotations[k7v1.AnnotationExportDigest]
	if digest == "" {
		digest = snap.Status.ContentDigest
	}
	if digest == "" {
		return "", fmt.Errorf("suspend snapshot %s/%s has no export digest", snap.Namespace, snap.Name)
	}
	ctx = agent.WithNode(ctx, target)
	id, pool, err := exportwait.PollPair(ctx, r.RPCTimeout, exportwait.Limit(r.RPCTimeout, snap.Status.MemoryBytes+snap.Status.DiskBytes), func(callCtx context.Context) (string, string, error) {
		return r.Driver.ImportBundle(callCtx, dir, digest)
	})
	if err != nil {
		return "", err
	}
	if id == "" || pool == "" {
		return "", fmt.Errorf("ImportBundle on %s returned keyframe %q pool %q", target, id, pool)
	}
	// Deleting the snapshot then also deletes what was imported.
	snap.Status.AvailableOn = append(snap.Status.AvailableOn, target)
	if err := r.Status().Update(ctx, snap); err != nil {
		return "", fmt.Errorf("record %s on suspend snapshot %s/%s: %w", target, snap.Namespace, snap.Name, err)
	}
	if err := r.saveAnn(ctx, rt, k7v1.AnnotationRestoredSnapshot, id); err != nil {
		return "", err
	}
	return id, nil
}
func (r *Reconciler) prepareResume(ctx context.Context, sb *sandboxv1.Sandbox, rt *k7v1.SandboxRuntime) error {
	if rt.Status.SuspendSnapshot == "" {
		return fmt.Errorf("sandbox %s/%s resume has no suspend snapshot", sb.Namespace, sb.Name)
	}
	var snap k7v1.SandboxSnapshot
	if err := r.Get(ctx, types.NamespacedName{Namespace: sb.Namespace, Name: rt.Status.SuspendSnapshot}, &snap); err != nil {
		return fmt.Errorf("get suspend snapshot %s: %w", rt.Status.SuspendSnapshot, err)
	}
	target, dir, err := resume.Target(sb, rt)
	if err != nil || target == "" {
		return err
	}
	if err := resume.PinTemplate(ctx, r.Client, sb, target); err != nil {
		return err
	}
	id, err := r.importBundle(ctx, rt, &snap, target, dir)
	if err != nil {
		return err
	}
	if !resume.TemplateMarked(sb, target, id) {
		return r.markTemplate(ctx, sb, target, id)
	}
	_, err = r.dropWrongPod(ctx, sb, target, id)
	return err
}

// dropWrongPod deletes a pod that started before the template named the target
// node and the imported keyframe. A new pod then starts from the template.
func (r *Reconciler) dropWrongPod(ctx context.Context, sb *sandboxv1.Sandbox, target, keyframe string) (bool, error) {
	pod, err := podref.ForSandbox(ctx, r.Client, sb)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !resume.WrongNode(pod, target) && pod.Annotations[k7v1.AnnotationResume] == keyframe {
		return false, nil
	}
	if err := r.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("delete replacement pod %s/%s on %s: %w", pod.Namespace, pod.Name, pod.Spec.NodeName, err)
	}
	return true, nil
}
func (r *Reconciler) fillIdentity(ctx context.Context, node string, pod *corev1.Pod) error {
	if err := resume.RequireIdentity(pod); err == nil {
		return nil
	}
	ctx = agent.WithNode(ctx, node)
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	sandboxID, netns, err := r.Driver.PodIdentity(callCtx, string(pod.UID))
	cancel()
	if err != nil {
		return fmt.Errorf("pod %s/%s resume needs sandbox id: %w", pod.Namespace, pod.Name, err)
	}
	if sandboxID == "" || !filepath.IsAbs(netns) {
		return fmt.Errorf("pod %s/%s resume needs sandbox id %q, pod uid, namespace, and absolute netns %q", pod.Namespace, pod.Name, sandboxID, netns)
	}
	base := pod.DeepCopy()
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[k7v1.AnnotationCRISandboxID] = sandboxID
	pod.Annotations[k7v1.AnnotationPodNetns] = netns
	if err := r.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("write resume identity on pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return nil
}
func (r *Reconciler) replicateFork(ctx context.Context, node, keyframe string, pod *corev1.Pod) error {
	ctx = agent.WithNode(ctx, node)
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	err := r.Driver.ReplicateFork(callCtx, keyframe, pod.Annotations[k7v1.AnnotationCRISandboxID], string(pod.UID), pod.Namespace, pod.Annotations[k7v1.AnnotationPodNetns])
	cancel()
	return err
}
func (r *Reconciler) postFork(ctx context.Context, node string, pod *corev1.Pod) error {
	ctx = agent.WithNode(ctx, node)
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	applied, err := r.Driver.PostFork(callCtx, string(pod.UID), &driverapi.PostForkFixups{Hook: true})
	cancel()
	if err != nil {
		return err
	}
	if applied == nil || !applied.GetHook() {
		return fmt.Errorf("sandbox_post_fork on pod %s did not apply", pod.UID)
	}
	return nil
}
func (r *Reconciler) saveAnn(ctx context.Context, obj client.Object, name, value string) error {
	if obj.GetAnnotations()[name] == value {
		return nil
	}
	base := obj.DeepCopyObject().(client.Object)
	anns := obj.GetAnnotations()
	if anns == nil {
		anns = map[string]string{}
	}
	anns[name] = value
	obj.SetAnnotations(anns)
	if err := r.Patch(ctx, obj, resume.Locked(base)); err != nil {
		return fmt.Errorf("save %s on %s/%s: %w", name, obj.GetNamespace(), obj.GetName(), err)
	}
	return nil
}
func (r *Reconciler) adopt(ctx context.Context, sb *sandboxv1.Sandbox, pod *corev1.Pod, snap *k7v1.SandboxSnapshot, node, keyframe string) error {
	onTemplate := resume.TemplateMarked(sb, node, keyframe)
	onPod := keyframe != "" && pod.Annotations[k7v1.AnnotationForkOf] == keyframe && pod.Annotations[k7v1.AnnotationResume] == keyframe && pod.Spec.NodeName == node
	if !onPod && onTemplate {
		return fmt.Errorf("pod %s/%s is not the restore target for snapshot %s", pod.Namespace, pod.Name, snap.Name)
	}
	if guest, ok := snap.Annotations[k7v1.AnnotationGuest]; ok && pod.Annotations[k7v1.AnnotationGuest] != guest {
		base := pod.DeepCopy()
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[k7v1.AnnotationGuest] = guest
		if err := r.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("restore guest on pod %s/%s: %w", pod.Namespace, pod.Name, err)
		}
	}
	return nil
}

// finish writes to the copies the reconcile decided from. The API server
// refuses each write whose object has changed since, so a finish decided
// before a newer request or cycle does not clear it. The sandbox gets one
// write: agent-sandbox answers a write with its own, so a second is refused.
func (r *Reconciler) finish(ctx context.Context, sb *sandboxv1.Sandbox, rt *k7v1.SandboxRuntime, snapName string, restored bool) error {
	if sb.Annotations[k7v1.AnnotationSuspendRequested] != "" || sb.Annotations[k7v1.AnnotationResumeOn] != "" || sb.Annotations[k7v1.AnnotationResumeFrom] != "" || resume.RestoreDirty(sb) {
		base := sb.DeepCopy()
		resume.ClearRestore(sb)
		delete(sb.Annotations, k7v1.AnnotationSuspendRequested)
		delete(sb.Annotations, k7v1.AnnotationResumeOn)
		delete(sb.Annotations, k7v1.AnnotationResumeFrom)
		if err := r.Patch(ctx, sb, resume.Locked(base)); err != nil {
			return fmt.Errorf("clear suspend request %s/%s: %w", sb.Namespace, sb.Name, err)
		}
	}
	if snapName != "" {
		if err := r.Delete(ctx, &k7v1.SandboxSnapshot{ObjectMeta: metav1.ObjectMeta{Name: snapName, Namespace: sb.Namespace}}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete suspend snapshot %s/%s: %w", sb.Namespace, snapName, err)
		}
	}
	if rt.Annotations[k7v1.AnnotationSuspendPod] != "" || rt.Annotations[k7v1.AnnotationSuspendNode] != "" || rt.Annotations[k7v1.AnnotationRestoredSnapshot] != "" || rt.Annotations[k7v1.AnnotationSuspendPaused] == "true" || (restored && rt.Spec.State != k7v1.SandboxStateRunning) {
		base := rt.DeepCopy()
		delete(rt.Annotations, k7v1.AnnotationSuspendPod)
		delete(rt.Annotations, k7v1.AnnotationSuspendNode)
		delete(rt.Annotations, k7v1.AnnotationRestoredSnapshot)
		if restored || rt.Annotations[k7v1.AnnotationSuspendPaused] == "true" {
			delete(rt.Annotations, k7v1.AnnotationSuspendPaused)
			rt.Spec.State = k7v1.SandboxStateRunning
		}
		if err := r.Patch(ctx, rt, resume.Locked(base)); err != nil {
			return fmt.Errorf("clear suspend bookkeeping %s/%s: %w", rt.Namespace, rt.Name, err)
		}
	}
	if restored {
		cond := metav1.Condition{
			Type: k7v1.ConditionPaused, Status: metav1.ConditionFalse, Reason: k7v1.ReasonRunning,
			Message: "restored sandbox is running", ObservedGeneration: rt.Generation,
		}
		updated := conditions.Set(rt.Status.Conditions, cond)
		if !slices.EqualFunc(rt.Status.Conditions, updated, resume.ConditionSame) {
			rt.Status.Conditions = updated
			if err := r.Status().Update(ctx, rt); err != nil {
				return fmt.Errorf("clear paused condition on %s/%s: %w", rt.Namespace, rt.Name, err)
			}
		}
	}
	if rt.Status.SuspendSnapshot == "" && rt.Status.SuspendSince == "" {
		return nil
	}
	rt.Status.SuspendSnapshot = ""
	rt.Status.SuspendSince = ""
	if err := r.Status().Update(ctx, rt); err != nil {
		return fmt.Errorf("clear suspendSnapshot on %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	log.FromContext(ctx).Info("Suspend cycle finished", "sandbox", rt.Name, "namespace", rt.Namespace, "restored", restored)
	return nil
}
func (r *Reconciler) markTemplate(ctx context.Context, sb *sandboxv1.Sandbox, node, keyframe string) error {
	ctx = agent.WithNode(ctx, node)
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	resp, err := r.Driver.PrepareFork(callCtx, &driverapi.PrepareForkRequest{
		Count:     1,
		Placement: string(k7v1.ForkPlacementSameNode),
		Source:    &driverapi.PrepareForkRequest_KeyframeId{KeyframeId: keyframe},
	})
	cancel()
	if err != nil {
		return err
	}
	if len(resp.GetPatches()) != 1 {
		return fmt.Errorf("PrepareFork returned %d patches for one restore", len(resp.GetPatches()))
	}
	patch := resp.GetPatches()[0]
	if patch.GetNodeName() != node || patch.GetAnnotations()[k7v1.AnnotationForkOf] != keyframe {
		return fmt.Errorf("PrepareFork placed the restore on %q as %q, not %s as %s", patch.GetNodeName(), patch.GetAnnotations()[k7v1.AnnotationForkOf], node, keyframe)
	}
	base := sb.DeepCopy()
	resume.MarkRestore(sb, patch.GetNodeName(), keyframe, patch.GetAnnotations())
	if err := r.Patch(ctx, sb, resume.Locked(base)); err != nil {
		return fmt.Errorf("mark restore pod template %s/%s: %w", sb.Namespace, sb.Name, err)
	}
	return nil
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("suspend").
		For(&sandboxv1.Sandbox{}).
		Owns(&k7v1.SandboxSnapshot{}).
		Owns(&k7v1.SandboxRuntime{}).
		Owns(&corev1.Pod{}).
		Complete(r)
}
