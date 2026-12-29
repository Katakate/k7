// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package resume

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/podref"
)

// Target returns the node to resume on and the bundle's directory there. The
// directory is empty when the bundle comes from object storage.
func Target(sb *sandboxv1.Sandbox, rt *k7v1.SandboxRuntime) (string, string, error) {
	node := sb.Annotations[k7v1.AnnotationResumeOn]
	dir := sb.Annotations[k7v1.AnnotationResumeFrom]
	if node == "" && dir == "" {
		return "", "", nil
	}
	if node == "" {
		return "", "", fmt.Errorf("sandbox %s/%s resume needs a target node", sb.Namespace, sb.Name)
	}
	suspendNode := rt.Annotations[k7v1.AnnotationSuspendNode]
	if suspendNode == "" {
		return "", "", fmt.Errorf("sandbox %s/%s resume is missing the suspend node", sb.Namespace, sb.Name)
	}
	if node == suspendNode {
		return "", "", fmt.Errorf("sandbox %s/%s resume target %s is the node that suspended it", sb.Namespace, sb.Name, node)
	}
	if dir != "" && !filepath.IsAbs(dir) {
		return "", "", fmt.Errorf("sandbox %s/%s resume directory %q is not absolute", sb.Namespace, sb.Name, dir)
	}
	return node, dir, nil
}

func RequireIdentity(pod *corev1.Pod) error {
	sandboxID := pod.Annotations[k7v1.AnnotationCRISandboxID]
	netns := pod.Annotations[k7v1.AnnotationPodNetns]
	if sandboxID == "" || pod.UID == "" || pod.Namespace == "" || !filepath.IsAbs(netns) {
		return fmt.Errorf("pod %s/%s resume needs sandbox id %q, pod uid, namespace, and absolute netns %q", pod.Namespace, pod.Name, sandboxID, netns)
	}
	return nil
}

func WrongNode(pod *corev1.Pod, target string) bool {
	return target != "" && pod.Spec.NodeName != "" && pod.Spec.NodeName != target
}

// Locked is a merge patch that the API server refuses if the object has changed
// since base was read.
func Locked(base client.Object) client.Patch {
	return client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
}

func PinTemplate(ctx context.Context, c client.Client, sb *sandboxv1.Sandbox, node string) error {
	if node == "" || sb.Spec.PodTemplate.Spec.NodeName == node {
		return nil
	}
	base := sb.DeepCopy()
	sb.Spec.PodTemplate.Spec.NodeName = node
	if err := c.Patch(ctx, sb, Locked(base)); err != nil {
		return fmt.Errorf("pin restore pod template %s/%s to %s: %w", sb.Namespace, sb.Name, node, err)
	}
	return nil
}

func SourceGone(ctx context.Context, c client.Reader, sb *sandboxv1.Sandbox, rt *k7v1.SandboxRuntime) (bool, error) {
	recorded := rt.Annotations[k7v1.AnnotationSuspendPod]
	if recorded == "" || rt.Status.SuspendSnapshot == "" {
		return false, nil
	}
	pod, err := podref.ForSandbox(ctx, c, sb)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return string(pod.UID) != recorded, nil
}
func SnapshotBeforeRequest(created, since time.Time) bool {
	if created.IsZero() {
		return true
	}
	return created.UTC().Truncate(time.Second).Before(since.UTC().Truncate(time.Second))
}
func DriverPaused(rt *k7v1.SandboxRuntime) bool {
	for _, cond := range rt.Status.Conditions {
		if cond.Type == k7v1.ConditionPaused && cond.Status == metav1.ConditionTrue && cond.Reason == k7v1.ReasonPaused && cond.ObservedGeneration == rt.Generation {
			return true
		}
	}
	return false
}
func TemplateMarked(sb *sandboxv1.Sandbox, node, keyframe string) bool {
	anns := sb.Spec.PodTemplate.ObjectMeta.Annotations
	return keyframe != "" && node != "" && sb.Spec.PodTemplate.Spec.NodeName == node && anns[k7v1.AnnotationForkOf] == keyframe && anns[k7v1.AnnotationResume] == keyframe
}
func MarkRestore(sb *sandboxv1.Sandbox, node, keyframe string, patch map[string]string) {
	if sb.Spec.PodTemplate.ObjectMeta.Annotations == nil {
		sb.Spec.PodTemplate.ObjectMeta.Annotations = map[string]string{}
	}
	for key, value := range patch {
		sb.Spec.PodTemplate.ObjectMeta.Annotations[key] = value
	}
	sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf] = keyframe
	sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume] = keyframe
	sb.Spec.PodTemplate.Spec.NodeName = node
}
func RestoreDirty(sb *sandboxv1.Sandbox) bool {
	anns := sb.Spec.PodTemplate.ObjectMeta.Annotations
	return sb.Spec.PodTemplate.Spec.NodeName != "" || anns[k7v1.AnnotationForkOf] != "" || anns[k7v1.AnnotationResume] != "" || anns["k7.katakate.org/placement"] != "" || anns["k7.katakate.org/fork-index"] != ""
}
func ClearRestore(sb *sandboxv1.Sandbox) {
	if sb.Spec.PodTemplate.ObjectMeta.Annotations != nil {
		delete(sb.Spec.PodTemplate.ObjectMeta.Annotations, k7v1.AnnotationForkOf)
		delete(sb.Spec.PodTemplate.ObjectMeta.Annotations, k7v1.AnnotationResume)
		delete(sb.Spec.PodTemplate.ObjectMeta.Annotations, "k7.katakate.org/placement")
		delete(sb.Spec.PodTemplate.ObjectMeta.Annotations, "k7.katakate.org/fork-index")
	}
	sb.Spec.PodTemplate.Spec.NodeName = ""
}
func ConditionSame(a, b metav1.Condition) bool {
	return a.Type == b.Type && a.Status == b.Status && a.Reason == b.Reason && a.Message == b.Message && a.ObservedGeneration == b.ObservedGeneration
}
func CycleName(sb *sandboxv1.Sandbox, n int32) (string, error) {
	if sb.UID == "" {
		return "", fmt.Errorf("sandbox %s/%s has no uid", sb.Namespace, sb.Name)
	}
	if n < 1 {
		return "", fmt.Errorf("sandbox %s/%s suspend index %d", sb.Namespace, sb.Name, n)
	}
	name := fmt.Sprintf("suspend-%s-%d", sb.UID, n)
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return "", fmt.Errorf("suspend snapshot name %q: %s", name, strings.Join(errs, "; "))
	}
	return name, nil
}
func RuntimeClass(sb *sandboxv1.Sandbox) (string, bool) {
	name := sb.Spec.PodTemplate.Spec.RuntimeClassName
	if name == nil || *name == "" {
		return "", false
	}
	return *name, true
}
