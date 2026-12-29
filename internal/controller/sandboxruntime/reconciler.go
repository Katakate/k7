// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package sandboxruntime

import (
	"context"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/conditions"
	"github.com/Katakate/k7/internal/podref"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const podNodeNameIndex = agent.PodNodeIndex

type Reconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var sb sandboxv1.Sandbox
	if err := r.Get(ctx, req.NamespacedName, &sb); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !sb.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	class, ok := runtimeClass(&sb)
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
	node, podName, err := r.scheduledPod(ctx, &sb)
	if err != nil {
		return ctrl.Result{}, err
	}
	var rt k7v1.SandboxRuntime
	err = r.Get(ctx, req.NamespacedName, &rt)
	if apierrors.IsNotFound(err) {
		rt = k7v1.SandboxRuntime{
			ObjectMeta: metav1.ObjectMeta{
				Name:      sb.Name,
				Namespace: sb.Namespace,
			},
			Spec: k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning, NodeName: node, PodName: podName},
		}
		if err := controllerutil.SetControllerReference(&sb, &rt, r.Scheme); err != nil {
			return ctrl.Result{}, fmt.Errorf("set sandbox owner: %w", err)
		}
		if err := r.Create(ctx, &rt); err != nil {
			return ctrl.Result{}, fmt.Errorf("create sandboxruntime %s/%s: %w", rt.Namespace, rt.Name, err)
		}
		log.FromContext(ctx).Info("created SandboxRuntime", "sandbox", sb.Name, "namespace", sb.Namespace, "runtimeClass", class, "driver", profile.Spec.Driver)
	} else if err != nil {
		return ctrl.Result{}, fmt.Errorf("get sandboxruntime %s: %w", req.NamespacedName, err)
	} else if !metav1.IsControlledBy(&rt, &sb) {
		return ctrl.Result{}, fmt.Errorf("sandboxruntime %s/%s exists and is not controlled by sandbox %s", rt.Namespace, rt.Name, sb.Name)
	} else if err := r.assignPlacement(ctx, &rt, node, podName); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.syncStatus(ctx, &sb, &profile, &rt, class); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, podNodeNameIndex, indexPodNodeName); err != nil {
		return fmt.Errorf("index pod node name: %w", err)
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&sandboxv1.Sandbox{}).
		Owns(&k7v1.SandboxRuntime{}).
		Watches(&k7v1.RuntimeProfile{}, handler.EnqueueRequestsFromMapFunc(r.requestsForProfile)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.requestsForPod)).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.requestsForNode)).
		Complete(r)
}
func indexPodNodeName(obj client.Object) []string {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}
	return []string{pod.Spec.NodeName}
}
func (r *Reconciler) requestsForPod(_ context.Context, obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != "Sandbox" || owner.APIVersion != sandboxv1.GroupVersion.String() {
		return nil
	}
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: owner.Name},
	}}
}
func (r *Reconciler) requestsForNode(ctx context.Context, obj client.Object) []reconcile.Request {
	node, ok := obj.(*corev1.Node)
	if !ok || node == nil {
		return nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.MatchingFields{podNodeNameIndex: node.Name}); err != nil {
		log.FromContext(ctx).Error(err, "list pods for node", "node", node.Name)
		return nil
	}
	var out []reconcile.Request
	for i := range pods.Items {
		out = append(out, r.requestsForPod(ctx, &pods.Items[i])...)
	}
	return out
}
func (r *Reconciler) syncStatus(ctx context.Context, sb *sandboxv1.Sandbox, profile *k7v1.RuntimeProfile, rt *k7v1.SandboxRuntime, class string) error {
	desired := rt.Status
	lineage, err := forkedFrom(sb)
	if err != nil {
		return err
	}
	if lineage != nil {
		desired.ForkedFrom = lineage
	}
	desired.RuntimeClass = class
	desired.Driver = profile.Spec.Driver
	desired.Node = ""
	desired.Capabilities = nil
	ready := metav1.Condition{
		Type:               k7v1.ConditionReady,
		ObservedGeneration: rt.Generation,
	}
	pod, err := r.sandboxPod(ctx, sb)
	switch {
	case apierrors.IsNotFound(err):
		ready.Status = metav1.ConditionFalse
		ready.Reason = k7v1.ReasonPodNotFound
		ready.Message = "agent-sandbox has not created the pod"
	case err != nil:
		return err
	case pod.Spec.NodeName == "":
		ready.Status = metav1.ConditionFalse
		ready.Reason = k7v1.ReasonPodNotScheduled
		ready.Message = "pod has no node"
	default:
		desired.Node = pod.Spec.NodeName
		var node corev1.Node
		if err := r.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, &node); err != nil {
			return fmt.Errorf("get node %s: %w", pod.Spec.NodeName, err)
		}
		caps, ok := agent.CapabilitiesOf(node.Labels, class)
		if !ok {
			ready.Status = metav1.ConditionFalse
			ready.Reason = k7v1.ReasonCapabilitiesNotPublished
			ready.Message = fmt.Sprintf("node %s has no capabilities for runtime class %s", node.Name, class)
		} else {
			desired.Capabilities = caps
			if podReady(pod) {
				ready.Status = metav1.ConditionTrue
				ready.Reason = k7v1.ReasonCapabilitiesPublished
				ready.Message = fmt.Sprintf("pod is Ready on %s", node.Name)
			} else {
				ready.Status = metav1.ConditionFalse
				ready.Reason = k7v1.ReasonPodNotReady
				ready.Message = fmt.Sprintf("pod on %s is not Ready", node.Name)
			}
		}
	}
	desired.Conditions = conditions.Set(rt.Status.Conditions, ready)
	if apiequality.Semantic.DeepEqual(rt.Status, desired) {
		return nil
	}
	rt.Status = desired
	if err := r.Status().Update(ctx, rt); err != nil {
		return fmt.Errorf("update sandboxruntime status %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	return nil
}
func (r *Reconciler) sandboxPod(ctx context.Context, sb *sandboxv1.Sandbox) (*corev1.Pod, error) {
	return podref.ForSandbox(ctx, r.Client, sb)
}
func forkedFrom(sb *sandboxv1.Sandbox) (*k7v1.ObjectReference, error) {
	kind := sb.Annotations[k7v1.AnnotationForkedFromKind]
	name := sb.Annotations[k7v1.AnnotationForkedFromName]
	switch {
	case kind == "" && name == "":
		return nil, nil
	case kind == "" || name == "":
		return nil, fmt.Errorf("sandbox %s/%s sets only one forked-from annotation", sb.Namespace, sb.Name)
	default:
		return &k7v1.ObjectReference{Kind: kind, Name: name}, nil
	}
}
func podReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}
func (r *Reconciler) requestsForProfile(ctx context.Context, obj client.Object) []reconcile.Request {
	profile, ok := obj.(*k7v1.RuntimeProfile)
	if !ok || profile == nil {
		return nil
	}
	var list sandboxv1.SandboxList
	if err := r.List(ctx, &list); err != nil {
		log.FromContext(ctx).Error(err, "list sandboxes for runtime profile", "profile", profile.Name)
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		sb := &list.Items[i]
		class, ok := runtimeClass(sb)
		if !ok || class != profile.Name {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: sb.Namespace, Name: sb.Name}})
	}
	return out
}
func (r *Reconciler) scheduledPod(ctx context.Context, sb *sandboxv1.Sandbox) (string, string, error) {
	pod, err := r.sandboxPod(ctx, sb)
	if apierrors.IsNotFound(err) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	return pod.Spec.NodeName, pod.Name, nil
}
func (r *Reconciler) assignPlacement(ctx context.Context, rt *k7v1.SandboxRuntime, node, podName string) error {
	if node == "" || (rt.Spec.NodeName == node && rt.Spec.PodName == podName) {
		return nil
	}
	base := rt.DeepCopy()
	rt.Spec.NodeName = node
	rt.Spec.PodName = podName
	if err := r.Patch(ctx, rt, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("assign sandboxruntime %s/%s to node %s: %w", rt.Namespace, rt.Name, node, err)
	}
	log.FromContext(ctx).Info("assigned SandboxRuntime", "sandbox", rt.Name, "namespace", rt.Namespace, "node", node, "pod", podName)
	return nil
}
func runtimeClass(sb *sandboxv1.Sandbox) (string, bool) {
	name := sb.Spec.PodTemplate.Spec.RuntimeClassName
	if name == nil || *name == "" {
		return "", false
	}
	return *name, true
}
