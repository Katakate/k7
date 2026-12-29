// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package pause

import (
	"context"
	"errors"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/conditions"
	"github.com/Katakate/k7/internal/podref"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"slices"
	"strings"
	"time"
)

type Driver interface {
	Pause(ctx context.Context, podUID string) error
	Resume(ctx context.Context, podUID string) error
	Rollback(ctx context.Context, podUID, keyframeID string) error
}
type Reconciler struct {
	client.Client
	Driver     Driver
	NodeName   string
	RPCTimeout time.Duration
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.RPCTimeout <= 0 || r.Driver == nil {
		return ctrl.Result{}, fmt.Errorf("pause reconciler requires rpc timeout and driver")
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, req.NamespacedName, &rt); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !rt.DeletionTimestamp.IsZero() || !agent.SameNode(r.NodeName, rt.Spec.NodeName) {
		return ctrl.Result{}, nil
	}
	pod, err := podref.ForRuntime(ctx, r.Client, &rt)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	// The pause of a suspend is for the pod it recorded. The pod that replaces
	// it must run, or the restore cannot finish. An egress hold pauses any pod.
	if old := rt.Annotations[k7v1.AnnotationSuspendPod]; old != "" && old != string(pod.UID) && rt.Annotations[k7v1.AnnotationEgressPaused] != "true" {
		return ctrl.Result{}, nil
	}
	node := agent.ExecNode(r.NodeName, rt.Spec.NodeName)
	if node == "" || (pod.Spec.NodeName != "" && pod.Spec.NodeName != node) {
		return ctrl.Result{}, fmt.Errorf("pod %s/%s is on %q, sandboxruntime %s is on %q", pod.Namespace, pod.Name, pod.Spec.NodeName, rt.Name, node)
	}
	ctx = agent.WithNode(ctx, node)
	caps, err := agent.PublishedCaps(ctx, r.Client, r.NodeName, &rt)
	if err != nil {
		return ctrl.Result{}, err
	}
	if rt.Spec.RollbackTo != nil {
		if err := r.rollback(ctx, &rt, pod, caps); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, r.syncState(ctx, &rt, pod, caps)
}
func (r *Reconciler) syncState(ctx context.Context, rt *k7v1.SandboxRuntime, pod *corev1.Pod, caps []string) error {
	paused := condition(rt, k7v1.ConditionPaused)
	switch rt.Spec.State {
	case k7v1.SandboxStatePaused:
		if paused != nil && paused.Status == metav1.ConditionTrue && paused.Reason == k7v1.ReasonPaused && paused.ObservedGeneration == rt.Generation {
			return nil
		}
		if !slices.Contains(caps, "pause") {
			return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionPaused, k7v1.ReasonCapabilityMissing, "capability pause is not published"))
		}
		// Recorded before the call and refused if rt is stale: a Pause whose
		// result is lost must still be undone when the state goes back to Running.
		if paused == nil || paused.Reason != k7v1.ReasonPausing || paused.ObservedGeneration != rt.Generation {
			if err := r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionPaused, k7v1.ReasonPausing, "pause requested")); err != nil {
				return err
			}
		}
		callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
		err := r.Driver.Pause(callCtx, string(pod.UID))
		cancel()
		if err != nil {
			return errors.Join(err, r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionPaused, k7v1.ReasonPausing, err.Error())))
		}
		log.FromContext(ctx).Info("Pause ok", "sandbox", rt.Name, "namespace", rt.Namespace, "podUID", string(pod.UID))
		return r.writeCondition(ctx, rt, trueCondition(rt, k7v1.ConditionPaused, k7v1.ReasonPaused, "guest memory is parked"))
	case k7v1.SandboxStateRunning:
		if paused != nil && (paused.Reason == k7v1.ReasonPaused || paused.Reason == k7v1.ReasonPausing) {
			if !slices.Contains(caps, "pause") {
				return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionPaused, k7v1.ReasonCapabilityMissing, "capability pause is not published"))
			}
			callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
			err := r.Driver.Resume(callCtx, string(pod.UID))
			cancel()
			if err != nil && !alreadyRunning(err) {
				return err
			}
			log.FromContext(ctx).Info("Resume ok", "sandbox", rt.Name, "namespace", rt.Namespace, "podUID", string(pod.UID))
		}
		if paused != nil && paused.Status == metav1.ConditionFalse && paused.Reason == k7v1.ReasonRunning && paused.ObservedGeneration == rt.Generation {
			return nil
		}
		return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionPaused, k7v1.ReasonRunning, "sandbox is running"))
	default:
		return fmt.Errorf("sandboxruntime %s/%s state %q is not Running or Paused", rt.Namespace, rt.Name, rt.Spec.State)
	}
}
func (r *Reconciler) rollback(ctx context.Context, rt *k7v1.SandboxRuntime, pod *corev1.Pod, caps []string) error {
	name := rt.Spec.RollbackTo.Name
	if name == "" {
		return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionRolledBack, k7v1.ReasonSnapshotNotReady, "rollbackTo name is empty"))
	}
	var snap k7v1.SandboxSnapshot
	if err := r.Get(ctx, types.NamespacedName{Namespace: rt.Namespace, Name: name}, &snap); err != nil {
		if apierrors.IsNotFound(err) {
			return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionRolledBack, k7v1.ReasonSnapshotNotReady, fmt.Sprintf("snapshot %s was not found", name)))
		}
		return err
	}
	if snap.Status.Phase != k7v1.SnapshotPhaseReady || snap.Status.KeyframeID == "" {
		return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionRolledBack, k7v1.ReasonSnapshotNotReady, fmt.Sprintf("snapshot %s is not Ready", name)))
	}
	node := agent.ActingNode(r.NodeName, ctx)
	if node == "" || !slices.Contains(snap.Status.AvailableOn, node) {
		return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionRolledBack, k7v1.ReasonSnapshotNotLocal, fmt.Sprintf("snapshot %s is not on %s", name, node)))
	}
	done := condition(rt, k7v1.ConditionRolledBack)
	message := fmt.Sprintf("restored %s to keyframe %s", name, snap.Status.KeyframeID)
	if done != nil && done.Status == metav1.ConditionTrue && done.Reason == k7v1.ReasonRolledBack && done.Message == message {
		return r.clearRollback(ctx, rt)
	}
	if !slices.Contains(caps, "rollback") {
		return r.writeCondition(ctx, rt, falseCondition(rt, k7v1.ConditionRolledBack, k7v1.ReasonCapabilityMissing, "capability rollback is not published"))
	}
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	err := r.Driver.Rollback(callCtx, string(pod.UID), snap.Status.KeyframeID)
	cancel()
	if err != nil {
		return err
	}
	log.FromContext(ctx).Info("Rollback ok", "sandbox", rt.Name, "namespace", rt.Namespace, "snapshot", name, "keyframe", snap.Status.KeyframeID)
	if err := r.writeCondition(ctx, rt, trueCondition(rt, k7v1.ConditionRolledBack, k7v1.ReasonRolledBack, message)); err != nil {
		return err
	}
	return r.clearRollback(ctx, rt)
}
func (r *Reconciler) clearRollback(ctx context.Context, rt *k7v1.SandboxRuntime) error {
	rt.Spec.RollbackTo = nil
	if err := r.Update(ctx, rt); err != nil {
		return fmt.Errorf("clear rollbackTo on %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	return nil
}

// writeCondition updates the copy cond was decided from. The API server
// refuses it if the object has changed since, and the reconcile runs again.
func (r *Reconciler) writeCondition(ctx context.Context, rt *k7v1.SandboxRuntime, cond metav1.Condition) error {
	updated := conditions.Set(rt.Status.Conditions, cond)
	if slices.EqualFunc(rt.Status.Conditions, updated, conditionEqual) {
		return nil
	}
	rt.Status.Conditions = updated
	if err := r.Status().Update(ctx, rt); err != nil {
		return fmt.Errorf("update sandboxruntime status %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	return nil
}
func alreadyRunning(err error) bool {
	return status.Code(err) == codes.FailedPrecondition && strings.Contains(status.Convert(err).Message(), "not paused")
}
func conditionEqual(a, b metav1.Condition) bool {
	return a.Type == b.Type && a.Status == b.Status && a.Reason == b.Reason && a.Message == b.Message && a.ObservedGeneration == b.ObservedGeneration && a.LastTransitionTime.Equal(&b.LastTransitionTime)
}
func condition(rt *k7v1.SandboxRuntime, typ string) *metav1.Condition {
	for i := range rt.Status.Conditions {
		if rt.Status.Conditions[i].Type == typ {
			return &rt.Status.Conditions[i]
		}
	}
	return nil
}
func trueCondition(rt *k7v1.SandboxRuntime, typ, reason, message string) metav1.Condition {
	return metav1.Condition{
		Type:               typ,
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: rt.Generation,
	}
}
func falseCondition(rt *k7v1.SandboxRuntime, typ, reason, message string) metav1.Condition {
	return metav1.Condition{
		Type:               typ,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: rt.Generation,
	}
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&k7v1.SandboxRuntime{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.requestsForPod)).
		Watches(&k7v1.SandboxSnapshot{}, handler.EnqueueRequestsFromMapFunc(r.requestsForSnapshot)).
		Complete(r)
}
func (r *Reconciler) requestsForPod(_ context.Context, obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != "Sandbox" || owner.APIVersion != sandboxv1.GroupVersion.String() {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: owner.Name}}}
}
func (r *Reconciler) requestsForSnapshot(ctx context.Context, obj client.Object) []reconcile.Request {
	var list k7v1.SandboxRuntimeList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "list sandboxruntimes for snapshot", "snapshot", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		ref := list.Items[i].Spec.RollbackTo
		if ref != nil && ref.Name == obj.GetName() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}
