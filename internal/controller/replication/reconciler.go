// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package replication

import (
	"context"
	"encoding/json"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/conditions"
	"github.com/Katakate/k7/internal/mover"
	"github.com/Katakate/k7/internal/podref"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"path/filepath"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"slices"
	"time"
)

const (
	replicaPlan = "k7.katakate.org/replica-plan"
	migratePlan = "k7.katakate.org/migrate-plan"
)

type Driver interface {
	mover.Driver
}
type Reconciler struct {
	client.Client
	Driver     Driver
	NodeName   string
	StagingDir string
	RPCTimeout time.Duration
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.StagingDir == "" || !filepath.IsAbs(r.StagingDir) || r.RPCTimeout <= 0 || r.Driver == nil {
		return ctrl.Result{}, fmt.Errorf("replication reconciler requires an absolute staging dir, rpc timeout, and driver")
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, req.NamespacedName, &rt); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !rt.DeletionTimestamp.IsZero() || !agent.SameNode(r.NodeName, rt.Status.Node) {
		return ctrl.Result{}, nil
	}
	var sb sandboxv1.Sandbox
	if err := r.Get(ctx, req.NamespacedName, &sb); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	migrateTo := sb.Annotations[k7v1.AnnotationMigrateTo]
	if rt.Spec.Replication == nil && migrateTo == "" {
		return ctrl.Result{}, nil
	}
	pod, err := podref.ForSandbox(ctx, r.Client, &sb)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	node := agent.ExecNode(r.NodeName, rt.Status.Node)
	if pod.Spec.NodeName != node {
		return ctrl.Result{}, fmt.Errorf("pod %s/%s is on %s, sandboxruntime status says %s", pod.Namespace, pod.Name, pod.Spec.NodeName, node)
	}
	ctx = agent.WithNode(ctx, node)
	if pod.UID == "" {
		return ctrl.Result{}, fmt.Errorf("pod %s/%s has no uid", pod.Namespace, pod.Name)
	}
	if rt.Spec.Replication != nil && rt.Spec.Replication.Replicas > 0 {
		if err := r.replicate(ctx, &rt, string(pod.UID)); err != nil {
			return ctrl.Result{}, err
		}
	}
	if migrateTo != "" {
		if err := r.Get(ctx, req.NamespacedName, &rt); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.migrate(ctx, &rt, &sb, string(pod.UID), migrateTo); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}
func (r *Reconciler) replicate(ctx context.Context, rt *k7v1.SandboxRuntime, podUID string) error {
	spec := rt.Spec.Replication
	if rt.Spec.State != k7v1.SandboxStateRunning {
		return r.write(ctx, rt, k7v1.ConditionReplicated, k7v1.ReasonNotRunning, "replication needs a Running sandbox")
	}
	if spec.MaxDeltaMiB < 1 || spec.MaxAgeSeconds < 1 {
		return r.write(ctx, rt, k7v1.ConditionReplicated, "Invalid", "maxDeltaMiB and maxAgeSeconds are required")
	}
	if msg, err := r.missing(ctx, rt, "replicate"); err != nil || msg != "" {
		if err != nil {
			return err
		}
		return r.write(ctx, rt, k7v1.ConditionReplicated, k7v1.ReasonCapabilityMissing, msg)
	}
	bundle, err := r.bundle(ctx, rt, replicaPlan, "replicate", podUID)
	if err != nil {
		return err
	}
	pool, err := r.pool(ctx)
	if err != nil {
		return err
	}
	others, err := mover.OtherNodes(ctx, r.Client, agent.ActingNode(r.NodeName, ctx), pool, rt.Status.RuntimeClass, "replicate", spec.NodeSelector)
	if err != nil {
		return err
	}
	message := fmt.Sprintf("delta %d bytes; a second node is required", bundle.DeltaBytes)
	if len(others) > 0 {
		message = fmt.Sprintf("delta %d bytes; peer mover cannot reach %s; a second node is required", bundle.DeltaBytes, others[0])
	}
	log.FromContext(ctx).Info("Replication refused", "sandbox", rt.Name, "namespace", rt.Namespace, "deltaBytes", bundle.DeltaBytes)
	return r.write(ctx, rt, k7v1.ConditionReplicated, k7v1.ReasonSecondNodeRequired, message)
}
func (r *Reconciler) migrate(ctx context.Context, rt *k7v1.SandboxRuntime, sb *sandboxv1.Sandbox, podUID, target string) error {
	if rt.Spec.State != k7v1.SandboxStateRunning {
		return r.write(ctx, rt, k7v1.ConditionMigrated, k7v1.ReasonNotRunning, "migrate needs a Running sandbox")
	}
	if msg, err := r.missing(ctx, rt, "fork-cross-node"); err != nil || msg != "" {
		if err != nil {
			return err
		}
		return r.write(ctx, rt, k7v1.ConditionMigrated, k7v1.ReasonCapabilityMissing, msg)
	}
	bundle, err := r.bundle(ctx, rt, migratePlan, "migrate", podUID)
	if err != nil {
		return err
	}
	message, err := r.migrateMessage(ctx, target, bundle.DeltaBytes)
	if err != nil {
		return err
	}
	if !sb.DeletionTimestamp.IsZero() {
		return fmt.Errorf("sandbox %s/%s is deleting during migrate", sb.Namespace, sb.Name)
	}
	log.FromContext(ctx).Info("Migrate refused", "sandbox", rt.Name, "namespace", rt.Namespace, "target", target, "deltaBytes", bundle.DeltaBytes)
	return r.write(ctx, rt, k7v1.ConditionMigrated, k7v1.ReasonSecondNodeRequired, message)
}
func (r *Reconciler) migrateMessage(ctx context.Context, target string, delta int64) (string, error) {
	if target == agent.ActingNode(r.NodeName, ctx) {
		return fmt.Sprintf("delta %d bytes; migrate target is this node; a second node is required", delta), nil
	}
	var node corev1.Node
	err := r.Get(ctx, types.NamespacedName{Name: target}, &node)
	if apierrors.IsNotFound(err) {
		return fmt.Sprintf("delta %d bytes; node %q is not in the cluster; a second node is required", delta, target), nil
	}
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("delta %d bytes; peer mover cannot reach %s; a second node is required", delta, target), nil
}
func (r *Reconciler) bundle(ctx context.Context, rt *k7v1.SandboxRuntime, annotation, purpose, podUID string) (mover.Bundle, error) {
	if raw := rt.Annotations[annotation]; raw != "" {
		var stored mover.Bundle
		if err := json.Unmarshal([]byte(raw), &stored); err != nil {
			return mover.Bundle{}, fmt.Errorf("%s plan for %s/%s: %w", purpose, rt.Namespace, rt.Name, err)
		}
		if err := stored.Valid(); err != nil {
			return mover.Bundle{}, fmt.Errorf("%s plan for %s/%s: %w", purpose, rt.Namespace, rt.Name, err)
		}
		return stored, nil
	}
	root := filepath.Join(r.StagingDir, purpose, rt.Namespace, rt.Name)
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	bundle, err := mover.Stage(callCtx, r.Driver, podUID, root, agent.ActingNode(r.NodeName, ctx))
	cancel()
	if err != nil {
		return mover.Bundle{}, err
	}
	raw, err := json.Marshal(bundle)
	if err != nil {
		return mover.Bundle{}, err
	}
	if err := r.save(ctx, client.ObjectKeyFromObject(rt), annotation, string(raw)); err != nil {
		return mover.Bundle{}, err
	}
	log.FromContext(ctx).Info("ReplicaAdd ok", "purpose", purpose, "sandbox", rt.Name, "namespace", rt.Namespace, "keyframe", bundle.KeyframeID)
	log.FromContext(ctx).Info("ReplicaDelta ok", "purpose", purpose, "sandbox", rt.Name, "namespace", rt.Namespace, "deltaBytes", bundle.DeltaBytes)
	log.FromContext(ctx).Info("Peer mover ok", "purpose", purpose, "sandbox", rt.Name, "namespace", rt.Namespace, "bytes", bundle.CopiedBytes)
	return bundle, nil
}
func (r *Reconciler) save(ctx context.Context, key types.NamespacedName, annotation, raw string) error {
	var fresh k7v1.SandboxRuntime
	if err := r.Get(ctx, key, &fresh); err != nil {
		return err
	}
	if fresh.Annotations[annotation] == raw {
		return nil
	}
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[annotation] = raw
	if err := r.Update(ctx, &fresh); err != nil {
		return fmt.Errorf("save %s on %s/%s: %w", annotation, key.Namespace, key.Name, err)
	}
	return nil
}
func (r *Reconciler) missing(ctx context.Context, rt *k7v1.SandboxRuntime, capability string) (string, error) {
	caps := rt.Status.Capabilities
	if len(caps) == 0 {
		var node corev1.Node
		name := agent.ActingNode(r.NodeName, ctx)
		if err := r.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
			return "", fmt.Errorf("get node %s: %w", name, err)
		}
		published, ok := agent.CapabilitiesOf(node.Labels, rt.Status.RuntimeClass)
		if !ok {
			return "capability " + capability + " is not published", nil
		}
		caps = published
	}
	if !slices.Contains(caps, capability) {
		return "capability " + capability + " is not published", nil
	}
	return "", nil
}
func (r *Reconciler) pool(ctx context.Context) (string, error) {
	name := agent.ActingNode(r.NodeName, ctx)
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
		return "", fmt.Errorf("get node %s: %w", name, err)
	}
	pool := node.Labels[agent.CPUPoolLabel]
	if pool == "" {
		return "", fmt.Errorf("node %s has no cpu pool", name)
	}
	return pool, nil
}
func (r *Reconciler) write(ctx context.Context, rt *k7v1.SandboxRuntime, typ, reason, message string) error {
	var fresh k7v1.SandboxRuntime
	if err := r.Get(ctx, client.ObjectKeyFromObject(rt), &fresh); err != nil {
		return err
	}
	cond := metav1.Condition{
		Type: typ, Status: metav1.ConditionFalse, Reason: reason, Message: message, ObservedGeneration: fresh.Generation,
	}
	updated := conditions.Set(fresh.Status.Conditions, cond)
	if slices.EqualFunc(fresh.Status.Conditions, updated, conditionEqual) {
		return nil
	}
	fresh.Status.Conditions = updated
	if err := r.Status().Update(ctx, &fresh); err != nil {
		return fmt.Errorf("update sandboxruntime status %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	return nil
}
func conditionEqual(a, b metav1.Condition) bool {
	return a.Type == b.Type && a.Status == b.Status && a.Reason == b.Reason && a.Message == b.Message && a.ObservedGeneration == b.ObservedGeneration && a.LastTransitionTime.Equal(&b.LastTransitionTime)
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("replication").
		For(&k7v1.SandboxRuntime{}).
		Watches(&sandboxv1.Sandbox{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}}}
		})).
		Complete(r)
}
