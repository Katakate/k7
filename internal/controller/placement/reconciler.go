// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package placement

import (
	"context"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type Reconciler struct {
	client.Client
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var snap k7v1.SandboxSnapshot
	if err := r.Get(ctx, req.NamespacedName, &snap); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	source := snap.Spec.Source.SandboxRef.Name
	if source == "" {
		return ctrl.Result{}, nil
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, types.NamespacedName{Namespace: snap.Namespace, Name: source}, &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if rt.Spec.NodeName == "" || snap.Spec.NodeName == rt.Spec.NodeName || snap.Status.KeyframeID != "" { // Its files stay when the sandbox moves.
		return ctrl.Result{}, nil
	}
	base := snap.DeepCopy()
	snap.Spec.NodeName = rt.Spec.NodeName
	if err := r.Patch(ctx, &snap, client.MergeFrom(base)); err != nil {
		return ctrl.Result{}, fmt.Errorf("assign snapshot %s/%s to node %s: %w", snap.Namespace, snap.Name, rt.Spec.NodeName, err)
	}
	log.FromContext(ctx).Info("assigned SandboxSnapshot", "snapshot", snap.Name, "namespace", snap.Namespace, "node", rt.Spec.NodeName)
	return ctrl.Result{}, nil
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("snapshotplacement").
		For(&k7v1.SandboxSnapshot{}).
		Watches(&k7v1.SandboxRuntime{}, handler.EnqueueRequestsFromMapFunc(r.requestsForRuntime)).
		Complete(r)
}

type ForkReconciler struct {
	client.Client
}

func (r *ForkReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var fork k7v1.SandboxFork
	if err := r.Get(ctx, req.NamespacedName, &fork); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	node, err := r.forkNode(ctx, &fork)
	if err != nil || node == "" || fork.Spec.NodeName == node || (fork.Spec.NodeName != "" && fork.Spec.Source.SnapshotRef != nil) {
		return ctrl.Result{}, err
	}
	base := fork.DeepCopy()
	fork.Spec.NodeName = node
	if err := r.Patch(ctx, &fork, client.MergeFrom(base)); err != nil {
		return ctrl.Result{}, fmt.Errorf("assign fork %s/%s to node %s: %w", fork.Namespace, fork.Name, node, err)
	}
	log.FromContext(ctx).Info("assigned SandboxFork", "fork", fork.Name, "namespace", fork.Namespace, "node", node)
	return ctrl.Result{}, nil
}
func (r *ForkReconciler) forkNode(ctx context.Context, fork *k7v1.SandboxFork) (string, error) {
	name := ""
	if fork.Spec.Source.SandboxRef != nil {
		name = fork.Spec.Source.SandboxRef.Name
	}
	if fork.Spec.Source.SnapshotRef != nil {
		var snap k7v1.SandboxSnapshot
		if err := r.Get(ctx, types.NamespacedName{Namespace: fork.Namespace, Name: fork.Spec.Source.SnapshotRef.Name}, &snap); err != nil {
			return "", client.IgnoreNotFound(err)
		}
		if snap.Spec.NodeName != "" {
			return snap.Spec.NodeName, nil
		}
		name = snap.Spec.Source.SandboxRef.Name
	}
	if name == "" {
		return "", nil
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, types.NamespacedName{Namespace: fork.Namespace, Name: name}, &rt); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	return rt.Spec.NodeName, nil
}
func (r *ForkReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("forkplacement").
		For(&k7v1.SandboxFork{}).
		Watches(&k7v1.SandboxRuntime{}, handler.EnqueueRequestsFromMapFunc(r.requestsForRuntime)).
		Watches(&k7v1.SandboxSnapshot{}, handler.EnqueueRequestsFromMapFunc(r.requestsForSnapshot)).
		Complete(r)
}
func (r *ForkReconciler) requestsForRuntime(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.forksForSource(ctx, obj.GetNamespace(), obj.GetName(), false)
}
func (r *ForkReconciler) requestsForSnapshot(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.forksForSource(ctx, obj.GetNamespace(), obj.GetName(), true)
}
func (r *ForkReconciler) forksForSource(ctx context.Context, namespace, name string, snapshot bool) []reconcile.Request {
	var list k7v1.SandboxForkList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		log.FromContext(ctx).Error(err, "list forks for placement", "source", name)
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		src := list.Items[i].Spec.Source
		match := !snapshot && src.SandboxRef != nil && src.SandboxRef.Name == name
		if snapshot && src.SnapshotRef != nil && src.SnapshotRef.Name == name {
			match = true
		}
		if match {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}
func (r *Reconciler) requestsForRuntime(ctx context.Context, obj client.Object) []reconcile.Request {
	var list k7v1.SandboxSnapshotList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "list snapshots for placement", "runtime", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		if list.Items[i].Spec.Source.SandboxRef.Name == obj.GetName() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}
