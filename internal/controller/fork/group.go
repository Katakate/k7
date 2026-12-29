// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package fork

import (
	"context"
	"encoding/json"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/conditions"
	"github.com/Katakate/k7/internal/driverapi"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"slices"
	"time"
)

const groupPlanAnnotation = "k7.katakate.org/group-plan"

type GroupReconciler struct {
	Reconciler
}

func (r *GroupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.RPCTimeout <= 0 || r.Driver == nil {
		return ctrl.Result{}, fmt.Errorf("group reconciler requires rpc timeout and driver")
	}
	var group k7v1.SandboxGroup
	if err := r.Get(ctx, req.NamespacedName, &group); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !group.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if group.Spec.Protocol == "" {
		return ctrl.Result{}, r.finish(ctx, &group, nil, "", nil, metav1.Condition{
			Type: k7v1.ConditionGrouped, Status: metav1.ConditionFalse, Reason: k7v1.ReasonGroupProtocolMissing, Message: "group protocol is required",
		})
	}
	names, err := forkNames(group.Spec.NameTemplate, group.Spec.Count)
	if err != nil {
		return ctrl.Result{}, r.finish(ctx, &group, nil, "", nil, metav1.Condition{
			Type: k7v1.ConditionGrouped, Status: metav1.ConditionFalse, Reason: "InvalidName", Message: err.Error(),
		})
	}
	probe := k7v1.SandboxFork{ObjectMeta: metav1.ObjectMeta{Namespace: group.Namespace, Name: group.Name}, Spec: k7v1.SandboxForkSpec{
		Source: group.Spec.Source, Count: group.Spec.Count, Placement: k7v1.ForkPlacementSameNode,
	}}
	src, skip, err := r.resolve(ctx, &probe, "fork-live")
	if err != nil {
		return ctrl.Result{}, err
	}
	if skip {
		return ctrl.Result{RequeueAfter: r.RPCTimeout}, nil
	}
	if src.fail != "" {
		return ctrl.Result{}, r.finish(ctx, &group, nil, "", nil, metav1.Condition{
			Type: k7v1.ConditionGrouped, Status: metav1.ConditionFalse, Reason: src.reason, Message: src.fail,
		})
	}
	if src.node == "" {
		return ctrl.Result{}, fmt.Errorf("group %s/%s has no node", group.Namespace, group.Name)
	}
	ctx = agent.WithNode(ctx, src.node)
	plan, err := r.groupPlan(ctx, &group, names, src)
	if err != nil || plan == nil {
		return ctrl.Result{}, err
	}
	if err := r.ensureGroup(ctx, &group, src.template, plan); err != nil {
		return ctrl.Result{}, err
	}
	cut := metav1.NewTime(plan.CutAt)
	return ctrl.Result{}, r.finish(ctx, &group, plan.Names, src.node, &cut, metav1.Condition{
		Type: k7v1.ConditionGrouped, Status: metav1.ConditionTrue, Reason: k7v1.ReasonGrouped,
		Message: fmt.Sprintf("%d members share cut %s", len(plan.Names), plan.CutAt.UTC().Format(time.RFC3339Nano)),
	})
}
func (r *GroupReconciler) groupPlan(ctx context.Context, group *k7v1.SandboxGroup, names []string, src *resolved) (*forkPlan, error) {
	var fresh k7v1.SandboxGroup
	if err := r.Get(ctx, client.ObjectKeyFromObject(group), &fresh); err != nil {
		return nil, err
	}
	if raw := fresh.Annotations[groupPlanAnnotation]; raw != "" {
		var stored forkPlan
		if err := json.Unmarshal([]byte(raw), &stored); err != nil {
			return nil, fmt.Errorf("group plan for %s/%s: %w", group.Namespace, group.Name, err)
		}
		if !slices.Equal(stored.Names, names) || len(stored.Patches) != len(names) {
			return nil, fmt.Errorf("stored group plan for %s/%s does not match this request", group.Namespace, group.Name)
		}
		return &stored, nil
	}
	req := &driverapi.PrepareForkRequest{Count: group.Spec.Count, Placement: string(k7v1.ForkPlacementSameNode)}
	if src.podUID != "" {
		req.Source = &driverapi.PrepareForkRequest_PodUid{PodUid: src.podUID}
	} else {
		req.Source = &driverapi.PrepareForkRequest_KeyframeId{KeyframeId: src.keyframe}
	}
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	resp, err := r.Driver.PrepareFork(callCtx, req)
	cancel()
	if err != nil {
		return nil, err
	}
	if resp.GetCutAt() == nil || len(resp.GetPatches()) != len(names) {
		return nil, fmt.Errorf("PrepareFork returned %d patches for %d group members", len(resp.GetPatches()), len(names))
	}
	plan := &forkPlan{CutAt: resp.GetCutAt().AsTime().UTC(), Names: names, Kind: src.kind, Source: src.name}
	for i, patch := range resp.GetPatches() {
		if patch.GetNodeName() != src.node {
			return nil, r.finish(ctx, group, nil, "", nil, metav1.Condition{
				Type: k7v1.ConditionGrouped, Status: metav1.ConditionFalse, Reason: k7v1.ReasonPlacementNotSameNode,
				Message: fmt.Sprintf("driver placed member %d on %s, not %s", i, patch.GetNodeName(), src.node),
			})
		}
		anns := map[string]string{}
		for key, value := range patch.GetAnnotations() {
			anns[key] = value
		}
		anns["k7.katakate.org/group"] = group.Name
		anns["k7.katakate.org/group-protocol"] = group.Spec.Protocol
		plan.Patches = append(plan.Patches, forkPatch{Annotations: anns, NodeName: patch.GetNodeName()})
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[groupPlanAnnotation] = string(raw)
	if err := r.Update(ctx, &fresh); err != nil {
		return nil, fmt.Errorf("store group plan %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	log.FromContext(ctx).Info("GroupFork ok", "group", group.Name, "namespace", group.Namespace, "count", len(names), "protocol", group.Spec.Protocol, "cutAt", plan.CutAt.Format(time.RFC3339Nano))
	return plan, nil
}
func (r *GroupReconciler) ensureGroup(ctx context.Context, group *k7v1.SandboxGroup, source *sandboxv1.Sandbox, plan *forkPlan) error {
	for i, name := range plan.Names {
		if err := r.ensureSandbox(ctx, group.Namespace, name, source, plan, plan.Patches[i]); err != nil {
			return err
		}
	}
	return nil
}
func (r *GroupReconciler) finish(ctx context.Context, group *k7v1.SandboxGroup, members []string, node string, cut *metav1.Time, cond metav1.Condition) error {
	var fresh k7v1.SandboxGroup
	if err := r.Get(ctx, client.ObjectKeyFromObject(group), &fresh); err != nil {
		return err
	}
	cond.ObservedGeneration = fresh.Generation
	next := conditions.Set(fresh.Status.Conditions, cond)
	if slices.Equal(fresh.Status.Members, members) && fresh.Status.Node == node && groupTimeEqual(fresh.Status.CutAt, cut) && slices.EqualFunc(fresh.Status.Conditions, next, conditionEqual) {
		return nil
	}
	fresh.Status.Members = members
	fresh.Status.Node = node
	fresh.Status.CutAt = cut
	fresh.Status.Conditions = next
	if err := r.Status().Update(ctx, &fresh); err != nil {
		return fmt.Errorf("update group status %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	return nil
}
func groupTimeEqual(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(b)
}
func (r *GroupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("sandboxgroup").For(&k7v1.SandboxGroup{}).Complete(r)
}
