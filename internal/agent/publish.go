// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package agent

import (
	"context"
	"encoding/json"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/driverapi"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

func WriteReport(ctx context.Context, c client.Client, node string, resp *driverapi.GetCapabilitiesResponse) (bool, error) {
	desired, err := labelsOf(resp)
	if err != nil {
		return false, err
	}
	raw, err := json.Marshal(desired)
	if err != nil {
		return false, err
	}
	pod, err := agentPod(ctx, c, node)
	if err != nil {
		return false, err
	}
	if pod.Annotations[CapabilityReportAnnotation] == string(raw) {
		return false, nil
	}
	base := pod.DeepCopy()
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[CapabilityReportAnnotation] = string(raw)
	if err := c.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
		return false, fmt.Errorf("write capability report on %s: %w", pod.Name, err)
	}
	return true, nil
}
func PublishedCaps(ctx context.Context, c client.Reader, process string, rt *k7v1.SandboxRuntime) ([]string, error) {
	if len(rt.Status.Capabilities) > 0 {
		return rt.Status.Capabilities, nil
	}
	name := ExecNode(process, rt.Spec.NodeName)
	if name == "" {
		return nil, fmt.Errorf("sandboxruntime %s/%s has no node", rt.Namespace, rt.Name)
	}
	var node corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
		return nil, fmt.Errorf("get node %s: %w", name, err)
	}
	caps, _ := CapabilitiesOf(node.Labels, rt.Status.RuntimeClass)
	return caps, nil
}
func labelsOf(resp *driverapi.GetCapabilitiesResponse) (map[string]string, error) {
	if resp == nil {
		return nil, fmt.Errorf("GetCapabilities response is nil")
	}
	return LabelsFromRuntimes(resp.GetRuntimes())
}
func agentPod(ctx context.Context, c client.Client, node string) (*corev1.Pod, error) {
	if node == "" {
		return nil, fmt.Errorf("node name is required")
	}
	var list corev1.PodList
	if err := c.List(ctx, &list, client.MatchingLabels{ComponentLabel: NodeAgentComponent}); err != nil {
		return nil, err
	}
	var found *corev1.Pod
	for i := range list.Items {
		pod := &list.Items[i]
		if pod.Spec.NodeName != node {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("more than one node-agent pod on %s", node)
		}
		found = pod
	}
	if found == nil {
		return nil, fmt.Errorf("node-agent pod on %s was not found", node)
	}
	return found, nil
}
func publishMap(ctx context.Context, c client.Client, nodeName string, desired map[string]string) (bool, error) {
	var node corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return false, fmt.Errorf("get node %s: %w", nodeName, err)
	}
	updated, changed := Apply(node.Labels, desired)
	if !changed {
		return false, nil
	}
	base := node.DeepCopy()
	node.Labels = updated
	if err := c.Patch(ctx, &node, client.MergeFrom(base)); err != nil {
		return false, fmt.Errorf("label node %s: %w", nodeName, err)
	}
	return true, nil
}

type LabelSync struct{ client.Client }

func (s *LabelSync) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pod corev1.Pod
	if err := s.Get(ctx, req.NamespacedName, &pod); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	raw := pod.Annotations[CapabilityReportAnnotation]
	if pod.Labels[ComponentLabel] != NodeAgentComponent || raw == "" || pod.Spec.NodeName == "" {
		return ctrl.Result{}, nil
	}
	var desired map[string]string
	if err := json.Unmarshal([]byte(raw), &desired); err != nil {
		return ctrl.Result{}, fmt.Errorf("capability report on %s: %w", pod.Name, err)
	}
	for key := range desired {
		if !OwnedLabel(key) {
			return ctrl.Result{}, fmt.Errorf("capability report on %s has %s", pod.Name, key)
		}
	}
	if _, err := publishMap(ctx, s.Client, pod.Spec.NodeName, desired); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}
func (s *LabelSync) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("nodelabels").
		For(&corev1.Pod{}).
		WithEventFilter(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return obj.GetLabels()[ComponentLabel] == NodeAgentComponent
		})).
		Complete(s)
}
