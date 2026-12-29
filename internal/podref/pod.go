// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package podref

import (
	"context"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func ForSandbox(ctx context.Context, c client.Reader, sb *sandboxv1.Sandbox) (*corev1.Pod, error) {
	name := sb.Name
	if annotated := sb.Annotations[sandboxv1.SandboxPodNameAnnotation]; annotated != "" {
		name = annotated
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: sb.Namespace, Name: name}, &pod); err != nil {
		return nil, err
	}
	owner := metav1.GetControllerOf(&pod)
	if owner == nil || owner.Kind != "Sandbox" || owner.Name != sb.Name || owner.UID != sb.UID {
		return nil, fmt.Errorf("pod %s/%s is not controlled by sandbox %s", pod.Namespace, pod.Name, sb.Name)
	}
	return &pod, nil
}
func ForRuntime(ctx context.Context, c client.Reader, rt *k7v1.SandboxRuntime) (*corev1.Pod, error) {
	if rt.Spec.PodName == "" {
		return nil, apierrors.NewNotFound(corev1.Resource("pods"), rt.Name)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: rt.Namespace, Name: rt.Spec.PodName}, &pod); err != nil {
		return nil, err
	}
	owner := metav1.GetControllerOf(&pod)
	if owner == nil || owner.Kind != "Sandbox" || owner.Name != rt.Name {
		return nil, fmt.Errorf("pod %s/%s is not controlled by sandbox %s", pod.Namespace, pod.Name, rt.Name)
	}
	if pod.Spec.NodeName != rt.Spec.NodeName {
		return nil, fmt.Errorf("pod %s/%s is on %s, placement says %s", pod.Namespace, pod.Name, pod.Spec.NodeName, rt.Spec.NodeName)
	}
	return &pod, nil
}
