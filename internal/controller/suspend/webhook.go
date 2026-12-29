// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package suspend

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/resume"
)

const denySuspend = "operatingMode Suspended is refused until a ready suspend snapshot exists; create the snapshot first by setting k7.katakate.org/suspend-requested and wait for SandboxRuntime.status.suspendSnapshot, with the runtime Paused and the pod template marked as the restore target"
const denyNoSuspend = "operatingMode Suspended is refused because this node does not publish suspend: a purpose Suspend snapshot is not proven to survive destruction of the pod sandbox on k7d"

type Validator struct {
	client.Client
}

func (v *Validator) ValidateCreate(context.Context, *sandboxv1.Sandbox) (admission.Warnings, error) {
	return nil, nil
}
func (v *Validator) ValidateDelete(context.Context, *sandboxv1.Sandbox) (admission.Warnings, error) {
	return nil, nil
}
func (v *Validator) ValidateUpdate(ctx context.Context, oldObj, newObj *sandboxv1.Sandbox) (admission.Warnings, error) {
	if newObj.Spec.OperatingMode != sandboxv1.SandboxOperatingModeSuspended || oldObj.Spec.OperatingMode == sandboxv1.SandboxOperatingModeSuspended {
		return nil, nil
	}
	class, ok := resume.RuntimeClass(newObj)
	if !ok {
		return nil, nil
	}
	if err := v.Get(ctx, types.NamespacedName{Name: class}, &k7v1.RuntimeProfile{}); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get runtime profile %s: %w", class, err)
	}
	var rt k7v1.SandboxRuntime
	if err := v.Get(ctx, client.ObjectKeyFromObject(newObj), &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, errors.New(denySuspend)
		}
		return nil, err
	}
	caps, err := agent.PublishedCaps(ctx, v.Client, "", &rt)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(caps, "suspend") {
		return nil, errors.New(denyNoSuspend)
	}
	if rt.Status.SuspendSnapshot == "" {
		return nil, errors.New(denySuspend)
	}
	if !runtimePaused(&rt) {
		return nil, fmt.Errorf("%s: runtime is not Paused", denySuspend)
	}
	var snap k7v1.SandboxSnapshot
	if err := v.Get(ctx, types.NamespacedName{Namespace: newObj.Namespace, Name: rt.Status.SuspendSnapshot}, &snap); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, errors.New(denySuspend)
		}
		return nil, err
	}
	if snap.Status.Phase != k7v1.SnapshotPhaseReady || snap.Status.KeyframeID == "" {
		return nil, errors.New(denySuspend)
	}
	since, sinceErr := time.Parse(time.RFC3339Nano, rt.Status.SuspendSince)
	if sinceErr != nil || resume.SnapshotBeforeRequest(snap.CreationTimestamp.Time, since) {
		return nil, fmt.Errorf("%s: snapshot %s was created at %s, before the suspend request at %q", denySuspend, snap.Name, snap.CreationTimestamp.UTC().Format(time.RFC3339Nano), rt.Status.SuspendSince)
	}
	if !resume.TemplateMarked(newObj, rt.Spec.NodeName, snap.Status.KeyframeID) {
		return nil, fmt.Errorf("%s: pod template is not the restore target", denySuspend)
	}
	return nil, nil
}
func runtimePaused(rt *k7v1.SandboxRuntime) bool {
	if rt.Spec.State != k7v1.SandboxStatePaused {
		return false
	}
	for _, cond := range rt.Status.Conditions {
		if cond.Type == k7v1.ConditionPaused && cond.Status == metav1.ConditionTrue && cond.Reason == k7v1.ReasonPaused {
			return true
		}
	}
	return false
}
