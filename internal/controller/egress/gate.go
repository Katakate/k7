// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package egress

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const egressPolicyCRDPoll = 50 * time.Millisecond

const defaultEgressPolicyCRDWait = 7 * time.Second

var egressPolicyCRDWait = defaultEgressPolicyCRDWait

const egressPolicyResource = "egresspolicies"

const errEgressPolicyCRDNotServed = "EgressPolicy CRD is not served"

const StartGatePath = "/mutate-k7-start-gate"

type StartGate struct {
	client.Reader
}

func (g *StartGate) Handle(ctx context.Context, req admission.Request) admission.Response {
	if g.Reader == nil {
		return admission.Errored(http.StatusInternalServerError, errors.New("start gate requires a client"))
	}
	sb := &sandboxv1.Sandbox{}
	if err := json.Unmarshal(req.Object.Raw, sb); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	ns := sb.Namespace
	if ns == "" {
		ns = req.Namespace
	}
	if ns == "" {
		return admission.Errored(http.StatusBadRequest, errors.New("sandbox namespace is required"))
	}
	names, err := g.holding(ctx, ns, sb.Labels)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if len(names) == 0 {
		return admission.Allowed("no egress policy is holding this sandbox")
	}
	mutated := sb.DeepCopy()
	recordHold(mutated, names)
	before, err := json.Marshal(sb)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	after, err := json.Marshal(mutated)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	return admission.PatchResponseFromRaw(before, after)
}

func (g *StartGate) holding(ctx context.Context, namespace string, sandboxLabels map[string]string) ([]string, error) {
	list, err := g.policies(ctx, namespace)
	if err != nil {
		return nil, err
	}
	var names []string
	for i := range list.Items {
		policy := &list.Items[i]
		if !policy.DeletionTimestamp.IsZero() || policyReady(policy) {
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(&policy.Spec.SandboxSelector)
		if err != nil {
			return nil, err
		}
		if selector.Matches(labels.Set(sandboxLabels)) {
			names = append(names, policy.Name)
		}
	}
	slices.Sort(names)
	return names, nil
}

func (g *StartGate) policies(ctx context.Context, namespace string) (k7v1.EgressPolicyList, error) {
	var list k7v1.EgressPolicyList
	waitCtx, cancel := context.WithTimeout(ctx, egressPolicyCRDWait)
	defer cancel()
	err := wait.PollUntilContextCancel(waitCtx, egressPolicyCRDPoll, true, func(ctx context.Context) (bool, error) {
		list = k7v1.EgressPolicyList{}
		err := g.List(ctx, &list, client.InNamespace(namespace))
		if egressPolicyNotServed(err) {
			return false, nil
		}
		return err == nil, err
	})
	if err == nil {
		return list, nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return k7v1.EgressPolicyList{}, errors.New(errEgressPolicyCRDNotServed)
	}
	return k7v1.EgressPolicyList{}, err
}

func egressPolicyNotServed(err error) bool {
	if err == nil {
		return false
	}
	var status apierrors.APIStatus
	if apierrors.IsNotFound(err) && errors.As(err, &status) {
		if d := status.Status().Details; d != nil && d.Group == k7v1.GroupVersion.Group && d.Kind == egressPolicyResource {
			return true
		}
	}
	if meta.IsNoMatchError(err) {
		return true
	}
	return strings.Contains(err.Error(), "the server could not find the requested resource")
}

func policyReady(policy *k7v1.EgressPolicy) bool {
	for _, cond := range policy.Status.Conditions {
		if cond.Type == k7v1.ConditionReady && cond.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

func recordHold(sb *sandboxv1.Sandbox, names []string) {
	if sb.Annotations == nil {
		sb.Annotations = map[string]string{}
	}
	have := splitHold(sb.Annotations[k7v1.AnnotationEgressHold])
	for _, name := range names {
		if !slices.Contains(have, name) {
			have = append(have, name)
		}
	}
	slices.Sort(have)
	sb.Annotations[k7v1.AnnotationEgressHold] = strings.Join(have, ",")
	gateStart(sb)
}
