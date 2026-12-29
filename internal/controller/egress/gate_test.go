// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package egress

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	jsonpatch "github.com/evanphx/json-patch/v5"
	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func TestStartGateStampsTheHoldBeforeThePodExists(t *testing.T) {
	holding := gatePolicy("hold-early", metav1.ConditionFalse)
	ready := gatePolicy("already", metav1.ConditionTrue)
	scheme := runtime.NewScheme()
	if err := k7v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&k7v1.EgressPolicy{}).WithObjects(holding, ready).Build()
	gate := &StartGate{Reader: c}
	raw := sandboxRaw(t, map[string]string{"hold": "early"})
	got := applyAdmission(t, raw, gate.Handle(context.Background(), request(raw)))
	if got.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] != "true" {
		t.Fatalf("start gate = %v", got.Spec.PodTemplate.ObjectMeta.Annotations)
	}
	if got.Annotations[k7v1.AnnotationEgressHold] != "hold-early" {
		t.Fatalf("hold = %q", got.Annotations[k7v1.AnnotationEgressHold])
	}

	other := sandboxRaw(t, map[string]string{"hold": "other"})
	skipped := applyAdmission(t, other, gate.Handle(context.Background(), request(other)))
	if skipped.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] != "" || skipped.Annotations[k7v1.AnnotationEgressHold] != "" {
		t.Fatalf("unselected sandbox was held: %#v", skipped)
	}
	open := sandboxRaw(t, map[string]string{"hold": "early"})
	onlyReady := &StartGate{Reader: fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&k7v1.EgressPolicy{}).WithObjects(ready).Build()}
	released := applyAdmission(t, open, onlyReady.Handle(context.Background(), request(open)))
	if released.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] != "" {
		t.Fatalf("ready policy gated the sandbox: %v", released.Spec.PodTemplate.ObjectMeta.Annotations)
	}
}

func TestStartGateDoesNotDenyWhileTheEgressPolicyCRDIsNotServed(t *testing.T) {
	notServed := missingEgressPolicyCRD()
	const missing = "the server could not find the requested resource (get egresspolicies.k7.katakate.org)"
	if notServed.Error() != missing {
		t.Fatalf("fixture error = %q", notServed.Error())
	}
	holding := gatePolicy("hold-early", metav1.ConditionFalse)
	scheme := runtime.NewScheme()
	if err := k7v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	served := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&k7v1.EgressPolicy{}).WithObjects(holding).Build()
	reader := &crdNotServed{left: 2, err: notServed, served: served}
	gate := &StartGate{Reader: reader}
	raw := sandboxRaw(t, map[string]string{"hold": "early"})
	resp := gate.Handle(context.Background(), request(raw))
	if !resp.Allowed {
		msg := ""
		if resp.Result != nil {
			msg = resp.Result.Message
		}
		t.Fatalf("webhook denied while the egress policy CRD was not served: %s", msg)
	}
	got := applyAdmission(t, raw, resp)
	if got.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] != "true" {
		t.Fatalf("start gate = %v", got.Spec.PodTemplate.ObjectMeta.Annotations)
	}
	if reader.left != 0 || reader.calls < 2 {
		t.Fatalf("listed %d times with %d unserved responses left", reader.calls, reader.left)
	}
}

func TestStartGateDeniesWhenTheEgressPolicyCRDStaysUnserved(t *testing.T) {
	if defaultEgressPolicyCRDWait >= 10*time.Second {
		t.Fatalf("wait %s is not below the webhook timeout", defaultEgressPolicyCRDWait)
	}
	prev := egressPolicyCRDWait
	egressPolicyCRDWait = 150 * time.Millisecond
	t.Cleanup(func() { egressPolicyCRDWait = prev })
	reader := &unservedEgress{err: missingEgressPolicyCRD()}
	gate := &StartGate{Reader: reader}
	raw := sandboxRaw(t, map[string]string{"hold": "early"})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	resp := gate.Handle(ctx, request(raw))
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("waited %s for a CRD that stayed unserved", elapsed)
	}
	if ctx.Err() != nil {
		t.Fatal("the admission request ended before the wait cap")
	}
	if resp.Allowed || resp.Result == nil || resp.Result.Message != errEgressPolicyCRDNotServed {
		t.Fatalf("deny = %#v", resp.Result)
	}
	if reader.calls < 2 {
		t.Fatalf("listed %d times", reader.calls)
	}
}

func TestEgressPolicyNotServedUsesStatusDetails(t *testing.T) {
	if !egressPolicyNotServed(missingEgressPolicyCRD()) {
		t.Fatal("not-found for egresspolicies.k7.katakate.org was not unserved")
	}
	other := apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "deployments"}, "web")
	if egressPolicyNotServed(other) {
		t.Fatal("an unrelated not-found was treated as an unserved egress policy CRD")
	}
	if !egressPolicyNotServed(errors.New("the server could not find the requested resource")) {
		t.Fatal("wording fallback missed")
	}
}

func missingEgressPolicyCRD() error {
	return apierrors.NewGenericServerResponse(http.StatusNotFound, http.MethodGet, schema.GroupResource{
		Group: k7v1.GroupVersion.Group, Resource: egressPolicyResource,
	}, "", "unknown", 0, true)
}

type unservedEgress struct {
	err   error
	calls int
}

func (u *unservedEgress) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("unused")
}

func (u *unservedEgress) List(context.Context, client.ObjectList, ...client.ListOption) error {
	u.calls++
	return u.err
}

// crdNotServed returns the apiserver 404 for the first left lists, then the served reader.
type crdNotServed struct {
	left   int
	calls  int
	err    error
	served client.Reader
}

func (c *crdNotServed) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("unused")
}

func (c *crdNotServed) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.calls++
	if c.left > 0 {
		c.left--
		return c.err
	}
	return c.served.List(ctx, list, opts...)
}

func gatePolicy(name string, status metav1.ConditionStatus) *k7v1.EgressPolicy {
	return &k7v1.EgressPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec:       k7v1.EgressPolicySpec{SandboxSelector: metav1.LabelSelector{MatchLabels: map[string]string{"hold": "early"}}},
		Status: k7v1.EgressPolicyStatus{Conditions: []metav1.Condition{{
			Type: k7v1.ConditionReady, Status: status, Reason: k7v1.ReasonUnsupported,
		}}},
	}
}

func sandboxRaw(t *testing.T, labels map[string]string) []byte {
	t.Helper()
	raw, err := json.Marshal(&sandboxv1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "held", Namespace: "ns", Labels: labels}})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func request(raw []byte) admission.Request {
	return admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: "ns", Object: runtime.RawExtension{Raw: raw},
	}}
}

func applyAdmission(t *testing.T, raw []byte, resp admission.Response) sandboxv1.Sandbox {
	t.Helper()
	if !resp.Allowed {
		t.Fatalf("denied: %#v", resp.Result)
	}
	out := raw
	if len(resp.Patches) > 0 {
		doc, err := json.Marshal(resp.Patches)
		if err != nil {
			t.Fatal(err)
		}
		patch, err := jsonpatch.DecodePatch(doc)
		if err != nil {
			t.Fatal(err)
		}
		out, err = patch.Apply(raw)
		if err != nil {
			t.Fatal(err)
		}
	}
	var sb sandboxv1.Sandbox
	if err := json.Unmarshal(out, &sb); err != nil {
		t.Fatal(err)
	}
	return sb
}
