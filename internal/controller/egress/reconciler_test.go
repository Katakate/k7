// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package egress

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func TestProtocolSelectsOneOrBoth(t *testing.T) {
	deny := true
	planOf := func(protocol string) plan {
		return compile(&k7v1.EgressPolicy{Spec: k7v1.EgressPolicySpec{DefaultDeny: &deny, Allow: []k7v1.EgressAllow{{CIDR: "10.0.0.0/8", Protocol: protocol, Ports: []k7v1.EgressPort{443}}}}}, false)
	}
	tcp, udp, both, bad := planOf(""), planOf("UDP"), planOf("Both"), planOf("SCTP")
	if tcp.rules[0].proto != "" || len(userPorts(tcp.rules[0].ports, tcp.rules[0].proto)) != 1 {
		t.Fatalf("default: %+v", tcp.rules)
	}
	if udp.rules[0].proto != "UDP" || len(userPorts(udp.rules[0].ports, udp.rules[0].proto)) != 1 {
		t.Fatal("udp")
	}
	if both.rules[0].proto != "Both" || len(userPorts(both.rules[0].ports, both.rules[0].proto)) != 2 {
		t.Fatal("both")
	}
	if bad.reason != k7v1.ReasonInvalid || bad.allow {
		t.Fatalf("invalid: %+v", bad)
	}
	ports := userPorts(udp.rules[0].ports, "UDP")
	if ports[0].Protocol == nil || *ports[0].Protocol != corev1.ProtocolUDP {
		t.Fatalf("udp port: %+v", ports)
	}
}

func TestChangingTCPToBothUpdatesThePolicyInPlace(t *testing.T) {
	sb := sandbox("box", map[string]string{"app": "box"})
	allow := k7v1.EgressAllow{CIDR: "10.0.0.0/8", Protocol: "TCP", Ports: []k7v1.EgressPort{443}}
	r, c := newEgressReconciler(t, false, policy("allow", true, allow), sb)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "allow"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var before networkingv1.NetworkPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &before); err != nil {
		t.Fatal(err)
	}
	if before.ResourceVersion == "" || !hasUserPort(before.Spec.Egress, "10.0.0.0/8", 443) {
		t.Fatalf("tcp policy: rv %q egress %+v", before.ResourceVersion, before.Spec.Egress)
	}
	var pol k7v1.EgressPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &pol); err != nil {
		t.Fatal(err)
	}
	pol.Spec.Allow[0].Protocol = "Both"
	if err := c.Update(context.Background(), &pol); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var after networkingv1.NetworkPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &after); err != nil {
		t.Fatal(err)
	}
	if after.Name != before.Name || after.ResourceVersion == before.ResourceVersion || !hasBothPorts(after.Spec.Egress, "10.0.0.0/8", 443) {
		t.Fatalf("updated in place: rv %s/%s egress %+v", before.ResourceVersion, after.ResourceVersion, after.Spec.Egress)
	}
}

func TestCIDRBecomesNetworkPolicy(t *testing.T) {
	sb := sandbox("box", map[string]string{"app": "box"})
	r, c := newEgressReconciler(t, false, policy("allow", true, k7v1.EgressAllow{CIDR: "10.0.0.0/8", Ports: []k7v1.EgressPort{443}}), sb)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "allow"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var np networkingv1.NetworkPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &np); err != nil {
		t.Fatal(err)
	}
	if np.Spec.PodSelector.MatchLabels["app"] != "box" {
		t.Fatalf("selector: %+v", np.Spec.PodSelector)
	}
	if !hasCIDR(np.Spec.Egress, "10.0.0.0/8") || !hasDNS(np.Spec.Egress) || !hasUserPort(np.Spec.Egress, "10.0.0.0/8", 443) {
		t.Fatalf("networkpolicy: %+v", np.Spec.Egress)
	}
	var baseline networkingv1.NetworkPolicy
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "allow-baseline"}, &baseline); err != nil {
		t.Fatal(err)
	}
	if len(baseline.Spec.PodSelector.MatchLabels) != 0 || !hasDNS(baseline.Spec.Egress) || hasCIDR(baseline.Spec.Egress, "10.0.0.0/8") {
		t.Fatalf("baseline: %+v", baseline.Spec)
	}
	var got k7v1.EgressPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Backend != k7v1.EgressBackendNetworkPolicy || len(got.Status.Unsupported) != 0 || !ready(&got, metav1.ConditionTrue, k7v1.ReasonCompiled) {
		t.Fatalf("status: %+v", got.Status)
	}
	var updated sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "box"}, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Spec.OperatingMode == sandboxv1.SandboxOperatingModeSuspended || updated.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] == "true" {
		t.Fatal("cidr policy suspended or gated the sandbox")
	}
	if updated.Spec.PodTemplate.ObjectMeta.Labels["k7.katakate.org/e.allow"] == "true" {
		t.Fatalf("controller wrote a pod label: %v", updated.Spec.PodTemplate.ObjectMeta.Labels)
	}
}

func TestDomainWithoutCiliumIsUnsupportedAndDenies(t *testing.T) {
	sb := sandbox("box", map[string]string{"app": "box"})
	r, c := newEgressReconciler(t, false, policy("names", true, k7v1.EgressAllow{FQDN: "*.pypi.org", Ports: []k7v1.EgressPort{443}}), sb)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "names"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var np networkingv1.NetworkPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &np); err != nil {
		t.Fatal(err)
	}
	if hasCIDR(np.Spec.Egress, "10.0.0.0/8") || !hasDNS(np.Spec.Egress) || np.Spec.PolicyTypes[0] != networkingv1.PolicyTypeEgress {
		t.Fatalf("domain rule was allowed: %+v", np.Spec)
	}
	var got k7v1.EgressPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Backend != k7v1.EgressBackendNetworkPolicy || len(got.Status.Unsupported) != 1 || got.Status.Unsupported[0] != "fqdn:*.pypi.org" || !ready(&got, metav1.ConditionFalse, k7v1.ReasonUnsupported) {
		t.Fatalf("status: %+v", got.Status)
	}
	var updated sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "box"}, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Spec.OperatingMode != "" {
		t.Fatalf("mode: %s", updated.Spec.OperatingMode)
	}
	if updated.Annotations[k7v1.AnnotationEgressHold] != "names" {
		t.Fatalf("hold: %v", updated.Annotations)
	}
	if updated.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] != "true" {
		t.Fatalf("start was not gated: %v", updated.Spec.PodTemplate.ObjectMeta.Annotations)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), req.NamespacedName, &np); err != nil {
		t.Fatal(err)
	}
	if hasCIDR(np.Spec.Egress, "10.0.0.0/8") || !hasDNS(np.Spec.Egress) {
		t.Fatal("second reconcile installed an allow")
	}
}

func TestCiliumCompilesDomainAndCIDR(t *testing.T) {
	sb := sandbox("box", map[string]string{"app": "box"})
	r, c := newEgressReconciler(t, true, policy("both", true,
		k7v1.EgressAllow{CIDR: "10.0.0.0/8", Ports: []k7v1.EgressPort{443}},
		k7v1.EgressAllow{FQDN: "*.pypi.org", Ports: []k7v1.EgressPort{443}},
		k7v1.EgressAllow{FQDN: "pypi.org", Ports: []k7v1.EgressPort{443}},
	), sb)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "both"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ciliumKind)
	if err := c.Get(context.Background(), req.NamespacedName, obj); err != nil {
		t.Fatal(err)
	}
	egress, _, err := unstructured.NestedSlice(obj.Object, "spec", "egress")
	if err != nil || len(egress) != 4 {
		t.Fatalf("egress: %v %v", egress, err)
	}
	if _, ok := egress[0].(map[string]any)["toEndpoints"]; !ok {
		t.Fatalf("dns rule: %#v", egress[0])
	}
	if _, ok := egress[1].(map[string]any)["toCIDR"]; !ok {
		t.Fatalf("cidr rule: %#v", egress[1])
	}
	pattern := egress[2].(map[string]any)["toFQDNs"].([]any)[0].(map[string]any)["matchPattern"]
	name := egress[3].(map[string]any)["toFQDNs"].([]any)[0].(map[string]any)["matchName"]
	if pattern != "*.pypi.org" || name != "pypi.org" {
		t.Fatalf("fqdn: %#v %#v", egress[1], egress[2])
	}
	if !ciliumPorts(egress[1], "443") || !ciliumPorts(egress[2], "443") {
		t.Fatalf("user ports: %#v %#v", egress[1], egress[2])
	}
	if err := c.Get(context.Background(), req.NamespacedName, &networkingv1.NetworkPolicy{}); err == nil {
		t.Fatal("cilium policy also created a NetworkPolicy")
	}
	var got k7v1.EgressPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Backend != k7v1.EgressBackendCilium || len(got.Status.Unsupported) != 0 || !ready(&got, metav1.ConditionTrue, k7v1.ReasonCompiled) {
		t.Fatalf("status: %+v", got.Status)
	}
	var updated sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "box"}, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Spec.OperatingMode == sandboxv1.SandboxOperatingModeSuspended {
		t.Fatal("cilium policy suspended the sandbox")
	}
}

func TestRemovingTheDomainRuleRestoresTheSandbox(t *testing.T) {
	sb := sandbox("box", map[string]string{"app": "box"})
	r, c := newEgressReconciler(t, false, policy("names", true, k7v1.EgressAllow{FQDN: "*.pypi.org", Ports: []k7v1.EgressPort{443}}), sb)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "names"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var got k7v1.EgressPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	got.Spec.Allow = []k7v1.EgressAllow{{CIDR: "10.0.0.0/8", Ports: []k7v1.EgressPort{80}}}
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var np networkingv1.NetworkPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &np); err != nil {
		t.Fatal(err)
	}
	if !hasCIDR(np.Spec.Egress, "10.0.0.0/8") || !hasDNS(np.Spec.Egress) {
		t.Fatalf("networkpolicy: %+v", np.Spec)
	}
	var updated sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "box"}, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Spec.OperatingMode != "" || updated.Annotations[k7v1.AnnotationEgressHold] != "" || updated.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] != "" {
		t.Fatalf("sandbox stayed held: mode=%s annotations=%v template=%v", updated.Spec.OperatingMode, updated.Annotations, updated.Spec.PodTemplate.ObjectMeta.Annotations)
	}
}

func TestProbeCiliumNoMatch(t *testing.T) {
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{{Group: "", Version: "v1"}})
	ok, err := ProbeCilium(mapper)(context.Background())
	if err != nil || ok {
		t.Fatalf("cilium=%v err=%v", ok, err)
	}
}

func newEgressReconciler(t *testing.T, cilium bool, objs ...client.Object) (*Reconciler, client.Client) {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := k7v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := sandboxv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&k7v1.EgressPolicy{}).WithObjects(objs...).Build()
	return &Reconciler{
		DNS:    "10.96.0.10/32",
		Client: c,
		Scheme: s,
		Probe: func(context.Context) (bool, error) {
			return cilium, nil
		},
	}, c
}

func policy(name string, deny bool, allow ...k7v1.EgressAllow) *k7v1.EgressPolicy {
	return &k7v1.EgressPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec: k7v1.EgressPolicySpec{
			SandboxSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "box"}},
			DefaultDeny:     &deny,
			Allow:           allow,
		},
	}
}

func sandbox(name string, labels map[string]string) *sandboxv1.Sandbox {
	return &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Labels: labels, UID: types.UID("uid-" + name)},
		Spec: sandboxv1.SandboxSpec{SandboxBlueprint: sandboxv1.SandboxBlueprint{PodTemplate: sandboxv1.PodTemplate{
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "pause", Image: "registry.k8s.io/pause:3.10"}}},
		}}},
	}
}

func hasCIDR(rules []networkingv1.NetworkPolicyEgressRule, cidr string) bool {
	for _, rule := range rules {
		if len(rule.To) == 1 && rule.To[0].IPBlock != nil && rule.To[0].IPBlock.CIDR == cidr {
			return true
		}
	}
	return false
}

func hasUserPort(rules []networkingv1.NetworkPolicyEgressRule, cidr string, number int32) bool {
	for _, rule := range rules {
		if len(rule.To) != 1 || rule.To[0].IPBlock == nil || rule.To[0].IPBlock.CIDR != cidr {
			continue
		}
		seen := map[corev1.Protocol]bool{}
		for _, port := range rule.Ports {
			if port.Port == nil || port.Port.IntVal != number || port.Protocol == nil {
				continue
			}
			seen[*port.Protocol] = true
		}
		return seen[corev1.ProtocolTCP] && !seen[corev1.ProtocolUDP]
	}
	return false
}

func hasBothPorts(rules []networkingv1.NetworkPolicyEgressRule, cidr string, number int32) bool {
	for _, rule := range rules {
		if len(rule.To) != 1 || rule.To[0].IPBlock == nil || rule.To[0].IPBlock.CIDR != cidr {
			continue
		}
		seen := map[corev1.Protocol]bool{}
		for _, port := range rule.Ports {
			if port.Port == nil || port.Port.IntVal != number || port.Protocol == nil {
				continue
			}
			seen[*port.Protocol] = true
		}
		return seen[corev1.ProtocolTCP] && seen[corev1.ProtocolUDP]
	}
	return false
}
func ciliumPorts(rule any, number string) bool {
	ports, _, err := unstructured.NestedSlice(map[string]any{"ports": rule.(map[string]any)["toPorts"]}, "ports")
	if err != nil || len(ports) != 1 {
		return false
	}
	listed, _, err := unstructured.NestedSlice(ports[0].(map[string]any), "ports")
	if err != nil {
		return false
	}
	seen := map[string]bool{}
	for _, item := range listed {
		row := item.(map[string]any)
		if row["port"] == number {
			seen[fmt.Sprint(row["protocol"])] = true
		}
	}
	return seen["TCP"] && !seen["UDP"]
}
func hasDNS(rules []networkingv1.NetworkPolicyEgressRule) bool {
	if len(rules) == 0 || len(rules[0].To) != 2 || rules[0].To[0].IPBlock == nil || rules[0].To[0].IPBlock.CIDR != "10.96.0.10/32" {
		return false
	}
	pods := rules[0].To[1]
	if pods.NamespaceSelector == nil || !slices.Equal(pods.NamespaceSelector.MatchExpressions[0].Values, []string{"kube-system", "openshift-dns"}) {
		return false
	}
	var ports []string
	for _, port := range rules[0].Ports {
		ports = append(ports, fmt.Sprintf("%s/%d", *port.Protocol, port.Port.IntVal))
	}
	return slices.Equal(ports, []string{"TCP/53", "UDP/53", "TCP/5353", "UDP/5353"})
}

func ready(policy *k7v1.EgressPolicy, status metav1.ConditionStatus, reason string) bool {
	for _, cond := range policy.Status.Conditions {
		if cond.Type == k7v1.ConditionReady && cond.Status == status && cond.Reason == reason {
			return true
		}
	}
	return false
}

func TestNameServer(t *testing.T) {
	for in, want := range map[string]string{
		"search a.svc\nnameserver 10.43.0.10\nnameserver 1.1.1.1\noptions ndots:5\n": "10.43.0.10/32",
		"nameserver fd00::a": "fd00::a/128",
		"search a.svc\n":     "",
	} {
		path := filepath.Join(t.TempDir(), "resolv.conf")
		if err := os.WriteFile(path, []byte(in), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := NameServer(path); got != want || (err == nil) != (want != "") {
			t.Errorf("%q: %q %v, want %q", in, got, err, want)
		}
	}
}
