// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package egress

import (
	"context"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/conditions"
	"github.com/Katakate/k7/internal/podref"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"maps"
	"net"
	"net/netip"
	"os"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"slices"
	"strings"
)

const ciliumGVKGroup = "cilium.io"

var ciliumKind = schema.GroupVersionKind{Group: ciliumGVKGroup, Version: "v2", Kind: "CiliumNetworkPolicy"}

type Reconciler struct {
	client.Client
	Scheme *runtime.Scheme
	Probe  func(context.Context) (bool, error)
	DNS    string
}

// NameServer reads the cluster DNS address, as a CIDR, from this pod's own
// resolv.conf: the name of the DNS service differs between distributions.
func NameServer(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	for line := range strings.Lines(string(data)) {
		if f := strings.Fields(line); len(f) > 1 && f[0] == "nameserver" {
			if ip, err := netip.ParseAddr(f[1]); err == nil {
				return netip.PrefixFrom(ip, ip.BitLen()).String(), nil
			}
		}
	}
	return "", fmt.Errorf("%s names no DNS server", path)
}

func ProbeCilium(mapper meta.RESTMapper) func(context.Context) (bool, error) {
	return func(context.Context) (bool, error) {
		if mapper == nil {
			return false, fmt.Errorf("cilium probe requires a REST mapper")
		}
		_, err := mapper.RESTMapping(schema.GroupKind{Group: ciliumKind.Group, Kind: ciliumKind.Kind}, ciliumKind.Version)
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("discover CiliumNetworkPolicy: %w", err)
		}
		return true, nil
	}
}
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Probe == nil || r.Scheme == nil {
		return ctrl.Result{}, fmt.Errorf("egress reconciler requires a cilium probe and a scheme")
	}
	var policy k7v1.EgressPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !policy.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.finalize(ctx, &policy)
	}
	if !controllerutil.ContainsFinalizer(&policy, k7v1.FinalizerEgress) {
		controllerutil.AddFinalizer(&policy, k7v1.FinalizerEgress)
		if err := r.Update(ctx, &policy); err != nil {
			return ctrl.Result{}, fmt.Errorf("add egress finalizer: %w", err)
		}
	}
	cilium, err := r.Probe(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	key, err := labelKey(policy.Name)
	if err != nil {
		if err := r.clearCompiled(ctx, &policy); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.syncSandboxes(ctx, &policy, "", false, false); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.writeStatus(ctx, &policy, k7v1.EgressBackendNetworkPolicy, nil, false, k7v1.ReasonInvalid, err.Error())
	}
	plan := compile(&policy, cilium)
	if err := r.apply(ctx, &policy, key, plan); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.syncSandboxes(ctx, &policy, key, plan.install || !plan.allow, plan.allow); err != nil {
		return ctrl.Result{}, err
	}
	if !plan.ready {
		log.FromContext(ctx).Info("Egress unsupported", "policy", policy.Name, "namespace", policy.Namespace, "unsupported", plan.unsupported, "message", plan.message)
	}
	return ctrl.Result{}, r.writeStatus(ctx, &policy, plan.backend, plan.unsupported, plan.ready, plan.reason, plan.message)
}

type plan struct {
	backend     k7v1.EgressBackend
	unsupported []string
	ready       bool
	reason      string
	message     string
	allow       bool
	install     bool
	rules       []allowRule
}
type allowRule struct {
	cidr, fqdn, proto string
	pattern           bool
	ports             []int32
}

func compile(policy *k7v1.EgressPolicy, cilium bool) plan {
	backend := k7v1.EgressBackendNetworkPolicy
	if cilium {
		backend = k7v1.EgressBackendCilium
	}
	if policy.Spec.DefaultDeny == nil {
		return plan{backend: backend, ready: false, reason: k7v1.ReasonInvalid, message: "defaultDeny is required", allow: false}
	}
	var rules []allowRule
	var unsupported []string
	for i, allow := range policy.Spec.Allow {
		switch {
		case allow.CIDR != "" && allow.FQDN != "":
			return plan{backend: backend, ready: false, reason: k7v1.ReasonInvalid, message: fmt.Sprintf("allow %d sets both cidr and fqdn", i), allow: false}
		case allow.CIDR == "" && allow.FQDN == "":
			return plan{backend: backend, ready: false, reason: k7v1.ReasonInvalid, message: fmt.Sprintf("allow %d sets neither cidr nor fqdn", i), allow: false}
		case len(allow.Ports) == 0:
			return plan{backend: backend, ready: false, reason: k7v1.ReasonInvalid, message: fmt.Sprintf("allow %d has no ports", i), allow: false}
		case allow.Protocol != "" && allow.Protocol != "TCP" && allow.Protocol != "UDP" && allow.Protocol != "Both":
			return plan{backend: backend, ready: false, reason: k7v1.ReasonInvalid, message: fmt.Sprintf("allow %d protocol %q", i, allow.Protocol), allow: false}
		case allow.CIDR != "":
			if _, network, err := net.ParseCIDR(allow.CIDR); err != nil || network.String() != allow.CIDR {
				return plan{backend: backend, ready: false, reason: k7v1.ReasonInvalid, message: fmt.Sprintf("allow %d cidr %q is not a canonical prefix", i, allow.CIDR), allow: false}
			}
			rules = append(rules, allowRule{cidr: allow.CIDR, proto: allow.Protocol, ports: portNumbers(allow.Ports)})
		default:
			pattern, err := classifyFQDN(allow.FQDN)
			if err != nil {
				return plan{backend: backend, ready: false, reason: k7v1.ReasonInvalid, message: err.Error(), allow: false}
			}
			if !cilium {
				unsupported = append(unsupported, "fqdn:"+allow.FQDN)
				continue
			}
			rules = append(rules, allowRule{fqdn: allow.FQDN, pattern: pattern, proto: allow.Protocol, ports: portNumbers(allow.Ports)})
		}
	}
	if len(unsupported) > 0 {
		return plan{
			backend: k7v1.EgressBackendNetworkPolicy, unsupported: unsupported, ready: false, reason: k7v1.ReasonUnsupported,
			message: "CiliumNetworkPolicy is not installed; domain rules are unsupported", allow: false,
		}
	}
	if !*policy.Spec.DefaultDeny {
		return plan{backend: backend, ready: true, reason: k7v1.ReasonCompiled, message: "defaultDeny is false; no egress policy installed", allow: true, install: false}
	}
	message := "NetworkPolicy"
	if cilium {
		message = "CiliumNetworkPolicy"
	}
	return plan{backend: backend, ready: true, reason: k7v1.ReasonCompiled, message: message, allow: true, install: true, rules: rules}
}
func (r *Reconciler) apply(ctx context.Context, policy *k7v1.EgressPolicy, key string, plan plan) error {
	useCilium := plan.install && plan.backend == k7v1.EgressBackendCilium
	useNetwork := (plan.install && plan.backend == k7v1.EgressBackendNetworkPolicy) || !plan.allow
	if useNetwork || useCilium {
		if useNetwork {
			if err := r.applyNetwork(ctx, policy, plan, r.DNS); err != nil {
				return err
			}
		} else if err := r.deleteNetwork(ctx, policy); err != nil {
			return err
		}
		if useCilium {
			if err := r.applyCilium(ctx, policy, plan.rules); err != nil {
				return err
			}
		} else if err := r.deleteCilium(ctx, policy); err != nil {
			return err
		}
		if plan.install {
			log.FromContext(ctx).Info(plan.message+" ok", "policy", policy.Name, "namespace", policy.Namespace)
		}
		return nil
	}
	if err := r.deleteNetwork(ctx, policy); err != nil {
		return err
	}
	return r.deleteCilium(ctx, policy)
}
func (r *Reconciler) applyNetwork(ctx context.Context, policy *k7v1.EgressPolicy, plan plan, dnsCIDR string) error {
	if err := r.upsertNetwork(ctx, policy, policy.Name, networkSpec(policy.Spec.SandboxSelector, plan, dnsCIDR)); err != nil {
		return err
	}
	return r.upsertNetwork(ctx, policy, policy.Name+"-baseline", baselineSpec(dnsCIDR))
}
func (r *Reconciler) upsertNetwork(ctx context.Context, policy *k7v1.EgressPolicy, name string, spec networkingv1.NetworkPolicySpec) error {
	var current networkingv1.NetworkPolicy
	err := r.Get(ctx, types.NamespacedName{Namespace: policy.Namespace, Name: name}, &current)
	if apierrors.IsNotFound(err) {
		obj := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: policy.Namespace}, Spec: spec}
		if err := controllerutil.SetControllerReference(policy, obj, r.Scheme); err != nil {
			return fmt.Errorf("own networkpolicy: %w", err)
		}
		if err := r.Create(ctx, obj); err != nil {
			return fmt.Errorf("create networkpolicy %s/%s: %w", policy.Namespace, name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("get networkpolicy %s/%s: %w", policy.Namespace, name, err)
	}
	if apiequality.Semantic.DeepEqual(current.Spec, spec) {
		return nil
	}
	current.Spec = spec
	if err := r.Update(ctx, &current); err != nil {
		return fmt.Errorf("update networkpolicy %s/%s: %w", policy.Namespace, name, err)
	}
	return nil
}
func networkSpec(selector metav1.LabelSelector, plan plan, dnsCIDR string) networkingv1.NetworkPolicySpec {
	spec := networkingv1.NetworkPolicySpec{
		PodSelector: selector,
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		Egress:      []networkingv1.NetworkPolicyEgressRule{dnsRule(dnsCIDR)},
	}
	if !plan.allow {
		return spec
	}
	for _, rule := range plan.rules {
		if rule.cidr == "" {
			continue
		}
		spec.Egress = append(spec.Egress, networkingv1.NetworkPolicyEgressRule{
			To:    []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: rule.cidr}}},
			Ports: userPorts(rule.ports, rule.proto),
		})
	}
	return spec
}
func baselineSpec(dnsCIDR string) networkingv1.NetworkPolicySpec {
	return networkingv1.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{},
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		Egress:      []networkingv1.NetworkPolicyEgressRule{dnsRule(dnsCIDR)},
	}
}

// dnsRule allows the DNS service's address, and the DNS pods behind it for
// the plugins that check a rule after the address is translated. OpenShift's
// pods are in openshift-dns and listen on 5353.
func dnsRule(cidr string) networkingv1.NetworkPolicyEgressRule {
	return networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{
			{IPBlock: &networkingv1.IPBlock{CIDR: cidr}},
			{NamespaceSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key: corev1.LabelMetadataName, Operator: metav1.LabelSelectorOpIn, Values: []string{"kube-system", "openshift-dns"},
			}}}},
		},
		Ports: userPorts([]int32{53, 5353}, "Both"),
	}
}
func userPorts(ports []int32, proto string) []networkingv1.NetworkPolicyPort {
	tcp, udp := corev1.ProtocolTCP, corev1.ProtocolUDP
	names := map[string][]corev1.Protocol{"": {tcp}, "TCP": {tcp}, "UDP": {udp}, "Both": {tcp, udp}}[proto]
	out := make([]networkingv1.NetworkPolicyPort, 0, len(ports)*len(names))
	for _, number := range ports {
		port := intstr.FromInt32(number)
		for i := range names {
			out = append(out, networkingv1.NetworkPolicyPort{Protocol: &names[i], Port: &port})
		}
	}
	return out
}
func (r *Reconciler) applyCilium(ctx context.Context, policy *k7v1.EgressPolicy, rules []allowRule) error {
	desired := ciliumObject(policy, rules)
	if err := controllerutil.SetControllerReference(policy, desired, r.Scheme); err != nil {
		return fmt.Errorf("own cilium network policy: %w", err)
	}
	var current unstructured.Unstructured
	current.SetGroupVersionKind(ciliumKind)
	err := r.Get(ctx, client.ObjectKeyFromObject(policy), &current)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, desired); err != nil {
			return fmt.Errorf("create CiliumNetworkPolicy %s/%s: %w", policy.Namespace, policy.Name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("get CiliumNetworkPolicy %s/%s: %w", policy.Namespace, policy.Name, err)
	}
	desiredSpec, _, err := unstructured.NestedMap(desired.Object, "spec")
	if err != nil {
		return err
	}
	currentSpec, _, err := unstructured.NestedMap(current.Object, "spec")
	if err != nil {
		return err
	}
	if apiequality.Semantic.DeepEqual(desiredSpec, currentSpec) {
		return nil
	}
	if err := unstructured.SetNestedMap(current.Object, desiredSpec, "spec"); err != nil {
		return err
	}
	if err := r.Update(ctx, &current); err != nil {
		return fmt.Errorf("update CiliumNetworkPolicy %s/%s: %w", policy.Namespace, policy.Name, err)
	}
	return nil
}
func ciliumObject(policy *k7v1.EgressPolicy, rules []allowRule) *unstructured.Unstructured {
	match := map[string]any{}
	for key, value := range policy.Spec.SandboxSelector.MatchLabels {
		match[key] = value
	}
	egress := []any{map[string]any{
		"toEndpoints": []any{map[string]any{"matchLabels": map[string]any{
			"k8s:io.kubernetes.pod.namespace": "kube-system",
			"k8s:k8s-app":                     "kube-dns",
		}}},
		"toPorts": []any{map[string]any{"ports": []any{map[string]any{"port": "53", "protocol": "ANY"}}, "rules": map[string]any{"dns": []any{map[string]any{"matchPattern": "*"}}}}},
	}}
	for _, rule := range rules {
		ports := make([]any, 0, len(rule.ports)*2)
		for _, p := range userPorts(rule.ports, rule.proto) {
			ports = append(ports, map[string]any{"port": fmt.Sprintf("%d", p.Port.IntVal), "protocol": string(*p.Protocol)})
		}
		entry := map[string]any{"toPorts": []any{map[string]any{"ports": ports}}}
		switch {
		case rule.cidr != "":
			entry["toCIDR"] = []any{rule.cidr}
		case rule.pattern:
			entry["toFQDNs"] = []any{map[string]any{"matchPattern": rule.fqdn}}
		default:
			entry["toFQDNs"] = []any{map[string]any{"matchName": rule.fqdn}}
		}
		egress = append(egress, entry)
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cilium.io/v2",
		"kind":       "CiliumNetworkPolicy",
		"metadata": map[string]any{
			"name":      policy.Name,
			"namespace": policy.Namespace,
		},
		"spec": map[string]any{
			"endpointSelector": map[string]any{"matchLabels": match},
			"egress":           egress,
		},
	}}
	obj.SetGroupVersionKind(ciliumKind)
	return obj
}
func (r *Reconciler) clearCompiled(ctx context.Context, policy *k7v1.EgressPolicy) error {
	if err := r.deleteNetwork(ctx, policy); err != nil {
		return err
	}
	return r.deleteCilium(ctx, policy)
}
func (r *Reconciler) deleteNetwork(ctx context.Context, policy *k7v1.EgressPolicy) error {
	for _, name := range []string{policy.Name, policy.Name + "-baseline"} {
		obj := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: policy.Namespace}}
		if err := r.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete networkpolicy %s/%s: %w", policy.Namespace, name, err)
		}
	}
	return nil
}
func (r *Reconciler) deleteCilium(ctx context.Context, policy *k7v1.EgressPolicy) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ciliumKind)
	obj.SetName(policy.Name)
	obj.SetNamespace(policy.Namespace)
	if err := r.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
		return fmt.Errorf("delete CiliumNetworkPolicy %s/%s: %w", policy.Namespace, policy.Name, err)
	}
	return nil
}
func (r *Reconciler) syncSandboxes(ctx context.Context, policy *k7v1.EgressPolicy, key string, stamp, allow bool) error {
	selector, err := metav1.LabelSelectorAsSelector(&policy.Spec.SandboxSelector)
	if err != nil {
		return fmt.Errorf("sandbox selector: %w", err)
	}
	var list sandboxv1.SandboxList
	if err := r.List(ctx, &list, client.InNamespace(policy.Namespace)); err != nil {
		return fmt.Errorf("list sandboxes: %w", err)
	}
	for i := range list.Items {
		sb := &list.Items[i]
		if !sb.DeletionTimestamp.IsZero() {
			continue
		}
		selected := selector.Matches(labels.Set(sb.Labels))
		if err := r.syncSandbox(ctx, policy.Name, key, selected, stamp, allow, sb); err != nil {
			return err
		}
	}
	return nil
}
func (r *Reconciler) syncSandbox(ctx context.Context, policyName, key string, selected, stamp, allow bool, sb *sandboxv1.Sandbox) error {
	original := sb.DeepCopy()
	var err error
	if selected && !allow {
		err = r.hold(ctx, sb, policyName)
	} else {
		err = r.release(ctx, sb, policyName)
	}
	if err != nil {
		return err
	}
	if !sameSandbox(original, sb) {
		if err := r.Update(ctx, sb); err != nil {
			return fmt.Errorf("update sandbox %s/%s: %w", sb.Namespace, sb.Name, err)
		}
	}
	return nil
}
func (r *Reconciler) hold(ctx context.Context, sb *sandboxv1.Sandbox, policyName string) error {
	if sb.Annotations == nil {
		sb.Annotations = map[string]string{}
	}
	delete(sb.Annotations, k7v1.AnnotationEgressHoldMode)
	names := splitHold(sb.Annotations[k7v1.AnnotationEgressHold])
	if !slices.Contains(names, policyName) {
		names = append(names, policyName)
		slices.Sort(names)
		sb.Annotations[k7v1.AnnotationEgressHold] = strings.Join(names, ",")
	}
	pod, err := podref.ForSandbox(ctx, r.Client, sb)
	if apierrors.IsNotFound(err) {
		gateStart(sb)
		return nil
	}
	if err != nil {
		return err
	}
	clearGate(sb)
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, client.ObjectKeyFromObject(sb), &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("sandbox %s/%s has pod %s and no sandboxruntime", sb.Namespace, sb.Name, pod.Name)
		}
		return err
	}
	return r.pauseForHold(ctx, &rt)
}
func (r *Reconciler) pauseForHold(ctx context.Context, rt *k7v1.SandboxRuntime) error {
	if rt.Spec.State == k7v1.SandboxStatePaused {
		return nil
	}
	if rt.Spec.State != k7v1.SandboxStateRunning {
		return fmt.Errorf("sandboxruntime %s/%s state %q is not Running or Paused", rt.Namespace, rt.Name, rt.Spec.State)
	}
	base := rt.DeepCopy()
	if rt.Annotations == nil {
		rt.Annotations = map[string]string{}
	}
	rt.Annotations[k7v1.AnnotationEgressPaused] = "true"
	rt.Spec.State = k7v1.SandboxStatePaused
	if err := r.Patch(ctx, rt, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("pause sandboxruntime %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	return nil
}
func (r *Reconciler) release(ctx context.Context, sb *sandboxv1.Sandbox, policyName string) error {
	if sb.Annotations == nil {
		clearGate(sb)
		return r.resumeIfHeld(ctx, sb)
	}
	names := splitHold(sb.Annotations[k7v1.AnnotationEgressHold])
	names = slices.DeleteFunc(names, func(name string) bool { return name == policyName })
	delete(sb.Annotations, k7v1.AnnotationEgressHoldMode)
	if len(names) > 0 {
		sb.Annotations[k7v1.AnnotationEgressHold] = strings.Join(names, ",")
		return nil
	}
	delete(sb.Annotations, k7v1.AnnotationEgressHold)
	clearGate(sb)
	return r.resumeIfHeld(ctx, sb)
}
func (r *Reconciler) resumeIfHeld(ctx context.Context, sb *sandboxv1.Sandbox) error {
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, client.ObjectKeyFromObject(sb), &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if rt.Annotations[k7v1.AnnotationEgressPaused] != "true" {
		return nil
	}
	base := rt.DeepCopy()
	delete(rt.Annotations, k7v1.AnnotationEgressPaused)
	rt.Spec.State = k7v1.SandboxStateRunning
	if err := r.Patch(ctx, &rt, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("resume sandboxruntime %s/%s: %w", rt.Namespace, rt.Name, err)
	}
	return nil
}
func gateStart(sb *sandboxv1.Sandbox) {
	if sb.Spec.PodTemplate.ObjectMeta.Annotations == nil {
		sb.Spec.PodTemplate.ObjectMeta.Annotations = map[string]string{}
	}
	sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] = "true"
}
func clearGate(sb *sandboxv1.Sandbox) {
	if sb.Spec.PodTemplate.ObjectMeta.Annotations == nil {
		return
	}
	delete(sb.Spec.PodTemplate.ObjectMeta.Annotations, k7v1.AnnotationStartGated)
}
func splitHold(raw string) []string {
	if raw == "" {
		return nil
	}
	return strings.Split(raw, ",")
}
func sameSandbox(a, b *sandboxv1.Sandbox) bool {
	return a.Annotations[k7v1.AnnotationEgressHold] == b.Annotations[k7v1.AnnotationEgressHold] &&
		a.Annotations[k7v1.AnnotationEgressHoldMode] == b.Annotations[k7v1.AnnotationEgressHoldMode] &&
		a.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] == b.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] &&
		maps.Equal(a.Spec.PodTemplate.ObjectMeta.Labels, b.Spec.PodTemplate.ObjectMeta.Labels)
}
func (r *Reconciler) finalize(ctx context.Context, policy *k7v1.EgressPolicy) error {
	if err := r.clearCompiled(ctx, policy); err != nil {
		return err
	}
	key, _ := labelKey(policy.Name)
	if err := r.syncSandboxes(ctx, policy, key, false, true); err != nil {
		return err
	}
	if !controllerutil.ContainsFinalizer(policy, k7v1.FinalizerEgress) {
		return nil
	}
	controllerutil.RemoveFinalizer(policy, k7v1.FinalizerEgress)
	if err := r.Update(ctx, policy); err != nil {
		return fmt.Errorf("remove egress finalizer: %w", err)
	}
	return nil
}
func (r *Reconciler) writeStatus(ctx context.Context, policy *k7v1.EgressPolicy, backend k7v1.EgressBackend, unsupported []string, ready bool, reason, message string) error {
	var fresh k7v1.EgressPolicy
	if err := r.Get(ctx, client.ObjectKeyFromObject(policy), &fresh); err != nil {
		return err
	}
	status := metav1.ConditionFalse
	if ready {
		status = metav1.ConditionTrue
	}
	cond := metav1.Condition{
		Type: k7v1.ConditionReady, Status: status, Reason: reason, Message: message, ObservedGeneration: fresh.Generation,
	}
	updated := conditions.Set(fresh.Status.Conditions, cond)
	if fresh.Status.Backend == backend && slices.Equal(fresh.Status.Unsupported, unsupported) && conditionsEqual(fresh.Status.Conditions, updated) {
		return nil
	}
	fresh.Status.Backend = backend
	fresh.Status.Unsupported = append([]string(nil), unsupported...)
	fresh.Status.Conditions = updated
	if err := r.Status().Update(ctx, &fresh); err != nil {
		return fmt.Errorf("update egress status %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	return nil
}
func conditionsEqual(a, b []metav1.Condition) bool {
	return slices.EqualFunc(a, b, func(x, y metav1.Condition) bool {
		return x.Type == y.Type && x.Status == y.Status && x.Reason == y.Reason && x.Message == y.Message && x.ObservedGeneration == y.ObservedGeneration && x.LastTransitionTime.Equal(&y.LastTransitionTime)
	})
}
func labelKey(name string) (string, error) {
	key := "k7.katakate.org/e." + name
	if errs := validation.IsQualifiedName(key); len(errs) > 0 {
		return "", fmt.Errorf("egress policy name %q cannot label a pod: %s", name, strings.Join(errs, "; "))
	}
	return key, nil
}
func classifyFQDN(fqdn string) (bool, error) {
	pattern := false
	name := fqdn
	if strings.HasPrefix(fqdn, "*.") {
		if strings.Count(fqdn, "*") != 1 {
			return false, fmt.Errorf("fqdn %q has more than one wildcard", fqdn)
		}
		pattern = true
		name = strings.TrimPrefix(fqdn, "*.")
	} else if strings.Contains(fqdn, "*") {
		return false, fmt.Errorf("fqdn %q wildcard must be a single leading label", fqdn)
	}
	if name == "" || strings.Contains(name, "..") {
		return false, fmt.Errorf("fqdn %q is not a domain", fqdn)
	}
	for _, label := range strings.Split(name, ".") {
		if errs := validation.IsDNS1123Label(label); len(errs) > 0 {
			return false, fmt.Errorf("fqdn %q: %s", fqdn, strings.Join(errs, "; "))
		}
	}
	return pattern, nil
}
func portNumbers(ports []k7v1.EgressPort) []int32 {
	out := make([]int32, 0, len(ports))
	for _, port := range ports {
		out = append(out, int32(port))
	}
	return out
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	cilium, err := r.Probe(context.Background())
	if err != nil {
		return err
	}
	builder := ctrl.NewControllerManagedBy(mgr).
		For(&k7v1.EgressPolicy{}).
		Owns(&networkingv1.NetworkPolicy{}).
		Watches(&sandboxv1.Sandbox{}, handler.EnqueueRequestsFromMapFunc(r.policiesForSandbox))
	if cilium {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(ciliumKind)
		builder = builder.Owns(obj)
	}
	return builder.Complete(r)
}
func (r *Reconciler) policiesForSandbox(ctx context.Context, obj client.Object) []reconcile.Request {
	var list k7v1.EgressPolicyList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "list egress policies", "sandbox", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
	}
	return out
}
