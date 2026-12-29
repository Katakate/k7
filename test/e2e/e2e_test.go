// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	nodev1 "k8s.io/api/node/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/driver/fake"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func TestEndToEnd(t *testing.T) {
	if os.Getenv("K7_E2E") != "1" {
		t.Fatal("K7_E2E=1 is required; run test/e2e/kind.sh")
	}
	namespace := os.Getenv("K7_NAMESPACE")
	if namespace == "" {
		t.Fatal("K7_NAMESPACE is required")
	}

	rest, err := ctrl.GetConfig()
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := k7v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := sandboxv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(rest, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	cs, err := kubernetes.NewForConfig(rest)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	for _, name := range []string{
		"sandboxes.agents.x-k8s.io",
		"sandboxruntimes.k7.katakate.org",
		"sandboxsnapshots.k7.katakate.org",
		"sandboxforks.k7.katakate.org",
		"sandboxgroups.k7.katakate.org",
		"snapshotclasses.k7.katakate.org",
		"egresspolicies.k7.katakate.org",
		"runtimeprofiles.k7.katakate.org",
	} {
		u := &unstructured.Unstructured{}
		u.SetAPIVersion("apiextensions.k8s.io/v1")
		u.SetKind("CustomResourceDefinition")
		if err := c.Get(ctx, types.NamespacedName{Name: name}, u); err != nil {
			t.Fatalf("crd %s: %v", name, err)
		}
	}

	var deploy unstructured.Unstructured
	deploy.SetAPIVersion("apps/v1")
	deploy.SetKind("Deployment")
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: "k7-controller"}, &deploy); err != nil {
		t.Fatal(err)
	}
	ready, _, _ := unstructured.NestedInt64(deploy.Object, "status", "readyReplicas")
	if ready < 1 {
		t.Fatalf("controller ready replicas: %d", ready)
	}

	nodeName := waitForNodeLabels(ctx, t, c)
	logs := waitForLog(ctx, t, cs, namespace, "node-agent", "node-agent", "GetCapabilities ok")
	if !strings.Contains(logs, "runtimeClass") || !strings.Contains(logs, "k7-fc") {
		t.Fatalf("GetCapabilities log is missing the runtime class:\n%s", logs)
	}

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "k7-e2e-"}}
	if err := c.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), ns); err != nil && !errors.IsNotFound(err) {
			t.Errorf("delete namespace: %v", err)
		}
	})

	profile := &k7v1.RuntimeProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "k7-fc"},
		Spec: k7v1.RuntimeProfileSpec{
			Driver:        "fake",
			MemorySharing: k7v1.MemorySharingNamespace,
		},
	}
	if err := c.Create(ctx, profile); err != nil && !errors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), profile); err != nil && !errors.IsNotFound(err) {
			t.Errorf("delete runtime profile: %v", err)
		}
	})

	// The chart does not install this. kind's containerd handler is runc,
	// so the pause pod can run and agent-sandbox can mark the Sandbox Ready.
	runtimeClass := &nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "k7-fc"},
		Handler:    "runc",
	}
	if err := c.Create(ctx, runtimeClass); err != nil && !errors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), runtimeClass); err != nil && !errors.IsNotFound(err) {
			t.Errorf("delete runtime class: %v", err)
		}
	})

	class := "k7-fc"
	sb := newSandbox("matched", ns.Name, &class)
	if err := c.Create(ctx, sb); err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Namespace: ns.Name, Name: sb.Name}
	var rt k7v1.SandboxRuntime
	deadline := time.Now().Add(90 * time.Second)
	for {
		err = c.Get(ctx, key, &rt)
		ready := sandboxRuntimeReady(&rt)
		if err == nil && ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("SandboxRuntime was not Ready on %s: %v status=%+v", nodeName, err, rt.Status)
		}
		time.Sleep(time.Second)
	}
	if rt.Spec.State != k7v1.SandboxStateRunning {
		t.Fatalf("state: %s", rt.Spec.State)
	}
	if len(rt.OwnerReferences) != 1 || rt.OwnerReferences[0].Kind != "Sandbox" || rt.OwnerReferences[0].Name != sb.Name {
		t.Fatalf("owner: %+v", rt.OwnerReferences)
	}
	if rt.Status.Node != nodeName || rt.Status.RuntimeClass != "k7-fc" || rt.Status.Driver != "fake" {
		t.Fatalf("status: %+v", rt.Status)
	}
	if !slices.Contains(rt.Status.Capabilities, "pause") {
		t.Fatalf("capabilities: %v", rt.Status.Capabilities)
	}

	var gotSB sandboxv1.Sandbox
	deadline = time.Now().Add(90 * time.Second)
	for {
		if err = c.Get(ctx, key, &gotSB); err != nil {
			t.Fatal(err)
		}
		if sandboxReady(&gotSB) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Sandbox Ready stayed false: %+v", gotSB.Status.Conditions)
		}
		time.Sleep(time.Second)
	}

	classObj := &k7v1.SnapshotClass{
		ObjectMeta: metav1.ObjectMeta{Name: "local"},
		Spec:       k7v1.SnapshotClassSpec{Provisioner: "fake"},
	}
	if err := c.Create(ctx, classObj); err != nil && !errors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), classObj); err != nil && !errors.IsNotFound(err) {
			t.Errorf("delete snapshot class: %v", err)
		}
	})

	updateRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) {
		rt.Spec.State = k7v1.SandboxStatePaused
	})
	waitRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) bool {
		return conditionStatus(rt, k7v1.ConditionPaused, metav1.ConditionTrue, k7v1.ReasonPaused)
	}, "Paused")
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "Pause ok")

	updateRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) {
		rt.Spec.State = k7v1.SandboxStateRunning
	})
	waitRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) bool {
		return conditionStatus(rt, k7v1.ConditionPaused, metav1.ConditionFalse, k7v1.ReasonRunning)
	}, "Running")
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "Resume ok")

	snap := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: ns.Name},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: sb.Name}},
			SnapshotClassName: "local",
		},
	}
	if err := c.Create(ctx, snap); err != nil {
		t.Fatal(err)
	}
	gotSnap := waitSnapshot(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: snap.Name}, func(s *k7v1.SandboxSnapshot) bool {
		return s.Status.Phase == k7v1.SnapshotPhaseReady
	})
	if gotSnap.Status.KeyframeID == "" || gotSnap.Status.ContentDigest == "" || gotSnap.Status.CPUPool != "fake" {
		t.Fatalf("snapshot status: %+v", gotSnap.Status)
	}
	if gotSnap.Status.MemoryBytes != fake.SnapshotMemoryBytes || gotSnap.Status.DiskBytes != fake.SnapshotDiskBytes {
		t.Fatalf("snapshot sizes came from somewhere other than the driver: %+v", gotSnap.Status)
	}
	if len(gotSnap.Status.AvailableOn) != 1 || gotSnap.Status.AvailableOn[0] != nodeName {
		t.Fatalf("availableOn: %v", gotSnap.Status.AvailableOn)
	}
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "CreateSnapshot ok")

	live := &k7v1.SandboxFork{
		ObjectMeta: metav1.ObjectMeta{Name: "live", Namespace: ns.Name},
		Spec: k7v1.SandboxForkSpec{
			Source:       k7v1.ForkSource{SandboxRef: &corev1.LocalObjectReference{Name: sb.Name}},
			Count:        8,
			NameTemplate: "batch-{{.Index}}",
			Placement:    k7v1.ForkPlacementSameNode,
			PostFork:     &k7v1.PostFork{ReseedRNG: true},
		},
	}
	if err := c.Create(ctx, live); err != nil {
		t.Fatal(err)
	}
	gotLive := waitFork(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: live.Name})
	if len(gotLive.Status.Sandboxes) != 8 || gotLive.Status.CutAt == nil {
		t.Fatalf("live fork status: %+v", gotLive.Status)
	}
	seen := map[string]struct{}{}
	for i, name := range gotLive.Status.Sandboxes {
		if name != fmt.Sprintf("batch-%d", i) {
			t.Fatalf("fork name %d: %s", i, name)
		}
		if _, dup := seen[name]; dup {
			t.Fatalf("duplicate fork name %s", name)
		}
		seen[name] = struct{}{}
		var child sandboxv1.Sandbox
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: name}, &child); err != nil {
			t.Fatal(err)
		}
		if child.Spec.PodTemplate.Spec.NodeName != nodeName {
			t.Fatalf("fork %s node: %s", name, child.Spec.PodTemplate.Spec.NodeName)
		}
		if child.Annotations[k7v1.AnnotationForkedFromKind] != "Sandbox" || child.Annotations[k7v1.AnnotationForkedFromName] != sb.Name {
			t.Fatalf("fork %s lineage: %v", name, child.Annotations)
		}
		if child.Spec.PodTemplate.ObjectMeta.Annotations["k7.katakate.org/fork-index"] != fmt.Sprintf("%d", i) {
			t.Fatalf("fork %s patch: %v", name, child.Spec.PodTemplate.ObjectMeta.Annotations)
		}
		if child.Spec.PodTemplate.ObjectMeta.Annotations["k7.katakate.org/reseed-rng"] != "true" {
			t.Fatalf("fork %s reseed annotation: %v", name, child.Spec.PodTemplate.ObjectMeta.Annotations)
		}
		waitRuntimeLineage(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: name}, "Sandbox", sb.Name)
	}
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "PrepareFork ok", 1)
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "PostFork ok", 8)

	fromSnap := &k7v1.SandboxFork{
		ObjectMeta: metav1.ObjectMeta{Name: "from-snap", Namespace: ns.Name},
		Spec: k7v1.SandboxForkSpec{
			Source:       k7v1.ForkSource{SnapshotRef: &corev1.LocalObjectReference{Name: snap.Name}},
			Count:        1,
			NameTemplate: "from-snap",
			Placement:    k7v1.ForkPlacementSameNode,
			PostFork:     &k7v1.PostFork{ReseedRNG: true},
		},
	}
	if err := c.Create(ctx, fromSnap); err != nil {
		t.Fatal(err)
	}
	waitFork(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: fromSnap.Name})
	var snapped sandboxv1.Sandbox
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "from-snap"}, &snapped); err != nil {
		t.Fatal(err)
	}
	if snapped.Annotations[k7v1.AnnotationForkedFromKind] != "SandboxSnapshot" || snapped.Annotations[k7v1.AnnotationForkedFromName] != snap.Name {
		t.Fatalf("snapshot fork lineage: %v", snapped.Annotations)
	}
	if snapped.Spec.PodTemplate.Spec.NodeName != nodeName {
		t.Fatalf("snapshot fork node: %s", snapped.Spec.PodTemplate.Spec.NodeName)
	}
	if snapped.Spec.PodTemplate.ObjectMeta.Annotations["k7.katakate.org/reseed-rng"] != "true" {
		t.Fatalf("snapshot fork reseed annotation: %v", snapped.Spec.PodTemplate.ObjectMeta.Annotations)
	}
	waitRuntimeLineage(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: "from-snap"}, "SandboxSnapshot", snap.Name)
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "PrepareFork ok", 2)
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "PostFork ok", 9)

	updateRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) {
		rt.Spec.RollbackTo = &corev1.LocalObjectReference{Name: snap.Name}
	})
	waitRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) bool {
		return rt.Spec.RollbackTo == nil && conditionStatus(rt, k7v1.ConditionRolledBack, metav1.ConditionTrue, k7v1.ReasonRolledBack)
	}, "RolledBack")
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "Rollback ok")

	if err := c.Delete(ctx, snap); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(60 * time.Second)
	for {
		err = c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: snap.Name}, &k7v1.SandboxSnapshot{})
		if errors.IsNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("snapshot was not deleted: %v", err)
		}
		time.Sleep(time.Second)
	}
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "DeleteSnapshot ok")

	if err := c.Create(ctx, &k7v1.SnapshotClass{
		ObjectMeta: metav1.ObjectMeta{Name: "files"},
		Spec: k7v1.SnapshotClassSpec{Provisioner: "fake", Parameters: map[string]string{
			"transport": "file", "path": "/var/lib/k7/staging/exports",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &k7v1.SnapshotClass{
		ObjectMeta: metav1.ObjectMeta{Name: "s3"},
		Spec: k7v1.SnapshotClassSpec{Provisioner: "fake", Parameters: map[string]string{
			"transport": "s3",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "exported", Namespace: ns.Name},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: sb.Name}},
			SnapshotClassName: "files",
			Export:            true,
		},
	}); err != nil {
		t.Fatal(err)
	}
	gotExport := waitSnapshot(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: "exported"}, func(s *k7v1.SandboxSnapshot) bool {
		return s.Status.Phase == k7v1.SnapshotPhaseReady && s.Status.Exported != nil
	})
	if gotExport.Status.KeyframeID == "" || gotExport.Status.CPUPool != "fake" || !strings.HasPrefix(gotExport.Status.Exported.Location, "file:///var/lib/k7/staging/exports/") {
		t.Fatalf("file export: %+v", gotExport.Status)
	}
	deadline = time.Now().Add(30 * time.Second)
	for {
		var current k7v1.SandboxSnapshot
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "exported"}, &current); err != nil {
			t.Fatal(err)
		}
		if current.Annotations == nil {
			current.Annotations = map[string]string{}
		}
		current.Annotations[k7v1.AnnotationRestoreCluster] = "k7-e2e"
		err := c.Update(ctx, &current)
		if err == nil {
			break
		}
		if !errors.IsConflict(err) {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("export annotation update conflicted until the deadline")
		}
	}
	restored := waitSnapshot(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: "exported"}, func(s *k7v1.SandboxSnapshot) bool {
		return s.Annotations[k7v1.AnnotationRestored] == "k7-e2e" && strings.Contains(s.Status.Message, "restored")
	})
	if restored.Status.Phase != k7v1.SnapshotPhaseReady {
		t.Fatalf("local restore changed the export: %+v", restored.Status)
	}

	for _, name := range []string{"s3"} { // This install has no object storage.
		if err := c.Create(ctx, &k7v1.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns.Name},
			Spec: k7v1.SandboxSnapshotSpec{
				Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: sb.Name}},
				SnapshotClassName: name,
				Export:            true,
			},
		}); err != nil {
			t.Fatal(err)
		}
		got := waitSnapshot(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: name}, func(s *k7v1.SandboxSnapshot) bool {
			return s.Status.Phase == k7v1.SnapshotPhaseFailed
		})
		if got.Status.Exported != nil || !strings.Contains(got.Status.Message, "not stored") {
			t.Fatalf("%s export: %+v", name, got.Status)
		}
	}

	if err := c.Create(ctx, &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "elsewhere", Namespace: ns.Name,
			Annotations: map[string]string{k7v1.AnnotationRestoreCluster: "other-cluster"},
		},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: sb.Name}},
			SnapshotClassName: "files",
			Export:            true,
		},
	}); err != nil {
		t.Fatal(err)
	}
	elsewhere := waitSnapshot(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: "elsewhere"}, func(s *k7v1.SandboxSnapshot) bool {
		return s.Status.Phase == k7v1.SnapshotPhaseReady && strings.Contains(s.Status.Message, "second cluster")
	})
	if elsewhere.Status.Exported == nil || elsewhere.Annotations[k7v1.AnnotationRestored] != "" {
		t.Fatalf("second cluster was restored: %+v annotations=%v", elsewhere.Status, elsewhere.Annotations)
	}
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "ExportBundle ok", 2)
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "ImportBundle ok", 1)

	other := "no-such-runtime"
	skipped := newSandbox("skipped", ns.Name, &other)
	if err := c.Create(ctx, skipped); err != nil {
		t.Fatal(err)
	}
	skippedKey := types.NamespacedName{Namespace: ns.Name, Name: skipped.Name}
	absentUntil := time.Now().Add(15 * time.Second)
	for time.Now().Before(absentUntil) {
		var got k7v1.SandboxRuntime
		err = c.Get(ctx, skippedKey, &got)
		if err == nil {
			t.Fatal("SandboxRuntime created for a runtime class with no RuntimeProfile")
		}
		if !errors.IsNotFound(err) {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
	}

	deny := true
	ipSandbox := newSandbox("egress-ip", ns.Name, &class)
	ipSandbox.Labels = map[string]string{"egress": "ip"}
	if err := c.Create(ctx, ipSandbox); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &k7v1.EgressPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "allow-cidr", Namespace: ns.Name},
		Spec: k7v1.EgressPolicySpec{
			SandboxSelector: metav1.LabelSelector{MatchLabels: map[string]string{"egress": "ip"}},
			DefaultDeny:     &deny,
			Allow:           []k7v1.EgressAllow{{CIDR: "10.0.0.0/8", Ports: []k7v1.EgressPort{443}}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitEgress(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: "allow-cidr"}, func(p *k7v1.EgressPolicy) bool {
		return p.Status.Backend == k7v1.EgressBackendNetworkPolicy && len(p.Status.Unsupported) == 0 && egressReady(p, metav1.ConditionTrue, k7v1.ReasonCompiled)
	})
	var dnsSvc corev1.Service
	if err := c.Get(ctx, types.NamespacedName{Namespace: "kube-system", Name: "kube-dns"}, &dnsSvc); err != nil {
		t.Fatal(err)
	}
	dnsCIDR := dnsSvc.Spec.ClusterIP + "/32"
	var np networkingv1.NetworkPolicy
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "allow-cidr"}, &np); err != nil {
		t.Fatal(err)
	}
	if np.Spec.PodSelector.MatchLabels["egress"] != "ip" || !hasEgress(np, dnsCIDR, 53) || !hasEgress(np, "10.0.0.0/8", 443) {
		t.Fatalf("ip networkpolicy: %+v", np.Spec)
	}
	var baseline networkingv1.NetworkPolicy
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "allow-cidr-baseline"}, &baseline); err != nil {
		t.Fatal(err)
	}
	if len(baseline.Spec.PodSelector.MatchLabels) != 0 || !hasEgress(baseline, dnsCIDR, 53) || hasEgress(baseline, "10.0.0.0/8", 443) {
		t.Fatalf("baseline networkpolicy: %+v", baseline.Spec)
	}
	var stamped sandboxv1.Sandbox
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "egress-ip"}, &stamped); err != nil {
		t.Fatal(err)
	}
	if _, labeled := stamped.Spec.PodTemplate.ObjectMeta.Labels["k7.katakate.org/e.allow-cidr"]; labeled || stamped.Spec.OperatingMode == sandboxv1.SandboxOperatingModeSuspended || stamped.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] == "true" {
		t.Fatalf("ip sandbox: mode=%s labels=%v annotations=%v", stamped.Spec.OperatingMode, stamped.Spec.PodTemplate.ObjectMeta.Labels, stamped.Spec.PodTemplate.ObjectMeta.Annotations)
	}
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "NetworkPolicy ok")

	domainSandbox := newSandbox("egress-domain", ns.Name, &class)
	domainSandbox.Labels = map[string]string{"egress": "domain"}
	if err := c.Create(ctx, domainSandbox); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &k7v1.EgressPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "allow-domain", Namespace: ns.Name},
		Spec: k7v1.EgressPolicySpec{
			SandboxSelector: metav1.LabelSelector{MatchLabels: map[string]string{"egress": "domain"}},
			DefaultDeny:     &deny,
			Allow:           []k7v1.EgressAllow{{FQDN: "*.pypi.org", Ports: []k7v1.EgressPort{443}}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	gotDomain := waitEgress(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: "allow-domain"}, func(p *k7v1.EgressPolicy) bool {
		return p.Status.Backend == k7v1.EgressBackendNetworkPolicy && len(p.Status.Unsupported) == 1 && p.Status.Unsupported[0] == "fqdn:*.pypi.org" && egressReady(p, metav1.ConditionFalse, k7v1.ReasonUnsupported)
	})
	message := ""
	for _, cond := range gotDomain.Status.Conditions {
		if cond.Type == k7v1.ConditionReady {
			message = cond.Message
		}
	}
	if !strings.Contains(message, "CiliumNetworkPolicy") {
		t.Fatalf("unsupported message: %+v", gotDomain.Status)
	}
	var denied networkingv1.NetworkPolicy
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "allow-domain"}, &denied); err != nil {
		t.Fatal(err)
	}
	if denied.Spec.PodSelector.MatchLabels["egress"] != "domain" || !hasEgress(denied, dnsCIDR, 53) || hasEgress(denied, "10.0.0.0/8", 443) || len(denied.Spec.PolicyTypes) != 1 || denied.Spec.PolicyTypes[0] != networkingv1.PolicyTypeEgress {
		t.Fatalf("domain rule was allowed: %+v", denied.Spec)
	}
	missingKind := &unstructured.Unstructured{}
	missingKind.SetAPIVersion("cilium.io/v2")
	missingKind.SetKind("CiliumNetworkPolicy")
	err = c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "allow-domain"}, missingKind)
	if !meta.IsNoMatchError(err) {
		t.Fatalf("kind has no CiliumNetworkPolicy kind: %v", err)
	}
	var held sandboxv1.Sandbox
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "egress-domain"}, &held); err != nil {
		t.Fatal(err)
	}
	if held.Spec.OperatingMode == sandboxv1.SandboxOperatingModeSuspended || held.Annotations[k7v1.AnnotationEgressHold] != "allow-domain" {
		t.Fatalf("domain sandbox hold: mode=%s annotations=%v", held.Spec.OperatingMode, held.Annotations)
	}
	var heldRuntime k7v1.SandboxRuntime
	runtimeErr := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "egress-domain"}, &heldRuntime)
	paused := runtimeErr == nil && heldRuntime.Spec.State == k7v1.SandboxStatePaused
	gated := held.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] == "true"
	if !paused && !gated {
		t.Fatalf("domain sandbox was left running: paused=%v gated=%v runtimeErr=%v", paused, gated, runtimeErr)
	}
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "Egress unsupported")

	var nodes corev1.NodeList
	if err := c.List(ctx, &nodes); err != nil {
		t.Fatal(err)
	}
	if len(nodes.Items) != 1 || nodes.Items[0].Name != nodeName {
		t.Fatalf("kind nodes: %d", len(nodes.Items))
	}
	updateRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) {
		rt.Spec.Replication = &k7v1.ReplicationSpec{Replicas: 1, MaxDeltaMiB: 1, MaxAgeSeconds: 1}
	})
	gotReplica := waitRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) bool {
		return len(rt.Status.Replicas) == 0 && conditionStatus(rt, k7v1.ConditionReplicated, metav1.ConditionFalse, k7v1.ReasonSecondNodeRequired)
	}, "Replicated")
	replicaMessage := conditionMessage(gotReplica, k7v1.ConditionReplicated)
	if !strings.Contains(replicaMessage, "delta") || !strings.Contains(replicaMessage, "second node") {
		t.Fatalf("replication status: %+v", gotReplica.Status)
	}
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "Replication refused")

	cross := &k7v1.SandboxFork{
		ObjectMeta: metav1.ObjectMeta{Name: "cross", Namespace: ns.Name},
		Spec: k7v1.SandboxForkSpec{
			Source:       k7v1.ForkSource{SandboxRef: &corev1.LocalObjectReference{Name: sb.Name}},
			Count:        1,
			NameTemplate: "cross-{{.Index}}",
			Placement:    k7v1.ForkPlacementAnyWarmNode,
		},
	}
	if err := c.Create(ctx, cross); err != nil {
		t.Fatal(err)
	}
	gotCross := waitForkReason(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: cross.Name}, k7v1.ReasonSecondNodeRequired)
	if len(gotCross.Status.Sandboxes) != 0 || gotCross.Status.CutAt != nil {
		t.Fatalf("cross-node fork placed a child: %+v", gotCross.Status)
	}
	crossMessage := ""
	for _, cond := range gotCross.Status.Conditions {
		if cond.Type == k7v1.ConditionForked {
			if cond.Status != metav1.ConditionFalse || cond.Reason != k7v1.ReasonSecondNodeRequired {
				t.Fatalf("cross-node condition: %+v", cond)
			}
			crossMessage = cond.Message
		}
	}
	if !strings.Contains(crossMessage, "delta") || !strings.Contains(crossMessage, "second node") {
		t.Fatalf("cross-node message: %s", crossMessage)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "cross-0"}, &sandboxv1.Sandbox{}); !errors.IsNotFound(err) {
		t.Fatalf("cross-0 exists: %v", err)
	}
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "Cross-node fork refused")

	deadline = time.Now().Add(30 * time.Second)
	for {
		var source sandboxv1.Sandbox
		if err := c.Get(ctx, key, &source); err != nil {
			t.Fatal(err)
		}
		if source.Annotations == nil {
			source.Annotations = map[string]string{}
		}
		source.Annotations[k7v1.AnnotationMigrateTo] = "node-b"
		err := c.Update(ctx, &source)
		if err == nil {
			break
		}
		if !errors.IsConflict(err) {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("sandbox annotation update conflicted until the deadline")
		}
	}
	gotMigrate := waitRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) bool {
		return conditionStatus(rt, k7v1.ConditionMigrated, metav1.ConditionFalse, k7v1.ReasonSecondNodeRequired)
	}, "Migrated")
	migrateMessage := conditionMessage(gotMigrate, k7v1.ConditionMigrated)
	if !strings.Contains(migrateMessage, "node-b") || !strings.Contains(migrateMessage, "second node") || !strings.Contains(migrateMessage, "delta") {
		t.Fatalf("migrate status: %s", migrateMessage)
	}
	var kept sandboxv1.Sandbox
	if err := c.Get(ctx, key, &kept); err != nil {
		t.Fatal(err)
	}
	if !kept.DeletionTimestamp.IsZero() {
		t.Fatal("migrate deleted the source sandbox")
	}
	waitForLog(ctx, t, cs, namespace, "controller", "controller", "Migrate refused")
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "ReplicaAdd ok", 3)
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "ReplicaDelta ok", 3)
	waitLogCount(ctx, t, cs, namespace, "controller", "controller", "Peer mover ok", 3)
	assertUsage(ctx, t, c, cs, namespace, ns.Name, key)
	assertGroup(ctx, t, c, cs, namespace, ns.Name, sb.Name, nodeName)
}

func conditionMessage(rt k7v1.SandboxRuntime, typ string) string {
	for _, cond := range rt.Status.Conditions {
		if cond.Type == typ {
			return cond.Message
		}
	}
	return ""
}

func waitEgress(ctx context.Context, t *testing.T, c client.Client, key types.NamespacedName, ready func(*k7v1.EgressPolicy) bool) k7v1.EgressPolicy {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var policy k7v1.EgressPolicy
	for {
		if err := c.Get(ctx, key, &policy); err != nil {
			t.Fatal(err)
		}
		if ready(&policy) {
			return policy
		}
		if time.Now().After(deadline) {
			t.Fatalf("egress %s: %+v", key.Name, policy.Status)
		}
		time.Sleep(time.Second)
	}
}

func hasEgress(np networkingv1.NetworkPolicy, cidr string, port int32) bool {
	for _, rule := range np.Spec.Egress {
		if len(rule.To) == 0 || rule.To[0].IPBlock == nil || rule.To[0].IPBlock.CIDR != cidr {
			continue
		}
		for _, p := range rule.Ports {
			if p.Port != nil && p.Port.IntVal == port {
				return true
			}
		}
	}
	return false
}

func egressReady(policy *k7v1.EgressPolicy, status metav1.ConditionStatus, reason string) bool {
	for _, cond := range policy.Status.Conditions {
		if cond.Type == k7v1.ConditionReady && cond.Status == status && cond.Reason == reason {
			return true
		}
	}
	return false
}

func newSandbox(name, namespace string, runtimeClass *string) *sandboxv1.Sandbox {
	return &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: sandboxv1.SandboxSpec{
			SandboxBlueprint: sandboxv1.SandboxBlueprint{
				PodTemplate: sandboxv1.PodTemplate{
					Spec: corev1.PodSpec{
						RuntimeClassName: runtimeClass,
						Containers: []corev1.Container{{
							Name:  "pause",
							Image: "registry.k8s.io/pause:3.10",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("50m"),
									corev1.ResourceMemory: resource.MustParse("64Mi"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("1"),
									corev1.ResourceMemory: resource.MustParse("1Gi"),
								},
							},
						}},
						Tolerations: []corev1.Toleration{{
							Key:      "node-role.kubernetes.io/control-plane",
							Operator: corev1.TolerationOpExists,
							Effect:   corev1.TaintEffectNoSchedule,
						}, {
							Key:      "node-role.kubernetes.io/master",
							Operator: corev1.TolerationOpExists,
							Effect:   corev1.TaintEffectNoSchedule,
						}},
					},
				},
			},
		},
	}
}

func waitForNodeLabels(ctx context.Context, t *testing.T, c client.Client) string {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var last string
	for {
		var nodes corev1.NodeList
		err := c.List(ctx, &nodes)
		if err == nil && len(nodes.Items) == 1 {
			labels := nodes.Items[0].Labels
			caps, ok := agent.CapabilitiesOf(labels, "k7-fc")
			if labels[agent.CPUPoolLabel] == "fake" && ok && slices.Contains(caps, "pause") && slices.Contains(caps, "snapshot") {
				return nodes.Items[0].Name
			}
			last = fmt.Sprintf("labels: %v", labels)
		} else {
			last = fmt.Sprintf("nodes: %v %d", err, len(nodes.Items))
		}
		if time.Now().After(deadline) {
			t.Fatalf("node never published k7-fc capabilities: %s", last)
		}
		time.Sleep(time.Second)
	}
}

func waitForLog(ctx context.Context, t *testing.T, cs *kubernetes.Clientset, namespace, component, container, needle string) string {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	var logs string
	var err error
	for {
		logs, err = componentLogs(ctx, cs, namespace, component, container)
		if err == nil && strings.Contains(logs, needle) {
			return logs
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s log never reported %s: %v\n%s", component, needle, err, logs)
		}
		time.Sleep(time.Second)
	}
}

func sandboxRuntimeReady(rt *k7v1.SandboxRuntime) bool {
	for _, cond := range rt.Status.Conditions {
		if cond.Type == k7v1.ConditionReady && cond.Status == metav1.ConditionTrue && cond.Reason == k7v1.ReasonCapabilitiesPublished {
			return true
		}
	}
	return false
}

func updateRuntime(ctx context.Context, t *testing.T, c client.Client, key types.NamespacedName, change func(*k7v1.SandboxRuntime)) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, key, &rt); err != nil {
			t.Fatal(err)
		}
		change(&rt)
		err := c.Update(ctx, &rt)
		if err == nil {
			return
		}
		if !errors.IsConflict(err) {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("sandboxruntime update conflicted until the deadline")
		}
	}
}

func waitRuntime(ctx context.Context, t *testing.T, c client.Client, key types.NamespacedName, ready func(*k7v1.SandboxRuntime) bool, what string) k7v1.SandboxRuntime {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var rt k7v1.SandboxRuntime
	for {
		if err := c.Get(ctx, key, &rt); err != nil {
			t.Fatal(err)
		}
		if ready(&rt) {
			return rt
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen: spec=%+v status=%+v", what, rt.Spec, rt.Status)
		}
		time.Sleep(time.Second)
	}
}

func waitForkReason(ctx context.Context, t *testing.T, c client.Client, key types.NamespacedName, reason string) k7v1.SandboxFork {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var fork k7v1.SandboxFork
	for {
		if err := c.Get(ctx, key, &fork); err != nil {
			t.Fatal(err)
		}
		if conditionOnFork(&fork, k7v1.ConditionForked, metav1.ConditionFalse, reason) {
			return fork
		}
		if time.Now().After(deadline) {
			t.Fatalf("fork %s did not report %s: %+v", key.Name, reason, fork.Status)
		}
		time.Sleep(time.Second)
	}
}

func waitFork(ctx context.Context, t *testing.T, c client.Client, key types.NamespacedName) k7v1.SandboxFork {
	t.Helper()
	deadline := time.Now().Add(180 * time.Second)
	var fork k7v1.SandboxFork
	for {
		if err := c.Get(ctx, key, &fork); err != nil {
			t.Fatal(err)
		}
		if conditionOnFork(&fork, k7v1.ConditionForked, metav1.ConditionTrue, k7v1.ReasonForked) {
			return fork
		}
		if time.Now().After(deadline) {
			t.Fatalf("fork %s did not become Forked: %+v", key.Name, fork.Status)
		}
		time.Sleep(time.Second)
	}
}

func waitRuntimeLineage(ctx context.Context, t *testing.T, c client.Client, key types.NamespacedName, kind, name string) k7v1.SandboxRuntime {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var rt k7v1.SandboxRuntime
	for {
		err := c.Get(ctx, key, &rt)
		if err == nil && rt.Status.ForkedFrom != nil && rt.Status.ForkedFrom.Kind == kind && rt.Status.ForkedFrom.Name == name {
			return rt
		}
		if time.Now().After(deadline) {
			t.Fatalf("runtime %s lineage: %v %+v", key.Name, err, rt.Status.ForkedFrom)
		}
		time.Sleep(time.Second)
	}
}

func conditionOnFork(fork *k7v1.SandboxFork, typ string, status metav1.ConditionStatus, reason string) bool {
	for _, cond := range fork.Status.Conditions {
		if cond.Type == typ && cond.Status == status && cond.Reason == reason {
			return true
		}
	}
	return false
}

func waitLogCount(ctx context.Context, t *testing.T, cs *kubernetes.Clientset, namespace, component, container, needle string, want int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	var logs string
	var err error
	for {
		logs, err = componentLogs(ctx, cs, namespace, component, container)
		if err == nil && strings.Count(logs, needle) >= want {
			if strings.Count(logs, needle) != want {
				t.Fatalf("%s log has %d %q, want %d", component, strings.Count(logs, needle), needle, want)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s log has %d %q, want %d: %v", component, strings.Count(logs, needle), needle, want, err)
		}
		time.Sleep(time.Second)
	}
}

func waitSnapshot(ctx context.Context, t *testing.T, c client.Client, key types.NamespacedName, ready func(*k7v1.SandboxSnapshot) bool) k7v1.SandboxSnapshot {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var snap k7v1.SandboxSnapshot
	for {
		if err := c.Get(ctx, key, &snap); err != nil {
			t.Fatal(err)
		}
		if ready(&snap) {
			return snap
		}
		if time.Now().After(deadline) {
			t.Fatalf("snapshot %s did not reach the expected phase: %+v", key.Name, snap.Status)
		}
		time.Sleep(time.Second)
	}
}

func conditionStatus(rt *k7v1.SandboxRuntime, typ string, status metav1.ConditionStatus, reason string) bool {
	for _, cond := range rt.Status.Conditions {
		if cond.Type == typ && cond.Status == status && cond.Reason == reason {
			return true
		}
	}
	return false
}

func sandboxReady(sb *sandboxv1.Sandbox) bool {
	for _, cond := range sb.Status.Conditions {
		if cond.Type == string(sandboxv1.SandboxConditionReady) && cond.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

func componentLogs(ctx context.Context, cs *kubernetes.Clientset, namespace, component, container string) (string, error) {
	pods, err := cs.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/name=k7,app.kubernetes.io/component=" + component,
	})
	if err != nil {
		return "", err
	}
	if len(pods.Items) == 0 {
		return "", fmt.Errorf("no %s pods", component)
	}
	var b strings.Builder
	for i := range pods.Items {
		req := cs.CoreV1().Pods(namespace).GetLogs(pods.Items[i].Name, &corev1.PodLogOptions{Container: container})
		stream, err := req.Stream(ctx)
		if err != nil {
			return b.String(), err
		}
		_, copyErr := io.Copy(&b, stream)
		closeErr := stream.Close()
		if copyErr != nil {
			return b.String(), copyErr
		}
		if closeErr != nil {
			return b.String(), closeErr
		}
	}
	return b.String(), nil
}

type usageLine struct {
	Msg        string `json:"msg"`
	Sandbox    string `json:"sandbox"`
	SandboxUID string `json:"sandboxUID"`
	Namespace  string `json:"namespace"`
	State      string `json:"state"`
	Seconds    int64  `json:"seconds"`
	VCPU       int64  `json:"vcpuSeconds"`
	Memory     int64  `json:"memoryGibSeconds"`
	Disk       string `json:"disk"`
	Egress     string `json:"egress"`
}

func assertUsage(ctx context.Context, t *testing.T, c client.Client, cs *kubernetes.Clientset, systemNS, sandboxNS string, key types.NamespacedName) {
	t.Helper()
	running := waitUsage(ctx, t, cs, systemNS, func(lines []usageLine) bool {
		for _, line := range lines {
			if line.Msg == "Usage event" && line.Namespace == sandboxNS && line.Sandbox == "matched" && line.State == "running" && line.VCPU > 0 && line.Memory > 0 && line.Disk == "disk_unavailable" && line.Egress == "egress_unavailable" {
				return true
			}
		}
		return false
	})
	var matched sandboxv1.Sandbox
	if err := c.Get(ctx, key, &matched); err != nil {
		t.Fatal(err)
	}
	pausedBefore := 0
	for _, line := range running {
		if line.Msg == "Usage event" && line.Namespace == sandboxNS && line.Sandbox == "matched" && line.State == "paused" && line.Memory > 0 && line.VCPU == 0 {
			pausedBefore++
		}
	}
	updateRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) {
		rt.Spec.State = k7v1.SandboxStatePaused
	})
	waitRuntime(ctx, t, c, key, func(rt *k7v1.SandboxRuntime) bool {
		return conditionStatus(rt, k7v1.ConditionPaused, metav1.ConditionTrue, k7v1.ReasonPaused)
	}, "Paused")
	paused := waitUsage(ctx, t, cs, systemNS, func(lines []usageLine) bool {
		n := 0
		for _, line := range lines {
			if line.Msg == "Usage event" && line.Namespace == sandboxNS && line.Sandbox == "matched" && line.State == "paused" && line.Memory > 0 && line.VCPU == 0 && line.Disk == "disk_unavailable" && line.Egress == "egress_unavailable" {
				n++
			}
		}
		return n > pausedBefore
	})
	body := scrapeMetrics(ctx, t, cs, systemNS)
	if prom(body, "k7_usage_sandbox_seconds_total", sandboxNS, "matched", "running") != float64(sumUsage(paused, sandboxNS, "matched", "running", func(line usageLine) int64 { return line.Seconds })) {
		t.Fatalf("running prometheus sample does not match the event stream:\n%s", body)
	}
	if strings.Contains(body, "k7_usage_disk_gib_seconds_total{") || strings.Contains(body, "k7_usage_egress_bytes_total{") {
		t.Fatalf("unmeasured disk or egress was exported as zero:\n%s", body)
	}
	if prom(body, "k7_usage_disk_unavailable_total", sandboxNS, "matched", "running") <= 0 || prom(body, "k7_usage_egress_unavailable_total", sandboxNS, "matched", "running") <= 0 {
		t.Fatal("disk_unavailable or egress_unavailable was not exported")
	}
	if prom(body, "k7_usage_vcpu_seconds_total", sandboxNS, "matched", "paused") != 0 {
		t.Fatalf("paused sandbox accrued vCPU:\n%s", body)
	}
	if prom(body, "k7_usage_memory_gib_seconds_total", sandboxNS, "matched", "paused") != float64(sumUsage(paused, sandboxNS, "matched", "paused", func(line usageLine) int64 { return line.Memory })) {
		t.Fatalf("paused memory sample does not match the event stream:\n%s", body)
	}
	var forkUID string
	for _, line := range paused {
		if line.Namespace == sandboxNS && line.Sandbox == "batch-0" && (line.Msg == "Usage event" || line.Msg == "Usage gap") {
			forkUID = line.SandboxUID
			break
		}
	}
	if forkUID == "" || forkUID == string(matched.UID) {
		t.Fatalf("fork uid %q is not a new sandbox uid", forkUID)
	}
}

func assertGroup(ctx context.Context, t *testing.T, c client.Client, cs *kubernetes.Clientset, systemNS, sandboxNS, source, nodeName string) {
	t.Helper()
	group := &k7v1.SandboxGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "team", Namespace: sandboxNS},
		Spec: k7v1.SandboxGroupSpec{
			Source:       k7v1.ForkSource{SandboxRef: &corev1.LocalObjectReference{Name: source}},
			Count:        3,
			NameTemplate: "member-{{.Index}}",
			Protocol:     "private",
		},
	}
	if err := c.Create(ctx, group); err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Namespace: sandboxNS, Name: group.Name}
	deadline := time.Now().Add(90 * time.Second)
	var got k7v1.SandboxGroup
	for {
		if err := c.Get(ctx, key, &got); err != nil {
			t.Fatal(err)
		}
		cond := groupCond(&got, k7v1.ConditionGrouped, metav1.ConditionTrue, k7v1.ReasonGrouped)
		if cond && len(got.Status.Members) == 3 && got.Status.Node == nodeName && got.Status.CutAt != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("group was not forked: %+v", got.Status)
		}
		time.Sleep(time.Second)
	}
	for i, name := range got.Status.Members {
		if name != fmt.Sprintf("member-%d", i) {
			t.Fatalf("member %d: %s", i, name)
		}
		var child sandboxv1.Sandbox
		if err := c.Get(ctx, types.NamespacedName{Namespace: sandboxNS, Name: name}, &child); err != nil {
			t.Fatal(err)
		}
		if child.Spec.PodTemplate.Spec.NodeName != nodeName {
			t.Fatalf("member %s node: %s", name, child.Spec.PodTemplate.Spec.NodeName)
		}
		if child.Spec.PodTemplate.ObjectMeta.Annotations["k7.katakate.org/group-protocol"] != "private" {
			t.Fatalf("member %s protocol: %v", name, child.Spec.PodTemplate.ObjectMeta.Annotations)
		}
		waitPod(ctx, t, c, sandboxNS, name)
	}
	waitLogCount(ctx, t, cs, systemNS, "controller", "controller", "GroupFork ok", 1)

	missing := &k7v1.SandboxGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "noprotocol", Namespace: sandboxNS},
		Spec: k7v1.SandboxGroupSpec{
			Source:       k7v1.ForkSource{SandboxRef: &corev1.LocalObjectReference{Name: source}},
			Count:        1,
			NameTemplate: "absent-{{.Index}}",
		},
	}
	if err := c.Create(ctx, missing); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(60 * time.Second)
	for {
		var current k7v1.SandboxGroup
		if err := c.Get(ctx, types.NamespacedName{Namespace: sandboxNS, Name: missing.Name}, &current); err != nil {
			t.Fatal(err)
		}
		if groupCond(&current, k7v1.ConditionGrouped, metav1.ConditionFalse, k7v1.ReasonGroupProtocolMissing) {
			if len(current.Status.Members) != 0 {
				t.Fatalf("missing protocol created members: %v", current.Status.Members)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("missing group protocol was not failed in status: %+v", current.Status)
		}
		time.Sleep(time.Second)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: sandboxNS, Name: "absent-0"}, &sandboxv1.Sandbox{}); !errors.IsNotFound(err) {
		t.Fatalf("missing protocol created a sandbox: %v", err)
	}
	waitLogCount(ctx, t, cs, systemNS, "controller", "controller", "GroupFork ok", 1)
}

func groupCond(group *k7v1.SandboxGroup, typ string, status metav1.ConditionStatus, reason string) bool {
	for _, cond := range group.Status.Conditions {
		if cond.Type == typ && cond.Status == status && cond.Reason == reason {
			return true
		}
	}
	return false
}

func waitPod(ctx context.Context, t *testing.T, c client.Client, namespace, name string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &corev1.Pod{})
		if err == nil {
			return
		}
		if !errors.IsNotFound(err) {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("member pod %s was not created", name)
		}
		time.Sleep(time.Second)
	}
}

func waitUsage(ctx context.Context, t *testing.T, cs *kubernetes.Clientset, namespace string, ready func([]usageLine) bool) []usageLine {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var last []usageLine
	for {
		logs, err := componentLogs(ctx, cs, namespace, "node-agent", "node-agent")
		if err == nil {
			last = parseUsage(logs)
			if ready(last) {
				return last
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("usage stream was not ready: %v\n%+v", err, last)
		}
		time.Sleep(time.Second)
	}
}

func parseUsage(logs string) []usageLine {
	var out []usageLine
	for _, line := range strings.Split(logs, "\n") {
		if !strings.Contains(line, "Usage event") && !strings.Contains(line, "Usage gap") {
			continue
		}
		var parsed usageLine
		if err := json.Unmarshal([]byte(line), &parsed); err == nil && (parsed.Msg == "Usage event" || parsed.Msg == "Usage gap") {
			out = append(out, parsed)
		}
	}
	return out
}

func sumUsage(lines []usageLine, namespace, sandbox, state string, field func(usageLine) int64) int64 {
	var sum int64
	for _, line := range lines {
		if line.Msg == "Usage event" && line.Namespace == namespace && line.Sandbox == sandbox && line.State == state {
			sum += field(line)
		}
	}
	return sum
}

func scrapeMetrics(ctx context.Context, t *testing.T, cs *kubernetes.Clientset, namespace string) string {
	t.Helper()
	pods, err := cs.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/name=k7,app.kubernetes.io/component=node-agent",
	})
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("node agent pods: %v %d", err, len(pods.Items))
	}
	cmd := exec.CommandContext(ctx, "kubectl", "-n", namespace, "port-forward", "pod/"+pods.Items[0].Name, "18084:8084")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://127.0.0.1:18084/metrics")
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			closeErr := resp.Body.Close()
			if readErr == nil && closeErr == nil && resp.StatusCode == http.StatusOK {
				return string(body)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("prometheus metrics were not served")
	return ""
}

func prom(body, name, namespace, sandbox, state string) float64 {
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, name+"{") {
			continue
		}
		if !strings.Contains(line, `namespace="`+namespace+`"`) || !strings.Contains(line, `sandbox="`+sandbox+`"`) || !strings.Contains(line, `state="`+state+`"`) {
			continue
		}
		fields := strings.Fields(line)
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			return -1
		}
		return value
	}
	return 0
}
