// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

//go:build e2e

package e2e

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func TestHoldBeforeStartAndSuspendCycles(t *testing.T) {
	if os.Getenv("K7_E2E") != "1" {
		t.Fatal("K7_E2E=1 is required; run test/e2e/kind.sh")
	}
	ctx := context.Background()
	c := e2eClient(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "k7-suspend-"}}
	if err := c.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), ns); err != nil && !errors.IsNotFound(err) {
			t.Errorf("delete namespace: %v", err)
		}
	})
	ensureProfile(t, c)
	class := "k7-fc"
	deny := true
	if err := c.Create(ctx, &k7v1.EgressPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "hold-early", Namespace: ns.Name},
		Spec: k7v1.EgressPolicySpec{
			SandboxSelector: metav1.LabelSelector{MatchLabels: map[string]string{"hold": "early"}},
			DefaultDeny:     &deny,
			Allow:           []k7v1.EgressAllow{{FQDN: "*.example.com", Ports: []k7v1.EgressPort{443}}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitEgress(ctx, t, c, types.NamespacedName{Namespace: ns.Name, Name: "hold-early"}, func(p *k7v1.EgressPolicy) bool {
		return egressReady(p, metav1.ConditionFalse, k7v1.ReasonUnsupported)
	})
	held := newSandbox("held", ns.Name, &class)
	held.Labels = map[string]string{"hold": "early"}
	if err := c.Create(ctx, held); err != nil {
		t.Fatal(err)
	}
	heldKey := types.NamespacedName{Namespace: ns.Name, Name: "held"}
	waitUntil(t, 60*time.Second, "sandbox held before it starts", func() (bool, error) {
		var sb sandboxv1.Sandbox
		if err := c.Get(ctx, heldKey, &sb); err != nil {
			return false, err
		}
		var pod corev1.Pod
		err := c.Get(ctx, heldKey, &pod)
		if err == nil {
			return false, errors.NewBadRequest("pod was created while the egress policy was not ready")
		}
		if !errors.IsNotFound(err) {
			return false, err
		}
		return sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] == "true", nil
	})
	updatePolicy(t, c, types.NamespacedName{Namespace: ns.Name, Name: "hold-early"}, func(p *k7v1.EgressPolicy) {
		p.Spec.Allow = []k7v1.EgressAllow{{CIDR: "10.0.0.0/8", Ports: []k7v1.EgressPort{443}}}
	})
	waitUntil(t, 90*time.Second, "held sandbox released", func() (bool, error) {
		var sb sandboxv1.Sandbox
		if err := c.Get(ctx, heldKey, &sb); err != nil {
			return false, err
		}
		if sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationStartGated] == "true" {
			return false, nil
		}
		var pod corev1.Pod
		if err := c.Get(ctx, heldKey, &pod); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return pod.UID != "", nil
	})

	mem := newSandbox("memory", ns.Name, &class)
	if err := c.Create(ctx, mem); err != nil {
		t.Fatal(err)
	}
	memKey := types.NamespacedName{Namespace: ns.Name, Name: "memory"}
	var ready k7v1.SandboxRuntime
	waitUntil(t, 90*time.Second, "memory sandbox ready", func() (bool, error) {
		if err := c.Get(ctx, memKey, &ready); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return sandboxRuntimeReady(&ready), nil
	})
	if !slices.Contains(ready.Status.Capabilities, "suspend") {
		t.Fatalf("node did not publish suspend: %v", ready.Status.Capabilities)
	}
	var previous types.UID
	for _, value := range []string{"value-one", "value-two"} {
		previous = suspendCycle(t, c, memKey, value, previous)
	}
	var running corev1.Pod
	if err := c.Get(ctx, memKey, &running); err != nil {
		t.Fatal(err)
	}
	uid := running.UID
	updateSandbox(t, c, memKey, func(sb *sandboxv1.Sandbox) {
		if sb.Spec.PodTemplate.ObjectMeta.Annotations == nil {
			sb.Spec.PodTemplate.ObjectMeta.Annotations = map[string]string{}
		}
		sb.Spec.PodTemplate.ObjectMeta.Annotations["k7.katakate.org/probe"] = "stable"
	})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var sb sandboxv1.Sandbox
		if err := c.Get(ctx, memKey, &sb); err != nil {
			t.Fatal(err)
		}
		var pod corev1.Pod
		if err := c.Get(ctx, memKey, &pod); err != nil {
			t.Fatal(err)
		}
		if pod.UID != uid || !sandboxReady(&sb) {
			t.Fatalf("template-only change replaced the pod: uid %s -> %s ready=%v", uid, pod.UID, sandboxReady(&sb))
		}
		time.Sleep(time.Second)
	}
	if err := c.Delete(ctx, &running); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 90*time.Second, "deleted pod was replaced", func() (bool, error) {
		var pod corev1.Pod
		if err := c.Get(ctx, memKey, &pod); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		if pod.UID == "" || pod.UID == uid {
			return false, nil
		}
		if pod.Annotations[k7v1.AnnotationForkOf] != "" || pod.Annotations[k7v1.AnnotationResume] != "" {
			t.Fatalf("replacement pod is a restore target: %v", pod.Annotations)
		}
		return true, nil
	})
}

func suspendCycle(t *testing.T, c client.Client, key types.NamespacedName, value string, previous types.UID) types.UID {
	t.Helper()
	ctx := context.Background()
	updatePod(t, c, key, func(pod *corev1.Pod) {
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[k7v1.AnnotationGuest] = value
	})
	var before k7v1.SandboxRuntime
	if err := c.Get(ctx, key, &before); err != nil {
		t.Fatal(err)
	}
	updateSandbox(t, c, key, func(sb *sandboxv1.Sandbox) {
		if sb.Annotations == nil {
			sb.Annotations = map[string]string{}
		}
		sb.Annotations[k7v1.AnnotationSuspendRequested] = "true"
	})
	var snapName string
	waitUntil(t, 90*time.Second, "suspend snapshot "+value, func() (bool, error) {
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, key, &rt); err != nil {
			return false, err
		}
		if rt.Spec.State != k7v1.SandboxStatePaused || rt.Status.SuspendSnapshot == "" || rt.Status.SuspendIndex <= before.Status.SuspendIndex {
			return false, nil
		}
		var sb sandboxv1.Sandbox
		if err := c.Get(ctx, key, &sb); err != nil {
			return false, err
		}
		var snap k7v1.SandboxSnapshot
		if err := c.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: rt.Status.SuspendSnapshot}, &snap); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		if snap.Status.Phase != k7v1.SnapshotPhaseReady || !templateHas(sb, rt.Spec.NodeName, snap.Status.KeyframeID) || snap.Annotations[k7v1.AnnotationGuest] != value {
			return false, nil
		}
		snapName = snap.Name
		return true, nil
	})
	updateSandbox(t, c, key, func(sb *sandboxv1.Sandbox) {
		sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	})
	waitUntil(t, 60*time.Second, "suspended pod deleted", func() (bool, error) {
		var pod corev1.Pod
		err := c.Get(ctx, key, &pod)
		if errors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
	updateSandbox(t, c, key, func(sb *sandboxv1.Sandbox) {
		sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
	})
	var restored types.UID
	waitUntil(t, 90*time.Second, "resumed "+value, func() (bool, error) {
		var pod corev1.Pod
		if err := c.Get(ctx, key, &pod); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		if pod.UID == "" || pod.UID == previous || pod.Status.Phase != corev1.PodRunning || pod.Annotations[k7v1.AnnotationGuest] != value {
			return false, nil
		}
		var sb sandboxv1.Sandbox
		if err := c.Get(ctx, key, &sb); err != nil {
			return false, err
		}
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, key, &rt); err != nil {
			return false, err
		}
		if rt.Spec.State != k7v1.SandboxStateRunning || rt.Status.SuspendSnapshot != "" || sb.Spec.PodTemplate.Spec.NodeName != "" || sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf] != "" || sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume] != "" {
			return false, nil
		}
		var snap k7v1.SandboxSnapshot
		err := c.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: snapName}, &snap)
		if !errors.IsNotFound(err) {
			return false, err
		}
		restored = pod.UID
		return true, nil
	})
	return restored
}

func templateHas(sb sandboxv1.Sandbox, node, keyframe string) bool {
	return keyframe != "" && sb.Spec.PodTemplate.Spec.NodeName == node && sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf] == keyframe && sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume] == keyframe
}

func e2eClient(t *testing.T) client.Client {
	t.Helper()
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
	return c
}

func ensureProfile(t *testing.T, c client.Client) {
	t.Helper()
	ctx := context.Background()
	var profile k7v1.RuntimeProfile
	err := c.Get(ctx, types.NamespacedName{Name: "k7-fc"}, &profile)
	if errors.IsNotFound(err) {
		profile = k7v1.RuntimeProfile{
			ObjectMeta: metav1.ObjectMeta{Name: "k7-fc"},
			Spec:       k7v1.RuntimeProfileSpec{Driver: "fake", MemorySharing: k7v1.MemorySharingNamespace, DefaultSnapshotClass: "local"},
		}
		if err := c.Create(ctx, &profile); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	} else if profile.Spec.DefaultSnapshotClass == "" {
		profile.Spec.DefaultSnapshotClass = "local"
		if err := c.Update(ctx, &profile); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "local"}, &k7v1.SnapshotClass{}); errors.IsNotFound(err) {
		if err := c.Create(ctx, &k7v1.SnapshotClass{ObjectMeta: metav1.ObjectMeta{Name: "local"}, Spec: k7v1.SnapshotClassSpec{Provisioner: "fake"}}); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "k7-fc"}, &nodev1.RuntimeClass{}); errors.IsNotFound(err) {
		if err := c.Create(ctx, &nodev1.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "k7-fc"}, Handler: "runc"}); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
}

func updateSandbox(t *testing.T, c client.Client, key types.NamespacedName, change func(*sandboxv1.Sandbox)) {
	t.Helper()
	retryUpdate(t, func() error {
		var sb sandboxv1.Sandbox
		if err := c.Get(context.Background(), key, &sb); err != nil {
			return err
		}
		change(&sb)
		return c.Update(context.Background(), &sb)
	})
}

func updatePod(t *testing.T, c client.Client, key types.NamespacedName, change func(*corev1.Pod)) {
	t.Helper()
	retryUpdate(t, func() error {
		var pod corev1.Pod
		if err := c.Get(context.Background(), key, &pod); err != nil {
			return err
		}
		change(&pod)
		return c.Update(context.Background(), &pod)
	})
}

func updatePolicy(t *testing.T, c client.Client, key types.NamespacedName, change func(*k7v1.EgressPolicy)) {
	t.Helper()
	retryUpdate(t, func() error {
		var policy k7v1.EgressPolicy
		if err := c.Get(context.Background(), key, &policy); err != nil {
			return err
		}
		change(&policy)
		return c.Update(context.Background(), &policy)
	})
}

func retryUpdate(t *testing.T, update func() error) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := update()
		if err == nil {
			return
		}
		if !errors.IsConflict(err) || time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

func waitUntil(t *testing.T, timeout time.Duration, what string, ready func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		ok, err := ready()
		if err != nil {
			last = err
		} else if ok {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s: %v", what, last)
}
