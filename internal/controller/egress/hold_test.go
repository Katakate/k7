// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package egress

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/controller/pause"
	driverfake "github.com/Katakate/k7/internal/driver/fake"
	"github.com/Katakate/k7/internal/driverapi"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

type guestDriver struct{ server *driverfake.Server }

func (d guestDriver) Pause(ctx context.Context, id string) error {
	_, err := d.server.Pause(ctx, &driverapi.PauseRequest{PodUid: id})
	return err
}
func (d guestDriver) Resume(ctx context.Context, id string) error {
	_, err := d.server.Resume(ctx, &driverapi.ResumeRequest{PodUid: id})
	return err
}
func (d guestDriver) Rollback(context.Context, string, string) error {
	return errNotUsed
}

var errNotUsed = errString("not used")

type errString string

func (e errString) Error() string { return string(e) }

func TestEgressPolicyGoingNotReadyThenReadyLeavesTheSameVMRunning(t *testing.T) {
	const podUID = "pod-box"
	const pid = 4242
	const memory = "kept-value"
	drv, err := driverfake.New(driverfake.Config{
		RuntimeClass: "k7-fc", CPUPool: "fake", NodeName: "node-a",
		Capabilities: []string{"pause", "snapshot", "rollback", "fork-snapshot"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := drv.SetGuest(podUID, pid, memory); err != nil {
		t.Fatal(err)
	}
	sb := sandbox("box", map[string]string{"app": "box"})
	yes := true
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "box", Namespace: "ns", UID: podUID,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "box", UID: sb.UID, Controller: &yes,
		}},
	}, Spec: corev1.PodSpec{NodeName: "node-a"}}
	rt := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "box", Namespace: "ns"},
		Spec:       k7v1.SandboxRuntimeSpec{State: k7v1.SandboxStateRunning, NodeName: "node-a", PodName: "box"},
		Status:     k7v1.SandboxRuntimeStatus{RuntimeClass: "k7-fc", Driver: "fake", Capabilities: []string{"pause"}},
	}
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
	pol := policy("names", true, k7v1.EgressAllow{FQDN: "*.pypi.org", Ports: []k7v1.EgressPort{443}})
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&k7v1.EgressPolicy{}, &k7v1.SandboxRuntime{}).WithObjects(pol, sb, rt, pod).Build()
	r := &Reconciler{DNS: "10.96.0.10/32", Client: c, Scheme: s, Probe: func(context.Context) (bool, error) { return false, nil }}
	p := &pause.Reconciler{Client: c, Driver: guestDriver{server: drv}, NodeName: "node-a", RPCTimeout: time.Second}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "names"}}
	box := types.NamespacedName{Namespace: "ns", Name: "box"}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Reconcile(context.Background(), reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	assertSameVM(t, c, drv, podUID, pid, memory, k7v1.SandboxStatePaused)
	var got k7v1.EgressPolicy
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	got.Spec.Allow = []k7v1.EgressAllow{{CIDR: "10.0.0.0/8", Ports: []k7v1.EgressPort{443}}}
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Reconcile(context.Background(), reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
	assertSameVM(t, c, drv, podUID, pid, memory, k7v1.SandboxStateRunning)
}

func assertSameVM(t *testing.T, c client.Client, drv *driverfake.Server, podUID string, pid int, memory string, state k7v1.SandboxState) {
	t.Helper()
	var sb sandboxv1.Sandbox
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "box"}, &sb); err != nil {
		t.Fatal(err)
	}
	if sb.Spec.OperatingMode == sandboxv1.SandboxOperatingModeSuspended {
		t.Fatal("egress hold set operatingMode Suspended")
	}
	var rt k7v1.SandboxRuntime
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "box"}, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Spec.State != state {
		t.Fatalf("runtime state %s, want %s", rt.Spec.State, state)
	}
	var pod corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "box"}, &pod); err != nil {
		t.Fatal(err)
	}
	if string(pod.UID) != podUID {
		t.Fatalf("pod uid %s", pod.UID)
	}
	gotPID, gotMemory, ok := drv.Guest(podUID)
	if !ok || gotPID != pid || gotMemory != memory {
		t.Fatalf("vm pid=%d memory=%q ok=%v", gotPID, gotMemory, ok)
	}
}
