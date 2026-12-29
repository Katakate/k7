// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

//go:build realnode

// Package realnode drives k7 v1 on a real k7d node through the CRDs only.
// hack/real-node-lane.sh installs the stack and runs it once per runtime
// class. Every step creates what it needs, so -run can rerun one step.
package realnode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
)

const (
	base        = "base"
	snapClass   = "lane-local"
	workloadCmd = `echo base > /tmp/marker; i=0; while true; do i=$((i+1)); echo $i > /tmp/counter; sleep 1; done`
	// A step that has not settled by then hangs, which is a failure.
	settle = 180 * time.Second
)

type lane struct {
	t     *testing.T
	ctx   context.Context
	c     client.Client
	class string
	ns    string
	image string
	sys   string
}

// result is one row of the lane table. Outcome is pass, fail, or refused:
// refused means the op was turned down with a condition or an admission
// denial naming the missing k7d op, which is what the lane requires.
type result struct {
	RuntimeClass string  `json:"runtimeClass"`
	Step         string  `json:"step"`
	Outcome      string  `json:"outcome"`
	Seconds      float64 `json:"seconds"`
	Note         string  `json:"note"`
}

func TestLane(t *testing.T) {
	l := setup(t)
	steps := []struct {
		name string
		run  func(*lane) (string, string)
	}{
		{"create-exec", (*lane).createExec},
		{"pause-resume", (*lane).pauseResume},
		{"snapshot-rollback-delete", (*lane).snapshotRollback},
		{"suspend-resume", (*lane).suspendResume},
		{"fork-live", (*lane).forkLive},
		{"fork-identity", (*lane).forkIdentity},
		{"group-fork", (*lane).groupFork},
		{"egress-allow-deny", (*lane).egress},
		{"replica-refused", (*lane).replicaRefused},
		{"usage", (*lane).usage},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			sub := *l
			sub.t = t
			start := time.Now()
			outcome, note := "fail", "step did not finish"
			defer func() {
				record(t, result{RuntimeClass: l.class, Step: step.name, Outcome: outcome, Seconds: time.Since(start).Seconds(), Note: note})
			}()
			outcome, note = step.run(&sub)
		})
	}
}

func setup(t *testing.T) *lane {
	class, image, sys := need(t, "K7_LANE_RUNTIME_CLASS"), need(t, "K7_LANE_IMAGE"), need(t, "K7_NAMESPACE")
	need(t, "K7_LANE_RESULTS")
	rest, err := ctrl.GetConfig()
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, k7v1.AddToScheme, sandboxv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c, err := client.New(rest, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	l := &lane{t: t, ctx: context.Background(), c: c, class: class, ns: "k7-lane-" + class, image: image, sys: sys}
	// Steps reuse sandboxes by name; a rerun starts from an empty namespace.
	if err := c.Delete(l.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: l.ns}}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	l.wait("namespace "+l.ns+" deleted", func() (bool, string) {
		err := c.Get(l.ctx, types.NamespacedName{Name: l.ns}, &corev1.Namespace{})
		return apierrors.IsNotFound(err), fmt.Sprint(err)
	})
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: l.ns}},
		&k7v1.SnapshotClass{ObjectMeta: metav1.ObjectMeta{Name: snapClass}, Spec: k7v1.SnapshotClassSpec{Provisioner: "k7d"}},
		&k7v1.RuntimeProfile{ObjectMeta: metav1.ObjectMeta{Name: class}, Spec: k7v1.RuntimeProfileSpec{
			Driver: "k7d", MemorySharing: k7v1.MemorySharingNamespace, DefaultSnapshotClass: snapClass,
		}},
	} {
		if err := c.Create(l.ctx, obj); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
	return l
}

func need(t *testing.T, key string) string {
	v := os.Getenv(key)
	if v == "" {
		t.Fatalf("%s is required; run hack/real-node-lane.sh", key)
	}
	return v
}

func record(t *testing.T, r result) {
	f, err := os.OpenFile(os.Getenv("K7_LANE_RESULTS"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Errorf("results: %v", err)
		return
	}
	defer func() { _ = f.Close() }()
	if err := json.NewEncoder(f).Encode(r); err != nil {
		t.Errorf("results: %v", err)
	}
	if r.Outcome == "fail" {
		t.Errorf("%s on %s: %s", r.Step, r.RuntimeClass, r.Note)
	}
}

func (l *lane) createExec() (string, string) {
	l.running(base, nil)
	out := l.exec(base, "cat /tmp/marker; uname -r")
	if !strings.HasPrefix(out, "base\n") {
		return "fail", "exec output " + out
	}
	return "pass", "exec: kernel " + strings.TrimSpace(strings.TrimPrefix(out, "base\n"))
}

func (l *lane) pauseResume() (string, string) {
	l.running(base, nil)
	// A frozen sandbox cannot be exec'd, so the pause shows as ticks the
	// once-a-second counter missed between a read before and after it.
	t0, c0 := time.Now(), l.counter(base)
	l.setState(base, k7v1.SandboxStatePaused)
	l.waitRuntime(base, "Paused", func(rt *k7v1.SandboxRuntime) bool {
		return cond(rt.Status.Conditions, k7v1.ConditionPaused, metav1.ConditionTrue, k7v1.ReasonPaused)
	})
	time.Sleep(6 * time.Second)
	l.setState(base, k7v1.SandboxStateRunning)
	l.waitRuntime(base, "Running", func(rt *k7v1.SandboxRuntime) bool {
		return cond(rt.Status.Conditions, k7v1.ConditionPaused, metav1.ConditionFalse, k7v1.ReasonRunning)
	})
	wall, c1 := int(time.Since(t0).Seconds()), l.counter(base)
	time.Sleep(3 * time.Second)
	c2 := l.counter(base)
	if c1-c0 > wall-5 || c2 <= c1 {
		return "fail", fmt.Sprintf("counter %d -> %d over %ds across the pause, %d 3s after resume", c0, c1, wall, c2)
	}
	return "pass", fmt.Sprintf("counter %d -> %d over %ds across the pause; %d 3s after resume", c0, c1, wall, c2)
}

func (l *lane) counter(name string) int {
	l.t.Helper()
	n, err := strconv.Atoi(strings.TrimSpace(l.exec(name, "cat /tmp/counter")))
	if err != nil {
		l.t.Fatal(err)
	}
	return n
}

func (l *lane) snapshotRollback() (string, string) {
	l.running(base, nil)
	l.exec(base, "rm -f /tmp/after; echo before > /tmp/before")
	name := fmt.Sprintf("cut-%d", time.Now().Unix())
	l.create(&k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: l.ns},
		Spec: k7v1.SandboxSnapshotSpec{
			Source: k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: base}}, SnapshotClassName: snapClass,
		},
	})
	var snap k7v1.SandboxSnapshot
	l.wait("snapshot "+name, func() (bool, string) {
		l.get(name, &snap)
		return snap.Status.Phase == k7v1.SnapshotPhaseReady || snap.Status.Phase == k7v1.SnapshotPhaseFailed, fmt.Sprintf("%+v", snap.Status)
	})
	if snap.Status.Phase != k7v1.SnapshotPhaseReady {
		return "fail", "snapshot " + snap.Status.Message
	}
	l.exec(base, "echo after > /tmp/after")
	l.updateRuntime(base, func(rt *k7v1.SandboxRuntime) { rt.Spec.RollbackTo = &corev1.LocalObjectReference{Name: name} })
	rt := l.waitRuntime(base, "RolledBack", func(rt *k7v1.SandboxRuntime) bool {
		return rt.Spec.RollbackTo == nil || condReason(rt.Status.Conditions, k7v1.ConditionRolledBack) != ""
	})
	if !cond(rt.Status.Conditions, k7v1.ConditionRolledBack, metav1.ConditionTrue, k7v1.ReasonRolledBack) {
		return "fail", "rollback: " + condMessage(rt.Status.Conditions, k7v1.ConditionRolledBack)
	}
	files := l.exec(base, "cat /tmp/before; test -e /tmp/after && echo after-survived; true")
	if err := l.c.Delete(l.ctx, &snap); err != nil {
		l.t.Fatal(err)
	}
	l.wait("delete snapshot "+name, func() (bool, string) {
		err := l.c.Get(l.ctx, types.NamespacedName{Namespace: l.ns, Name: name}, &k7v1.SandboxSnapshot{})
		return apierrors.IsNotFound(err), fmt.Sprint(err)
	})
	if strings.TrimSpace(files) != "before" {
		return "fail", fmt.Sprintf("after rollback the guest has %q, want only /tmp/before", files)
	}
	return "pass", fmt.Sprintf("keyframe %s, %d MiB mem; rollback dropped /tmp/after; delete ok", snap.Status.KeyframeID, snap.Status.MemoryBytes>>20)
}

func (l *lane) suspendResume() (string, string) {
	const name = "suspend"
	l.running(name, nil)
	token := l.token(name)
	l.updateSandbox(name, func(sb *sandboxv1.Sandbox) error {
		if sb.Annotations == nil {
			sb.Annotations = map[string]string{}
		}
		sb.Annotations[k7v1.AnnotationSuspendRequested] = "lane"
		return nil
	})
	rt := l.waitRuntime(name, "suspend snapshot", func(rt *k7v1.SandboxRuntime) bool { return rt.Status.SuspendSnapshot != "" })
	err := l.updateSandboxErr(name, func(sb *sandboxv1.Sandbox) {
		sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeSuspended
	})
	if err != nil {
		return "fail", "operatingMode Suspended: " + err.Error()
	}
	l.wait("pod deleted", func() (bool, string) {
		err := l.c.Get(l.ctx, types.NamespacedName{Namespace: l.ns, Name: name}, &corev1.Pod{})
		return apierrors.IsNotFound(err), fmt.Sprint(err)
	})
	l.updateSandbox(name, func(sb *sandboxv1.Sandbox) error {
		sb.Spec.OperatingMode = sandboxv1.SandboxOperatingModeRunning
		delete(sb.Annotations, k7v1.AnnotationSuspendRequested)
		return nil
	})
	l.running(name, nil)
	if out := l.exec(name, "cat /tmp/token"); strings.TrimSpace(out) != token {
		return "fail", fmt.Sprintf("restored guest token %q, want %s", out, token)
	}
	return "pass", "pod deleted and restored from " + rt.Status.SuspendSnapshot
}

func (l *lane) forkLive() (string, string) {
	l.running(base, nil)
	token := l.token(base)
	name := fmt.Sprintf("live-%d", time.Now().Unix())
	fork := l.fork(name, nil)
	if !cond(fork.Status.Conditions, k7v1.ConditionForked, metav1.ConditionTrue, k7v1.ReasonForked) {
		return "fail", "fork: " + condMessage(fork.Status.Conditions, k7v1.ConditionForked)
	}
	child := fork.Status.Sandboxes[0]
	l.running(child, nil)
	if out := l.exec(child, "cat /tmp/token"); strings.TrimSpace(out) != token {
		return "fail", fmt.Sprintf("child token %q, want %s", out, token)
	}
	same := l.exec(base, "cat /proc/sys/kernel/random/boot_id") == l.exec(child, "cat /proc/sys/kernel/random/boot_id")
	return "pass", fmt.Sprintf("child %s runs the source's state, boot_id shared=%t", child, same)
}

func (l *lane) forkIdentity() (string, string) {
	l.running(base, nil)
	token := l.token(base)
	post := &k7v1.PostFork{ReseedRNG: true, RegenerateMachineID: true, RegenerateSSHHostKeys: true, Hook: true}
	fork := l.fork(fmt.Sprintf("ident-%d", time.Now().Unix()), post)
	if !cond(fork.Status.Conditions, k7v1.ConditionForked, metav1.ConditionTrue, k7v1.ReasonForked) {
		return "fail", "fork: " + condMessage(fork.Status.Conditions, k7v1.ConditionForked)
	}
	child := fork.Status.Sandboxes[0]
	l.running(child, nil)
	// k7d rewrites the guest's /etc/machine-id, which the container does not
	// see. Forked=True means the driver saw a reseed and a new machine id.
	if out := l.exec(child, "cat /tmp/token"); strings.TrimSpace(out) != token {
		return "fail", fmt.Sprintf("child token %q, want %s", out, token)
	}
	return "pass", fmt.Sprintf("child %s runs the source's state after PostFork reseeded it and wrote a new machine id", child)
}

func (l *lane) groupFork() (string, string) {
	l.running(base, nil)
	token := l.token(base)
	name := fmt.Sprintf("grp-%d", time.Now().Unix())
	l.create(&k7v1.SandboxGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: l.ns},
		Spec: k7v1.SandboxGroupSpec{
			Source: k7v1.ForkSource{SandboxRef: &corev1.LocalObjectReference{Name: base}}, Count: 2,
			NameTemplate: name + "-{{.Index}}", Protocol: "private",
		},
	})
	var group k7v1.SandboxGroup
	l.wait("group "+name, func() (bool, string) {
		l.get(name, &group)
		return condReason(group.Status.Conditions, k7v1.ConditionGrouped) != "", fmt.Sprintf("%+v", group.Status)
	})
	if !cond(group.Status.Conditions, k7v1.ConditionGrouped, metav1.ConditionTrue, k7v1.ReasonGrouped) || len(group.Status.Members) != 2 {
		return "fail", "group: " + condMessage(group.Status.Conditions, k7v1.ConditionGrouped)
	}
	for _, member := range group.Status.Members {
		l.running(member, nil)
		if out := l.exec(member, "cat /tmp/token"); strings.TrimSpace(out) != token {
			return "fail", fmt.Sprintf("%s token %q, want %s", member, out, token)
		}
	}
	return "pass", fmt.Sprintf("members %s share cut %s", strings.Join(group.Status.Members, ","), group.Status.CutAt.UTC().Format(time.RFC3339))
}

func (l *lane) egress() (string, string) {
	const name = "egress"
	deny := true
	l.create(&k7v1.EgressPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: l.ns},
		Spec: k7v1.EgressPolicySpec{
			SandboxSelector: metav1.LabelSelector{MatchLabels: map[string]string{"k7-lane": name}},
			DefaultDeny:     &deny,
			Allow:           []k7v1.EgressAllow{{CIDR: "1.1.1.1/32", Ports: []k7v1.EgressPort{80}}},
		},
	})
	var policy k7v1.EgressPolicy
	l.wait("egress policy", func() (bool, string) {
		l.get(name, &policy)
		return condReason(policy.Status.Conditions, k7v1.ConditionReady) != "", fmt.Sprintf("%+v", policy.Status)
	})
	if !cond(policy.Status.Conditions, k7v1.ConditionReady, metav1.ConditionTrue, k7v1.ReasonCompiled) {
		return "fail", "policy: " + condMessage(policy.Status.Conditions, k7v1.ConditionReady)
	}
	l.running(name, map[string]string{"k7-lane": name})
	probe := "nc -w 5 %s 80 </dev/null >/dev/null 2>&1 && echo open || echo closed"
	var allowed, denied string
	l.wait("egress enforced", func() (bool, string) {
		allowed = strings.TrimSpace(l.exec(name, fmt.Sprintf(probe, "1.1.1.1")))
		denied = strings.TrimSpace(l.exec(name, fmt.Sprintf(probe, "1.0.0.1")))
		return allowed == "open" && denied == "closed", "allowed=" + allowed + " denied=" + denied
	})
	l.wait("DNS under the policy", func() (bool, string) {
		out := l.exec(name, "nslookup kubernetes.default.svc.cluster.local 2>&1 && echo resolved || echo unresolved")
		return strings.HasSuffix(strings.TrimSpace(out), "\nresolved"), out
	})
	return "pass", fmt.Sprintf("backend %s: 1.1.1.1:80 %s, 1.0.0.1:80 %s, DNS answers", policy.Status.Backend, allowed, denied)
}

func (l *lane) replicaRefused() (string, string) {
	l.running(base, nil)
	l.updateRuntime(base, func(rt *k7v1.SandboxRuntime) {
		rt.Spec.Replication = &k7v1.ReplicationSpec{Replicas: 1, MaxDeltaMiB: 1, MaxAgeSeconds: 1}
	})
	rt := l.waitRuntime(base, "Replicated", func(rt *k7v1.SandboxRuntime) bool {
		return condReason(rt.Status.Conditions, k7v1.ConditionReplicated) != ""
	})
	l.updateRuntime(base, func(rt *k7v1.SandboxRuntime) { rt.Spec.Replication = nil })
	if cond(rt.Status.Conditions, k7v1.ConditionReplicated, metav1.ConditionTrue, "") || len(rt.Status.Replicas) != 0 {
		return "fail", "replication reported a replica on one node with no replica ops"
	}
	return "refused", condReason(rt.Status.Conditions, k7v1.ConditionReplicated) + ": " + condMessage(rt.Status.Conditions, k7v1.ConditionReplicated)
}

func (l *lane) usage() (string, string) {
	l.running(base, nil)
	var event map[string]any
	l.wait("usage event", func() (bool, string) {
		out, err := exec.CommandContext(l.ctx, "kubectl", "-n", l.sys, "logs", "-l", "app.kubernetes.io/component=node-agent", "-c", "node-agent", "--since=5m", "--tail=-1").CombinedOutput()
		if err != nil {
			return false, string(out)
		}
		for _, line := range strings.Split(string(out), "\n") {
			var rec map[string]any
			if json.Unmarshal([]byte(line), &rec) == nil && rec["msg"] == "Usage event" && rec["sandbox"] == base && rec["namespace"] == l.ns {
				if secs, _ := rec["seconds"].(float64); secs > 0 {
					event = rec
					return true, ""
				}
			}
		}
		return false, lastLine(string(out))
	})
	return "pass", fmt.Sprintf("Usage event: state %v, seconds %v, vcpuSeconds %v, memoryGibSeconds %v, disk %v, egress %v",
		event["state"], event["seconds"], event["vcpuSeconds"], event["memoryGibSeconds"], event["disk"], event["egress"])
}

// token writes a value the container command never writes, so a guest that
// booted fresh does not have it.
func (l *lane) token(name string) string {
	l.t.Helper()
	token := fmt.Sprintf("token-%d", time.Now().UnixNano())
	l.exec(name, "echo "+token+" > /tmp/token")
	return token
}

// running creates the sandbox when it is missing and waits until it is
// Running with its SandboxRuntime Ready.
func (l *lane) running(name string, labels map[string]string) {
	l.t.Helper()
	class := l.class
	sb := &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: l.ns, Labels: labels},
		Spec: sandboxv1.SandboxSpec{SandboxBlueprint: sandboxv1.SandboxBlueprint{PodTemplate: sandboxv1.PodTemplate{
			ObjectMeta: sandboxv1.PodMetadata{Labels: labels},
			Spec: corev1.PodSpec{
				RuntimeClassName: &class,
				Containers: []corev1.Container{{
					Name: "work", Image: l.image, Command: []string{"sh", "-c", workloadCmd},
					// k7d refuses to pause a container that kubelet would keep Ready.
					ReadinessProbe: &corev1.Probe{
						ProbeHandler:  corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"cat", "/tmp/marker"}}},
						PeriodSeconds: 2, TimeoutSeconds: 1,
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("512Mi")},
					},
				}},
				Tolerations: []corev1.Toleration{{Key: "node-role.kubernetes.io/control-plane", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
			},
		}}},
	}
	if err := l.c.Create(l.ctx, sb); err != nil && !apierrors.IsAlreadyExists(err) {
		l.t.Fatal(err)
	}
	l.waitRuntime(name, "Ready and Running", func(rt *k7v1.SandboxRuntime) bool {
		return cond(rt.Status.Conditions, k7v1.ConditionReady, metav1.ConditionTrue, k7v1.ReasonCapabilitiesPublished) && rt.Spec.State == k7v1.SandboxStateRunning
	})
	l.wait("sandbox "+name+" Ready", func() (bool, string) {
		var got sandboxv1.Sandbox
		l.get(name, &got)
		return cond(got.Status.Conditions, string(sandboxv1.SandboxConditionReady), metav1.ConditionTrue, ""), fmt.Sprintf("%+v", got.Status.Conditions)
	})
}

func (l *lane) fork(name string, post *k7v1.PostFork) k7v1.SandboxFork {
	l.t.Helper()
	l.create(&k7v1.SandboxFork{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: l.ns},
		Spec: k7v1.SandboxForkSpec{
			Source: k7v1.ForkSource{SandboxRef: &corev1.LocalObjectReference{Name: base}}, Count: 1,
			NameTemplate: name + "-{{.Index}}", Placement: k7v1.ForkPlacementSameNode, PostFork: post,
		},
	})
	var fork k7v1.SandboxFork
	l.wait("fork "+name, func() (bool, string) {
		l.get(name, &fork)
		reason := condReason(fork.Status.Conditions, k7v1.ConditionForked)
		return reason != "" && reason != k7v1.ReasonWaitingForPods, fmt.Sprintf("%+v", fork.Status)
	})
	return fork
}

func (l *lane) exec(name, script string) string {
	l.t.Helper()
	var out bytes.Buffer
	cmd := exec.CommandContext(l.ctx, "kubectl", "-n", l.ns, "exec", l.podName(name), "-c", "work", "--", "sh", "-c", script)
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		l.t.Fatalf("exec %s %q: %v\n%s", name, script, err, out.String())
	}
	return out.String()
}

func (l *lane) podName(name string) string {
	var sb sandboxv1.Sandbox
	l.get(name, &sb)
	if pod := sb.Annotations[sandboxv1.SandboxPodNameAnnotation]; pod != "" {
		return pod
	}
	return name
}

func (l *lane) create(obj client.Object) {
	l.t.Helper()
	if err := l.c.Create(l.ctx, obj); err != nil && !apierrors.IsAlreadyExists(err) {
		l.t.Fatal(err)
	}
}

func (l *lane) get(name string, obj client.Object) {
	l.t.Helper()
	if err := l.c.Get(l.ctx, types.NamespacedName{Namespace: l.ns, Name: name}, obj); err != nil {
		l.t.Fatal(err)
	}
}

func (l *lane) wait(what string, done func() (bool, string)) {
	l.t.Helper()
	deadline := time.Now().Add(settle)
	for {
		ok, last := done()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			l.t.Fatalf("%s did not settle in %s (hang): %s", what, settle, last)
		}
		time.Sleep(2 * time.Second)
	}
}

func (l *lane) waitRuntime(name, what string, ready func(*k7v1.SandboxRuntime) bool) k7v1.SandboxRuntime {
	l.t.Helper()
	var rt k7v1.SandboxRuntime
	l.wait(name+" "+what, func() (bool, string) {
		err := l.c.Get(l.ctx, types.NamespacedName{Namespace: l.ns, Name: name}, &rt)
		return err == nil && ready(&rt), fmt.Sprintf("%v spec=%+v status=%+v", err, rt.Spec, rt.Status)
	})
	return rt
}

func (l *lane) setState(name string, state k7v1.SandboxState) {
	l.updateRuntime(name, func(rt *k7v1.SandboxRuntime) { rt.Spec.State = state })
}

func (l *lane) updateRuntime(name string, change func(*k7v1.SandboxRuntime)) {
	l.t.Helper()
	l.retry(func() error {
		var rt k7v1.SandboxRuntime
		l.get(name, &rt)
		change(&rt)
		return l.c.Update(l.ctx, &rt)
	})
}

func (l *lane) updateSandbox(name string, change func(*sandboxv1.Sandbox) error) {
	l.t.Helper()
	l.retry(func() error {
		var sb sandboxv1.Sandbox
		l.get(name, &sb)
		if err := change(&sb); err != nil {
			return err
		}
		return l.c.Update(l.ctx, &sb)
	})
}

// updateSandboxErr returns an admission denial instead of failing the step.
func (l *lane) updateSandboxErr(name string, change func(*sandboxv1.Sandbox)) error {
	l.t.Helper()
	for i := 0; ; i++ {
		var sb sandboxv1.Sandbox
		l.get(name, &sb)
		change(&sb)
		err := l.c.Update(l.ctx, &sb)
		if !apierrors.IsConflict(err) || i == 10 {
			return err
		}
	}
}

func (l *lane) retry(update func() error) {
	l.t.Helper()
	for i := 0; ; i++ {
		err := update()
		if err == nil {
			return
		}
		if !apierrors.IsConflict(err) || i == 10 {
			l.t.Fatal(err)
		}
	}
}

func cond(list []metav1.Condition, typ string, status metav1.ConditionStatus, reason string) bool {
	for _, c := range list {
		if c.Type == typ && c.Status == status && (reason == "" || c.Reason == reason) {
			return true
		}
	}
	return false
}

func condReason(list []metav1.Condition, typ string) string {
	for _, c := range list {
		if c.Type == typ {
			return c.Reason
		}
	}
	return ""
}

func condMessage(list []metav1.Condition, typ string) string {
	for _, c := range list {
		if c.Type == typ {
			return c.Message
		}
	}
	return ""
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return lines[len(lines)-1]
}
