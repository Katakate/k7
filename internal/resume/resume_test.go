// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package resume

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
)

func TestRequireIdentityFailsWhenMissingAndPassesWhenPresent(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns", UID: "pod-2"}}
	if err := RequireIdentity(pod); err == nil || !strings.Contains(err.Error(), "sandbox id") {
		t.Fatalf("missing identity: %v", err)
	}
	pod.Annotations = map[string]string{
		k7v1.AnnotationCRISandboxID: "sandbox-2",
		k7v1.AnnotationPodNetns:     "/var/run/netns/pod-2",
	}
	if err := RequireIdentity(pod); err != nil {
		t.Fatal(err)
	}
}

func TestWrongNodeDetectsAReplacementOnTheSource(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{NodeName: "node-a"}}
	if !WrongNode(pod, "node-b") {
		t.Fatal("source replacement must be treated as the wrong node")
	}
	pod.Spec.NodeName = "node-b"
	if WrongNode(pod, "node-b") {
		t.Fatal("resume node must be accepted")
	}
}

func TestResumeFromIsOptional(t *testing.T) {
	sb := &sandboxv1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns", Annotations: map[string]string{
		k7v1.AnnotationResumeOn: "node-b",
	}}}
	rt := &k7v1.SandboxRuntime{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{k7v1.AnnotationSuspendNode: "node-a"}}}
	if node, dir, err := Target(sb, rt); err != nil || node != "node-b" || dir != "" {
		t.Fatalf("resume from object storage: %q %q %v", node, dir, err)
	}
	sb.Annotations = map[string]string{k7v1.AnnotationResumeFrom: "/var/lib/k7d/exports/snap"}
	if _, _, err := Target(sb, rt); err == nil {
		t.Fatal("resume-from without resume-on must fail")
	}
}

func TestTargetUsesTheRecordedSuspendNode(t *testing.T) {
	sb := &sandboxv1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns", Annotations: map[string]string{
		k7v1.AnnotationResumeOn:   "node-b",
		k7v1.AnnotationResumeFrom: "/var/lib/k7d/exports/snap",
	}}}
	rt := &k7v1.SandboxRuntime{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{k7v1.AnnotationSuspendNode: "node-a"}},
		Spec:       k7v1.SandboxRuntimeSpec{NodeName: "node-b"},
	}
	node, dir, err := Target(sb, rt)
	if err != nil || node != "node-b" || dir != "/var/lib/k7d/exports/snap" {
		t.Fatalf("resume node after runtime move: %s %s %v", node, dir, err)
	}
	rt.Annotations[k7v1.AnnotationSuspendNode] = "node-b"
	if _, _, err := Target(sb, rt); err == nil {
		t.Fatal("resume target that is the suspend node must fail")
	}
	delete(rt.Annotations, k7v1.AnnotationSuspendNode)
	if _, _, err := Target(sb, rt); err == nil {
		t.Fatal("missing suspend node must fail")
	}
}

func TestTemplateMarkedRequiresResumeKeyframe(t *testing.T) {
	sb := &sandboxv1.Sandbox{}
	sb.Spec.PodTemplate.Spec.NodeName = "node-b"
	sb.Spec.PodTemplate.ObjectMeta.Annotations = map[string]string{k7v1.AnnotationForkOf: "kf-1"}
	if TemplateMarked(sb, "node-b", "kf-1") {
		t.Fatal("fork-of without the resume annotation must not count as marked")
	}
	MarkRestore(sb, "node-b", "kf-1", map[string]string{k7v1.AnnotationForkOf: "kf-1"})
	if !TemplateMarked(sb, "node-b", "kf-1") {
		t.Fatal("restore template must carry fork-of and resume with the keyframe id")
	}
	if sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume] != "kf-1" {
		t.Fatalf("resume annotation %q", sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume])
	}
	ClearRestore(sb)
	if RestoreDirty(sb) || TemplateMarked(sb, "node-b", "kf-1") {
		t.Fatalf("cleared template still marked: %v node=%s", sb.Spec.PodTemplate.ObjectMeta.Annotations, sb.Spec.PodTemplate.Spec.NodeName)
	}
	if sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationResume] != "" || sb.Spec.PodTemplate.ObjectMeta.Annotations[k7v1.AnnotationForkOf] != "" {
		t.Fatalf("cleared template still carries restore annotations: %v", sb.Spec.PodTemplate.ObjectMeta.Annotations)
	}
}
