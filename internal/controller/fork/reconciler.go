// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package fork

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/conditions"
	"github.com/Katakate/k7/internal/controller/snapshot"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/mover"
	"github.com/Katakate/k7/internal/podref"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"path/filepath"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"slices"
	"strings"
	"text/template"
	"time"
)

const planAnnotation = "k7.katakate.org/fork-plan"
const crossNodePlan = "k7.katakate.org/cross-node-plan"

type Driver interface {
	PrepareFork(ctx context.Context, req *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error)
	PostFork(ctx context.Context, podUID string, fixups *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error)
	mover.Driver
}
type Reconciler struct {
	client.Client
	Sandboxes  client.Reader
	Driver     Driver
	NodeName   string
	StagingDir string
	RPCTimeout time.Duration
}
type forkPlan struct {
	CutAt         time.Time   `json:"cutAt"`
	Names         []string    `json:"names"`
	Patches       []forkPatch `json:"patches"`
	Done          []string    `json:"done,omitempty"`
	Failed        []string    `json:"failed,omitempty"`
	FailedMessage string      `json:"failedMessage,omitempty"`
	Kind          string      `json:"kind"`
	Source        string      `json:"source"`
}
type forkPatch struct {
	Annotations map[string]string `json:"annotations"`
	NodeName    string            `json:"nodeName"`
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.RPCTimeout <= 0 || r.Driver == nil {
		return ctrl.Result{}, fmt.Errorf("fork reconciler requires rpc timeout and driver")
	}
	var fork k7v1.SandboxFork
	if err := r.Get(ctx, req.NamespacedName, &fork); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !fork.DeletionTimestamp.IsZero() || !agent.SameNode(r.NodeName, fork.Spec.NodeName) {
		return ctrl.Result{}, nil
	}
	if fork.Spec.Placement != k7v1.ForkPlacementSameNode {
		return r.crossNode(ctx, &fork)
	}
	names, err := forkNames(fork.Spec.NameTemplate, fork.Spec.Count)
	if err != nil {
		return ctrl.Result{}, r.fail(ctx, &fork, "InvalidName", err.Error())
	}
	src, skip, err := r.resolve(ctx, &fork, "")
	if err != nil {
		return ctrl.Result{}, err
	}
	if skip {
		return ctrl.Result{}, nil
	}
	if src.fail != "" {
		return ctrl.Result{}, r.fail(ctx, &fork, src.reason, src.fail)
	}
	if src.node == "" {
		return ctrl.Result{}, fmt.Errorf("fork %s/%s has no node", fork.Namespace, fork.Name)
	}
	ctx = agent.WithNode(ctx, src.node)
	plan, err := r.plan(ctx, &fork, names, src)
	if err != nil || plan == nil {
		return ctrl.Result{}, err
	}
	if err := r.ensureSandboxes(ctx, &fork, src.template, plan); err != nil {
		return ctrl.Result{}, err
	}
	if post := fork.Spec.PostFork; post != nil && *post != (k7v1.PostFork{}) {
		waiting, failed, err := r.postFork(ctx, &fork, plan)
		if err != nil || failed {
			return ctrl.Result{}, err
		}
		if waiting {
			return ctrl.Result{}, r.fail(ctx, &fork, k7v1.ReasonWaitingForPods, "child pods are not up yet")
		}
	}
	message := fmt.Sprintf("%d forks share cut %s", len(plan.Names), plan.CutAt.UTC().Format(time.RFC3339Nano))
	return ctrl.Result{}, r.succeed(ctx, &fork, message)
}

type resolved struct {
	template *sandboxv1.Sandbox
	podUID   string
	keyframe string
	kind     string
	name     string
	node     string
	reason   string
	fail     string
}

func (r *Reconciler) resolve(ctx context.Context, fork *k7v1.SandboxFork, capability string) (*resolved, bool, error) {
	live := fork.Spec.Source.SandboxRef
	snap := fork.Spec.Source.SnapshotRef
	switch {
	case live != nil && snap != nil:
		return &resolved{reason: "InvalidSource", fail: "source sets both sandboxRef and snapshotRef"}, false, nil
	case live == nil && snap == nil:
		return &resolved{reason: "InvalidSource", fail: "source is empty"}, false, nil
	case live != nil:
		if capability == "" {
			capability = "fork-live"
		}
		return r.resolveLive(ctx, fork.Namespace, live.Name, capability)
	default:
		if capability == "" {
			capability = "fork-snapshot"
		}
		return r.resolveSnapshot(ctx, fork, snap.Name, capability)
	}
}
func (r *Reconciler) resolveLive(ctx context.Context, namespace, name, capability string) (*resolved, bool, error) {
	if name == "" {
		return &resolved{reason: "InvalidSource", fail: "sandboxRef name is empty"}, false, nil
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, true, nil
		}
		return nil, false, err
	}
	if !agent.SameNode(r.NodeName, rt.Spec.NodeName) {
		return nil, true, nil
	}
	var sb sandboxv1.Sandbox
	if err := r.getSandbox(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &sb); err != nil {
		if apierrors.IsNotFound(err) {
			return &resolved{reason: k7v1.ReasonSnapshotNotReady, fail: fmt.Sprintf("sandbox %s was not found", name)}, false, nil
		}
		return nil, false, err
	}
	pod, err := podref.ForRuntime(ctx, r.Client, &rt)
	if apierrors.IsNotFound(err) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	out := &resolved{template: &sb, podUID: string(pod.UID), kind: "Sandbox", name: name, node: agent.ExecNode(r.NodeName, rt.Spec.NodeName)}
	if msg, reason, err := r.gate(ctx, &rt, capability); err != nil || msg != "" {
		out.fail, out.reason = msg, reason
		return out, false, err
	}
	return out, false, nil
}
func (r *Reconciler) resolveSnapshot(ctx context.Context, fork *k7v1.SandboxFork, name, capability string) (*resolved, bool, error) {
	namespace := fork.Namespace
	if name == "" {
		return &resolved{reason: "InvalidSource", fail: "snapshotRef name is empty"}, false, nil
	}
	var snap k7v1.SandboxSnapshot
	if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &snap); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, true, nil
		}
		return nil, false, err
	}
	node := cmp.Or(r.NodeName, fork.Spec.NodeName, snap.Spec.NodeName)
	if node == "" || !slices.Contains(snap.Status.AvailableOn, node) {
		return nil, true, nil
	}
	if snap.Status.Phase != k7v1.SnapshotPhaseReady || snap.Status.KeyframeID == "" {
		return &resolved{reason: k7v1.ReasonSnapshotNotReady, fail: fmt.Sprintf("snapshot %s is not Ready on %s", name, node)}, false, nil
	}
	source := snap.Spec.Source.SandboxRef.Name
	var sb sandboxv1.Sandbox
	if err := r.getSandbox(ctx, types.NamespacedName{Namespace: namespace, Name: source}, &sb); err != nil {
		if apierrors.IsNotFound(err) {
			return &resolved{reason: k7v1.ReasonSnapshotNotReady, fail: fmt.Sprintf("snapshot %s source sandbox %s was not found; the pod template is not stored on the snapshot", name, source)}, false, nil
		}
		return nil, false, err
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: source}, &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return &resolved{reason: k7v1.ReasonSnapshotNotReady, fail: fmt.Sprintf("sandboxruntime %s was not found", source)}, false, nil
		}
		return nil, false, err
	}
	out := &resolved{template: &sb, keyframe: snap.Status.KeyframeID, kind: "SandboxSnapshot", name: name, node: node}
	if msg, reason, err := r.gate(ctx, &rt, capability); err != nil || msg != "" {
		out.fail, out.reason = msg, reason
		return out, false, err
	}
	return out, false, nil
}
func (r *Reconciler) gate(ctx context.Context, rt *k7v1.SandboxRuntime, capability string) (string, string, error) {
	caps, err := agent.PublishedCaps(ctx, r.Client, r.NodeName, rt)
	if err != nil {
		return "", "", err
	}
	if !slices.Contains(caps, capability) {
		return "capability " + capability + " is not published", k7v1.ReasonCapabilityMissing, nil
	}
	return "", "", nil
}
func (r *Reconciler) plan(ctx context.Context, fork *k7v1.SandboxFork, names []string, src *resolved) (*forkPlan, error) {
	if raw := fork.Annotations[planAnnotation]; raw != "" {
		var stored forkPlan
		if err := json.Unmarshal([]byte(raw), &stored); err != nil {
			return nil, fmt.Errorf("fork plan for %s/%s: %w", fork.Namespace, fork.Name, err)
		}
		if !slices.Equal(stored.Names, names) || stored.Kind != src.kind || stored.Source != src.name || len(stored.Patches) != len(names) {
			return nil, fmt.Errorf("stored fork plan for %s/%s does not match this request", fork.Namespace, fork.Name)
		}
		return &stored, nil
	}
	class := ""
	if src.template.Spec.PodTemplate.Spec.RuntimeClassName != nil {
		class = *src.template.Spec.PodTemplate.Spec.RuntimeClassName
	}
	if class == "" {
		return nil, fmt.Errorf("sandbox %s/%s has no runtime class", src.template.Namespace, src.template.Name)
	}
	var profile k7v1.RuntimeProfile
	if err := r.Get(ctx, types.NamespacedName{Name: class}, &profile); err != nil {
		return nil, fmt.Errorf("get runtime profile %s: %w", class, err)
	}
	if missing := missingFixup(profile.Spec.RequirePostFork, fork.Spec.PostFork); missing != "" {
		if err := r.fail(ctx, fork, k7v1.ReasonPostForkRequired, "runtime profile requires postFork "+missing); err != nil {
			return nil, err
		}
		return nil, nil
	}
	req := &driverapi.PrepareForkRequest{Count: fork.Spec.Count, Placement: string(fork.Spec.Placement), PostFork: protoFixups(fork.Spec.PostFork)}
	if src.podUID != "" {
		req.Source = &driverapi.PrepareForkRequest_PodUid{PodUid: src.podUID}
	} else {
		req.Source = &driverapi.PrepareForkRequest_KeyframeId{KeyframeId: src.keyframe}
	}
	var cut *k7v1.SandboxSnapshot
	if src.podUID != "" {
		var err error
		if cut, err = r.cutSnapshot(ctx, fork, src, &profile); err != nil {
			return nil, err
		}
		if id := cut.Status.KeyframeID; id != "" { // An earlier attempt took it.
			req.Source = &driverapi.PrepareForkRequest_KeyframeId{KeyframeId: id}
		}
	}
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	resp, err := r.Driver.PrepareFork(callCtx, req)
	cancel()
	if err != nil {
		return nil, err
	}
	if cut != nil && len(resp.GetPatches()) > 0 {
		cut.Status.Phase = k7v1.SnapshotPhaseReady
		cut.Status.KeyframeID = resp.GetPatches()[0].GetAnnotations()[k7v1.AnnotationResume]
		cut.Status.AvailableOn = []string{src.node}
		cut.Status.ReadyAt = &metav1.Time{Time: resp.GetCutAt().AsTime()}
		if err := r.Status().Update(ctx, cut); err != nil {
			return nil, fmt.Errorf("record the snapshot of fork %s/%s: %w", fork.Namespace, fork.Name, err)
		}
	}
	if resp.GetCutAt() == nil || len(resp.GetPatches()) != len(names) {
		return nil, fmt.Errorf("PrepareFork returned %d patches for %d names", len(resp.GetPatches()), len(names))
	}
	plan := &forkPlan{CutAt: resp.GetCutAt().AsTime().UTC(), Names: names, Kind: src.kind, Source: src.name}
	for i, patch := range resp.GetPatches() {
		if patch.GetNodeName() != src.node {
			if err := r.fail(ctx, fork, k7v1.ReasonPlacementNotSameNode, fmt.Sprintf("driver placed fork %d on %s, not %s", i, patch.GetNodeName(), src.node)); err != nil {
				return nil, err
			}
			return nil, nil
		}
		if patch.GetName() == "" {
			return nil, fmt.Errorf("PrepareFork patch %d has no name", i)
		}
		if missing := missingIdentityAnnotation(fork.Spec.PostFork, patch.GetAnnotations()); missing != "" {
			if err := r.fail(ctx, fork, k7v1.ReasonPostForkNotApplied, "PrepareFork patch is missing "+missing); err != nil {
				return nil, err
			}
			return nil, nil
		}
		plan.Patches = append(plan.Patches, forkPatch{Annotations: patch.GetAnnotations(), NodeName: patch.GetNodeName()})
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	var fresh k7v1.SandboxFork
	if err := r.Get(ctx, client.ObjectKeyFromObject(fork), &fresh); err != nil {
		return nil, err
	}
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[planAnnotation] = string(raw)
	if err := r.Update(ctx, &fresh); err != nil {
		return nil, fmt.Errorf("store fork plan %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	*fork = fresh
	log.FromContext(ctx).Info("PrepareFork ok", "fork", fork.Name, "namespace", fork.Namespace, "count", len(names), "source", src.kind+"/"+src.name, "cutAt", plan.CutAt.Format(time.RFC3339Nano))
	if err := r.writeStatus(ctx, fork, plan); err != nil {
		return nil, err
	}
	return plan, nil
}
func (r *Reconciler) ensureSandboxes(ctx context.Context, fork *k7v1.SandboxFork, source *sandboxv1.Sandbox, plan *forkPlan) error {
	if len(plan.Patches) != len(plan.Names) {
		return fmt.Errorf("fork plan for %s/%s has %d patches and %d names", fork.Namespace, fork.Name, len(plan.Patches), len(plan.Names))
	}
	for i, name := range plan.Names {
		if err := r.ensureSandbox(ctx, fork.Namespace, name, source, plan, plan.Patches[i]); err != nil {
			return err
		}
	}
	if err := r.ownCut(ctx, fork, plan); err != nil {
		return err
	}
	return r.writeStatus(ctx, fork, plan)
}

func cutName(fork *k7v1.SandboxFork) string { return "fork-" + string(fork.UID) }

// cutSnapshot creates the SandboxSnapshot that stands for the snapshot a live
// fork is about to take. Without it, nothing would delete that snapshot.
func (r *Reconciler) cutSnapshot(ctx context.Context, fork *k7v1.SandboxFork, src *resolved, profile *k7v1.RuntimeProfile) (*k7v1.SandboxSnapshot, error) {
	cut := &k7v1.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: cutName(fork), Namespace: fork.Namespace, Finalizers: []string{snapshot.Finalizer}},
		Spec: k7v1.SandboxSnapshotSpec{
			Source:            k7v1.SandboxSnapshotSource{SandboxRef: corev1.LocalObjectReference{Name: src.name}},
			Purpose:           k7v1.SnapshotPurposeFork,
			SnapshotClassName: cmp.Or(profile.Spec.DefaultSnapshotClass, "none"),
			NodeName:          src.node,
		},
	}
	if err := controllerutil.SetOwnerReference(fork, cut, r.Scheme()); err != nil {
		return nil, fmt.Errorf("own the snapshot of fork %s/%s: %w", fork.Namespace, fork.Name, err)
	}
	err := r.Create(ctx, cut)
	if apierrors.IsAlreadyExists(err) {
		err = r.Get(ctx, client.ObjectKeyFromObject(cut), cut)
	}
	return cut, err
}

// ownCut makes every fork an owner, so that Kubernetes deletes the snapshot
// when the SandboxFork and all of its sandboxes are gone.
func (r *Reconciler) ownCut(ctx context.Context, fork *k7v1.SandboxFork, plan *forkPlan) error {
	var cut k7v1.SandboxSnapshot
	if err := r.Get(ctx, types.NamespacedName{Namespace: fork.Namespace, Name: cutName(fork)}, &cut); err != nil {
		return client.IgnoreNotFound(err)
	}
	if len(cut.OwnerReferences) > len(plan.Names) {
		return nil
	}
	for _, name := range plan.Names {
		var child sandboxv1.Sandbox
		if err := r.getSandbox(ctx, types.NamespacedName{Namespace: fork.Namespace, Name: name}, &child); err != nil {
			return err
		}
		if err := controllerutil.SetOwnerReference(&child, &cut, r.Scheme()); err != nil {
			return err
		}
	}
	return r.Update(ctx, &cut)
}
func (r *Reconciler) ensureSandbox(ctx context.Context, namespace, name string, source *sandboxv1.Sandbox, plan *forkPlan, patch forkPatch) error {
	var existing sandboxv1.Sandbox
	err := r.getSandbox(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &existing)
	if err == nil {
		if existing.Annotations[k7v1.AnnotationForkedFromKind] != plan.Kind || existing.Annotations[k7v1.AnnotationForkedFromName] != plan.Source {
			return fmt.Errorf("sandbox %s/%s exists and is not fork %s/%s", namespace, name, plan.Kind, plan.Source)
		}
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	child := &sandboxv1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Annotations: map[string]string{
				k7v1.AnnotationForkedFromKind: plan.Kind,
				k7v1.AnnotationForkedFromName: plan.Source,
			},
		},
		Spec: *source.Spec.DeepCopy(),
	}
	child.Spec.PodTemplate.Spec.NodeName = patch.NodeName
	anns := child.Spec.PodTemplate.ObjectMeta.Annotations
	if anns == nil {
		anns = map[string]string{}
	}
	for key, value := range patch.Annotations {
		anns[key] = value
	}
	child.Spec.PodTemplate.ObjectMeta.Annotations = anns
	if err := r.Create(ctx, child); err != nil {
		return fmt.Errorf("create sandbox %s/%s: %w", namespace, name, err)
	}
	return nil
}
func (r *Reconciler) postFork(ctx context.Context, fork *k7v1.SandboxFork, plan *forkPlan) (bool, bool, error) {
	waiting := false
	changed := false
	fixups := &driverapi.PostForkFixups{Hook: true}
	for _, name := range plan.Names {
		pod, err := podBySandboxName(ctx, r.Client, fork.Namespace, name)
		if apierrors.IsNotFound(err) {
			waiting = true
			continue
		}
		if err != nil {
			return false, false, err
		}
		uid := string(pod.UID)
		if uid == "" {
			return false, false, fmt.Errorf("pod %s/%s has no uid", pod.Namespace, pod.Name)
		}
		if slices.Contains(plan.Failed, uid) {
			return false, true, r.fail(ctx, fork, k7v1.ReasonPostForkNotApplied, plan.FailedMessage)
		}
		if slices.Contains(plan.Done, uid) {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
		applied, err := r.Driver.PostFork(callCtx, uid, fixups)
		cancel()
		refused := status.Code(err) == codes.FailedPrecondition
		if err != nil && !refused {
			return false, false, err
		}
		if refused || applied == nil || !applied.GetHook() {
			plan.FailedMessage = fmt.Sprintf("driver did not apply postFork for pod %s", uid)
			if refused {
				plan.FailedMessage += ": " + status.Convert(err).Message()
			}
			plan.Failed = append(plan.Failed, uid)
			if err := r.storePlan(ctx, fork, plan); err != nil {
				return false, false, err
			}
			return false, true, r.fail(ctx, fork, k7v1.ReasonPostForkNotApplied, plan.FailedMessage)
		}
		log.FromContext(ctx).Info("PostFork ok", "fork", fork.Name, "namespace", fork.Namespace, "sandbox", name, "podUID", uid)
		plan.Done = append(plan.Done, uid)
		changed = true
	}
	if changed {
		if err := r.storePlan(ctx, fork, plan); err != nil {
			return false, false, err
		}
	}
	return waiting, false, nil
}
func (r *Reconciler) storePlan(ctx context.Context, fork *k7v1.SandboxFork, plan *forkPlan) error {
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	var fresh k7v1.SandboxFork
	if err := r.Get(ctx, client.ObjectKeyFromObject(fork), &fresh); err != nil {
		return err
	}
	if fresh.Annotations[planAnnotation] == string(raw) {
		return nil
	}
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[planAnnotation] = string(raw)
	if err := r.Update(ctx, &fresh); err != nil {
		return fmt.Errorf("update fork plan %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	*fork = fresh
	return nil
}
func (r *Reconciler) writeStatus(ctx context.Context, fork *k7v1.SandboxFork, plan *forkPlan) error {
	var fresh k7v1.SandboxFork
	if err := r.Get(ctx, client.ObjectKeyFromObject(fork), &fresh); err != nil {
		return err
	}
	cut := metav1.NewTime(plan.CutAt)
	if fresh.Status.CutAt != nil && fresh.Status.CutAt.Equal(&cut) && slices.Equal(fresh.Status.Sandboxes, plan.Names) {
		return nil
	}
	fresh.Status.Sandboxes = append([]string(nil), plan.Names...)
	fresh.Status.CutAt = &cut
	if err := r.Status().Update(ctx, &fresh); err != nil {
		return fmt.Errorf("update fork status %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	return nil
}
func (r *Reconciler) crossNode(ctx context.Context, fork *k7v1.SandboxFork) (ctrl.Result, error) {
	switch fork.Spec.Placement {
	case k7v1.ForkPlacementAnyWarmNode, k7v1.ForkPlacementSpread:
	default:
		return ctrl.Result{}, r.fail(ctx, fork, "InvalidPlacement", fmt.Sprintf("placement %s is not SameNode, AnyWarmNode, or Spread", fork.Spec.Placement))
	}
	if r.StagingDir == "" || !filepath.IsAbs(r.StagingDir) {
		return ctrl.Result{}, fmt.Errorf("fork reconciler requires an absolute staging dir")
	}
	if _, err := forkNames(fork.Spec.NameTemplate, fork.Spec.Count); err != nil {
		return ctrl.Result{}, r.fail(ctx, fork, "InvalidName", err.Error())
	}
	src, skip, err := r.resolve(ctx, fork, "fork-cross-node")
	if err != nil {
		return ctrl.Result{}, err
	}
	if skip {
		return ctrl.Result{}, nil
	}
	if src.fail != "" {
		return ctrl.Result{}, r.fail(ctx, fork, src.reason, src.fail)
	}
	if src.podUID == "" {
		return ctrl.Result{}, r.fail(ctx, fork, k7v1.ReasonSecondNodeRequired, fmt.Sprintf("snapshot %s is not on another node; a second node is required", src.name))
	}
	if src.node == "" {
		return ctrl.Result{}, fmt.Errorf("fork %s/%s has no node", fork.Namespace, fork.Name)
	}
	ctx = agent.WithNode(ctx, src.node)
	bundle, err := r.crossBundle(ctx, fork, src.podUID)
	if err != nil {
		return ctrl.Result{}, err
	}
	class := ""
	if src.template.Spec.PodTemplate.Spec.RuntimeClassName != nil {
		class = *src.template.Spec.PodTemplate.Spec.RuntimeClassName
	}
	if class == "" {
		return ctrl.Result{}, fmt.Errorf("sandbox %s/%s has no runtime class", src.template.Namespace, src.template.Name)
	}
	pool, err := r.pool(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	others, err := mover.OtherNodes(ctx, r.Client, agent.ActingNode(r.NodeName, ctx), pool, class, "fork-cross-node", nil)
	if err != nil {
		return ctrl.Result{}, err
	}
	message := fmt.Sprintf("delta %d bytes; a second node is required", bundle.DeltaBytes)
	if len(others) > 0 {
		message = fmt.Sprintf("delta %d bytes; peer mover cannot reach %s; a second node is required", bundle.DeltaBytes, others[0])
	}
	log.FromContext(ctx).Info("Cross-node fork refused", "fork", fork.Name, "namespace", fork.Namespace, "deltaBytes", bundle.DeltaBytes)
	return ctrl.Result{}, r.fail(ctx, fork, k7v1.ReasonSecondNodeRequired, message)
}
func (r *Reconciler) crossBundle(ctx context.Context, fork *k7v1.SandboxFork, podUID string) (mover.Bundle, error) {
	if raw := fork.Annotations[crossNodePlan]; raw != "" {
		var stored mover.Bundle
		if err := json.Unmarshal([]byte(raw), &stored); err != nil {
			return mover.Bundle{}, fmt.Errorf("cross-node plan for %s/%s: %w", fork.Namespace, fork.Name, err)
		}
		if err := stored.Valid(); err != nil {
			return mover.Bundle{}, fmt.Errorf("cross-node plan for %s/%s: %w", fork.Namespace, fork.Name, err)
		}
		return stored, nil
	}
	root := filepath.Join(r.StagingDir, "fork-cross-node", fork.Namespace, fork.Name)
	callCtx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	bundle, err := mover.Stage(callCtx, r.Driver, podUID, root, agent.ActingNode(r.NodeName, ctx))
	cancel()
	if err != nil {
		return mover.Bundle{}, err
	}
	raw, err := json.Marshal(bundle)
	if err != nil {
		return mover.Bundle{}, err
	}
	var fresh k7v1.SandboxFork
	if err := r.Get(ctx, client.ObjectKeyFromObject(fork), &fresh); err != nil {
		return mover.Bundle{}, err
	}
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[crossNodePlan] = string(raw)
	if err := r.Update(ctx, &fresh); err != nil {
		return mover.Bundle{}, fmt.Errorf("save cross-node plan %s/%s: %w", fork.Namespace, fork.Name, err)
	}
	log.FromContext(ctx).Info("ReplicaAdd ok", "purpose", "fork-cross-node", "fork", fork.Name, "namespace", fork.Namespace, "keyframe", bundle.KeyframeID)
	log.FromContext(ctx).Info("ReplicaDelta ok", "purpose", "fork-cross-node", "fork", fork.Name, "namespace", fork.Namespace, "deltaBytes", bundle.DeltaBytes)
	log.FromContext(ctx).Info("Peer mover ok", "purpose", "fork-cross-node", "fork", fork.Name, "namespace", fork.Namespace, "bytes", bundle.CopiedBytes)
	return bundle, nil
}
func (r *Reconciler) pool(ctx context.Context) (string, error) {
	name := agent.ActingNode(r.NodeName, ctx)
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
		return "", fmt.Errorf("get node %s: %w", name, err)
	}
	pool := node.Labels[agent.CPUPoolLabel]
	if pool == "" {
		return "", fmt.Errorf("node %s has no cpu pool", name)
	}
	return pool, nil
}
func (r *Reconciler) fail(ctx context.Context, fork *k7v1.SandboxFork, reason, message string) error {
	return r.writeCondition(ctx, fork, metav1.Condition{
		Type: k7v1.ConditionForked, Status: metav1.ConditionFalse, Reason: reason, Message: message, ObservedGeneration: fork.Generation,
	})
}
func (r *Reconciler) succeed(ctx context.Context, fork *k7v1.SandboxFork, message string) error {
	return r.writeCondition(ctx, fork, metav1.Condition{
		Type: k7v1.ConditionForked, Status: metav1.ConditionTrue, Reason: k7v1.ReasonForked, Message: message, ObservedGeneration: fork.Generation,
	})
}
func (r *Reconciler) writeCondition(ctx context.Context, fork *k7v1.SandboxFork, cond metav1.Condition) error {
	var fresh k7v1.SandboxFork
	if err := r.Get(ctx, client.ObjectKeyFromObject(fork), &fresh); err != nil {
		return err
	}
	updated := conditions.Set(fresh.Status.Conditions, cond)
	if slices.EqualFunc(fresh.Status.Conditions, updated, conditionEqual) {
		return nil
	}
	fresh.Status.Conditions = updated
	if err := r.Status().Update(ctx, &fresh); err != nil {
		return fmt.Errorf("update fork status %s/%s: %w", fresh.Namespace, fresh.Name, err)
	}
	return nil
}
func conditionEqual(a, b metav1.Condition) bool {
	return a.Type == b.Type && a.Status == b.Status && a.Reason == b.Reason && a.Message == b.Message && a.ObservedGeneration == b.ObservedGeneration && a.LastTransitionTime.Equal(&b.LastTransitionTime)
}
func forkNames(text string, count int32) ([]string, error) {
	if count < 1 {
		return nil, fmt.Errorf("count must be at least 1")
	}
	tmpl, err := template.New("fork").Option("missingkey=error").Parse(text)
	if err != nil {
		return nil, fmt.Errorf("nameTemplate: %w", err)
	}
	names := make([]string, 0, count)
	seen := map[string]struct{}{}
	for i := int32(0); i < count; i++ {
		var b strings.Builder
		if err := tmpl.Execute(&b, map[string]int{"Index": int(i)}); err != nil {
			return nil, fmt.Errorf("nameTemplate index %d: %w", i, err)
		}
		name := b.String()
		if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
			return nil, fmt.Errorf("fork name %q is not a DNS-1123 subdomain: %s", name, strings.Join(errs, "; "))
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("nameTemplate produced %q more than once", name)
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	return names, nil
}
func (r *Reconciler) getSandbox(ctx context.Context, key types.NamespacedName, sb *sandboxv1.Sandbox) error {
	if r.Sandboxes != nil {
		return r.Sandboxes.Get(ctx, key, sb)
	}
	return r.Get(ctx, key, sb)
}
func missingIdentityAnnotation(post *k7v1.PostFork, anns map[string]string) string {
	if post == nil {
		return ""
	}
	checks := []struct {
		key  string
		need bool
	}{
		{"k7.katakate.org/reseed-rng", post.ReseedRNG},
		{"k7.katakate.org/regenerate-machine-id", post.RegenerateMachineID},
		{"k7.katakate.org/regenerate-ssh-host-keys", post.RegenerateSSHHostKeys},
	}
	for _, check := range checks {
		if check.need && anns[check.key] != "true" {
			return check.key
		}
	}
	return ""
}
func podBySandboxName(ctx context.Context, c client.Reader, namespace, name string) (*corev1.Pod, error) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := metav1.GetControllerOf(pod)
		if owner != nil && owner.Kind == "Sandbox" && owner.Name == name {
			return pod, nil
		}
	}
	return nil, apierrors.NewNotFound(corev1.Resource("pods"), name)
}
func missingFixup(required []k7v1.PostForkFixup, post *k7v1.PostFork) string {
	for _, item := range required {
		ok := false
		if post != nil {
			switch item {
			case "reseedRNG":
				ok = post.ReseedRNG
			case "regenerateMachineID":
				ok = post.RegenerateMachineID
			case "regenerateSSHHostKeys":
				ok = post.RegenerateSSHHostKeys
			case "hook":
				ok = post.Hook
			}
		}
		if !ok {
			return string(item)
		}
	}
	return ""
}
func protoFixups(post *k7v1.PostFork) *driverapi.PostForkFixups {
	if post == nil {
		return nil
	}
	return &driverapi.PostForkFixups{
		ReseedRng:             post.ReseedRNG,
		RegenerateMachineId:   post.RegenerateMachineID,
		RegenerateSshHostKeys: post.RegenerateSSHHostKeys,
		Hook:                  post.Hook,
	}
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&k7v1.SandboxFork{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.requestsForPod)).
		Watches(&k7v1.SandboxSnapshot{}, handler.EnqueueRequestsFromMapFunc(r.requestsForSnapshot)).
		Complete(r)
}
func (r *Reconciler) requestsForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != "Sandbox" {
		return nil
	}
	return r.forksNaming(ctx, obj.GetNamespace(), owner.Name)
}
func (r *Reconciler) requestsForSnapshot(ctx context.Context, obj client.Object) []reconcile.Request {
	var list k7v1.SandboxForkList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "list forks for snapshot", "snapshot", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		ref := list.Items[i].Spec.Source.SnapshotRef
		if ref != nil && ref.Name == obj.GetName() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}
func (r *Reconciler) forksNaming(ctx context.Context, namespace, sandbox string) []reconcile.Request {
	var list k7v1.SandboxForkList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		log.FromContext(ctx).Error(err, "list forks", "sandbox", sandbox)
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		item := &list.Items[i]
		ref := item.Spec.Source.SandboxRef
		if ref != nil && ref.Name == sandbox || slices.Contains(item.Status.Sandboxes, sandbox) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(item)})
		}
	}
	return out
}
