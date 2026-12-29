// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/driver/exportwait"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/mover"
	"github.com/Katakate/k7/internal/nodeexec/bundle"
	"github.com/Katakate/k7/internal/podref"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"path/filepath"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"slices"
	"strings"
	"time"
)

const Finalizer = "k7.katakate.org/snapshot"

type Driver interface {
	CreateSnapshot(ctx context.Context, podUID string) (*driverapi.CreateSnapshotResponse, error)
	DeleteSnapshot(ctx context.Context, keyframeID string) error
	ExportBundle(ctx context.Context, keyframeID, stagingDir string) (string, int64, error)
	ImportBundle(ctx context.Context, stagingDir, digest string) (string, string, error)
	Mkdir(ctx context.Context, path string) error
	Copy(ctx context.Context, src, dst string) (int64, error)
}
type Reconciler struct {
	client.Client
	Driver      Driver
	NodeName    string
	ClusterName string
	// Storage is where the drivers store bundles, or empty.
	Storage    string
	StagingDir string
	RPCTimeout time.Duration
}
type exportPlan struct {
	Keyframe string `json:"keyframe"`
	Digest   string `json:"digest"`
	Bytes    int64  `json:"bytes"`
	Memory   int64  `json:"memory"`
	Disk     int64  `json:"disk"`
	CPUPool  string `json:"cpuPool"`
	Staging  string `json:"staging"`
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.ClusterName == "" || r.StagingDir == "" || !filepath.IsAbs(r.StagingDir) || r.RPCTimeout <= 0 || r.Driver == nil {
		return ctrl.Result{}, fmt.Errorf("snapshot reconciler requires cluster name, absolute staging dir, rpc timeout, and driver")
	}
	var snap k7v1.SandboxSnapshot
	if err := r.Get(ctx, req.NamespacedName, &snap); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !snap.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.delete(ctx, &snap)
	}
	if !controllerutil.ContainsFinalizer(&snap, Finalizer) {
		controllerutil.AddFinalizer(&snap, Finalizer)
		if err := r.Update(ctx, &snap); err != nil {
			return ctrl.Result{}, fmt.Errorf("add snapshot finalizer: %w", err)
		}
		return ctrl.Result{}, nil
	}
	if snap.Status.Phase == k7v1.SnapshotPhaseFailed {
		return ctrl.Result{}, nil
	}
	if snap.Status.Phase == k7v1.SnapshotPhaseReady && snap.Status.KeyframeID != "" {
		if err := r.copyTo(ctx, &snap); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.restore(ctx, &snap); err != nil {
			return ctrl.Result{}, err
		}
		return r.ttlAfter(ctx, req.NamespacedName)
	}
	if snap.Spec.Purpose == k7v1.SnapshotPurposeFork {
		return ctrl.Result{}, nil // The fork controller takes it.
	}
	if snap.Spec.Export {
		return ctrl.Result{}, r.export(ctx, &snap)
	}
	source, rt, _, pod, err := r.source(ctx, &snap)
	if err != nil || source == "" || snap.Spec.NodeName == "" {
		return ctrl.Result{}, err
	}
	node := agent.ExecNode(r.NodeName, snap.Spec.NodeName)
	if rt.Spec.NodeName != node {
		return ctrl.Result{}, fmt.Errorf("snapshot %s/%s is assigned to %s but runtime %s is assigned to %s", snap.Namespace, snap.Name, node, rt.Name, rt.Spec.NodeName)
	}
	caps, err := agent.PublishedCaps(ctx, r.Client, r.NodeName, rt)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !slices.Contains(caps, "snapshot") {
		return ctrl.Result{}, r.fail(ctx, &snap, "capability snapshot is not published")
	}
	ctx = agent.WithNode(ctx, node)
	callCtx, cancel := context.WithTimeout(ctx, 60*r.RPCTimeout) // It writes all of the memory.
	resp, err := r.Driver.CreateSnapshot(callCtx, string(pod.UID))
	cancel()
	if err != nil {
		// Shown once, so that a refusal for lack of space is not a silent
		// retry. Each write starts a new attempt at once.
		if snap.Status.Message == "" {
			err = errors.Join(err, r.note(ctx, &snap, "retrying: "+err.Error()))
		}
		return ctrl.Result{}, err
	}
	if err := r.ready(ctx, &snap, resp, nil); err != nil {
		return ctrl.Result{}, r.unrecorded(ctx, resp.GetKeyframeId(), err)
	}
	log.FromContext(ctx).Info("CreateSnapshot ok", "snapshot", snap.Name, "namespace", snap.Namespace, "keyframe", resp.GetKeyframeId(), "node", agent.ActingNode(r.NodeName, ctx))
	return r.ttlAfter(ctx, req.NamespacedName)
}

// unrecorded deletes a snapshot that no object names: the next attempt takes another.
func (r *Reconciler) unrecorded(ctx context.Context, id string, err error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.RPCTimeout)
	defer cancel()
	if delErr := r.Driver.DeleteSnapshot(ctx, id); delErr != nil {
		return fmt.Errorf("record snapshot %s: %w (delete also failed: %v)", id, err, delErr)
	}
	return err
}

// ready, like every write here, updates the copy the reconcile decided from.
// The API server refuses it if the object has changed since.
func (r *Reconciler) ready(ctx context.Context, snap *k7v1.SandboxSnapshot, resp *driverapi.CreateSnapshotResponse, exported *k7v1.ExportedStatus) error {
	now := metav1.Now()
	snap.Status.Phase = k7v1.SnapshotPhaseReady
	snap.Status.KeyframeID = resp.GetKeyframeId()
	snap.Status.ContentDigest = resp.GetContentDigest()
	snap.Status.MemoryBytes = resp.GetMemoryBytes()
	snap.Status.DiskBytes = resp.GetDiskBytes()
	snap.Status.CPUPool = resp.GetCpuPool()
	snap.Status.AvailableOn = []string{agent.ActingNode(r.NodeName, ctx)}
	snap.Status.ReadyAt = &now
	snap.Status.Message = ""
	snap.Status.Exported = exported
	if err := r.Status().Update(ctx, snap); err != nil {
		return fmt.Errorf("update snapshot status %s/%s: %w", snap.Namespace, snap.Name, err)
	}
	return nil
}
func (r *Reconciler) export(ctx context.Context, snap *k7v1.SandboxSnapshot) error {
	source, rt, class, pod, err := r.source(ctx, snap)
	if err != nil || source == "" {
		return err
	}
	transport, err := mover.Transport(class.Spec.Parameters)
	if err != nil {
		return r.fail(ctx, snap, err.Error())
	}
	var fileRoot string
	if transport == "file" {
		fileRoot, err = mover.FilePath(class.Spec.Parameters)
		if err != nil {
			return r.fail(ctx, snap, err.Error())
		}
	} else if r.Storage == "" {
		return r.fail(ctx, snap, "transport s3 needs objectStorage in the k7 chart; the bundle was not stored")
	}
	caps, err := agent.PublishedCaps(ctx, r.Client, r.NodeName, rt)
	if err != nil {
		return err
	}
	if !slices.Contains(caps, "snapshot") || !slices.Contains(caps, "snapshot-export") {
		return r.fail(ctx, snap, "capability snapshot-export is not published")
	}
	ctx = agent.WithNode(ctx, agent.ExecNode(r.NodeName, pod.Spec.NodeName))
	plan, err := r.bundle(ctx, snap, string(pod.UID), transport)
	if err != nil {
		return err
	}
	exported := &k7v1.ExportedStatus{Location: r.Storage + "/tenants/" + plan.Keyframe, At: metav1.Now()}
	if transport == "file" {
		dest := filepath.Join(fileRoot, snap.Namespace, snap.Name)
		if err := r.copyBundle(ctx, plan.Staging, dest); err != nil {
			return err
		}
		exported.Location = "file://" + filepath.Join(dest, "bundle.json")
	}
	resp := &driverapi.CreateSnapshotResponse{
		KeyframeId: plan.Keyframe, ContentDigest: plan.Digest, CpuPool: plan.CPUPool,
		MemoryBytes: plan.Memory, DiskBytes: plan.Disk,
	}
	if err := r.ready(ctx, snap, resp, exported); err != nil {
		return err
	}
	log.FromContext(ctx).Info("export ok", "snapshot", snap.Name, "namespace", snap.Namespace, "location", exported.Location)
	return nil
}
func (r *Reconciler) source(ctx context.Context, snap *k7v1.SandboxSnapshot) (string, *k7v1.SandboxRuntime, *k7v1.SnapshotClass, *corev1.Pod, error) {
	if snap.Spec.TTL != nil && snap.Spec.TTL.Duration <= 0 {
		return "", nil, nil, nil, r.fail(ctx, snap, "ttl must be positive")
	}
	name := snap.Spec.Source.SandboxRef.Name
	if name == "" {
		return "", nil, nil, nil, r.fail(ctx, snap, "source sandboxRef name is empty")
	}
	var rt k7v1.SandboxRuntime
	if err := r.Get(ctx, types.NamespacedName{Namespace: snap.Namespace, Name: name}, &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil, nil, nil, r.fail(ctx, snap, fmt.Sprintf("sandboxruntime %s was not found", name))
		}
		return "", nil, nil, nil, err
	}
	if !agent.SameNode(r.NodeName, rt.Spec.NodeName) {
		return "", nil, nil, nil, nil
	}
	var class k7v1.SnapshotClass
	if err := r.Get(ctx, types.NamespacedName{Name: snap.Spec.SnapshotClassName}, &class); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil, nil, nil, r.fail(ctx, snap, fmt.Sprintf("snapshot class %s was not found", snap.Spec.SnapshotClassName))
		}
		return "", nil, nil, nil, err
	}
	if class.Spec.Provisioner != rt.Status.Driver {
		return "", nil, nil, nil, r.fail(ctx, snap, fmt.Sprintf("snapshot class provisioner %s is not driver %s", class.Spec.Provisioner, rt.Status.Driver))
	}
	pod, err := podref.ForRuntime(ctx, r.Client, &rt)
	if apierrors.IsNotFound(err) {
		return "", nil, nil, nil, nil
	}
	if err != nil {
		return "", nil, nil, nil, err
	}
	node := agent.ExecNode(r.NodeName, rt.Spec.NodeName)
	if pod.Spec.NodeName != node {
		return "", nil, nil, nil, fmt.Errorf("pod %s/%s is on %s, sandboxruntime spec says %s", pod.Namespace, pod.Name, pod.Spec.NodeName, node)
	}
	if pod.UID == "" {
		return "", nil, nil, nil, fmt.Errorf("pod %s/%s has no uid", pod.Namespace, pod.Name)
	}
	return name, &rt, &class, pod, nil
}
func (r *Reconciler) bundle(ctx context.Context, snap *k7v1.SandboxSnapshot, podUID, transport string) (plan exportPlan, err error) {
	if raw := snap.Annotations[k7v1.AnnotationExportPlan]; raw != "" {
		var stored exportPlan
		if err := json.Unmarshal([]byte(raw), &stored); err != nil {
			return exportPlan{}, fmt.Errorf("export plan for %s/%s: %w", snap.Namespace, snap.Name, err)
		}
		if stored.Keyframe == "" || stored.Digest == "" || stored.Bytes <= 0 || stored.CPUPool == "" || stored.Staging == "" || stored.Memory <= 0 || stored.Disk <= 0 {
			return exportPlan{}, fmt.Errorf("export plan for %s/%s is incomplete", snap.Namespace, snap.Name)
		}
		return stored, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, 60*r.RPCTimeout) // It writes all of the memory.
	resp, err := r.Driver.CreateSnapshot(callCtx, podUID)
	cancel()
	if err != nil {
		return exportPlan{}, err
	}
	defer func() {
		if err != nil {
			err = r.unrecorded(ctx, resp.GetKeyframeId(), err)
		}
	}()
	if resp.GetKeyframeId() == "" || resp.GetContentDigest() == "" || resp.GetCpuPool() == "" || resp.GetMemoryBytes() <= 0 || resp.GetDiskBytes() <= 0 {
		return exportPlan{}, fmt.Errorf("CreateSnapshot response for %s/%s is incomplete", snap.Namespace, snap.Name)
	}
	staging := filepath.Join(r.StagingDir, "export", snap.Namespace, snap.Name)
	if transport == "s3" {
		staging = filepath.Join(bundle.ExportRoot, resp.GetKeyframeId())
	} else if err := r.makeDir(ctx, staging); err != nil {
		return exportPlan{}, err
	}
	digest, n, err := exportwait.Poll(ctx, r.RPCTimeout, exportwait.Limit(r.RPCTimeout, resp.GetMemoryBytes()+resp.GetDiskBytes()), func(callCtx context.Context) (string, int64, error) {
		return r.Driver.ExportBundle(callCtx, resp.GetKeyframeId(), staging)
	})
	if err != nil {
		return exportPlan{}, err
	}
	if digest != resp.GetContentDigest() || n <= 0 {
		return exportPlan{}, fmt.Errorf("ExportBundle digest for %s/%s does not match the snapshot", snap.Namespace, snap.Name)
	}
	plan = exportPlan{
		Keyframe: resp.GetKeyframeId(), Digest: digest, Bytes: n, CPUPool: resp.GetCpuPool(), Staging: staging,
		Memory: resp.GetMemoryBytes(), Disk: resp.GetDiskBytes(),
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return exportPlan{}, err
	}
	if err := r.saveAnnotation(ctx, snap, k7v1.AnnotationExportPlan, string(raw)); err != nil {
		return exportPlan{}, err
	}
	log.FromContext(ctx).Info("CreateSnapshot ok", "snapshot", snap.Name, "namespace", snap.Namespace, "keyframe", plan.Keyframe, "node", agent.ActingNode(r.NodeName, ctx))
	log.FromContext(ctx).Info("ExportBundle ok", "snapshot", snap.Name, "namespace", snap.Namespace, "bytes", plan.Bytes)
	return plan, nil
}

// copyTo imports a stored snapshot on the nodes that its copy-to annotation
// names, so that a fork or a move there starts without a download.
func (r *Reconciler) copyTo(ctx context.Context, snap *k7v1.SandboxSnapshot) error {
	for _, node := range strings.Split(snap.Annotations[k7v1.AnnotationCopyTo], ",") {
		if node == "" || slices.Contains(snap.Status.AvailableOn, node) {
			continue
		}
		dir := filepath.Join(bundle.ExportRoot, snap.Status.KeyframeID)
		_, _, err := exportwait.PollPair(agent.WithNode(ctx, node), r.RPCTimeout, exportwait.Limit(r.RPCTimeout, snap.Status.MemoryBytes+snap.Status.DiskBytes), func(callCtx context.Context) (string, string, error) {
			return r.Driver.ImportBundle(callCtx, dir, snap.Status.ContentDigest)
		})
		if err != nil {
			err = fmt.Errorf("copy to %s: %w", node, err)
			return errors.Join(err, r.note(ctx, snap, "retrying: "+err.Error()))
		}
		snap.Status.AvailableOn = append(snap.Status.AvailableOn, node)
		snap.Status.Message = ""
		if err := r.Status().Update(ctx, snap); err != nil {
			return fmt.Errorf("record the copy of %s/%s on %s: %w", snap.Namespace, snap.Name, node, err)
		}
	}
	return nil
}
func (r *Reconciler) restore(ctx context.Context, snap *k7v1.SandboxSnapshot) error {
	want := snap.Annotations[k7v1.AnnotationRestoreCluster]
	if want == "" {
		return nil
	}
	if snap.Annotations[k7v1.AnnotationRestored] == want {
		if strings.Contains(snap.Status.Message, "restored") {
			return nil
		}
		return r.note(ctx, snap, fmt.Sprintf("restored %s on %s", snap.Status.KeyframeID, want))
	}
	if status := snap.Annotations[k7v1.AnnotationRestoreStatus]; status != "" {
		return nil
	}
	if want != r.ClusterName {
		return r.refuseRestore(ctx, snap, fmt.Sprintf("cluster %q is not %q; a second cluster is required", want, r.ClusterName))
	}
	if snap.Status.CPUPool == "" {
		return r.refuseRestore(ctx, snap, "snapshot has no cpu pool; refused before download")
	}
	nodeName := agent.ExecNode(r.NodeName, snap.Spec.NodeName)
	ctx = agent.WithNode(ctx, nodeName)
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return fmt.Errorf("get node %s: %w", nodeName, err)
	}
	pool := node.Labels[agent.CPUPoolLabel]
	if pool == "" {
		return fmt.Errorf("node %s has no cpu pool", nodeName)
	}
	if pool != snap.Status.CPUPool {
		return r.refuseRestore(ctx, snap, fmt.Sprintf("cpu pool %s does not match snapshot pool %s; refused before download", pool, snap.Status.CPUPool))
	}
	if snap.Status.Exported == nil || !strings.HasPrefix(snap.Status.Exported.Location, "file://") {
		return r.refuseRestore(ctx, snap, "restore needs a file export on this cluster; the bundle was not downloaded")
	}
	dir := strings.TrimPrefix(snap.Status.Exported.Location, "file://")
	dir = filepath.Dir(dir)
	keyframe, cpuPool, err := exportwait.PollPair(ctx, r.RPCTimeout, exportwait.Limit(r.RPCTimeout, snap.Status.MemoryBytes+snap.Status.DiskBytes), func(callCtx context.Context) (string, string, error) {
		return r.Driver.ImportBundle(callCtx, dir, snap.Status.ContentDigest)
	})
	if err != nil {
		return err
	}
	if keyframe == "" || cpuPool != snap.Status.CPUPool {
		return fmt.Errorf("ImportBundle for %s/%s returned keyframe %q cpu pool %q", snap.Namespace, snap.Name, keyframe, cpuPool)
	}
	if err := r.saveAnnotation(ctx, snap, k7v1.AnnotationRestored, want); err != nil {
		return err
	}
	log.FromContext(ctx).Info("ImportBundle ok", "snapshot", snap.Name, "namespace", snap.Namespace, "cluster", want, "keyframe", keyframe)
	return r.note(ctx, snap, fmt.Sprintf("restored %s on %s", keyframe, want))
}
func (r *Reconciler) refuseRestore(ctx context.Context, snap *k7v1.SandboxSnapshot, message string) error {
	if err := r.note(ctx, snap, message); err != nil {
		return err
	}
	log.FromContext(ctx).Info("restore refused", "snapshot", snap.Name, "namespace", snap.Namespace, "message", message)
	return r.saveAnnotation(ctx, snap, k7v1.AnnotationRestoreStatus, message)
}
func (r *Reconciler) note(ctx context.Context, snap *k7v1.SandboxSnapshot, message string) error {
	if snap.Status.Message == message {
		return nil
	}
	snap.Status.Message = message
	if err := r.Status().Update(ctx, snap); err != nil {
		return fmt.Errorf("update snapshot status %s/%s: %w", snap.Namespace, snap.Name, err)
	}
	return nil
}
func (r *Reconciler) saveAnnotation(ctx context.Context, snap *k7v1.SandboxSnapshot, name, value string) error {
	if snap.Annotations[name] == value {
		return nil
	}
	metav1.SetMetaDataAnnotation(&snap.ObjectMeta, name, value)
	if err := r.Update(ctx, snap); err != nil {
		return fmt.Errorf("save %s on %s/%s: %w", name, snap.Namespace, snap.Name, err)
	}
	return nil
}
func (r *Reconciler) makeDir(ctx context.Context, path string) error {
	ctx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	defer cancel()
	return r.Driver.Mkdir(ctx, path)
}
func (r *Reconciler) copyBundle(ctx context.Context, src, dst string) error {
	ctx, cancel := context.WithTimeout(ctx, r.RPCTimeout)
	defer cancel()
	_, err := r.Driver.Copy(ctx, src, dst)
	return err
}
func (r *Reconciler) fail(ctx context.Context, snap *k7v1.SandboxSnapshot, message string) error {
	if snap.Status.Phase == k7v1.SnapshotPhaseFailed && snap.Status.Message == message {
		return nil
	}
	snap.Status.Phase = k7v1.SnapshotPhaseFailed
	snap.Status.Message = message
	if err := r.Status().Update(ctx, snap); err != nil {
		return fmt.Errorf("update snapshot status %s/%s: %w", snap.Namespace, snap.Name, err)
	}
	log.FromContext(ctx).Info("snapshot failed", "snapshot", snap.Name, "namespace", snap.Namespace, "message", message)
	return nil
}
func (r *Reconciler) delete(ctx context.Context, snap *k7v1.SandboxSnapshot) error {
	if raw := snap.Annotations[k7v1.AnnotationExportPlan]; raw != "" && snap.Status.KeyframeID == "" {
		var plan exportPlan                    // An export that did not finish.
		_ = json.Unmarshal([]byte(raw), &plan) // A plan that cannot be read must not keep the object.
		snap.Status.KeyframeID = plan.Keyframe
	}
	nodes := slices.Clone(snap.Status.AvailableOn)
	if r.NodeName != "" && len(nodes) > 0 && !slices.Contains(nodes, r.NodeName) {
		return nil
	}
	if r.NodeName != "" {
		nodes = []string{r.NodeName}
	} else if len(nodes) == 0 && snap.Status.KeyframeID != "" {
		var list corev1.NodeList
		if err := r.List(ctx, &list); err != nil {
			return fmt.Errorf("list nodes to delete snapshot %s/%s: %w", snap.Namespace, snap.Name, err)
		}
		for i := range list.Items {
			nodes = append(nodes, list.Items[i].Name)
		}
	}
	if snap.Status.KeyframeID != "" && (len(nodes) == 0 || slices.Contains(nodes, "")) {
		return fmt.Errorf("snapshot %s/%s has keyframe %s; no node is listed to prove it is gone", snap.Namespace, snap.Name, snap.Status.KeyframeID)
	}
	for _, node := range nodes {
		if snap.Status.KeyframeID == "" {
			break
		}
		callCtx, cancel := context.WithTimeout(agent.WithNode(ctx, node), r.RPCTimeout)
		err := r.Driver.DeleteSnapshot(callCtx, snap.Status.KeyframeID)
		cancel()
		if err != nil && status.Code(err) != codes.NotFound {
			// A node that left the cluster took its copy with it.
			if gone := r.Get(ctx, types.NamespacedName{Name: node}, &corev1.Node{}); !apierrors.IsNotFound(gone) {
				return err
			}
		}
		log.FromContext(ctx).Info("DeleteSnapshot ok", "snapshot", snap.Name, "namespace", snap.Namespace, "keyframe", snap.Status.KeyframeID, "node", node)
	}
	if controllerutil.ContainsFinalizer(snap, Finalizer) {
		controllerutil.RemoveFinalizer(snap, Finalizer)
		if err := r.Update(ctx, snap); err != nil {
			return fmt.Errorf("remove snapshot finalizer: %w", err)
		}
	}
	return nil
}

// classTTL is the class's ttl parameter, for a snapshot that names none. A
// snapshot that k7 took for a suspend or a fork goes with its sandboxes.
func (r *Reconciler) classTTL(ctx context.Context, snap *k7v1.SandboxSnapshot) (time.Duration, error) {
	var class k7v1.SnapshotClass
	if snap.Spec.Purpose != "" {
		return 0, nil
	}
	if err := r.Get(ctx, types.NamespacedName{Name: snap.Spec.SnapshotClassName}, &class); err != nil {
		return 0, client.IgnoreNotFound(err)
	}
	raw := class.Spec.Parameters["ttl"]
	if raw == "" {
		return 0, nil
	}
	ttl, err := time.ParseDuration(raw)
	if err != nil || ttl <= 0 {
		return 0, fmt.Errorf("snapshot class %s: ttl %q must be a positive duration", class.Name, raw)
	}
	return ttl, nil
}

func (r *Reconciler) ttl(ctx context.Context, snap *k7v1.SandboxSnapshot) (ctrl.Result, error) {
	var ttl time.Duration
	if snap.Spec.TTL != nil {
		ttl = snap.Spec.TTL.Duration
	} else {
		var err error
		if ttl, err = r.classTTL(ctx, snap); err != nil || ttl == 0 {
			return ctrl.Result{}, err
		}
	}
	if snap.Status.ReadyAt == nil {
		return ctrl.Result{}, fmt.Errorf("snapshot %s/%s is Ready without readyAt", snap.Namespace, snap.Name)
	}
	deadline := snap.Status.ReadyAt.Add(ttl)
	if !time.Now().Before(deadline) {
		if err := r.Delete(ctx, snap); err != nil {
			return ctrl.Result{}, fmt.Errorf("delete expired snapshot %s/%s: %w", snap.Namespace, snap.Name, err)
		}
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: time.Until(deadline)}, nil
}
func (r *Reconciler) ttlAfter(ctx context.Context, key types.NamespacedName) (ctrl.Result, error) {
	var snap k7v1.SandboxSnapshot
	if err := r.Get(ctx, key, &snap); err != nil {
		return ctrl.Result{}, err
	}
	return r.ttl(ctx, &snap)
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&k7v1.SandboxSnapshot{}).Watches(&k7v1.SandboxRuntime{}, handler.EnqueueRequestsFromMapFunc(r.requestsForRuntime)).Watches(&k7v1.SnapshotClass{}, handler.EnqueueRequestsFromMapFunc(r.requestsForClass)).Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.requestsForPod)).Complete(r)
}
func (r *Reconciler) requestsForRuntime(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.requests(ctx, func(spec k7v1.SandboxSnapshotSpec) bool { return spec.Source.SandboxRef.Name == obj.GetName() }, client.InNamespace(obj.GetNamespace()))
}
func (r *Reconciler) requestsForClass(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.requests(ctx, func(spec k7v1.SandboxSnapshotSpec) bool { return spec.SnapshotClassName == obj.GetName() })
}
func (r *Reconciler) requestsForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != "Sandbox" {
		return nil
	}
	return r.requests(ctx, func(spec k7v1.SandboxSnapshotSpec) bool { return spec.Source.SandboxRef.Name == owner.Name }, client.InNamespace(obj.GetNamespace()))
}
func (r *Reconciler) requests(ctx context.Context, match func(k7v1.SandboxSnapshotSpec) bool, opts ...client.ListOption) []reconcile.Request {
	var list k7v1.SandboxSnapshotList
	if err := r.List(ctx, &list, opts...); err != nil {
		log.FromContext(ctx).Error(err, "list snapshots")
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		if match(list.Items[i].Spec) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}
