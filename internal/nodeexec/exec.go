// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package nodeexec

import (
	"context"
	"encoding/json"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/mover"
	"github.com/Katakate/k7/internal/nodeexec/bundle"
	"github.com/Katakate/k7/internal/nodeexec/sched"
	"github.com/Katakate/k7/internal/nodeexec/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"os"
	"path/filepath"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"slices"
	"strings"
	"time"
)

// Staging directories are owned by the node-agent (uid 65532). The k7d
// driver is uid 0 with capabilities dropped and group 65532, so the
// directories are group-writable. Mode 0755 leaves that driver unable
// to create the export copy.
const stagingDirMode = 0o770

type Remote struct {
	client.Client
	Root    string
	Changed *sched.Bell
}

func (r *Remote) Pause(ctx context.Context, id string) error  { return r.call(ctx, "pause", id, nil) }
func (r *Remote) Resume(ctx context.Context, id string) error { return r.call(ctx, "resume", id, nil) }
func (r *Remote) Rollback(ctx context.Context, id, key string) error {
	return r.call(ctx, "rollback", [2]string{id, key}, nil)
}
func (r *Remote) DeleteSnapshot(ctx context.Context, id string) error {
	return r.call(ctx, "deleteSnapshot", id, nil)
}
func (r *Remote) Mkdir(ctx context.Context, path string) error {
	rel, err := r.rel(path)
	if err != nil {
		return err
	}
	return r.call(ctx, "mkdir", rel, nil)
}
func (r *Remote) CreateSnapshot(ctx context.Context, id string) (*driverapi.CreateSnapshotResponse, error) {
	var b struct {
		Keyframe, Digest, Pool string
		Memory, Disk           int64
	}
	if err := r.call(ctx, "createSnapshot", id, &b); err != nil {
		return nil, err
	}
	if b.Keyframe == "" || b.Digest == "" || b.Pool == "" {
		return nil, fmt.Errorf("CreateSnapshot response is missing keyframe, digest, or cpu pool")
	}
	return &driverapi.CreateSnapshotResponse{KeyframeId: b.Keyframe, ContentDigest: b.Digest, CpuPool: b.Pool, MemoryBytes: b.Memory, DiskBytes: b.Disk}, nil
}
func (r *Remote) PrepareFork(ctx context.Context, req *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error) {
	resp := &driverapi.PrepareForkResponse{}
	if err := r.proto(ctx, "prepareFork", req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}
func (r *Remote) PostFork(ctx context.Context, id string, fixups *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error) {
	raw, err := protojson.Marshal(fixups)
	if err != nil {
		return nil, err
	}
	var body json.RawMessage
	if err := r.call(ctx, "postFork", map[string]any{"podUID": id, "fixups": json.RawMessage(raw)}, &body); err != nil {
		return nil, err
	}
	applied := &driverapi.PostForkFixups{}
	if err := protojson.Unmarshal(body, applied); err != nil {
		return nil, err
	}
	return applied, nil
}
func (r *Remote) proto(ctx context.Context, op string, args any, out proto.Message) error {
	raw, ok := args.(json.RawMessage)
	if !ok {
		var err error
		if raw, err = protojson.Marshal(args.(proto.Message)); err != nil {
			return err
		}
	}
	var body json.RawMessage
	if err := r.call(ctx, op, raw, &body); err != nil {
		return err
	}
	return protojson.Unmarshal(body, out)
}
func (r *Remote) ReplicaAdd(ctx context.Context, id, dir, node string) (string, string, error) {
	args, err := r.relPaths(map[string]string{"podUID": id, "stagingDir": dir, "targetNode": node}, "stagingDir")
	if err != nil {
		return "", "", err
	}
	b, err := r.pair(ctx, "replicaAdd", args)
	if err != nil || b.A == "" || b.B == "" {
		if err != nil {
			return "", "", err
		}
		return "", "", fmt.Errorf("ReplicaAdd response is missing a keyframe or digest")
	}
	return b.A, b.B, nil
}
func (r *Remote) ReplicaDelta(ctx context.Context, id, key, dir string) (int64, string, error) {
	var b struct {
		B string
		N int64
	}
	args, err := r.relPaths(map[string]string{"podUID": id, "keyframeID": key, "stagingDir": dir}, "stagingDir")
	if err != nil {
		return 0, "", err
	}
	err = r.call(ctx, "replicaDelta", args, &b)
	if err != nil || b.N <= 0 || b.B == "" {
		if err != nil {
			return 0, "", err
		}
		return 0, "", fmt.Errorf("ReplicaDelta response is missing bytes or a digest")
	}
	return b.N, b.B, nil
}
func (r *Remote) ExportBundle(ctx context.Context, key, dir string) (string, int64, error) {
	var b struct {
		Digest string
		N      int64
	}
	args := map[string]string{"keyframeID": key, "stagingDir": dir}
	var err error
	if !bundle.ExportHold(dir) {
		args, err = r.relPaths(args, "stagingDir")
		if err != nil {
			return "", 0, err
		}
	}
	err = r.call(ctx, "exportBundle", args, &b)
	if err != nil || b.Digest == "" || b.N <= 0 {
		if err != nil {
			return "", 0, err
		}
		return "", 0, fmt.Errorf("ExportBundle response is missing a digest or bytes")
	}
	return b.Digest, b.N, nil
}
func (r *Remote) ImportBundle(ctx context.Context, dir, digest string) (string, string, error) {
	args := map[string]string{"stagingDir": dir, "digest": digest}
	var err error
	if !bundle.ExportHold(dir) {
		args, err = r.relPaths(args, "stagingDir")
		if err != nil {
			return "", "", err
		}
	}
	b, err := r.pair(ctx, "importBundle", args)
	if err != nil || b.A == "" || b.B == "" {
		if err != nil {
			return "", "", err
		}
		return "", "", fmt.Errorf("ImportBundle response is missing a keyframe or cpu pool")
	}
	return b.A, b.B, nil
}
func (r *Remote) ReplicateFork(ctx context.Context, key, sandboxID, podUID, ns, netns string) error {
	return r.call(ctx, "replicateFork", map[string]string{"keyframeID": key, "sandboxID": sandboxID, "podUID": podUID, "podNamespace": ns, "podNetns": netns}, nil)
}
func (r *Remote) PodIdentity(ctx context.Context, podUID string) (string, string, error) {
	var b struct{ SandboxID, PodNetns string }
	if err := r.call(ctx, "podIdentity", podUID, &b); err != nil {
		return "", "", err
	}
	if b.SandboxID == "" || b.PodNetns == "" {
		return "", "", fmt.Errorf("PodIdentity response is missing a sandbox id or netns")
	}
	return b.SandboxID, b.PodNetns, nil
}
func (r *Remote) pair(ctx context.Context, op string, args any) (struct{ A, B string }, error) {
	var b struct{ A, B string }
	err := r.call(ctx, op, args, &b)
	return b, err
}
func (r *Remote) Stage(ctx context.Context, id, root, node string) (mover.Bundle, error) {
	var bundle mover.Bundle
	args, err := r.relPaths(map[string]string{"podUID": id, "root": root, "node": node}, "root")
	if err != nil {
		return bundle, err
	}
	err = r.call(ctx, "stage", args, &bundle)
	return bundle, err
}
func (r *Remote) Copy(ctx context.Context, src, dst string) (int64, error) {
	a, err := r.rel(src)
	if err != nil {
		return 0, err
	}
	b, err := r.rel(dst)
	if err != nil {
		return 0, err
	}
	var n int64
	err = r.call(ctx, "copy", [2]string{a, b}, &n)
	return n, err
}
func (r *Remote) rel(path string) (string, error) { return bundle.Under(r.Root, path) }
func (r *Remote) relPaths(in map[string]string, keys ...string) (map[string]string, error) {
	return bundle.UnderKeys(r.Root, in, keys...)
}
func (r *Remote) call(ctx context.Context, op string, args, out any) error {
	return sched.Call(ctx, r.Client, r.Changed, op, args, out)
}

type Driver interface {
	Pause(context.Context, string, []byte) error
	Resume(context.Context, string) error
	Rollback(context.Context, string, string) error
	CreateSnapshot(context.Context, string) (*driverapi.CreateSnapshotResponse, error)
	DeleteSnapshot(context.Context, string) error
	PrepareFork(context.Context, *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error)
	PostFork(context.Context, string, *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error)
	mover.Driver
	ExportBundle(context.Context, string, string) (string, int64, error)
	ImportBundle(context.Context, string, string) (string, string, error)
	ReplicateFork(context.Context, string, string, string, string, string) error
	PodIdentity(context.Context, string) (string, string, error)
}
type Executor struct {
	client.Client
	API     client.Reader // reads past the cache, which holds only the agent's namespace
	Driver  Driver
	Node    string
	Root    string
	Timeout time.Duration
	gate    sched.Gate
}

func (e *Executor) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if e.Node == "" || e.Root == "" || e.Timeout <= 0 || e.Driver == nil {
		return ctrl.Result{}, fmt.Errorf("node executor requires node, data root, timeout, and driver")
	}
	var task k7v1.NodeTask
	if err := e.Get(ctx, req.NamespacedName, &task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if task.Spec.NodeName != e.Node || task.Spec.Op == "" || task.Status.Complete {
		return ctrl.Result{}, nil
	}
	if task.Status.Started != nil {
		return ctrl.Result{}, sched.Finish(e.Client, &task, nil, status.Error(codes.Aborted, "Aborted"))
	}
	if !task.Spec.Deadline.IsZero() && time.Now().After(task.Spec.Deadline.Time) {
		return ctrl.Result{}, sched.Finish(e.Client, &task, nil, status.Error(codes.DeadlineExceeded, "expired"))
	}
	body, err := wire.Unwrap(task.Spec.Args.Raw)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("task %s args are not an object", task.Name)
	}
	now := metav1.Now()
	task.Status.Started = &now
	if err = e.Status().Update(ctx, &task); err != nil {
		return ctrl.Result{}, err
	}
	unlock := e.gate.Lock(sched.SandboxID(task.Spec.Op, body))
	timeout := e.Timeout
	if slices.Contains([]string{"createSnapshot", "exportBundle", "importBundle"}, task.Spec.Op) && !task.Spec.Deadline.IsZero() {
		timeout = time.Until(task.Spec.Deadline.Time)
	}
	if timeout <= 0 {
		unlock()
		return ctrl.Result{}, sched.Finish(e.Client, &task, nil, status.Error(codes.DeadlineExceeded, "expired"))
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	out, runErr := e.run(callCtx, task.Spec.Op, body)
	cancel()
	unlock()
	return ctrl.Result{}, sched.Finish(e.Client, &task, out, runErr)
}
func (e *Executor) run(ctx context.Context, op string, args json.RawMessage) (json.RawMessage, error) {
	switch op {
	case "pause", "resume", "deleteSnapshot", "mkdir", "podIdentity":
		var s string
		if err := json.Unmarshal(args, &s); err != nil {
			return nil, err
		}
		return e.simple(ctx, op, s)
	case "rollback", "copy":
		var pair [2]string
		if err := json.Unmarshal(args, &pair); err != nil || pair[0] == "" || pair[1] == "" {
			return nil, fmt.Errorf("%s args", op)
		}
		if op == "copy" {
			src, err := bundle.Confine(e.Root, pair[0])
			if err != nil {
				return nil, err
			}
			dst, err := bundle.Confine(e.Root, pair[1])
			if err != nil {
				return nil, err
			}
			n, err := mover.Copy(src, dst, e.Node, e.Node)
			if err != nil {
				return nil, err
			}
			return json.Marshal(n)
		}
		return nil, e.Driver.Rollback(ctx, pair[0], pair[1])
	case "createSnapshot":
		var s string
		if err := json.Unmarshal(args, &s); err != nil {
			return nil, err
		}
		resp, err := e.Driver.CreateSnapshot(ctx, s)
		if err != nil {
			return nil, err
		}
		return json.Marshal(map[string]any{"Keyframe": resp.GetKeyframeId(), "Digest": resp.GetContentDigest(), "Pool": resp.GetCpuPool(), "Memory": resp.GetMemoryBytes(), "Disk": resp.GetDiskBytes()})
	case "prepareFork":
		var req driverapi.PrepareForkRequest
		if err := protojson.Unmarshal(args, &req); err != nil {
			return nil, err
		}
		resp, err := e.Driver.PrepareFork(ctx, &req)
		if err != nil {
			return nil, err
		}
		return protojson.Marshal(resp)
	case "replicateFork":
		var posted map[string]string
		if err := json.Unmarshal(args, &posted); err != nil {
			return nil, err
		}
		return nil, e.Driver.ReplicateFork(ctx, posted["keyframeID"], posted["sandboxID"], posted["podUID"], posted["podNamespace"], posted["podNetns"])
	case "postFork":
		var posted struct {
			PodUID string          `json:"podUID"`
			Fixups json.RawMessage `json:"fixups"`
		}
		if err := json.Unmarshal(args, &posted); err != nil {
			return nil, err
		}
		var fixups driverapi.PostForkFixups
		if err := protojson.Unmarshal(posted.Fixups, &fixups); err != nil {
			return nil, err
		}
		applied, err := e.Driver.PostFork(ctx, posted.PodUID, &fixups)
		if err != nil {
			return nil, err
		}
		return protojson.Marshal(applied)
	default:
		var fields map[string]string
		if err := json.Unmarshal(args, &fields); err != nil {
			return nil, err
		}
		return bundle.Run(ctx, e.Driver, e.Node, e.Root, op, fields)
	}
}
func (e *Executor) simple(ctx context.Context, op, s string) (json.RawMessage, error) {
	var err error
	switch op {
	case "pause":
		var pods corev1.PodList
		if err = e.API.List(ctx, &pods, client.MatchingFields{"spec.nodeName": e.Node}); err != nil {
			return nil, err
		}
		i := slices.IndexFunc(pods.Items, func(p corev1.Pod) bool { return string(p.UID) == s })
		if i < 0 {
			return nil, status.Errorf(codes.NotFound, "no pod with uid %s on node %s", s, e.Node)
		}
		raw, err := json.Marshal(pods.Items[i])
		if err != nil {
			return nil, err
		}
		return nil, e.Driver.Pause(ctx, s, raw)
	case "resume":
		err = e.Driver.Resume(ctx, s)
	case "podIdentity":
		id, netns, idErr := e.Driver.PodIdentity(ctx, s)
		if idErr != nil {
			return nil, idErr
		}
		return json.Marshal(map[string]string{"SandboxID": id, "PodNetns": netns})
	case "deleteSnapshot":
		err = e.Driver.DeleteSnapshot(ctx, s)
	default:
		var path string
		path, err = bundle.Confine(e.Root, s)
		if err != nil {
			return nil, err
		}
		err = mkdirStaging(e.Root, path)
	}
	return nil, err
}

func mkdirStaging(root, path string) error {
	if err := os.MkdirAll(path, stagingDirMode); err != nil {
		return err
	}
	for cur := path; cur != root && strings.HasPrefix(cur, root+string(os.PathSeparator)); cur = filepath.Dir(cur) {
		if err := os.Chmod(cur, stagingDirMode); err != nil {
			return fmt.Errorf("chmod staging %s: %w", cur, err)
		}
	}
	return nil
}
func (e *Executor) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("nodeexec").For(&k7v1.NodeTask{}).WithOptions(controller.Options{MaxConcurrentReconciles: 4}).Complete(e)
}
