// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
// Package server is the k7d driver: every driver RPC is a control-socket op.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Katakate/k7/drivers/k7d"
	"github.com/Katakate/k7/drivers/k7d/handshake"
	"github.com/Katakate/k7/drivers/k7d/wire"
	"github.com/Katakate/k7/internal/driver/exportwait"
	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Config is the process configuration. Nothing is optional.
type Config struct {
	RuntimeClass string
	Backend      string
	CPUPool      string
	NodeName     string
	ExportRoot   string
	CRIStateDir  string
	Storage      Storage
}

func (c Config) validate() error {
	if c.RuntimeClass == "" || c.Backend == "" || c.CPUPool == "" || c.NodeName == "" || c.ExportRoot == "" || c.CRIStateDir == "" {
		return errors.New("k7d driver requires runtime class, backend, cpu pool, node name, export root, and cri state dir")
	}
	if !filepath.IsAbs(c.ExportRoot) {
		return errors.New("export root must be an absolute path")
	}
	for _, dir := range strings.Split(c.CRIStateDir, ",") {
		if !filepath.IsAbs(dir) {
			return errors.New("cri state dir must be an absolute path")
		}
	}
	return nil
}

func criStateReadable(dirs string) error {
	for _, dir := range strings.Split(dirs, ",") {
		if _, err := os.ReadDir(dir); err != nil {
			return fmt.Errorf("cri state dir: %w", err)
		}
	}
	return nil
}

// Server translates driver RPCs onto k7d's control socket.
type Server struct {
	driverapi.UnimplementedDriverServer
	K7dSocket    string
	RuntimeClass string
	Backend      string
	CPUPool      string
	NodeName     string
	ExportRoot   string
	CRIStateDir  string
	Storage      Storage

	mu      sync.Mutex
	meters  map[string]*meter
	exports exportwait.Jobs[*driverapi.ExportBundleResponse]
	imports exportwait.Jobs[*driverapi.ImportBundleResponse]
}

// meter is what Usage has already reported for one pod, so the next call
// returns only what accrued since.
type meter struct {
	at       time.Time
	cpuNS    uint64
	memBytes uint64 // byte-seconds not yet reported as a whole GiB-second
}

func (s *Server) GetCapabilities(ctx context.Context, req *driverapi.GetCapabilitiesRequest) (*driverapi.GetCapabilitiesResponse, error) {
	if err := wire.RefuseState(s.K7dSocket); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	hs := &handshake.Server{Socket: s.K7dSocket, RuntimeClass: s.RuntimeClass, Backend: s.Backend, CPUPool: s.CPUPool, Dial: k7d.Dial}
	return hs.GetCapabilities(ctx, req)
}

func (s *Server) Pause(_ context.Context, req *driverapi.PauseRequest) (*driverapi.PauseResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	var state wire.SandboxState
	pod := req.GetPodUid()
	err := s.exchange(wire.PauseRequest{SandboxOp: wire.SandboxOp{Op: "sandbox_pause", PodUID: &pod}, Pod: req.GetPod()}, "sandbox_state", &state)
	if err != nil {
		return nil, unavailable(err)
	}
	if !state.Frozen {
		return nil, status.Errorf(codes.FailedPrecondition, "op sandbox_pause: sandbox is not frozen")
	}
	return &driverapi.PauseResponse{}, nil
}

func (s *Server) Resume(_ context.Context, req *driverapi.ResumeRequest) (*driverapi.ResumeResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	var state wire.SandboxState
	pod := req.GetPodUid()
	err := s.exchange(wire.SandboxOp{Op: "sandbox_resume", PodUID: &pod}, "sandbox_state", &state)
	if err != nil {
		return nil, unavailable(err)
	}
	if state.Frozen {
		return nil, status.Errorf(codes.FailedPrecondition, "op sandbox_resume: sandbox is frozen")
	}
	return &driverapi.ResumeResponse{}, nil
}

func (s *Server) CreateSnapshot(_ context.Context, req *driverapi.CreateSnapshotRequest) (*driverapi.CreateSnapshotResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	// The pool is this process's flag until https://github.com/Katakate/k7/issues/155.
	if s.CPUPool == "" {
		return nil, status.Error(codes.FailedPrecondition, "k7d driver cpu pool is required")
	}
	name, err := snapName()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "snapshot name: %v", err)
	}
	var taken wire.SnapshotTaken
	pod := req.GetPodUid()
	err = s.exchange(wire.SnapshotRequest{
		Op: "sandbox_snapshot", PodUID: &pod, Name: name, Labels: map[string]string{},
	}, "snapshot_taken", &taken)
	if err != nil {
		return nil, unavailable(err)
	}
	return snapshotReply(taken, s.CPUPool)
}

func (s *Server) DeleteSnapshot(ctx context.Context, req *driverapi.DeleteSnapshotRequest) (*driverapi.DeleteSnapshotResponse, error) {
	if req.GetKeyframeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id is required")
	}
	if err := s.releaseExportHold(req.GetKeyframeId()); err != nil {
		return nil, err
	}
	if len(s.Storage.Args) > 0 {
		if err := s.Storage.mover(ctx, "delete", req.GetKeyframeId()); err != nil {
			return nil, err
		}
	}
	s.exports.Forget(func(id string, _ *driverapi.ExportBundleResponse) bool {
		return strings.HasPrefix(id, req.GetKeyframeId()+"\x00")
	})
	s.imports.Forget(func(_ string, out *driverapi.ImportBundleResponse) bool {
		return out.GetKeyframeId() == req.GetKeyframeId()
	})
	if err := s.exchange(wire.SnapshotIDRequest{Op: "sandbox_snapshot_delete", SnapshotID: req.GetKeyframeId()}, "snapshot_deleted", &wire.SnapshotDeleted{}); err != nil {
		if strings.Contains(err.Error(), "no such snapshot") {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, unavailable(err)
	}
	return &driverapi.DeleteSnapshotResponse{}, nil
}

func (s *Server) releaseExportHold(id string) error {
	if s.ExportRoot == "" || !filepath.IsAbs(s.ExportRoot) {
		return status.Error(codes.FailedPrecondition, "k7d driver export root is required")
	}
	if id == "" || id != filepath.Base(id) || id == "." || id == ".." {
		return status.Errorf(codes.InvalidArgument, "keyframe id %q is not a hold name", id)
	}
	hold := filepath.Join(s.ExportRoot, id)
	info, err := os.Lstat(hold)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return status.Errorf(codes.Internal, "export hold %s: %v", hold, err)
	}
	if !info.IsDir() {
		return status.Errorf(codes.FailedPrecondition, "export hold %s is not a directory", hold)
	}
	var released struct {
		Status string `json:"status"`
	}
	if err := s.exchange(wire.SnapshotIDRequest{Op: "snapshot_export_release", SnapshotID: id}, "ok", &released); err != nil {
		return unavailable(err)
	}
	return nil
}

func (s *Server) Rollback(_ context.Context, req *driverapi.RollbackRequest) (*driverapi.RollbackResponse, error) {
	if req.GetPodUid() == "" || req.GetKeyframeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid and keyframe_id are required")
	}
	pod := req.GetPodUid()
	err := s.exchange(wire.RollbackRequest{
		Op: "sandbox_rollback", PodUID: &pod, SnapshotID: req.GetKeyframeId(),
	}, "sandbox_rolled_back", &wire.RolledBack{})
	if err != nil {
		return nil, unavailable(err)
	}
	return &driverapi.RollbackResponse{}, nil
}

func (s *Server) PrepareFork(_ context.Context, req *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error) {
	if req.GetCount() < 1 {
		return nil, status.Error(codes.InvalidArgument, "count must be at least 1")
	}
	switch req.GetPlacement() {
	case "SameNode", "AnyWarmNode", "Spread":
	default:
		return nil, status.Errorf(codes.InvalidArgument, "placement %q is not SameNode, AnyWarmNode, or Spread", req.GetPlacement())
	}
	if s.NodeName == "" {
		return nil, status.Error(codes.FailedPrecondition, "k7d driver node name is required")
	}
	var source, snap string
	var created int64
	switch src := req.Source.(type) {
	case *driverapi.PrepareForkRequest_PodUid:
		if src.PodUid == "" {
			return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
		}
		source = src.PodUid
		name, err := snapName()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "snapshot name: %v", err)
		}
		var taken wire.SnapshotTaken
		err = s.exchange(wire.SnapshotRequest{
			Op: "sandbox_snapshot", PodUID: &source, Name: name, Labels: map[string]string{},
		}, "snapshot_taken", &taken)
		if err != nil {
			return nil, unavailable(err)
		}
		if taken.SnapshotID == "" || taken.CreatedAtUnix < 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "op sandbox_snapshot: snapshot %q at %d", taken.SnapshotID, taken.CreatedAtUnix)
		}
		snap, created = taken.SnapshotID, taken.CreatedAtUnix
	case *driverapi.PrepareForkRequest_KeyframeId:
		if src.KeyframeId == "" {
			return nil, status.Error(codes.InvalidArgument, "keyframe_id is required")
		}
		source = src.KeyframeId
		snap = src.KeyframeId
		var list wire.SnapshotList
		if err := s.exchange(wire.SandboxOp{Op: "sandbox_snapshot_list"}, "snapshot_list", &list); err != nil {
			return nil, unavailable(err)
		}
		found := false
		for _, rec := range list.Snapshots {
			if rec.SnapshotID == snap {
				created = rec.CreatedAtUnix
				found = true
				break
			}
		}
		if !found || created < 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "op sandbox_snapshot_list: snapshot %s not found", snap)
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "source is required")
	}
	return &driverapi.PrepareForkResponse{
		CutAt:   timestamppb.New(time.Unix(created, 0).UTC()),
		Patches: s.patches(source, snap, req.GetPlacement(), req.GetCount(), req.GetPostFork()),
	}, nil
}

func (s *Server) PostFork(_ context.Context, req *driverapi.PostForkRequest) (*driverapi.PostForkResponse, error) {
	if req.GetPodUid() == "" || req.GetFixups() == nil {
		return nil, status.Error(codes.InvalidArgument, "pod_uid and fixups are required")
	}
	var done wire.PostForkDone
	pod := req.GetPodUid()
	if err := s.exchange(wire.SandboxOp{Op: "sandbox_post_fork", PodUID: &pod}, "sandbox_post_fork", &done); err != nil {
		return nil, unavailable(err)
	}
	if !done.Reseeded || len(done.MachineID) != 32 {
		return nil, status.Errorf(codes.FailedPrecondition, "op sandbox_post_fork: reseeded %t machine id %q", done.Reseeded, done.MachineID)
	}
	// One op reseeds the RNG, writes /etc/machine-id, regenerates the guest's
	// SSH host keys, and runs post-fork.d, whichever fixups were asked for.
	return &driverapi.PostForkResponse{Applied: &driverapi.PostForkFixups{
		ReseedRng: true, RegenerateMachineId: true, RegenerateSshHostKeys: true, Hook: true,
	}}, nil
}

func (s *Server) ReplicaAdd(_ context.Context, req *driverapi.ReplicaAddRequest) (*driverapi.ReplicaAddResponse, error) {
	if req.GetPodUid() == "" || req.GetStagingDir() == "" || req.GetTargetNode() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid, staging_dir, and target_node are required")
	}
	if err := absolute(req.GetStagingDir()); err != nil {
		return nil, err
	}
	return nil, s.unpublished("replica_add")
}

func (s *Server) ReplicaDelta(_ context.Context, req *driverapi.ReplicaDeltaRequest) (*driverapi.ReplicaDeltaResponse, error) {
	if req.GetPodUid() == "" || req.GetKeyframeId() == "" || req.GetStagingDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid, keyframe_id, and staging_dir are required")
	}
	if err := absolute(req.GetStagingDir()); err != nil {
		return nil, err
	}
	return nil, s.unpublished("replica_delta")
}

func (s *Server) ReplicaRebase(_ context.Context, req *driverapi.ReplicaRebaseRequest) (*driverapi.ReplicaRebaseResponse, error) {
	if req.GetKeyframeId() == "" || req.GetStagingDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id and staging_dir are required")
	}
	if err := absolute(req.GetStagingDir()); err != nil {
		return nil, err
	}
	return nil, s.unpublished("replica_rebase")
}

func (s *Server) ReplicaRemove(_ context.Context, req *driverapi.ReplicaRemoveRequest) (*driverapi.ReplicaRemoveResponse, error) {
	if req.GetKeyframeId() == "" || req.GetNode() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id and node are required")
	}
	return nil, s.unpublished("replica_remove")
}

func (s *Server) ExportBundle(ctx context.Context, req *driverapi.ExportBundleRequest) (*driverapi.ExportBundleResponse, error) {
	if req.GetKeyframeId() == "" || req.GetStagingDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id and staging_dir are required")
	}
	if err := exportStaging(req.GetStagingDir()); err != nil {
		return nil, err
	}
	id := req.GetKeyframeId() + "\x00" + req.GetStagingDir()
	return s.exports.Do(ctx, id, exportwait.ErrRunning(), func() (*driverapi.ExportBundleResponse, error) {
		return s.runExport(req.GetKeyframeId(), req.GetStagingDir())
	})
}

func (s *Server) runExport(keyframe, staging string) (*driverapi.ExportBundleResponse, error) {
	var exported wire.Exported
	err := s.exchange(wire.SnapshotIDRequest{Op: "snapshot_export", SnapshotID: keyframe}, "snapshot_exported", &exported)
	if err != nil {
		return nil, unavailable(err)
	}
	rec := exported.Manifest.Record
	if rec.ContentDigest == "" || rec.BytesMem < 0 || rec.BytesDisk < 0 || rec.BytesMem+rec.BytesDisk <= 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "op snapshot_export: digest %q bytes %d", rec.ContentDigest, rec.BytesMem+rec.BytesDisk)
	}
	if err := s.copyHold(keyframe, staging); err != nil {
		return nil, err
	}
	if len(s.Storage.Args) > 0 && wire.ExportHold(staging) {
		if err := s.Storage.mover(context.Background(), "push", keyframe, "--dir", staging); err != nil {
			return nil, err
		}
		if err := s.releaseExportHold(keyframe); err != nil {
			return nil, err
		}
	}
	return &driverapi.ExportBundleResponse{ContentDigest: rec.ContentDigest, Bytes: rec.BytesMem + rec.BytesDisk}, nil
}

func (s *Server) ImportBundle(ctx context.Context, req *driverapi.ImportBundleRequest) (*driverapi.ImportBundleResponse, error) {
	if req.GetStagingDir() == "" || req.GetContentDigest() == "" {
		return nil, status.Error(codes.InvalidArgument, "staging_dir and content_digest are required")
	}
	if err := importDir(req.GetStagingDir()); err != nil {
		return nil, err
	}
	if s.CPUPool == "" {
		return nil, status.Error(codes.FailedPrecondition, "k7d driver cpu pool is required")
	}
	id := req.GetStagingDir() + "\x00" + req.GetContentDigest()
	return s.imports.Do(ctx, id, exportwait.ErrImportRunning(), func() (*driverapi.ImportBundleResponse, error) {
		return s.runImport(req.GetStagingDir(), req.GetContentDigest())
	})
}

// runImport refuses a bundle other than the one digest names. The staging
// directory can come from an annotation, so its path proves nothing.
func (s *Server) runImport(staging, digest string) (*driverapi.ImportBundleResponse, error) {
	staging, remove, err := s.Storage.pull(staging)
	defer remove()
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(staging, "manifest.json"))
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "read bundle manifest: %v", err)
	}
	var manifest wire.BundleManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "decode bundle manifest: %v", err)
	}
	if manifest.Record.ContentDigest != digest {
		return nil, status.Errorf(codes.FailedPrecondition, "bundle %s has digest %q, want %q", staging, manifest.Record.ContentDigest, digest)
	}
	var imported wire.Imported
	err = s.exchange(wire.ImportRequest{Op: "snapshot_import", Dir: staging}, "snapshot_imported", &imported)
	if err != nil && strings.Contains(err.Error(), "snapshot "+manifest.SnapshotID+" already exists") {
		imported.SnapshotID, err = manifest.SnapshotID, nil // From an earlier call.
	}
	if err != nil {
		return nil, unavailable(err)
	}
	if imported.SnapshotID == "" {
		return nil, status.Error(codes.FailedPrecondition, "op snapshot_import: snapshot_id is missing")
	}
	return &driverapi.ImportBundleResponse{KeyframeId: imported.SnapshotID, CpuPool: s.CPUPool}, nil
}

func (s *Server) ReplicateFork(_ context.Context, req *driverapi.ReplicateForkRequest) (*driverapi.ReplicateForkResponse, error) {
	if req.GetKeyframeId() == "" || req.GetSandboxId() == "" || req.GetPodUid() == "" || req.GetPodNamespace() == "" || req.GetPodNetns() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id, sandbox_id, pod_uid, pod_namespace, and pod_netns are required")
	}
	if !filepath.IsAbs(req.GetPodNetns()) {
		return nil, status.Errorf(codes.InvalidArgument, "pod_netns %q must be absolute", req.GetPodNetns())
	}
	var forked wire.ReplicateForked
	err := s.exchange(wire.ReplicateForkRequest{
		Op: "replicate_fork", SnapshotIDs: []string{req.GetKeyframeId()},
		SandboxID: req.GetSandboxId(), PodUID: req.GetPodUid(), PodNamespace: req.GetPodNamespace(), PodNetns: req.GetPodNetns(),
	}, "replicate_forked", &forked)
	if err != nil {
		return nil, unavailable(err)
	}
	if len(forked.VMIDs) != 1 || forked.VMIDs[0] == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "op replicate_fork: vm_ids %v", forked.VMIDs)
	}
	return &driverapi.ReplicateForkResponse{VmId: forked.VMIDs[0]}, nil
}

func (s *Server) Usage(_ context.Context, req *driverapi.UsageRequest) (*driverapi.UsageResponse, error) {
	pod := req.GetPodUid()
	if pod == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	var list wire.UsageList
	if err := s.exchange(wire.SandboxOp{Op: "usage"}, "sandbox_usage", &list); err != nil {
		return nil, unavailable(err)
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.meters == nil {
		s.meters = map[string]*meter{}
	}
	var row *wire.UsageRow
	live := map[string]bool{}
	for i := range list.Sandboxes {
		live[list.Sandboxes[i].PodUID] = true
		if list.Sandboxes[i].PodUID == pod {
			row = &list.Sandboxes[i]
		}
	}
	for uid := range s.meters {
		if !live[uid] {
			delete(s.meters, uid)
		}
	}
	if row == nil {
		return nil, status.Errorf(codes.NotFound, "op usage: k7d has no sandbox for pod %s", pod)
	}
	state, ok := map[string]string{"running": "Running", "paused": "Paused"}[row.State]
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "op usage: state %q is not running or paused", row.State)
	}
	// k7d measures neither disk nor egress. Snapshot storage is the storage
	// sampler's meter, and k7d has no replicas.
	resp := &driverapi.UsageResponse{State: state, DiskStatus: "disk_unavailable", EgressStatus: "egress_unavailable"}
	m := s.meters[pod]
	if m == nil {
		s.meters[pod] = &meter{at: now, cpuNS: row.CPUTimeNS}
		return resp, nil
	}
	if row.CPUTimeNS < m.cpuNS {
		m.cpuNS = 0 // a restored VM starts its CPU counter again
	}
	secs := int64(now.Sub(m.at) / time.Second)
	m.at = m.at.Add(time.Duration(secs) * time.Second)
	vcpu := (row.CPUTimeNS - m.cpuNS) / uint64(time.Second)
	m.cpuNS += vcpu * uint64(time.Second)
	m.memBytes += (row.PrivateMemoryBytes + row.SharedMemoryBytes) * uint64(secs)
	gib := m.memBytes >> 30
	m.memBytes -= gib << 30
	resp.SandboxSeconds, resp.SandboxVcpuSeconds, resp.SandboxMemoryGibSeconds = secs, int64(vcpu), int64(gib)
	return resp, nil
}

func (s *Server) exchange(req any, want string, dst any) error {
	if err := wire.RefuseState(s.K7dSocket); err != nil {
		return err
	}
	return wire.Exchange(s.K7dSocket, req, want, dst)
}

func (s *Server) unpublished(op string) error {
	if err := wire.RefuseState(s.K7dSocket); err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return status.Error(codes.FailedPrecondition, wire.Absent(s.K7dSocket, op).Error())
}

func (s *Server) patches(source, snap, placement string, count int32, fix *driverapi.PostForkFixups) []*driverapi.PodPatch {
	out := make([]*driverapi.PodPatch, 0, count)
	for i := int32(0); i < count; i++ {
		anns := map[string]string{
			"k7.katakate.org/fork-of":    source,
			"k7.katakate.org/placement":  placement,
			"k7.katakate.org/fork-index": strconv.Itoa(int(i)),
			"k7.katakate.org/resume":     snap,
		}
		if fix.GetReseedRng() {
			anns["k7.katakate.org/reseed-rng"] = "true"
		}
		if fix.GetRegenerateMachineId() {
			anns["k7.katakate.org/regenerate-machine-id"] = "true"
		}
		if fix.GetRegenerateSshHostKeys() {
			anns["k7.katakate.org/regenerate-ssh-host-keys"] = "true"
		}
		out = append(out, &driverapi.PodPatch{Name: fmt.Sprintf("fork-%d", i), Annotations: anns, NodeName: s.NodeName})
	}
	return out
}

func snapshotReply(taken wire.SnapshotTaken, pool string) (*driverapi.CreateSnapshotResponse, error) {
	if taken.SnapshotID == "" || taken.ContentDigest == "" || taken.CreatedAtUnix < 0 || taken.BytesMem < 0 || taken.BytesDisk < 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "op sandbox_snapshot: snapshot %q digest %q", taken.SnapshotID, taken.ContentDigest)
	}
	return &driverapi.CreateSnapshotResponse{
		KeyframeId: taken.SnapshotID, ContentDigest: taken.ContentDigest,
		MemoryBytes: taken.BytesMem, DiskBytes: taken.BytesDisk, CpuPool: pool,
	}, nil
}

func snapName() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "k7-" + hex.EncodeToString(b[:]), nil
}

func absolute(path string) error {
	if !filepath.IsAbs(path) {
		return status.Errorf(codes.InvalidArgument, "path %q must be absolute", path)
	}
	if err := wire.RefuseState(path); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}

func exportStaging(path string) error {
	if wire.ExportHold(path) {
		return nil
	}
	return absolute(path)
}

func importDir(path string) error {
	if wire.ExportHold(path) {
		return nil
	}
	return absolute(path)
}

func unavailable(err error) error {
	if err == nil {
		return nil
	}
	if code := status.Code(err); code != codes.Unknown && code != codes.OK {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

// Serve listens on the driver socket until ctx is cancelled.
func Serve(ctx context.Context, socket, k7dSocket, healthAddr string, cfg Config) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if !filepath.IsAbs(socket) || !filepath.IsAbs(k7dSocket) {
		return fmt.Errorf("driver sockets must be absolute paths")
	}
	if err := wire.RefuseState(socket); err != nil {
		return err
	}
	if err := wire.RefuseState(k7dSocket); err != nil {
		return err
	}
	if err := criStateReadable(cfg.CRIStateDir); err != nil {
		return err
	}
	impl := &Server{K7dSocket: k7dSocket, RuntimeClass: cfg.RuntimeClass, Backend: cfg.Backend, CPUPool: cfg.CPUPool, NodeName: cfg.NodeName, ExportRoot: cfg.ExportRoot, CRIStateDir: cfg.CRIStateDir, Storage: cfg.Storage}
	lis, err := listen(socket)
	if err != nil {
		return err
	}
	grpcServer := grpc.NewServer()
	driverapi.RegisterDriverServer(grpcServer, impl)
	errCh := make(chan error, 2)
	go func() {
		err := grpcServer.Serve(lis)
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- err
		}
	}()
	health, err := serveHealth(healthAddr, errCh)
	if err != nil {
		grpcServer.Stop()
		return err
	}
	select {
	case <-ctx.Done():
		grpcServer.GracefulStop()
		shutdownHealth(health)
		return nil
	case err := <-errCh:
		grpcServer.Stop()
		shutdownHealth(health)
		return fmt.Errorf("k7d driver: %w", err)
	}
}

// The k7d driver runs as uid 0 and gid 0. The node-agent is uid 65532
// and gid 65532. Unix connect needs write, so the socket is group 65532
// and mode 0660. The mode is not world-writable.
const (
	driverSocketMode = 0o660
	nodeAgentGID     = 65532
)

func listen(socket string) (net.Listener, error) {
	return listenSocket(socket, os.Chown, os.Chmod)
}

func listenSocket(socket string, chown func(string, int, int) error, chmod func(string, os.FileMode) error) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(socket), 0o755); err != nil {
		return nil, fmt.Errorf("create socket dir: %w", err)
	}
	if info, err := os.Lstat(socket); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("socket path %s exists and is not a socket", socket)
		}
		if err := os.Remove(socket); err != nil {
			return nil, fmt.Errorf("remove stale socket: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat socket: %w", err)
	}
	lis, err := net.Listen("unix", socket)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", socket, err)
	}
	if err := chown(socket, -1, nodeAgentGID); err != nil {
		_ = lis.Close()
		_ = os.Remove(socket)
		return nil, fmt.Errorf("chown driver socket %s: %w", socket, err)
	}
	if err := chmod(socket, driverSocketMode); err != nil {
		_ = lis.Close()
		_ = os.Remove(socket)
		return nil, fmt.Errorf("chmod driver socket %s: %w", socket, err)
	}
	info, err := os.Stat(socket)
	if err != nil {
		_ = lis.Close()
		_ = os.Remove(socket)
		return nil, fmt.Errorf("stat driver socket %s: %w", socket, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		_ = lis.Close()
		_ = os.Remove(socket)
		return nil, fmt.Errorf("stat driver socket %s: missing uid and gid", socket)
	}
	if int(st.Gid) != nodeAgentGID {
		_ = lis.Close()
		_ = os.Remove(socket)
		return nil, fmt.Errorf("driver socket %s group %d, want %d", socket, st.Gid, nodeAgentGID)
	}
	if perm := info.Mode().Perm(); perm != driverSocketMode {
		_ = lis.Close()
		_ = os.Remove(socket)
		return nil, fmt.Errorf("driver socket %s mode %04o, want %04o", socket, perm, driverSocketMode)
	}
	return lis, nil
}

func serveHealth(addr string, errCh chan<- error) (*http.Server, error) {
	if addr == "" {
		return nil, errors.New("k7d driver health address is required")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	const readHeaderTimeout = 5 * time.Second
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: readHeaderTimeout}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("k7d driver health listen %s: %w", addr, err)
	}
	go func() {
		err := srv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("k7d driver health: %w", err)
		}
	}()
	return srv, nil
}

func shutdownHealth(srv *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
