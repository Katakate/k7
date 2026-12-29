// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
// Package fake is an in-memory driver. It implements every driver RPC.
// The tests use it where no k7d runs.
package fake

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/driver/exportwait"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/nodeexec/bundle"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	// SnapshotMemoryBytes is the memory size every fake snapshot reports.
	SnapshotMemoryBytes int64 = 4096
	// SnapshotDiskBytes is the disk size every fake snapshot reports.
	SnapshotDiskBytes int64 = 8192
)

// Capabilities the fake driver can actually perform. Advertising any
// other name is a startup error. migrate, group-fork, clock-warp,
// egress-fqdn, docker, vm-isolation, and share-memory are not RPCs
// this process implements.
var supportedCapabilities = map[string]struct{}{
	"pause":           {},
	"snapshot":        {},
	"rollback":        {},
	"fork-live":       {},
	"fork-snapshot":   {},
	"fork-cross-node": {},
	"replicate":       {},
	"snapshot-export": {},
	// suspend means a snapshot outlives the pod. The fake keeps it in
	// process memory.
	"suspend": {},
}

// Config is the fake driver's entire configuration. Nothing is optional.
type Config struct {
	RuntimeClass string
	CPUPool      string
	NodeName     string
	Capabilities []string
}

// Validate rejects an empty or unknown configuration.
func (c Config) Validate() error {
	if c.RuntimeClass == "" {
		return errors.New("fake driver runtime class is required")
	}
	if c.CPUPool == "" {
		return errors.New("fake driver cpu pool is required")
	}
	if c.NodeName == "" {
		return errors.New("fake driver node name is required")
	}
	if len(c.Capabilities) == 0 {
		return errors.New("fake driver capabilities are required")
	}
	seen := map[string]struct{}{}
	for _, cap := range c.Capabilities {
		if _, ok := supportedCapabilities[cap]; !ok {
			return fmt.Errorf("fake driver cannot advertise capability %q", cap)
		}
		if _, dup := seen[cap]; dup {
			return fmt.Errorf("fake driver capability %q is repeated", cap)
		}
		seen[cap] = struct{}{}
	}
	return nil
}

type sandbox struct {
	paused    bool
	pid       int
	guest     string
	sandboxID string
	netns     string
	// since is the Usage window. Mutating RPCs add one unit.
	// lastUsage adds whole seconds of wall time on the next call.
	sandboxSeconds int64
	snapshotUnits  int64
	replicaUnits   int64
	lastUsage      time.Time
}
type snapshot struct {
	digest    string
	cpuPool   string
	podUID    string
	deltaByte int64
	pid       int
	guest     string
}

// Server is the in-memory driver.
type Server struct {
	driverapi.UnimplementedDriverServer
	mu          sync.Mutex
	cfg         Config
	sandboxes   map[string]*sandbox
	snapshots   map[string]*snapshot
	exports     exportwait.Jobs[*driverapi.ExportBundleResponse]
	imports     exportwait.Jobs[*driverapi.ImportBundleResponse]
	ExportDelay time.Duration
	ImportDelay time.Duration
}

// New returns a server for cfg. It fails when cfg is incomplete.
func New(cfg Config) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Server{
		cfg:       cfg,
		sandboxes: map[string]*sandbox{},
		snapshots: map[string]*snapshot{},
	}, nil
}
func (s *Server) GetCapabilities(context.Context, *driverapi.GetCapabilitiesRequest) (*driverapi.GetCapabilitiesResponse, error) {
	caps := append([]string(nil), s.cfg.Capabilities...)
	return &driverapi.GetCapabilitiesResponse{
		Runtimes: []*driverapi.RuntimeCapabilities{{
			RuntimeClass: s.cfg.RuntimeClass,
			Capabilities: caps,
			CpuPool:      s.cfg.CPUPool,
		}},
	}, nil
}
func (s *Server) Pause(_ context.Context, req *driverapi.PauseRequest) (*driverapi.PauseResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb := s.ensure(req.GetPodUid())
	sb.paused = true
	sb.sandboxSeconds++
	return &driverapi.PauseResponse{}, nil
}
func (s *Server) Resume(_ context.Context, req *driverapi.ResumeRequest) (*driverapi.ResumeResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.sandboxes[req.GetPodUid()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", req.GetPodUid())
	}
	if !sb.paused {
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is not paused", req.GetPodUid())
	}
	sb.paused = false
	sb.sandboxSeconds++
	return &driverapi.ResumeResponse{}, nil
}
func (s *Server) CreateSnapshot(_ context.Context, req *driverapi.CreateSnapshotRequest) (*driverapi.CreateSnapshotResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb := s.ensure(req.GetPodUid())
	id, err := newID()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "keyframe id: %v", err)
	}
	digest := contentDigest(id, s.cfg.CPUPool)
	s.snapshots[id] = &snapshot{digest: digest, cpuPool: s.cfg.CPUPool, podUID: req.GetPodUid(), pid: sb.pid, guest: sb.guest}
	sb.sandboxSeconds++
	sb.snapshotUnits++
	return &driverapi.CreateSnapshotResponse{
		KeyframeId:    id,
		ContentDigest: digest,
		MemoryBytes:   SnapshotMemoryBytes,
		DiskBytes:     SnapshotDiskBytes,
		CpuPool:       s.cfg.CPUPool,
	}, nil
}
func (s *Server) DeleteSnapshot(_ context.Context, req *driverapi.DeleteSnapshotRequest) (*driverapi.DeleteSnapshotResponse, error) {
	if req.GetKeyframeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snapshots[req.GetKeyframeId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", req.GetKeyframeId())
	}
	delete(s.snapshots, req.GetKeyframeId())
	s.exports.Forget(func(id string, _ *driverapi.ExportBundleResponse) bool {
		return strings.HasPrefix(id, req.GetKeyframeId()+"\x00")
	})
	s.imports.Forget(func(_ string, out *driverapi.ImportBundleResponse) bool {
		return out.GetKeyframeId() == req.GetKeyframeId()
	})
	return &driverapi.DeleteSnapshotResponse{}, nil
}
func (s *Server) Rollback(_ context.Context, req *driverapi.RollbackRequest) (*driverapi.RollbackResponse, error) {
	if req.GetPodUid() == "" || req.GetKeyframeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid and keyframe_id are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.sandboxes[req.GetPodUid()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", req.GetPodUid())
	}
	if _, ok := s.snapshots[req.GetKeyframeId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", req.GetKeyframeId())
	}
	sb.sandboxSeconds++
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
	s.mu.Lock()
	defer s.mu.Unlock()
	var source string
	switch src := req.Source.(type) {
	case *driverapi.PrepareForkRequest_PodUid:
		if src.PodUid == "" {
			return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
		}
		if _, ok := s.sandboxes[src.PodUid]; !ok {
			return nil, status.Errorf(codes.NotFound, "sandbox %s not found", src.PodUid)
		}
		source = src.PodUid
		s.sandboxes[src.PodUid].sandboxSeconds++
	case *driverapi.PrepareForkRequest_KeyframeId:
		if src.KeyframeId == "" {
			return nil, status.Error(codes.InvalidArgument, "keyframe_id is required")
		}
		if _, ok := s.snapshots[src.KeyframeId]; !ok {
			return nil, status.Errorf(codes.NotFound, "snapshot %s not found", src.KeyframeId)
		}
		source = src.KeyframeId
	default:
		return nil, status.Error(codes.InvalidArgument, "source is required")
	}
	cut := time.Now().UTC()
	patches := make([]*driverapi.PodPatch, 0, req.GetCount())
	for i := int32(0); i < req.GetCount(); i++ {
		patches = append(patches, &driverapi.PodPatch{
			Name:        fmt.Sprintf("fork-%d", i),
			Annotations: forkPatchAnnotations(source, req, i),
			NodeName:    s.cfg.NodeName,
		})
	}
	return &driverapi.PrepareForkResponse{
		Patches: patches,
		CutAt:   timestamppb.New(cut),
	}, nil
}
func forkPatchAnnotations(source string, req *driverapi.PrepareForkRequest, index int32) map[string]string {
	anns := map[string]string{
		k7v1.AnnotationForkOf:        source,
		"k7.katakate.org/placement":  req.GetPlacement(),
		"k7.katakate.org/fork-index": fmt.Sprintf("%d", index),
	}
	fix := req.GetPostFork()
	if fix.GetReseedRng() {
		anns["k7.katakate.org/reseed-rng"] = "true"
	}
	if fix.GetRegenerateMachineId() {
		anns["k7.katakate.org/regenerate-machine-id"] = "true"
	}
	if fix.GetRegenerateSshHostKeys() {
		anns["k7.katakate.org/regenerate-ssh-host-keys"] = "true"
	}
	return anns
}

func (s *Server) PostFork(_ context.Context, req *driverapi.PostForkRequest) (*driverapi.PostForkResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	if req.GetFixups() == nil {
		return nil, status.Error(codes.InvalidArgument, "fixups is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb := s.ensure(req.GetPodUid())
	if sb.paused {
		return nil, status.Error(codes.FailedPrecondition, "sandbox is frozen")
	}
	sb.sandboxSeconds++
	applied := req.GetFixups()
	return &driverapi.PostForkResponse{Applied: &driverapi.PostForkFixups{
		ReseedRng:             applied.GetReseedRng(),
		RegenerateMachineId:   applied.GetRegenerateMachineId(),
		RegenerateSshHostKeys: applied.GetRegenerateSshHostKeys(),
		Hook:                  applied.GetHook(),
	}}, nil
}
func (s *Server) ReplicaAdd(_ context.Context, req *driverapi.ReplicaAddRequest) (*driverapi.ReplicaAddResponse, error) {
	if req.GetPodUid() == "" || req.GetStagingDir() == "" || req.GetTargetNode() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid, staging_dir, and target_node are required")
	}
	if err := requireDir(req.GetStagingDir()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.sandboxes[req.GetPodUid()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", req.GetPodUid())
	}
	id, err := newID()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "keyframe id: %v", err)
	}
	digest := contentDigest(id, s.cfg.CPUPool)
	s.snapshots[id] = &snapshot{digest: digest, cpuPool: s.cfg.CPUPool, podUID: req.GetPodUid()}
	if err := writeJSON(filepath.Join(req.GetStagingDir(), "replica-add.json"), map[string]string{
		"keyframeID": id,
		"digest":     digest,
		"targetNode": req.GetTargetNode(),
	}); err != nil {
		return nil, status.Errorf(codes.Internal, "write replica: %v", err)
	}
	sb.replicaUnits++
	return &driverapi.ReplicaAddResponse{KeyframeId: id, ContentDigest: digest}, nil
}
func (s *Server) ReplicaDelta(_ context.Context, req *driverapi.ReplicaDeltaRequest) (*driverapi.ReplicaDeltaResponse, error) {
	if req.GetPodUid() == "" || req.GetKeyframeId() == "" || req.GetStagingDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid, keyframe_id, and staging_dir are required")
	}
	if err := requireDir(req.GetStagingDir()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.sandboxes[req.GetPodUid()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", req.GetPodUid())
	}
	snap, ok := s.snapshots[req.GetKeyframeId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", req.GetKeyframeId())
	}
	payload := []byte("delta:" + req.GetKeyframeId())
	if err := os.WriteFile(filepath.Join(req.GetStagingDir(), "delta.bin"), payload, 0o644); err != nil {
		return nil, status.Errorf(codes.Internal, "write delta: %v", err)
	}
	snap.deltaByte = int64(len(payload))
	digest := contentDigest(req.GetKeyframeId(), string(payload))
	sb.replicaUnits++
	return &driverapi.ReplicaDeltaResponse{DeltaBytes: int64(len(payload)), ContentDigest: digest}, nil
}
func (s *Server) ReplicaRebase(_ context.Context, req *driverapi.ReplicaRebaseRequest) (*driverapi.ReplicaRebaseResponse, error) {
	if req.GetKeyframeId() == "" || req.GetStagingDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id and staging_dir are required")
	}
	if err := requireDir(req.GetStagingDir()); err != nil {
		return nil, err
	}
	deltaPath := filepath.Join(req.GetStagingDir(), "delta.bin")
	payload, err := os.ReadFile(deltaPath)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "read delta: %v", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snapshots[req.GetKeyframeId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", req.GetKeyframeId())
	}
	id, err := newID()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "keyframe id: %v", err)
	}
	digest := contentDigest(id, string(payload))
	s.snapshots[id] = &snapshot{digest: digest, cpuPool: s.cfg.CPUPool, deltaByte: int64(len(payload))}
	return &driverapi.ReplicaRebaseResponse{KeyframeId: id, ContentDigest: digest}, nil
}
func (s *Server) ReplicaRemove(_ context.Context, req *driverapi.ReplicaRemoveRequest) (*driverapi.ReplicaRemoveResponse, error) {
	if req.GetKeyframeId() == "" || req.GetNode() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id and node are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snapshots[req.GetKeyframeId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", req.GetKeyframeId())
	}
	delete(s.snapshots, req.GetKeyframeId())
	return &driverapi.ReplicaRemoveResponse{}, nil
}
func (s *Server) ExportBundle(ctx context.Context, req *driverapi.ExportBundleRequest) (*driverapi.ExportBundleResponse, error) {
	if req.GetKeyframeId() == "" || req.GetStagingDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id and staging_dir are required")
	}
	// A real driver keeps its own bundle at a hold path. The fake has no disk
	// there, so it only remembers the snapshot.
	if !bundle.ExportHold(req.GetStagingDir()) {
		if err := requireDir(req.GetStagingDir()); err != nil {
			return nil, err
		}
	}
	id := req.GetKeyframeId() + "\x00" + req.GetStagingDir()
	return s.exports.Do(ctx, id, exportwait.ErrRunning(), func() (*driverapi.ExportBundleResponse, error) {
		time.Sleep(s.ExportDelay)
		return s.writeExport(req.GetKeyframeId(), req.GetStagingDir())
	})
}

func (s *Server) writeExport(keyframe, staging string) (*driverapi.ExportBundleResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap, ok := s.snapshots[keyframe]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", keyframe)
	}
	body := map[string]string{
		"keyframeID": keyframe,
		"digest":     snap.digest,
		"cpuPool":    snap.cpuPool,
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode bundle: %v", err)
	}
	if !bundle.ExportHold(staging) {
		if err := os.WriteFile(filepath.Join(staging, "bundle.json"), raw, 0o644); err != nil {
			return nil, status.Errorf(codes.Internal, "write bundle: %v", err)
		}
	}
	return &driverapi.ExportBundleResponse{ContentDigest: snap.digest, Bytes: int64(len(raw))}, nil
}
func (s *Server) ReplicateFork(_ context.Context, req *driverapi.ReplicateForkRequest) (*driverapi.ReplicateForkResponse, error) {
	if req.GetKeyframeId() == "" || req.GetSandboxId() == "" || req.GetPodUid() == "" || req.GetPodNamespace() == "" || req.GetPodNetns() == "" {
		return nil, status.Error(codes.InvalidArgument, "keyframe_id, sandbox_id, pod_uid, pod_namespace, and pod_netns are required")
	}
	if !filepath.IsAbs(req.GetPodNetns()) {
		return nil, status.Errorf(codes.InvalidArgument, "pod_netns %q must be absolute", req.GetPodNetns())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snapshots[req.GetKeyframeId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", req.GetKeyframeId())
	}
	return &driverapi.ReplicateForkResponse{VmId: "vm-" + req.GetPodUid()}, nil
}
func (s *Server) ImportBundle(ctx context.Context, req *driverapi.ImportBundleRequest) (*driverapi.ImportBundleResponse, error) {
	if req.GetStagingDir() == "" || req.GetContentDigest() == "" {
		return nil, status.Error(codes.InvalidArgument, "staging_dir and content_digest are required")
	}
	id := req.GetStagingDir() + "\x00" + req.GetContentDigest()
	return s.imports.Do(ctx, id, exportwait.ErrImportRunning(), func() (*driverapi.ImportBundleResponse, error) {
		time.Sleep(s.ImportDelay)
		return s.readImport(req.GetStagingDir(), req.GetContentDigest())
	})
}

func (s *Server) readImport(staging, digest string) (*driverapi.ImportBundleResponse, error) {
	raw, err := os.ReadFile(filepath.Join(staging, "bundle.json"))
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "read bundle: %v", err)
	}
	var body struct {
		KeyframeID string `json:"keyframeID"`
		Digest     string `json:"digest"`
		CPUPool    string `json:"cpuPool"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "decode bundle: %v", err)
	}
	if body.Digest != digest {
		return nil, status.Errorf(codes.FailedPrecondition, "bundle digest %s does not match %s", body.Digest, digest)
	}
	if body.KeyframeID == "" || body.CPUPool == "" {
		return nil, status.Error(codes.FailedPrecondition, "bundle is missing keyframeID or cpuPool")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshots[body.KeyframeID] = &snapshot{digest: body.Digest, cpuPool: body.CPUPool}
	return &driverapi.ImportBundleResponse{KeyframeId: body.KeyframeID, CpuPool: body.CPUPool}, nil
}
func (s *Server) Usage(_ context.Context, req *driverapi.UsageRequest) (*driverapi.UsageResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.sandboxes[req.GetPodUid()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", req.GetPodUid())
	}
	state := "Running"
	if sb.paused {
		state = "Paused"
	}
	now := time.Now()
	if !sb.lastUsage.IsZero() {
		elapsed := int64(now.Sub(sb.lastUsage).Seconds())
		if elapsed < 0 {
			return nil, status.Error(codes.Internal, "usage clock moved backwards")
		}
		sb.sandboxSeconds += elapsed
	}
	sb.lastUsage = now
	resp := &driverapi.UsageResponse{
		SandboxSeconds:     sb.sandboxSeconds,
		SnapshotGibSeconds: sb.snapshotUnits,
		ReplicaGibSeconds:  sb.replicaUnits,
		State:              state,
		// The fake driver does not measure disk or egress. A zero counter
		// here is not a measurement.
		DiskStatus:   "disk_unavailable",
		EgressStatus: "egress_unavailable",
	}
	sb.sandboxSeconds = 0
	sb.snapshotUnits = 0
	sb.replicaUnits = 0
	return resp, nil
}

// SetGuest records a process id and one memory value on a sandbox.
// Pause and Resume leave both unchanged.
func (s *Server) SetGuest(podUID string, pid int, guest string) error {
	if podUID == "" || pid <= 0 || guest == "" {
		return errors.New("pod uid, pid, and guest memory are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb := s.ensure(podUID)
	sb.pid = pid
	sb.guest = guest
	return nil
}

// Guest returns the process id and memory value stored for podUID.
func (s *Server) Guest(podUID string) (int, string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.sandboxes[podUID]
	if !ok {
		return 0, "", false
	}
	return sb.pid, sb.guest, true
}

// Boot starts a sandbox. A fork-of annotation restores that snapshot
// instead of booting an empty guest.
func (s *Server) Boot(podUID string, annotations map[string]string) error {
	if podUID == "" {
		return errors.New("pod uid is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.sandboxes[podUID]; exists {
		return fmt.Errorf("sandbox %s already booted", podUID)
	}
	key := annotations[k7v1.AnnotationForkOf]
	sb := &sandbox{sandboxID: annotations[k7v1.AnnotationCRISandboxID], netns: annotations[k7v1.AnnotationPodNetns]}
	if sb.sandboxID == "" {
		sb.sandboxID = "sandbox-" + podUID
	}
	if sb.netns == "" {
		sb.netns = "/var/run/netns/" + podUID
	}
	if key == "" {
		s.sandboxes[podUID] = sb
		return nil
	}
	snap, ok := s.snapshots[key]
	if !ok {
		return fmt.Errorf("snapshot %s not found", key)
	}
	sb.pid, sb.guest = snap.pid, snap.guest
	s.sandboxes[podUID] = sb
	return nil
}

func (s *Server) PodIdentity(_ context.Context, req *driverapi.PodIdentityRequest) (*driverapi.PodIdentityResponse, error) {
	if req.GetPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.sandboxes[req.GetPodUid()]
	if !ok || sb.sandboxID == "" || !filepath.IsAbs(sb.netns) {
		return nil, status.Errorf(codes.NotFound, "driver has no sandbox identity for pod %s", req.GetPodUid())
	}
	return &driverapi.PodIdentityResponse{SandboxId: sb.sandboxID, PodNetns: sb.netns}, nil
}
func (s *Server) ensure(podUID string) *sandbox {
	sb, ok := s.sandboxes[podUID]
	if !ok {
		sb = &sandbox{}
		s.sandboxes[podUID] = sb
	}
	return sb
}
func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func contentDigest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}
func requireDir(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "staging dir: %v", err)
	}
	if !info.IsDir() {
		return status.Errorf(codes.FailedPrecondition, "staging path %s is not a directory", path)
	}
	return nil
}
func writeJSON(path string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o644)
}

// Listen binds the Unix socket. A leftover socket at the same path is
// removed. Any other file at that path is an error.
func Listen(socket string) (net.Listener, error) {
	if socket == "" || !filepath.IsAbs(socket) {
		return nil, fmt.Errorf("driver socket must be an absolute path, got %q", socket)
	}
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
	return lis, nil
}

// Serve listens on socket and healthAddr until ctx is cancelled.
func Serve(ctx context.Context, socket, healthAddr string, cfg Config) error {
	impl, err := New(cfg)
	if err != nil {
		return err
	}
	lis, err := Listen(socket)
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
		return fmt.Errorf("fake driver: %w", err)
	}
}
