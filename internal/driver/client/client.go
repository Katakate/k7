// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package client

import (
	"context"
	"errors"
	"fmt"
	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"strings"
)

var ErrNotMetered = errors.New("driver has no usage record for this sandbox")

type Client struct {
	conn *grpc.ClientConn
	rpc  driverapi.DriverClient
}

func Dial(socket string) (*Client, error) {
	if socket == "" || !strings.HasPrefix(socket, "/") {
		return nil, fmt.Errorf("driver socket must be an absolute path, got %q", socket)
	}
	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial driver %s: %w", socket, err)
	}
	return &Client{conn: conn, rpc: driverapi.NewDriverClient(conn)}, nil
}
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return fmt.Errorf("driver client is nil")
	}
	if err := c.conn.Close(); err != nil {
		return fmt.Errorf("close driver client: %w", err)
	}
	return nil
}
func (c *Client) GetCapabilities(ctx context.Context) (*driverapi.GetCapabilitiesResponse, error) {
	resp, err := c.rpc.GetCapabilities(ctx, &driverapi.GetCapabilitiesRequest{})
	if err != nil {
		return nil, fmt.Errorf("GetCapabilities: %w", err)
	}
	return resp, nil
}
func (c *Client) Pause(ctx context.Context, podUID string, pod []byte) error {
	if podUID == "" {
		return fmt.Errorf("Pause: pod uid is required")
	}
	if _, err := c.rpc.Pause(ctx, &driverapi.PauseRequest{PodUid: podUID, Pod: pod}); err != nil {
		return fmt.Errorf("Pause: %w", err)
	}
	return nil
}
func (c *Client) Resume(ctx context.Context, podUID string) error {
	if podUID == "" {
		return fmt.Errorf("Resume: pod uid is required")
	}
	if _, err := c.rpc.Resume(ctx, &driverapi.ResumeRequest{PodUid: podUID}); err != nil {
		return fmt.Errorf("Resume: %w", err)
	}
	return nil
}
func (c *Client) CreateSnapshot(ctx context.Context, podUID string) (*driverapi.CreateSnapshotResponse, error) {
	if podUID == "" {
		return nil, fmt.Errorf("CreateSnapshot: pod uid is required")
	}
	resp, err := c.rpc.CreateSnapshot(ctx, &driverapi.CreateSnapshotRequest{PodUid: podUID})
	if err != nil {
		return nil, fmt.Errorf("CreateSnapshot: %w", err)
	}
	if resp.GetKeyframeId() == "" || resp.GetContentDigest() == "" || resp.GetCpuPool() == "" {
		return nil, fmt.Errorf("CreateSnapshot response is missing keyframe id, digest, or cpu pool")
	}
	return resp, nil
}
func (c *Client) DeleteSnapshot(ctx context.Context, keyframeID string) error {
	if keyframeID == "" {
		return fmt.Errorf("DeleteSnapshot: keyframe id is required")
	}
	if _, err := c.rpc.DeleteSnapshot(ctx, &driverapi.DeleteSnapshotRequest{KeyframeId: keyframeID}); err != nil {
		return fmt.Errorf("DeleteSnapshot: %w", err)
	}
	return nil
}
func (c *Client) Rollback(ctx context.Context, podUID, keyframeID string) error {
	if podUID == "" || keyframeID == "" {
		return fmt.Errorf("Rollback: pod uid and keyframe id are required")
	}
	if _, err := c.rpc.Rollback(ctx, &driverapi.RollbackRequest{PodUid: podUID, KeyframeId: keyframeID}); err != nil {
		return fmt.Errorf("Rollback: %w", err)
	}
	return nil
}
func (c *Client) PrepareFork(ctx context.Context, req *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error) {
	if req == nil || req.GetCount() < 1 || req.GetPlacement() == "" || req.Source == nil {
		return nil, fmt.Errorf("PrepareFork: count, placement, and source are required")
	}
	resp, err := c.rpc.PrepareFork(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("PrepareFork: %w", err)
	}
	if resp.GetCutAt() == nil || len(resp.GetPatches()) != int(req.GetCount()) {
		return nil, fmt.Errorf("PrepareFork response needs a cut time and %d patches", req.GetCount())
	}
	for i, patch := range resp.GetPatches() {
		if patch.GetName() == "" || patch.GetNodeName() == "" {
			return nil, fmt.Errorf("PrepareFork patch %d is missing a name or node", i)
		}
	}
	return resp, nil
}
func (c *Client) PostFork(ctx context.Context, podUID string, fixups *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error) {
	if podUID == "" || fixups == nil {
		return nil, fmt.Errorf("PostFork: pod uid and fixups are required")
	}
	resp, err := c.rpc.PostFork(ctx, &driverapi.PostForkRequest{PodUid: podUID, Fixups: fixups})
	if err != nil {
		return nil, fmt.Errorf("PostFork: %w", err)
	}
	if resp.GetApplied() == nil {
		return nil, fmt.Errorf("PostFork response has no applied fix-ups")
	}
	return resp.GetApplied(), nil
}
func (c *Client) ReplicaAdd(ctx context.Context, podUID, stagingDir, targetNode string) (string, string, error) {
	if podUID == "" || stagingDir == "" || targetNode == "" {
		return "", "", fmt.Errorf("ReplicaAdd: pod uid, staging dir, and target node are required")
	}
	resp, err := c.rpc.ReplicaAdd(ctx, &driverapi.ReplicaAddRequest{PodUid: podUID, StagingDir: stagingDir, TargetNode: targetNode})
	if err != nil {
		return "", "", fmt.Errorf("ReplicaAdd: %w", err)
	}
	if resp.GetKeyframeId() == "" || resp.GetContentDigest() == "" {
		return "", "", fmt.Errorf("ReplicaAdd response is missing a keyframe or digest")
	}
	return resp.GetKeyframeId(), resp.GetContentDigest(), nil
}
func (c *Client) ReplicaDelta(ctx context.Context, podUID, keyframeID, stagingDir string) (int64, string, error) {
	if podUID == "" || keyframeID == "" || stagingDir == "" {
		return 0, "", fmt.Errorf("ReplicaDelta: pod uid, keyframe id, and staging dir are required")
	}
	resp, err := c.rpc.ReplicaDelta(ctx, &driverapi.ReplicaDeltaRequest{PodUid: podUID, KeyframeId: keyframeID, StagingDir: stagingDir})
	if err != nil {
		return 0, "", fmt.Errorf("ReplicaDelta: %w", err)
	}
	if resp.GetDeltaBytes() <= 0 || resp.GetContentDigest() == "" {
		return 0, "", fmt.Errorf("ReplicaDelta response is missing bytes or a digest")
	}
	return resp.GetDeltaBytes(), resp.GetContentDigest(), nil
}
func (c *Client) ExportBundle(ctx context.Context, keyframeID, stagingDir string) (string, int64, error) {
	if keyframeID == "" || stagingDir == "" {
		return "", 0, fmt.Errorf("ExportBundle: keyframe id and staging dir are required")
	}
	resp, err := c.rpc.ExportBundle(ctx, &driverapi.ExportBundleRequest{KeyframeId: keyframeID, StagingDir: stagingDir})
	if err != nil {
		if status.Code(err) == codes.Unavailable && strings.Contains(err.Error(), "still running") {
			return "", 0, err
		}
		if timedOut(err) {
			return "", 0, status.Error(codes.Unavailable, "ExportBundle: still running")
		}
		return "", 0, fmt.Errorf("ExportBundle: %w", err)
	}
	if resp.GetContentDigest() == "" || resp.GetBytes() <= 0 {
		return "", 0, fmt.Errorf("ExportBundle response is missing a digest or bytes")
	}
	return resp.GetContentDigest(), resp.GetBytes(), nil
}
func (c *Client) ImportBundle(ctx context.Context, stagingDir, digest string) (string, string, error) {
	if stagingDir == "" || digest == "" {
		return "", "", fmt.Errorf("ImportBundle: staging dir and digest are required")
	}
	resp, err := c.rpc.ImportBundle(ctx, &driverapi.ImportBundleRequest{StagingDir: stagingDir, ContentDigest: digest})
	if err != nil {
		if status.Code(err) == codes.Unavailable && strings.Contains(err.Error(), "still running") {
			return "", "", err
		}
		if timedOut(err) {
			return "", "", status.Error(codes.Unavailable, "ImportBundle: still running")
		}
		return "", "", fmt.Errorf("ImportBundle: %w", err)
	}
	if resp.GetKeyframeId() == "" || resp.GetCpuPool() == "" {
		return "", "", fmt.Errorf("ImportBundle response is missing a keyframe or cpu pool")
	}
	return resp.GetKeyframeId(), resp.GetCpuPool(), nil
}
func (c *Client) PodIdentity(ctx context.Context, podUID string) (string, string, error) {
	if podUID == "" {
		return "", "", fmt.Errorf("PodIdentity: pod uid is required")
	}
	resp, err := c.rpc.PodIdentity(ctx, &driverapi.PodIdentityRequest{PodUid: podUID})
	if err != nil {
		return "", "", fmt.Errorf("PodIdentity: %w", err)
	}
	if resp.GetSandboxId() == "" || resp.GetPodNetns() == "" {
		return "", "", fmt.Errorf("PodIdentity response is missing a sandbox id or netns")
	}
	return resp.GetSandboxId(), resp.GetPodNetns(), nil
}
func (c *Client) ReplicateFork(ctx context.Context, keyframeID, sandboxID, podUID, podNamespace, podNetns string) error {
	if keyframeID == "" || sandboxID == "" || podUID == "" || podNamespace == "" || podNetns == "" {
		return fmt.Errorf("ReplicateFork: keyframe, sandbox id, pod uid, namespace, and netns are required")
	}
	resp, err := c.rpc.ReplicateFork(ctx, &driverapi.ReplicateForkRequest{KeyframeId: keyframeID, SandboxId: sandboxID, PodUid: podUID, PodNamespace: podNamespace, PodNetns: podNetns})
	if err != nil {
		return fmt.Errorf("ReplicateFork: %w", err)
	}
	if resp.GetVmId() == "" {
		return fmt.Errorf("ReplicateFork response is missing a vm id")
	}
	return nil
}

type UsageReading struct {
	SandboxSeconds     int64
	SnapshotGibSeconds int64
	ReplicaGibSeconds  int64
	State              string
	Disk               *int64
	Egress             *int64
}

func (c *Client) Usage(ctx context.Context, podUID string) (UsageReading, error) {
	if podUID == "" {
		return UsageReading{}, fmt.Errorf("Usage: pod uid is required")
	}
	resp, err := c.rpc.Usage(ctx, &driverapi.UsageRequest{PodUid: podUID})
	if status.Code(err) == codes.NotFound {
		return UsageReading{}, fmt.Errorf("Usage: %w", ErrNotMetered)
	}
	if err != nil {
		return UsageReading{}, fmt.Errorf("Usage: %w", err)
	}
	if resp.GetState() != "Running" && resp.GetState() != "Paused" {
		return UsageReading{}, fmt.Errorf("Usage state %q is not Running or Paused", resp.GetState())
	}
	if resp.GetSandboxSeconds() < 0 || resp.GetSnapshotGibSeconds() < 0 || resp.GetReplicaGibSeconds() < 0 {
		return UsageReading{}, fmt.Errorf("Usage counters must not be negative")
	}
	disk, err := usageCounter(resp.GetDiskStatus(), resp.GetSandboxDiskGibSeconds(), "disk_unavailable")
	if err != nil {
		return UsageReading{}, fmt.Errorf("Usage disk: %w", err)
	}
	egress, err := usageCounter(resp.GetEgressStatus(), resp.GetSandboxEgressBytes(), "egress_unavailable")
	if err != nil {
		return UsageReading{}, fmt.Errorf("Usage egress: %w", err)
	}
	return UsageReading{
		SandboxSeconds: resp.GetSandboxSeconds(), SnapshotGibSeconds: resp.GetSnapshotGibSeconds(),
		ReplicaGibSeconds: resp.GetReplicaGibSeconds(), State: resp.GetState(), Disk: disk, Egress: egress,
	}, nil
}
func usageCounter(status string, value int64, unavailable string) (*int64, error) {
	switch status {
	case "measured":
		if value < 0 {
			return nil, fmt.Errorf("measured counter is negative")
		}
		return &value, nil
	case unavailable:
		if value != 0 {
			return nil, fmt.Errorf("%s reported counter %d", unavailable, value)
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("status %q is not measured or %s", status, unavailable)
	}
}
func (c *Client) Driver() driverapi.DriverClient {
	return c.rpc
}

func timedOut(err error) bool {
	return status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded)
}
