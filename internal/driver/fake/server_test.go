// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package fake

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Katakate/k7/internal/driver/client"
	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testConfig() Config {
	return Config{
		RuntimeClass: "k7-fc",
		CPUPool:      "fake",
		NodeName:     "node-a",
		Capabilities: []string{"pause", "snapshot", "rollback", "fork-live", "fork-snapshot", "fork-cross-node", "replicate", "snapshot-export"},
	}
}

func start(t *testing.T) driverapi.DriverClient {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "fake.sock")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() {
		errCh <- Serve(ctx, socket, "127.0.0.1:0", testConfig())
	}()
	// Serve binds the socket before it returns, but the goroutine races
	// the dial. Retry until the socket accepts or Serve fails.
	c, err := client.Dial(socket)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		select {
		case err := <-errCh:
			t.Fatalf("fake driver exited: %v", err)
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := c.GetCapabilities(ctx)
		cancel()
		if err == nil {
			return c.Driver()
		}
		last = err
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("fake driver did not answer GetCapabilities: %v", last)
	return nil
}

func TestConfigRejectsUnknownCapability(t *testing.T) {
	cfg := testConfig()
	cfg.Capabilities = []string{"migrate"}
	if _, err := New(cfg); err == nil {
		t.Fatal("migrate is not an RPC this driver performs")
	}
	cfg.Capabilities = nil
	if _, err := New(cfg); err == nil {
		t.Fatal("empty capabilities must be rejected")
	}
}

func TestGetCapabilities(t *testing.T) {
	rpc := start(t)
	resp, err := rpc.GetCapabilities(context.Background(), &driverapi.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetRuntimes()) != 1 {
		t.Fatalf("runtimes: got %d", len(resp.GetRuntimes()))
	}
	rt := resp.GetRuntimes()[0]
	if rt.GetRuntimeClass() != "k7-fc" || rt.GetCpuPool() != "fake" {
		t.Fatalf("runtime: %+v", rt)
	}
	if len(rt.GetCapabilities()) != len(testConfig().Capabilities) {
		t.Fatalf("capabilities: %v", rt.GetCapabilities())
	}
}

func TestPauseResume(t *testing.T) {
	rpc := start(t)
	ctx := context.Background()
	if _, err := rpc.Resume(ctx, &driverapi.ResumeRequest{PodUid: "pod-1"}); status.Code(err) != codes.NotFound {
		t.Fatalf("resume unknown: %v", err)
	}
	if _, err := rpc.Pause(ctx, &driverapi.PauseRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("pause without uid: %v", err)
	}
	if _, err := rpc.Pause(ctx, &driverapi.PauseRequest{PodUid: "pod-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.Resume(ctx, &driverapi.ResumeRequest{PodUid: "pod-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.Resume(ctx, &driverapi.ResumeRequest{PodUid: "pod-1"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("second resume: %v", err)
	}
}

func TestSnapshotRollbackDelete(t *testing.T) {
	rpc := start(t)
	ctx := context.Background()
	created, err := rpc.CreateSnapshot(ctx, &driverapi.CreateSnapshotRequest{PodUid: "pod-1"})
	if err != nil {
		t.Fatal(err)
	}
	if created.GetKeyframeId() == "" || created.GetContentDigest() == "" || created.GetCpuPool() != "fake" {
		t.Fatalf("snapshot: %+v", created)
	}
	if created.GetMemoryBytes() != SnapshotMemoryBytes || created.GetDiskBytes() != SnapshotDiskBytes {
		t.Fatalf("sizes: %+v", created)
	}
	if _, err := rpc.Rollback(ctx, &driverapi.RollbackRequest{PodUid: "missing", KeyframeId: created.GetKeyframeId()}); status.Code(err) != codes.NotFound {
		t.Fatalf("rollback missing sandbox: %v", err)
	}
	if _, err := rpc.Rollback(ctx, &driverapi.RollbackRequest{PodUid: "pod-1", KeyframeId: created.GetKeyframeId()}); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.DeleteSnapshot(ctx, &driverapi.DeleteSnapshotRequest{KeyframeId: created.GetKeyframeId()}); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.DeleteSnapshot(ctx, &driverapi.DeleteSnapshotRequest{KeyframeId: created.GetKeyframeId()}); status.Code(err) != codes.NotFound {
		t.Fatalf("second delete: %v", err)
	}
}

func TestPrepareForkAndPostFork(t *testing.T) {
	rpc := start(t)
	ctx := context.Background()
	if _, err := rpc.Pause(ctx, &driverapi.PauseRequest{PodUid: "src"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.PrepareFork(ctx, &driverapi.PrepareForkRequest{Count: 0, Placement: "SameNode", Source: &driverapi.PrepareForkRequest_PodUid{PodUid: "src"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("count 0: %v", err)
	}
	live, err := rpc.PrepareFork(ctx, &driverapi.PrepareForkRequest{
		Count:     3,
		Placement: "SameNode",
		Source:    &driverapi.PrepareForkRequest_PodUid{PodUid: "src"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(live.GetPatches()) != 3 || live.GetCutAt() == nil {
		t.Fatalf("live fork: %+v", live)
	}
	for i, patch := range live.GetPatches() {
		if patch.GetNodeName() != "node-a" {
			t.Fatalf("patch %d node: %s", i, patch.GetNodeName())
		}
		if patch.GetAnnotations()["k7.katakate.org/fork-of"] != "src" {
			t.Fatalf("patch %d source: %v", i, patch.GetAnnotations())
		}
	}
	snap, err := rpc.CreateSnapshot(ctx, &driverapi.CreateSnapshotRequest{PodUid: "src"})
	if err != nil {
		t.Fatal(err)
	}
	fromSnap, err := rpc.PrepareFork(ctx, &driverapi.PrepareForkRequest{
		Count:     1,
		Placement: "Spread",
		Source:    &driverapi.PrepareForkRequest_KeyframeId{KeyframeId: snap.GetKeyframeId()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if fromSnap.GetCutAt() == nil || len(fromSnap.GetPatches()) != 1 {
		t.Fatalf("snapshot fork: %+v", fromSnap)
	}
	if _, err := rpc.PostFork(ctx, &driverapi.PostForkRequest{PodUid: "child"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("postfork without fixups: %v", err)
	}
	applied, err := rpc.PostFork(ctx, &driverapi.PostForkRequest{
		PodUid: "child",
		Fixups: &driverapi.PostForkFixups{ReseedRng: true, Hook: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !applied.GetApplied().GetReseedRng() || applied.GetApplied().GetRegenerateMachineId() || !applied.GetApplied().GetHook() {
		t.Fatalf("applied: %+v", applied.GetApplied())
	}
}

func TestReplicasAndBundle(t *testing.T) {
	rpc := start(t)
	ctx := context.Background()
	if _, err := rpc.Pause(ctx, &driverapi.PauseRequest{PodUid: "src"}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if _, err := rpc.ReplicaAdd(ctx, &driverapi.ReplicaAddRequest{PodUid: "src", StagingDir: filepath.Join(dir, "missing"), TargetNode: "node-b"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing staging dir: %v", err)
	}
	added, err := rpc.ReplicaAdd(ctx, &driverapi.ReplicaAddRequest{PodUid: "src", StagingDir: dir, TargetNode: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "replica-add.json")); err != nil {
		t.Fatal(err)
	}
	delta, err := rpc.ReplicaDelta(ctx, &driverapi.ReplicaDeltaRequest{PodUid: "src", KeyframeId: added.GetKeyframeId(), StagingDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if delta.GetDeltaBytes() == 0 || delta.GetContentDigest() == "" {
		t.Fatalf("delta: %+v", delta)
	}
	rebased, err := rpc.ReplicaRebase(ctx, &driverapi.ReplicaRebaseRequest{KeyframeId: added.GetKeyframeId(), StagingDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	exported, err := rpc.ExportBundle(ctx, &driverapi.ExportBundleRequest{KeyframeId: rebased.GetKeyframeId(), StagingDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.ImportBundle(ctx, &driverapi.ImportBundleRequest{StagingDir: dir, ContentDigest: "sha256:nope"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("bad digest: %v", err)
	}
	imported, err := rpc.ImportBundle(ctx, &driverapi.ImportBundleRequest{StagingDir: dir, ContentDigest: exported.GetContentDigest()})
	if err != nil {
		t.Fatal(err)
	}
	if imported.GetCpuPool() != "fake" || imported.GetKeyframeId() == "" {
		t.Fatalf("import: %+v", imported)
	}
	if _, err := rpc.ReplicaRemove(ctx, &driverapi.ReplicaRemoveRequest{KeyframeId: added.GetKeyframeId(), Node: "node-b"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.ReplicaRemove(ctx, &driverapi.ReplicaRemoveRequest{KeyframeId: added.GetKeyframeId(), Node: "node-b"}); status.Code(err) != codes.NotFound {
		t.Fatalf("second remove: %v", err)
	}
}

func TestPodIdentityFailsWhenMissingAndReturnsBootIdentity(t *testing.T) {
	impl, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := impl.PodIdentity(t.Context(), &driverapi.PodIdentityRequest{PodUid: "pod-2"}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing identity: %v", err)
	}
	if err := impl.Boot("pod-2", nil); err != nil {
		t.Fatal(err)
	}
	got, err := impl.PodIdentity(t.Context(), &driverapi.PodIdentityRequest{PodUid: "pod-2"})
	if err != nil || got.GetSandboxId() != "sandbox-pod-2" || got.GetPodNetns() != "/var/run/netns/pod-2" {
		t.Fatalf("boot identity %+v %v", got, err)
	}
}

func TestUsageWindow(t *testing.T) {
	rpc := start(t)
	ctx := context.Background()
	if _, err := rpc.Usage(ctx, &driverapi.UsageRequest{PodUid: "pod-1"}); status.Code(err) != codes.NotFound {
		t.Fatalf("usage unknown: %v", err)
	}
	if _, err := rpc.Pause(ctx, &driverapi.PauseRequest{PodUid: "pod-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.CreateSnapshot(ctx, &driverapi.CreateSnapshotRequest{PodUid: "pod-1"}); err != nil {
		t.Fatal(err)
	}
	first, err := rpc.Usage(ctx, &driverapi.UsageRequest{PodUid: "pod-1"})
	if err != nil {
		t.Fatal(err)
	}
	if first.GetState() != "Paused" || first.GetSandboxSeconds() == 0 || first.GetSnapshotGibSeconds() == 0 {
		t.Fatalf("first usage: %+v", first)
	}
	if first.GetDiskStatus() != "disk_unavailable" || first.GetSandboxDiskGibSeconds() != 0 {
		t.Fatalf("disk was reported as measured: %+v", first)
	}
	if first.GetEgressStatus() != "egress_unavailable" || first.GetSandboxEgressBytes() != 0 {
		t.Fatalf("egress was reported as measured: %+v", first)
	}
	second, err := rpc.Usage(ctx, &driverapi.UsageRequest{PodUid: "pod-1"})
	if err != nil {
		t.Fatal(err)
	}
	if second.GetSandboxSeconds() != 0 || second.GetSnapshotGibSeconds() != 0 {
		t.Fatalf("window did not reset: %+v", second)
	}
}
