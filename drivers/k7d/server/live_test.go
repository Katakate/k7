// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

//go:build k7dlive

package server

import (
	"os"
	"strings"
	"testing"

	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestLiveDaemon runs the 15 RPCs against a k7d built from the fixture
// commit. Unpublished ops must be refused by name. A missing sandbox is
// recorded; a request the schema or the daemon rejects as an unknown op
// fails the test. Set K7D_SOCKET, and K7D_POD_UID when a sandbox exists.
func TestLiveDaemon(t *testing.T) {
	socket := os.Getenv("K7D_SOCKET")
	if socket == "" {
		socket = "/run/k7d/k7d.sock"
	}
	pod := os.Getenv("K7D_POD_UID")
	if pod == "" {
		pod = "00000000-0000-0000-0000-000000000000"
	}
	srv := &Server{K7dSocket: socket, RuntimeClass: "k7", Backend: "native", CPUPool: "live", NodeName: "live", ExportRoot: "/var/lib/k7d/exports"}
	staging := "/run/k7/staging/live"

	caps, err := srv.GetCapabilities(t.Context(), &driverapi.GetCapabilitiesRequest{})
	record(t, "GetCapabilities", err)
	if err != nil {
		t.Fatal("hello or capabilities failed")
	}
	t.Logf("GetCapabilities runtimes=%d", len(caps.GetRuntimes()))

	_, err = srv.Pause(t.Context(), &driverapi.PauseRequest{PodUid: pod})
	record(t, "Pause", err)
	liveOK(t, "Pause", err)

	_, err = srv.Resume(t.Context(), &driverapi.ResumeRequest{PodUid: pod})
	record(t, "Resume", err)
	liveOK(t, "Resume", err)

	snap, err := srv.CreateSnapshot(t.Context(), &driverapi.CreateSnapshotRequest{PodUid: pod})
	record(t, "CreateSnapshot", err)
	liveOK(t, "CreateSnapshot", err)
	key := snap.GetKeyframeId()
	if key == "" {
		key = "snap-0123456789abcdef"
	}

	_, err = srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: key})
	record(t, "DeleteSnapshot", err)
	liveOK(t, "DeleteSnapshot", err)

	_, err = srv.Rollback(t.Context(), &driverapi.RollbackRequest{PodUid: pod, KeyframeId: key})
	record(t, "Rollback", err)
	liveOK(t, "Rollback", err)

	fork, err := srv.PrepareFork(t.Context(), &driverapi.PrepareForkRequest{
		Source: &driverapi.PrepareForkRequest_PodUid{PodUid: pod}, Count: 1, Placement: "SameNode",
	})
	record(t, "PrepareFork", err)
	liveOK(t, "PrepareFork", err)
	if err == nil {
		t.Logf("PrepareFork patches=%d", len(fork.GetPatches()))
	}

	_, err = srv.PostFork(t.Context(), &driverapi.PostForkRequest{PodUid: pod, Fixups: &driverapi.PostForkFixups{Hook: true}})
	record(t, "PostFork", err)
	liveOK(t, "PostFork", err)

	_, err = srv.ReplicaAdd(t.Context(), &driverapi.ReplicaAddRequest{PodUid: pod, StagingDir: staging, TargetNode: "other"})
	record(t, "ReplicaAdd", err)
	refused(t, "ReplicaAdd", "replica_add", err)

	_, err = srv.ReplicaDelta(t.Context(), &driverapi.ReplicaDeltaRequest{PodUid: pod, KeyframeId: key, StagingDir: staging})
	record(t, "ReplicaDelta", err)
	refused(t, "ReplicaDelta", "replica_delta", err)

	_, err = srv.ReplicaRebase(t.Context(), &driverapi.ReplicaRebaseRequest{KeyframeId: key, StagingDir: staging})
	record(t, "ReplicaRebase", err)
	refused(t, "ReplicaRebase", "replica_rebase", err)

	_, err = srv.ReplicaRemove(t.Context(), &driverapi.ReplicaRemoveRequest{KeyframeId: key, Node: "other"})
	record(t, "ReplicaRemove", err)
	refused(t, "ReplicaRemove", "replica_remove", err)

	exported, err := srv.ExportBundle(t.Context(), &driverapi.ExportBundleRequest{KeyframeId: key, StagingDir: staging})
	record(t, "ExportBundle", err)
	liveOK(t, "ExportBundle", err)
	if err == nil {
		t.Logf("ExportBundle bytes=%d", exported.GetBytes())
	}

	_, err = srv.ImportBundle(t.Context(), &driverapi.ImportBundleRequest{StagingDir: staging, ContentDigest: "sha256:aa"})
	record(t, "ImportBundle", err)
	liveOK(t, "ImportBundle", err)

	_, err = srv.Usage(t.Context(), &driverapi.UsageRequest{PodUid: pod})
	record(t, "Usage", err)
	liveOK(t, "Usage", err)
}

func record(t *testing.T, name string, err error) {
	t.Helper()
	if err == nil {
		t.Logf("%s ok", name)
		return
	}
	t.Logf("%s %s %s", name, status.Code(err), err.Error())
}

func liveOK(t *testing.T, name string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	msg := err.Error()
	if strings.Contains(msg, "request:") || strings.Contains(msg, "unknown variant") || strings.Contains(msg, "daemon has no") {
		t.Errorf("%s was refused as an unknown or invalid op: %s", name, msg)
	}
}

func refused(t *testing.T, name, op string, err error) {
	t.Helper()
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), op) {
		t.Errorf("%s: %v", name, err)
	}
}
