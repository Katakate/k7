// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Katakate/k7/drivers/k7d/wire"
	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRPCsReplayGoldenFixtures(t *testing.T) {
	tape := &tape{}
	path := tape.serve(t)
	exportRoot := t.TempDir()
	hold := filepath.Join(exportRoot, "snap-0123456789abcdef")
	if err := os.Mkdir(hold, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hold, "manifest.json"), []byte(`{"snapshot_id":"snap-0123456789abcdef"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	srv := &Server{K7dSocket: path, RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: exportRoot}
	caps, err := srv.GetCapabilities(t.Context(), &driverapi.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	names := caps.GetRuntimes()[0].GetCapabilities()
	if caps.GetRuntimes()[0].GetCpuPool() != "pool-a" || !slices.Contains(names, "pause") || slices.Contains(names, "dilation") {
		t.Fatalf("capabilities %v", caps.GetRuntimes()[0])
	}
	if _, err := srv.Pause(t.Context(), &driverapi.PauseRequest{PodUid: "pod-1", Pod: []byte(`{"metadata":{"uid":"pod-1"}}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Resume(t.Context(), &driverapi.ResumeRequest{PodUid: "pod-1"}); err != nil {
		t.Fatal(err)
	}
	snap, err := srv.CreateSnapshot(t.Context(), &driverapi.CreateSnapshotRequest{PodUid: "pod-1"})
	if err != nil {
		t.Fatal(err)
	}
	if snap.GetKeyframeId() != "snap-0123456789abcdef" || snap.GetMemoryBytes() != 4096 || snap.GetDiskBytes() != 8192 || snap.GetCpuPool() != "pool-a" {
		t.Fatalf("snapshot %+v", snap)
	}
	if !strings.HasPrefix(snap.GetContentDigest(), "sha256:") {
		t.Fatal(snap.GetContentDigest())
	}
	if _, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: snap.GetKeyframeId()}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Rollback(t.Context(), &driverapi.RollbackRequest{PodUid: "pod-1", KeyframeId: snap.GetKeyframeId()}); err != nil {
		t.Fatal(err)
	}
	fork, err := srv.PrepareFork(t.Context(), &driverapi.PrepareForkRequest{
		Source: &driverapi.PrepareForkRequest_PodUid{PodUid: "pod-1"}, Count: 2, Placement: "SameNode",
		PostFork: &driverapi.PostForkFixups{ReseedRng: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if fork.GetCutAt().AsTime().Unix() != 1700000000 || len(fork.GetPatches()) != 2 {
		t.Fatalf("fork %+v", fork)
	}
	if fork.GetPatches()[0].GetNodeName() != "node-a" || fork.GetPatches()[0].GetAnnotations()["k7.katakate.org/resume"] != snap.GetKeyframeId() {
		t.Fatalf("patch %+v", fork.GetPatches()[0])
	}
	if fork.GetPatches()[0].GetAnnotations()["k7.katakate.org/reseed-rng"] != "true" {
		t.Fatal(fork.GetPatches()[0].GetAnnotations())
	}
	fromSnap, err := srv.PrepareFork(t.Context(), &driverapi.PrepareForkRequest{
		Source: &driverapi.PrepareForkRequest_KeyframeId{KeyframeId: snap.GetKeyframeId()}, Count: 1, Placement: "Spread",
	})
	if err != nil || fromSnap.GetCutAt().AsTime().Unix() != 1700000000 {
		t.Fatalf("snapshot fork %+v %v", fromSnap, err)
	}
	exported, err := srv.ExportBundle(t.Context(), &driverapi.ExportBundleRequest{KeyframeId: snap.GetKeyframeId(), StagingDir: staging})
	if err != nil {
		t.Fatal(err)
	}
	if exported.GetContentDigest() != snap.GetContentDigest() || exported.GetBytes() != 4096+8192 {
		t.Fatalf("export %+v", exported)
	}
	if _, err := os.Stat(filepath.Join(staging, "manifest.json")); err != nil {
		t.Fatalf("export hold was not copied: %v", err)
	}
	if _, err := srv.ReplicateFork(t.Context(), &driverapi.ReplicateForkRequest{KeyframeId: snap.GetKeyframeId(), SandboxId: "sandbox-1", PodUid: "pod-uid-1", PodNamespace: "labs", PodNetns: "/var/run/netns/fork-1"}); err != nil {
		t.Fatal(err)
	}
	if req := tape.request("replicate_fork"); req["sandbox_id"] != "sandbox-1" || req["pod_netns"] != "/var/run/netns/fork-1" {
		t.Fatalf("replicate fork request %v", req)
	}
	incoming := bundleDir(t, snap.GetContentDigest())
	imported, err := srv.ImportBundle(t.Context(), &driverapi.ImportBundleRequest{StagingDir: incoming, ContentDigest: snap.GetContentDigest()})
	if err != nil {
		t.Fatal(err)
	}
	if imported.GetKeyframeId() != snap.GetKeyframeId() || imported.GetCpuPool() != "pool-a" {
		t.Fatalf("import %+v", imported)
	}
	post, err := srv.PostFork(t.Context(), &driverapi.PostForkRequest{PodUid: "pod-1", Fixups: &driverapi.PostForkFixups{Hook: true}})
	if err != nil || !post.GetApplied().GetHook() || !post.GetApplied().GetReseedRng() || !post.GetApplied().GetRegenerateMachineId() {
		t.Fatalf("post fork %+v %v", post, err)
	}
	if req := tape.request("sandbox_post_fork"); req["pod_uid"] != "pod-1" || req["sandbox_id"] != nil {
		t.Fatalf("post fork request %v", req)
	}
	first, err := srv.Usage(t.Context(), &driverapi.UsageRequest{PodUid: "pod-uid-1"})
	if err != nil || first.GetState() != "Running" || first.GetSandboxSeconds() != 0 || first.GetDiskStatus() != "disk_unavailable" || first.GetEgressStatus() != "egress_unavailable" {
		t.Fatalf("first usage %+v %v", first, err)
	}
	srv.meters["pod-uid-1"].at = srv.meters["pod-uid-1"].at.Add(-10 * time.Second)
	srv.meters["pod-uid-1"].cpuNS -= 1e9
	usage, err := srv.Usage(t.Context(), &driverapi.UsageRequest{PodUid: "pod-uid-1"})
	// 10 s of 64 MiB private plus 192 MiB shared is 2.5 GiB-s; the half carries over.
	if err != nil || usage.GetSandboxSeconds() != 10 || usage.GetSandboxVcpuSeconds() != 1 || usage.GetSandboxMemoryGibSeconds() != 2 || srv.meters["pod-uid-1"].memBytes != 1<<29 {
		t.Fatalf("usage %+v %v", usage, err)
	}
	if req := tape.request("usage"); req["pod_uid"] != nil || req["sandbox_id"] != nil {
		t.Fatalf("usage request %v", req)
	}
	if _, err := srv.Usage(t.Context(), &driverapi.UsageRequest{PodUid: "pod-2"}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown pod: %v", err)
	}
	ops := tape.snapshot()
	if ops[0] != "hello" || !slices.Contains(ops, "sandbox_pause") || !slices.Contains(ops, "snapshot_export") || !slices.Contains(ops, "snapshot_export_release") || !slices.Contains(ops, "snapshot_import") || !slices.Contains(ops, "replicate_fork") {
		t.Fatalf("ops %v", ops)
	}
	pause := tape.request("sandbox_pause")
	golden, _ := readFixture(t, "sandbox_pause")
	if len(pause) != len(golden) || pause["pod_uid"] != "pod-1" || pause["sandbox_id"] != nil || pause["pod"] == nil {
		t.Fatalf("pause request %v", pause)
	}
	if err := wire.ValidateRequest(pause); err != nil {
		t.Fatal(err)
	}
	cut := tape.request("sandbox_snapshot")
	raw, err := json.Marshal(cut)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "before-write") || strings.Contains(string(raw), "episode") || strings.Contains(string(raw), "sandbox-1") {
		t.Fatalf("snapshot request %s", raw)
	}
	if err := wire.ValidateRequest(cut); err != nil {
		t.Fatal(err)
	}
	if tape.request("snapshot_import")["dir"] != incoming {
		t.Fatalf("import request %v", tape.request("snapshot_import"))
	}
	if err := wire.ValidateRequest(tape.request("hello")); err != nil {
		t.Fatal(err)
	}
}

func bundleDir(t *testing.T, digest string) string {
	t.Helper()
	dir := t.TempDir()
	raw := []byte(`{"record":{"content_digest":"` + digest + `"}}`)
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestImportBundleRefusesAnotherBundle(t *testing.T) {
	tape := &tape{}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a"}
	_, err := srv.ImportBundle(t.Context(), &driverapi.ImportBundleRequest{StagingDir: bundleDir(t, "sha256:other"), ContentDigest: "sha256:mine"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "sha256:other") {
		t.Fatalf("foreign bundle: %v", err)
	}
	if ops := tape.snapshot(); slices.Contains(ops, "snapshot_import") {
		t.Fatalf("a foreign bundle reached k7d: %v", ops)
	}
}

func TestImportRunsAgainAfterAFailureAndAfterADelete(t *testing.T) {
	tape := &tape{fail: map[string]bool{"snapshot_import": true}}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: t.TempDir()}
	dir := bundleDir(t, "sha256:mine")
	load := func() (string, error) {
		out, err := srv.ImportBundle(t.Context(), &driverapi.ImportBundleRequest{StagingDir: dir, ContentDigest: "sha256:mine"})
		return out.GetKeyframeId(), err
	}
	if _, err := load(); err == nil {
		t.Fatal("the failed import succeeded")
	}
	tape.mu.Lock()
	tape.fail = nil
	tape.mu.Unlock()
	id, err := load()
	if err != nil {
		t.Fatalf("import after a failure: %v", err)
	}
	if _, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := load(); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, op := range tape.snapshot() {
		if op == "snapshot_import" {
			n++
		}
	}
	if n != 3 {
		t.Fatalf("snapshot_import ran %d times, want 3", n)
	}
}

func TestDeleteSnapshotReleasesTheExportHoldFirst(t *testing.T) {
	tape := &tape{}
	exportRoot := t.TempDir()
	hold := filepath.Join(exportRoot, "snap-held")
	if err := os.Mkdir(hold, 0o755); err != nil {
		t.Fatal(err)
	}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: exportRoot}
	if _, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: "snap-held"}); err != nil {
		t.Fatal(err)
	}
	ops := tape.snapshot()
	rel, del := -1, -1
	for i, op := range ops {
		if op == "snapshot_export_release" {
			rel = i
		}
		if op == "sandbox_snapshot_delete" {
			del = i
		}
	}
	if rel < 0 || del < 0 || rel > del {
		t.Fatalf("release before delete: %v", ops)
	}
}

func TestDeleteSnapshotSkipsReleaseWhenNoHoldExists(t *testing.T) {
	tape := &tape{}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: t.TempDir()}
	if _, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: "snap-free"}); err != nil {
		t.Fatal(err)
	}
	if ops := tape.snapshot(); slices.Contains(ops, "snapshot_export_release") || !slices.Contains(ops, "sandbox_snapshot_delete") {
		t.Fatalf("ops %v", ops)
	}
}

func TestDeleteSnapshotKeepsTheHoldWhenReleaseFails(t *testing.T) {
	tape := &tape{fail: map[string]bool{"snapshot_export_release": true}}
	exportRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(exportRoot, "snap-held"), 0o755); err != nil {
		t.Fatal(err)
	}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: exportRoot}
	_, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: "snap-held"})
	if err == nil || !strings.Contains(err.Error(), "snapshot_export_release") {
		t.Fatalf("release failure: %v", err)
	}
	if ops := tape.snapshot(); slices.Contains(ops, "sandbox_snapshot_delete") {
		t.Fatalf("deleted while the hold remained: %v", ops)
	}
}

func TestDeletingASnapshotThatIsGoneIsNotFound(t *testing.T) {
	tape := &tape{fail: map[string]bool{"sandbox_snapshot_delete": true}, text: "no such snapshot: snap-gone"}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: t.TempDir()}
	if _, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: "snap-gone"}); status.Code(err) != codes.NotFound {
		t.Fatalf("err = %v, want NotFound", err)
	}
}

func TestMissingOpsAreNamed(t *testing.T) {
	tape := &tape{}
	path := tape.serve(t)
	srv := &Server{K7dSocket: path, RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a"}
	checks := []struct {
		op  string
		err error
	}{
		{"replica_add", call(func() error {
			_, err := srv.ReplicaAdd(t.Context(), &driverapi.ReplicaAddRequest{PodUid: "pod-1", StagingDir: "/run/k7/staging", TargetNode: "node-b"})
			return err
		})},
		{"replica_delta", call(func() error {
			_, err := srv.ReplicaDelta(t.Context(), &driverapi.ReplicaDeltaRequest{PodUid: "pod-1", KeyframeId: "snap", StagingDir: "/run/k7/staging"})
			return err
		})},
		{"replica_rebase", call(func() error {
			_, err := srv.ReplicaRebase(t.Context(), &driverapi.ReplicaRebaseRequest{KeyframeId: "snap", StagingDir: "/run/k7/staging"})
			return err
		})},
		{"replica_remove", call(func() error {
			_, err := srv.ReplicaRemove(t.Context(), &driverapi.ReplicaRemoveRequest{KeyframeId: "snap", Node: "node-b"})
			return err
		})},
	}
	for _, check := range checks {
		if status.Code(check.err) != codes.FailedPrecondition || !strings.Contains(check.err.Error(), check.op) {
			t.Fatalf("%s: %v", check.op, check.err)
		}
	}
	for _, op := range tape.snapshot() {
		if op != "hello" {
			t.Fatalf("sent %s for a missing op", op)
		}
	}
}

func TestDaemonErrorNamesTheOp(t *testing.T) {
	tape := &tape{fail: map[string]bool{"sandbox_pause": true}}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a"}
	_, err := srv.Pause(t.Context(), &driverapi.PauseRequest{PodUid: "pod-1"})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "sandbox_pause") {
		t.Fatal(err)
	}
	if ops := tape.snapshot(); len(ops) != 2 || ops[0] != "hello" || ops[1] != "sandbox_pause" {
		t.Fatalf("ops %v", ops)
	}
}

func TestStateDirIsNotOpened(t *testing.T) {
	tape := &tape{}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a"}
	_, err := srv.ExportBundle(t.Context(), &driverapi.ExportBundleRequest{KeyframeId: "snap", StagingDir: "/var/lib/k7d/images/snap"})
	if err == nil || !strings.Contains(err.Error(), "/var/lib/k7d") {
		t.Fatal(err)
	}
	_, err = srv.ImportBundle(t.Context(), &driverapi.ImportBundleRequest{StagingDir: "/var/lib/k7d/images/snap", ContentDigest: "sha256:aa"})
	if err == nil || !strings.Contains(err.Error(), "/var/lib/k7d") {
		t.Fatal(err)
	}
	if ops := tape.snapshot(); len(ops) != 0 {
		t.Fatalf("dialed %v", ops)
	}
	_, err = (&Server{K7dSocket: "/var/lib/k7d/k7d.sock", RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a"}).GetCapabilities(t.Context(), &driverapi.GetCapabilitiesRequest{})
	if err == nil || !strings.Contains(err.Error(), "/var/lib/k7d") {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	sock := filepath.Join(t.TempDir(), "driver.sock")
	if err := Serve(ctx, sock, "/var/lib/k7d/k7d.sock", "127.0.0.1:0", Config{RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: "/var/lib/k7d/exports", CRIStateDir: "/run/k3s/containerd"}); err == nil || !strings.Contains(err.Error(), "/var/lib/k7d") {
		t.Fatal(err)
	}
}

func TestServeStops(t *testing.T) {
	if runAsRoot(t) {
		return
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dir := t.TempDir()
	cri := filepath.Join(dir, "containerd")
	if err := os.Mkdir(cri, 0o755); err != nil {
		t.Fatal(err)
	}
	err := Serve(ctx, filepath.Join(dir, "driver.sock"), filepath.Join(dir, "k7d.sock"), "127.0.0.1:0", Config{RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: filepath.Join(dir, "exports"), CRIStateDir: cri})
	if err != nil {
		t.Fatal(err)
	}
}

func TestServeFailsWhenTheCRIStateDirCannotBeListed(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dir := t.TempDir()
	cri := filepath.Join(dir, "containerd")
	if err := os.Mkdir(cri, 0o111); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(cri, 0o755) })
	err := Serve(ctx, filepath.Join(dir, "driver.sock"), filepath.Join(dir, "k7d.sock"), "127.0.0.1:0", Config{RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: filepath.Join(dir, "exports"), CRIStateDir: cri})
	if err == nil || !strings.Contains(err.Error(), "cri state dir") {
		t.Fatalf("unlistable cri state dir: %v", err)
	}
}

func call(fn func() error) error { return fn() }

type tape struct {
	mu   sync.Mutex
	ops  []string
	reqs map[string]map[string]any
	fail map[string]bool
	text string // the message of a failure
}

func (tp *tape) serve(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "k7d.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go tp.handle(conn)
		}
	}()
	return path
}

func (tp *tape) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return
	}
	var req map[string]any
	if json.Unmarshal(line, &req) != nil {
		return
	}
	op, _ := req["op"].(string)
	tp.mu.Lock()
	tp.ops = append(tp.ops, op)
	if tp.reqs == nil {
		tp.reqs = map[string]map[string]any{}
	}
	tp.reqs[op] = req
	fail := tp.fail[op]
	tp.mu.Unlock()
	var reply map[string]any
	if fail && tp.text != "" {
		reply = map[string]any{"status": "error", "message": tp.text}
	} else if fail {
		reply = map[string]any{"status": "error", "message": "unknown variant " + op}
	} else {
		_, reply, err = readFixtureReply(op)
		if err != nil {
			reply = map[string]any{"status": "error", "message": "unknown variant " + op}
		}
	}
	raw, _ := json.Marshal(reply)
	_, _ = conn.Write(append(raw, '\n'))
}

func (tp *tape) snapshot() []string {
	tp.mu.Lock()
	defer tp.mu.Unlock()
	return append([]string(nil), tp.ops...)
}

func readFixture(t *testing.T, op string) (map[string]any, map[string]any) {
	t.Helper()
	req, reply, err := readFixtureReply(op)
	if err != nil {
		t.Fatal(err)
	}
	return req, reply
}

func readFixtureReply(op string) (map[string]any, map[string]any, error) {
	body, err := os.ReadFile(filepath.Join("..", "wire", "fixtures", op+".json"))
	if err != nil {
		return nil, nil, err
	}
	var doc struct {
		Request map[string]any `json:"request"`
		Reply   map[string]any `json:"reply"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, nil, err
	}
	return doc.Request, doc.Reply, nil
}

func (tp *tape) request(op string) map[string]any {
	tp.mu.Lock()
	defer tp.mu.Unlock()
	return tp.reqs[op]
}

var _ driverapi.DriverServer = (*Server)(nil)
