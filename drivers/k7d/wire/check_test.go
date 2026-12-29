// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package wire

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// FixtureCommit is the k7d commit of the copy of proto/fixtures
// and the two control schemas. Tests load that JSON. The driver does not.
const FixtureCommit = "8710807b6b29c910efd269049afe8bf17a1c8ab7"

func TestFixturesMatchThePublishedSchema(t *testing.T) {
	entries, err := os.ReadDir("fixtures")
	if err != nil {
		t.Fatal(err)
	}
	ops := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		ops++
		op := strings.TrimSuffix(entry.Name(), ".json")
		req, reply := readFixture(t, op)
		if err := ValidateRequest(req); err != nil {
			t.Fatalf("%s request: %v", op, err)
		}
		if err := ValidateResponse(reply); err != nil {
			t.Fatalf("%s reply: %v", op, err)
		}
	}
	if ops != 53 {
		t.Fatalf("ops %d", ops)
	}
	commit, err := os.ReadFile("fixtures/COMMIT")
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(commit)) != FixtureCommit {
		t.Fatalf("commit %q", commit)
	}
}

func TestDriverStructsMatchTheSchema(t *testing.T) {
	pod := "pod-1"
	snap := "snap-0123456789abcdef"
	reqs := []any{
		HelloRequest{Op: "hello", Proto: "k7d-control", Version: 4},
		PauseRequest{SandboxOp: SandboxOp{Op: "sandbox_pause", PodUID: &pod}, Pod: json.RawMessage(`{"metadata":{"uid":"pod-1"}}`)},
		SandboxOp{Op: "sandbox_resume", PodUID: &pod},
		SnapshotRequest{Op: "sandbox_snapshot", PodUID: &pod, Name: "k7-cut", Labels: map[string]string{}},
		SnapshotIDRequest{Op: "sandbox_snapshot_delete", SnapshotID: snap},
		RollbackRequest{Op: "sandbox_rollback", PodUID: &pod, SnapshotID: snap},
		SandboxOp{Op: "sandbox_snapshot_list"},
		SnapshotIDRequest{Op: "snapshot_export", SnapshotID: snap},
		SnapshotIDRequest{Op: "snapshot_export_release", SnapshotID: snap},
		ImportRequest{Op: "snapshot_import", Dir: "/run/k7/staging/in"},
		ReplicateForkRequest{Op: "replicate_fork", SnapshotIDs: []string{snap}, SandboxID: "sb-1", PodUID: "pod-1", PodNamespace: "ns", PodNetns: "/var/run/netns/pod-1"},
		SandboxOp{Op: "sandbox_post_fork", PodUID: &pod},
		SandboxOp{Op: "usage"},
	}
	for _, req := range reqs {
		doc, op, err := document(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateRequest(doc); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "sandbox-1") || strings.Contains(string(raw), "episode") || strings.Contains(string(raw), "before-write") {
			t.Fatalf("%s carries a fixture example: %s", op, raw)
		}
	}
	replies := []struct {
		op  string
		dst any
	}{
		{"hello", &HelloReply{}},
		{"sandbox_pause", &SandboxState{}},
		{"sandbox_resume", &SandboxState{}},
		{"sandbox_snapshot", &SnapshotTaken{}},
		{"sandbox_snapshot_delete", &SnapshotDeleted{}},
		{"sandbox_rollback", &RolledBack{}},
		{"sandbox_snapshot_list", &SnapshotList{}},
		{"snapshot_export", &Exported{}},
		{"snapshot_import", &Imported{}},
		{"replicate_fork", &ReplicateForked{}},
		{"sandbox_post_fork", &PostForkDone{}},
		{"usage", &UsageList{}},
	}
	for _, reply := range replies {
		_, raw := readFixture(t, reply.op)
		body, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, reply.dst); err != nil {
			t.Fatalf("%s: %v", reply.op, err)
		}
	}
	var taken SnapshotTaken
	_, raw := readFixture(t, "sandbox_snapshot")
	body, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &taken); err != nil {
		t.Fatal(err)
	}
	if taken.SnapshotID != snap || taken.BytesMem != 4096 || taken.BytesDisk != 8192 || taken.CreatedAtUnix != 1700000000 {
		t.Fatalf("snapshot reply %+v", taken)
	}
	var list SnapshotList
	_, listRaw := readFixture(t, "sandbox_snapshot_list")
	body, err = json.Marshal(listRaw)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &list); err != nil || len(list.Snapshots) != 1 || list.Snapshots[0].SnapshotID != snap {
		t.Fatalf("list %+v %v", list, err)
	}
	var exported Exported
	_, exportRaw := readFixture(t, "snapshot_export")
	body, err = json.Marshal(exportRaw)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &exported); err != nil || exported.Manifest.Record.ContentDigest == "" {
		t.Fatalf("export %+v %v", exported.Manifest.Record, err)
	}
}

func TestAbsentNamesTheOp(t *testing.T) {
	err := Absent("", "sandbox_pause")
	if err == nil || !strings.Contains(err.Error(), "sandbox_pause") {
		t.Fatal(err)
	}
}

func TestRefuseState(t *testing.T) {
	if err := RefuseState("/var/lib/k7d"); err == nil || !strings.Contains(err.Error(), "/var/lib/k7d") {
		t.Fatal(err)
	}
	if err := RefuseState("/var/lib/k7d/exports/snap"); err == nil {
		t.Fatal("child path was accepted")
	}
	if err := RefuseState("/var/lib/k7d-other"); err != nil {
		t.Fatal(err)
	}
	if err := RefuseState("/run/k7d/k7d.sock"); err != nil {
		t.Fatal(err)
	}
}

func readFixture(t *testing.T, op string) (map[string]any, map[string]any) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("fixtures", op+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Request map[string]any `json:"request"`
		Reply   map[string]any `json:"reply"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Request["op"] != op || doc.Reply["status"] == nil {
		t.Fatalf("%s fixture shape", op)
	}
	return doc.Request, doc.Reply
}
