// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// stubMover logs its arguments. A pull writes a bundle whose digest is want.
func stubMover(t *testing.T, want string) (Storage, func() string) {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "log")
	script := `#!/bin/sh
echo "$@" >>` + log + `
[ ! -e ` + dir + `/fail ] || { echo "s3 returned 503"; exit 1; }
[ "$1" = pull ] || exit 0
while [ $# -gt 0 ]; do [ "$1" = --dest ] && dest=$2; shift; done
[ "$(stat -c %a "${dest%/*}")" = 750 ] || { echo "others can enter ${dest%/*}"; exit 1; }
mkdir "$dest" && echo '{"snapshot_id":"snap-1","record":{"content_digest":"` + want + `"}}' >"$dest/manifest.json"
`
	if err := os.WriteFile(filepath.Join(dir, "mover"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return Storage{Mover: filepath.Join(dir, "mover"), Args: []string{"--bucket", "b"}, PullDir: dir, GID: os.Getgid()}, func() string {
		raw, _ := os.ReadFile(log)
		return string(raw)
	}
}

func TestImportDownloadsABundleThatThisNodeDoesNotHave(t *testing.T) {
	tape := &tape{}
	store, log := stubMover(t, "sha256:mine")
	srv := &Server{K7dSocket: tape.serve(t), CPUPool: "pool-a", ExportRoot: t.TempDir(), Storage: store}
	req := &driverapi.ImportBundleRequest{StagingDir: "/var/lib/k7d/exports/snap-1", ContentDigest: "sha256:mine"}
	if _, err := srv.ImportBundle(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if got := log(); !strings.HasPrefix(got, "pull --tenant snap-1 --bucket b --snapshot snap-1 --dest ") {
		t.Fatalf("mover: %s", got)
	}
	if dir := tape.request("snapshot_import")["dir"]; dir != filepath.Join(store.PullDir, "pull-snap-1", "bundle") {
		t.Fatalf("imported %v", dir)
	}
	if _, err := os.Stat(filepath.Join(store.PullDir, "pull-snap-1")); !os.IsNotExist(err) {
		t.Fatalf("the download was kept: %v", err)
	}
	req.ContentDigest = "sha256:other"
	if _, err := srv.ImportBundle(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("a bundle with another digest: %v", err)
	}
}

func TestImportOfASnapshotThatIsAlreadyHereSucceeds(t *testing.T) {
	store, _ := stubMover(t, "sha256:mine")
	tape := &tape{fail: map[string]bool{"snapshot_import": true}, text: "snapshot snap-1 already exists"}
	srv := &Server{K7dSocket: tape.serve(t), CPUPool: "pool-a", ExportRoot: t.TempDir(), Storage: store}
	out, err := srv.ImportBundle(t.Context(), &driverapi.ImportBundleRequest{StagingDir: "/var/lib/k7d/exports/snap-1", ContentDigest: "sha256:mine"})
	if err != nil || out.GetKeyframeId() != "snap-1" {
		t.Fatalf("import: %v %v", out, err)
	}
}

func TestWithoutStorageAMissingBundleIsNamed(t *testing.T) {
	srv := &Server{K7dSocket: (&tape{}).serve(t), CPUPool: "pool-a", ExportRoot: t.TempDir()}
	_, err := srv.ImportBundle(t.Context(), &driverapi.ImportBundleRequest{StagingDir: "/var/lib/k7d/exports/snap-1", ContentDigest: "sha256:mine"})
	if err == nil || !strings.Contains(err.Error(), "/var/lib/k7d/exports/snap-1/manifest.json") {
		t.Fatalf("import: %v", err)
	}
}

func TestDeleteSnapshotDeletesTheStoredBundleFirst(t *testing.T) {
	tape := &tape{}
	store, log := stubMover(t, "")
	srv := &Server{K7dSocket: tape.serve(t), ExportRoot: t.TempDir(), Storage: store}
	fail := filepath.Join(store.PullDir, "fail")
	if err := os.WriteFile(fail, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: "snap-1"})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "503") || slices.Contains(tape.snapshot(), "sandbox_snapshot_delete") {
		t.Fatalf("delete while the storage is down: %v %v", err, tape.snapshot())
	}
	if err := os.Remove(fail); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.DeleteSnapshot(t.Context(), &driverapi.DeleteSnapshotRequest{KeyframeId: "snap-1"}); err != nil {
		t.Fatal(err)
	}
	if got := log(); !strings.HasSuffix(got, "delete --tenant snap-1 --bucket b\n") || !slices.Contains(tape.snapshot(), "sandbox_snapshot_delete") {
		t.Fatalf("mover: %s ops: %v", got, tape.snapshot())
	}
}
