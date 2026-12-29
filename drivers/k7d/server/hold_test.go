// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Katakate/k7/internal/driverapi"
	"golang.org/x/sys/unix"
)

func TestCopyHoldKeepsHoles(t *testing.T) {
	root := t.TempDir()
	hold := filepath.Join(root, "snap-sparse")
	if err := os.Mkdir(hold, 0o755); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(hold, "disk-scratch.ext4")
	f, err := os.OpenFile(src, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	const size = 8 << 20
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("k7"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	srv := &Server{ExportRoot: root}
	if err := srv.copyHold("snap-sparse", staging); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Stat(filepath.Join(staging, "disk-scratch.ext4"), &st); err != nil {
		t.Fatal(err)
	}
	if st.Size != size || st.Blocks*512 >= size/2 {
		t.Fatalf("hold copy size %d blocks %d", st.Size, st.Blocks)
	}
}

func TestCopyHoldReadsTheHoldInPlace(t *testing.T) {
	root := t.TempDir()
	hold := filepath.Join(root, "snap-inplace")
	if err := os.Mkdir(hold, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hold, "manifest.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := &Server{ExportRoot: root}
	if err := srv.copyHold("snap-inplace", hold); err != nil {
		t.Fatal(err)
	}
}

func TestCopyHoldFailsWhenStagingIsNotWritable(t *testing.T) {
	root := t.TempDir()
	hold := filepath.Join(root, "snap-locked")
	if err := os.Mkdir(hold, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hold, "manifest.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	if err := os.Chmod(staging, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(staging, 0o755) })
	err := (&Server{ExportRoot: root}).copyHold("snap-locked", staging)
	if err == nil || !strings.Contains(err.Error(), "not writable") {
		t.Fatalf("unwritable staging: %v", err)
	}
}

func TestExportBundlePollsUntilTheHoldCopyFinishes(t *testing.T) {
	tape := &tape{}
	exportRoot := t.TempDir()
	hold := filepath.Join(exportRoot, "snap-0123456789abcdef")
	if err := os.Mkdir(hold, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hold, "manifest.json"), []byte(`{"snapshot_id":"snap-0123456789abcdef"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := &Server{K7dSocket: tape.serve(t), RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: exportRoot}
	staging := t.TempDir()
	exported, err := srv.ExportBundle(t.Context(), &driverapi.ExportBundleRequest{KeyframeId: "snap-0123456789abcdef", StagingDir: staging})
	if err != nil {
		t.Fatal(err)
	}
	if exported.GetContentDigest() == "" || exported.GetBytes() <= 0 {
		t.Fatalf("export %+v", exported)
	}
}
