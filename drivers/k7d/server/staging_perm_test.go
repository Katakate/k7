// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestStagingWriteUsesTheDriverIdentity(t *testing.T) {
	if dir := os.Getenv("K7_TEST_STAGING_WRITE"); dir != "" {
		if err := os.WriteFile(filepath.Join(dir, "disk-scratch.ext4"), []byte("hold"), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	if path := os.Getenv("K7_TEST_STAGING_READ"); path != "" {
		if _, err := os.ReadFile(path); err != nil {
			t.Fatal(err)
		}
		return
	}
	if runAsRoot(t) {
		return
	}

	root, err := os.MkdirTemp("/tmp", "k7-staging-perm-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	if err := os.Chmod(root, 0o755); err != nil {
		t.Fatal(err)
	}

	denied := filepath.Join(root, "mode-0755")
	if err := os.Mkdir(denied, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(denied, nodeAgentUID, nodeAgentGID); err != nil {
		t.Fatal(err)
	}
	if err := writeStagingAsDriver(denied); err == nil {
		t.Fatal("uid 0 with capabilities dropped wrote a 0755 directory owned by 65532")
	}

	allowed := filepath.Join(root, "mode-0770")
	if err := os.Mkdir(allowed, 0o770); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(allowed, nodeAgentUID, nodeAgentGID); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(allowed, 0o770); err != nil {
		t.Fatal(err)
	}
	if err := writeStagingAsDriver(allowed); err != nil {
		t.Fatalf("driver identity cannot write group-writable staging: %v", err)
	}
	copied := filepath.Join(allowed, "disk-scratch.ext4")
	if err := os.Chmod(copied, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := readStagingAsNodeAgent(copied); err != nil {
		t.Fatalf("uid 65532 cannot read the staging copy: %v", err)
	}
}

func writeStagingAsDriver(dir string) error {
	cmd := exec.Command("setpriv", "--reuid=0", "--regid=0", "--groups=65532",
		"--inh-caps=-all", "--ambient-caps=-all", "--bounding-set=-all",
		os.Args[0], "-test.run=^TestStagingWriteUsesTheDriverIdentity$")
	cmd.Env = append(os.Environ(), "K7_TEST_STAGING_WRITE="+dir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return errors.New(strings.TrimSpace(string(out) + " " + err.Error()))
	}
	return nil
}

func readStagingAsNodeAgent(path string) error {
	cmd := exec.Command("setpriv", "--reuid="+strconv.Itoa(nodeAgentUID), "--regid="+strconv.Itoa(nodeAgentGID), "--clear-groups",
		os.Args[0], "-test.run=^TestStagingWriteUsesTheDriverIdentity$")
	cmd.Env = append(os.Environ(), "K7_TEST_STAGING_READ="+path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return errors.New(strings.TrimSpace(string(out) + " " + err.Error()))
	}
	return nil
}
