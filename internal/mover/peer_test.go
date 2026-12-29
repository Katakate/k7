// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package mover

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCopyRefusesAnotherNode(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	dst := filepath.Join(dir, "dst")
	if err := os.Mkdir(src, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "bundle"), []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Copy(src, dst, "node-b", "node-a"); err == nil {
		t.Fatal("a peer copy onto another node must fail")
	}
	if _, err := os.Stat(dst); !os.IsNotExist(err) {
		t.Fatalf("destination was created: %v", err)
	}
}

func TestCopyOnThisNodeKeepsTheBytes(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	dst := filepath.Join(dir, "dst")
	if err := os.Mkdir(src, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "delta.bin"), []byte("delta"), 0o644); err != nil {
		t.Fatal(err)
	}
	n, err := Copy(src, dst, "node-a", "node-a")
	if err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Fatalf("bytes: %d", n)
	}
	got, err := os.ReadFile(filepath.Join(dst, "delta.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "delta" {
		t.Fatalf("payload: %s", got)
	}
}
