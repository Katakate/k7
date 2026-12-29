// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseFlags(t *testing.T) {
	cfg, err := parseFlags([]string{
		"--socket=/run/k7/drivers/k7d.sock",
		"--k7d-socket=/run/k7d/k7d.sock",
		"--health-bind-address=0.0.0.0:8082",
		"--runtime-class=k7-fc",
		"--k7d-backend=firecracker",
		"--cpu-pool=shared",
		"--k7d-export-root=/var/lib/k7d/exports",
		"--cri-state-dir=/run/k3s/containerd",
		"--node-name=node-a",
	})
	if err != nil || cfg.k7dSocket != "/run/k7d/k7d.sock" || cfg.runtime != "k7-fc" || cfg.backend != "firecracker" || cfg.export != "/var/lib/k7d/exports" || cfg.cri != "/run/k3s/containerd" {
		t.Fatalf("%+v %v", cfg, err)
	}
	if _, err := parseFlags(nil); err == nil {
		t.Fatal("missing flags must fail")
	}
	_, err = parseFlags([]string{
		"--socket=/run/k7/drivers/k7d.sock",
		"--k7d-socket=/var/lib/k7d/k7d.sock",
		"--health-bind-address=0.0.0.0:8082",
		"--runtime-class=k7-fc",
		"--k7d-backend=firecracker",
		"--cpu-pool=shared",
		"--k7d-export-root=/var/lib/k7d/exports",
		"--cri-state-dir=/run/k3s/containerd",
		"--node-name=node-a",
	})
	if err == nil || !strings.Contains(err.Error(), "/var/lib/k7d") {
		t.Fatal(err)
	}
}

func TestPrepareStagingMakesTheDirectoryWritable(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "staging")
	if err := prepareStaging(dir); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o771 {
		t.Fatalf("mode %o", info.Mode().Perm())
	}
	probe := filepath.Join(dir, "probe")
	if err := os.WriteFile(probe, []byte("ok"), 0o660); err != nil {
		t.Fatal(err)
	}
	if err := prepareStaging("relative"); err == nil {
		t.Fatal("relative path must fail")
	}
}

func TestCPUPoolNamesTheCPU(t *testing.T) {
	info := "processor\t: 0\nvendor_id\t: AuthenticAMD\ncpu family\t: 25\nmodel\t\t: 97\nmodel name\t: AMD Ryzen 9\n"
	if pool, err := cpuPool(info); err != nil || pool != "AuthenticAMD-25-97" {
		t.Fatalf("pool %q, %v", pool, err)
	}
	if _, err := cpuPool("processor\t: 0\n"); err == nil {
		t.Fatal("a cpuinfo with no vendor was accepted")
	}
}
