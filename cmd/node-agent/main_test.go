// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package main

import (
	"os"
	"testing"
	"time"
)

func TestParseFlagsRequiresEveryFlag(t *testing.T) {
	if _, err := parseFlags(nil); err == nil {
		t.Fatal("missing flags must fail")
	}
}

func TestParseFlags(t *testing.T) {
	cfg, err := parseFlags([]string{
		"--node-name=node-a",
		"--cluster-name=k7",
		"--driver-socket=/run/k7/drivers/fake.sock",
		"--driver-dial-timeout=30s",
		"--sync-interval=10s",
		"--health-probe-bind-address=0.0.0.0:8084",
		"--usage-sample-interval=15s",
		"--usage-spool-dir=/run/k7/usage-spool",
		"--usage-sink-url=http://127.0.0.1:9",
		"--usage-sink-timeout=1s",
		"--data-root=/var/lib/k7/staging",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.nodeName != "node-a" || cfg.clusterName != "k7" || cfg.dialWait != 30*time.Second || cfg.interval != 10*time.Second || cfg.usageEvery != 15*time.Second || cfg.usageSpool != "/run/k7/usage-spool" {
		t.Fatalf("config: %+v", cfg)
	}
	if _, err := parseFlags([]string{
		"--node-name=node-a",
		"--cluster-name=k7",
		"--driver-socket=/run/k7/drivers/fake.sock",
		"--driver-dial-timeout=0s",
		"--sync-interval=10s",
		"--health-probe-bind-address=0.0.0.0:8084",
		"--usage-sample-interval=15s",
		"--usage-spool-dir=/run/k7/usage-spool",
		"--usage-sink-url=http://127.0.0.1:9",
		"--usage-sink-timeout=1s",
		"--data-root=/var/lib/k7/staging",
	}); err == nil {
		t.Fatal("a zero dial timeout must fail")
	}
}

func TestParseFlagsBatchRequiresHeaders(t *testing.T) {
	base := []string{
		"--node-name=node-a",
		"--cluster-name=k7",
		"--driver-socket=/run/k7/drivers/fake.sock",
		"--driver-dial-timeout=30s",
		"--sync-interval=10s",
		"--health-probe-bind-address=0.0.0.0:8084",
		"--usage-sample-interval=15s",
		"--usage-spool-dir=/run/k7/usage-spool",
		"--usage-sink-url=http://127.0.0.1:9/v1/usage/events",
		"--usage-sink-timeout=1s",
		"--data-root=/run/k7/staging",
		"--usage-sink-batch",
	}
	if _, err := parseFlags(base); err == nil {
		t.Fatal("batch without headers must fail")
	}
	cfg, err := parseFlags(append(base, "--usage-headers-file=/etc/k7/metering-headers", "--usage-headers-key=platform"))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.usageBatch || cfg.headersKey != "platform" {
		t.Fatalf("config: %+v", cfg)
	}
}

func TestPrepareDataRootSetsModeOnOwnedDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := prepareDataRoot(dir, os.Chmod); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o771 {
		t.Fatalf("data root mode %04o, want 0771", info.Mode().Perm())
	}
}

// refuseChmod answers as the kernel does for a directory another uid owns.
func refuseChmod(string, os.FileMode) error { return os.ErrPermission }

func TestPrepareDataRootAcceptsUnownedWritableMount(t *testing.T) {
	dir := t.TempDir()
	if err := prepareDataRoot(dir, refuseChmod); err != nil {
		t.Fatal(err)
	}
	left, err := os.ReadDir(dir)
	if err != nil || len(left) != 0 {
		t.Fatalf("the write probe stayed: %v %v", left, err)
	}
}

func TestPrepareDataRootFailsWhenUnownedAndUnwritable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write a read-only directory")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	if err := prepareDataRoot(dir, refuseChmod); err == nil {
		t.Fatal("unwritable data root must fail")
	}
}
