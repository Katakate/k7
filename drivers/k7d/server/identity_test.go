// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPodIdentityReadsUsageAndTheCRINetns(t *testing.T) {
	tape := &tape{}
	path := tape.serve(t)
	state := t.TempDir()
	writeCRISandbox(t, state, "sandbox-1", 0o700)
	srv := &Server{K7dSocket: path, RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: t.TempDir(), CRIStateDir: state}
	got, err := srv.PodIdentity(t.Context(), &driverapi.PodIdentityRequest{PodUid: "pod-uid-1"})
	if err != nil || got.GetSandboxId() != "sandbox-1" || got.GetPodNetns() != "/var/run/netns/cni-pod-1" {
		t.Fatalf("identity %+v %v", got, err)
	}
	if _, err := srv.PodIdentity(t.Context(), &driverapi.PodIdentityRequest{PodUid: "pod-missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing pod: %v", err)
	}
	srv.CRIStateDir = t.TempDir()
	if _, err := srv.PodIdentity(t.Context(), &driverapi.PodIdentityRequest{PodUid: "pod-uid-1"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing cri config: %v", err)
	}
}

func TestPodIdentityFailsWhenTheSandboxDirectoryIsUnreadable(t *testing.T) {
	tape := &tape{}
	path := tape.serve(t)
	state := t.TempDir()
	cfg := writeCRISandbox(t, state, "sandbox-1", 0o700)
	if err := os.Chmod(cfg, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(cfg, 0o700) })
	srv := &Server{K7dSocket: path, RuntimeClass: "k7", Backend: "native", CPUPool: "pool-a", NodeName: "node-a", ExportRoot: t.TempDir(), CRIStateDir: state}
	if _, err := srv.PodIdentity(t.Context(), &driverapi.PodIdentityRequest{PodUid: "pod-uid-1"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unreadable cri config: %v", err)
	}
}

func writeCRISandbox(t *testing.T, state, sandbox string, dirMode os.FileMode) string {
	t.Helper()
	task := filepath.Join(state, "io.containerd.runtime.v2.task")
	ns := filepath.Join(task, "k8s.io")
	cfg := filepath.Join(ns, sandbox)
	for _, dir := range []string{state, task, ns} {
		if err := os.MkdirAll(dir, 0o711); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o711); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(cfg, dirMode); err != nil {
		t.Fatal(err)
	}
	body := `{"linux":{"namespaces":[{"type":"network","path":"/var/run/netns/cni-pod-1"}]}}`
	if err := os.WriteFile(filepath.Join(cfg, "config.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestSandboxConfigIsFoundUnderEveryRuntime(t *testing.T) {
	for name, sub := range map[string]string{
		"containerd state dir": "io.containerd.runtime.v2.task/k8s.io/sb",
		"containerd task dir":  "sb",
		"cri-o":                "sb/userdata",
	} {
		empty, dir := t.TempDir(), t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
		spec := `{"linux":{"namespaces":[{"type":"network","path":"/run/netns/x"}]}}`
		if err := os.WriteFile(filepath.Join(dir, sub, "config.json"), []byte(spec), 0o600); err != nil {
			t.Fatal(err)
		}
		if ns, err := netnsFromCRI(empty+","+dir, "sb"); err != nil || ns != "/run/netns/x" {
			t.Fatalf("%s: %q, %v", name, ns, err)
		}
	}
	if _, err := netnsFromCRI(t.TempDir(), "sb"); err == nil {
		t.Fatal("a missing sandbox config was accepted")
	}
}
