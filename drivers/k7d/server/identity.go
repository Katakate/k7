// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Katakate/k7/drivers/k7d/wire"
	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) PodIdentity(_ context.Context, req *driverapi.PodIdentityRequest) (*driverapi.PodIdentityResponse, error) {
	pod := req.GetPodUid()
	if pod == "" {
		return nil, status.Error(codes.InvalidArgument, "pod_uid is required")
	}
	if s.CRIStateDir == "" {
		return nil, status.Error(codes.FailedPrecondition, "cri state dir is required")
	}
	var list wire.UsageList
	if err := s.exchange(wire.SandboxOp{Op: "usage"}, "sandbox_usage", &list); err != nil {
		return nil, unavailable(err)
	}
	sandboxID := ""
	for _, row := range list.Sandboxes {
		if row.PodUID == pod {
			sandboxID = row.SandboxID
			break
		}
	}
	if sandboxID == "" {
		return nil, status.Errorf(codes.NotFound, "op usage: k7d has no sandbox for pod %s", pod)
	}
	netns, err := netnsFromCRI(s.CRIStateDir, sandboxID)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &driverapi.PodIdentityResponse{SandboxId: sandboxID, PodNetns: netns}, nil
}

// sandboxConfig reads a sandbox's OCI config from the first of the
// comma-separated state directories that has it. A directory is a containerd
// state directory, its k8s.io task directory, or CRI-O's overlay-containers.
func sandboxConfig(stateDirs, sandboxID string) (raw []byte, err error) {
	for _, dir := range strings.Split(stateDirs, ",") {
		for _, sub := range []string{filepath.Join("io.containerd.runtime.v2.task", "k8s.io", sandboxID), sandboxID, filepath.Join(sandboxID, "userdata")} {
			if raw, err = os.ReadFile(filepath.Join(dir, sub, "config.json")); !errors.Is(err, os.ErrNotExist) {
				return raw, err
			}
		}
	}
	return nil, err
}

func netnsFromCRI(stateDirs, sandboxID string) (string, error) {
	raw, err := sandboxConfig(stateDirs, sandboxID)
	if err != nil {
		return "", fmt.Errorf("cri sandbox %s config: %w", sandboxID, err)
	}
	var spec struct {
		Linux struct {
			Namespaces []struct {
				Type string `json:"type"`
				Path string `json:"path"`
			} `json:"namespaces"`
		} `json:"linux"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		return "", fmt.Errorf("cri sandbox %s config: %w", sandboxID, err)
	}
	for _, ns := range spec.Linux.Namespaces {
		if ns.Type == "network" && filepath.IsAbs(ns.Path) {
			return ns.Path, nil
		}
	}
	return "", fmt.Errorf("cri sandbox %s has no absolute network namespace", sandboxID)
}
