// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package mover

import (
	"context"
	"fmt"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/sparse"
	corev1 "k8s.io/api/core/v1"
	"os"
	"path/filepath"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type Driver interface {
	ReplicaAdd(ctx context.Context, podUID, stagingDir, targetNode string) (string, string, error)
	ReplicaDelta(ctx context.Context, podUID, keyframeID, stagingDir string) (int64, string, error)
}
type Bundle struct {
	KeyframeID  string `json:"keyframeID"`
	Digest      string `json:"digest"`
	DeltaBytes  int64  `json:"deltaBytes"`
	CopiedBytes int64  `json:"copiedBytes"`
}

func (b Bundle) Valid() error {
	if b.KeyframeID == "" || b.Digest == "" || b.DeltaBytes <= 0 || b.CopiedBytes <= 0 {
		return fmt.Errorf("replica bundle is incomplete")
	}
	return nil
}

type Stager interface {
	Stage(ctx context.Context, podUID, root, thisNode string) (Bundle, error)
}

func Stage(ctx context.Context, drv Driver, podUID, root, thisNode string) (Bundle, error) {
	if drv == nil || podUID == "" || root == "" || thisNode == "" || !filepath.IsAbs(root) {
		return Bundle{}, fmt.Errorf("stage: driver, pod uid, absolute staging root, and node are required")
	}
	if remote, ok := drv.(Stager); ok {
		return remote.Stage(ctx, podUID, root, thisNode)
	}
	src := filepath.Join(root, "src")
	dst := filepath.Join(root, "peer")
	if err := os.MkdirAll(src, 0o755); err != nil {
		return Bundle{}, fmt.Errorf("stage: mkdir %s: %w", src, err)
	}
	keyframe, digest, err := drv.ReplicaAdd(ctx, podUID, src, thisNode)
	if err != nil {
		return Bundle{}, err
	}
	if keyframe == "" || digest == "" {
		return Bundle{}, fmt.Errorf("stage: ReplicaAdd returned no keyframe or digest")
	}
	delta, deltaDigest, err := drv.ReplicaDelta(ctx, podUID, keyframe, src)
	if err != nil {
		return Bundle{}, err
	}
	if delta <= 0 || deltaDigest == "" {
		return Bundle{}, fmt.Errorf("stage: ReplicaDelta returned no bytes or digest")
	}
	copied, err := Copy(src, dst, thisNode, thisNode)
	if err != nil {
		return Bundle{}, err
	}
	bundle := Bundle{KeyframeID: keyframe, Digest: digest, DeltaBytes: delta, CopiedBytes: copied}
	if err := bundle.Valid(); err != nil {
		return Bundle{}, err
	}
	return bundle, nil
}
func Copy(srcDir, dstDir, dstNode, thisNode string) (int64, error) {
	if srcDir == "" || dstDir == "" || dstNode == "" || thisNode == "" {
		return 0, fmt.Errorf("peer mover: source, destination, destination node, and this node are required")
	}
	if dstNode != thisNode {
		return 0, fmt.Errorf("peer mover: node %q is not %q; a second node is required", dstNode, thisNode)
	}
	if srcDir == dstDir {
		return 0, fmt.Errorf("peer mover: source and destination are the same directory")
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return 0, fmt.Errorf("peer mover: read %s: %w", srcDir, err)
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return 0, fmt.Errorf("peer mover: mkdir %s: %w", dstDir, err)
	}
	var total int64
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			return 0, fmt.Errorf("peer mover: %s is not a regular file", entry.Name())
		}
		n, err := copyFile(filepath.Join(srcDir, entry.Name()), filepath.Join(dstDir, entry.Name()))
		if err != nil {
			return 0, err
		}
		total += n
	}
	if total == 0 {
		return 0, fmt.Errorf("peer mover: %s has no bytes", srcDir)
	}
	return total, nil
}
func copyFile(src, dst string) (int64, error) {
	if err := sparse.Copy(src, dst, 0o644); err != nil {
		return 0, fmt.Errorf("peer mover: copy %s: %w", src, err)
	}
	info, err := os.Stat(dst)
	if err != nil {
		return 0, fmt.Errorf("peer mover: stat %s: %w", dst, err)
	}
	return info.Size(), nil
}
func OtherNodes(ctx context.Context, c client.Client, this, pool, runtimeClass, capability string, selector map[string]string) ([]string, error) {
	if c == nil || this == "" || pool == "" || runtimeClass == "" || capability == "" {
		return nil, fmt.Errorf("other nodes: client, this node, cpu pool, runtime class, and capability are required")
	}
	label, err := agent.CapabilityLabel(runtimeClass, capability)
	if err != nil {
		return nil, err
	}
	var list corev1.NodeList
	if err := c.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	var out []string
	for i := range list.Items {
		node := &list.Items[i]
		if node.Name == "" || node.Name == this {
			continue
		}
		if node.Labels[agent.CPUPoolLabel] != pool || node.Labels[label] != "true" {
			continue
		}
		if !labelsMatch(node.Labels, selector) {
			continue
		}
		out = append(out, node.Name)
	}
	return out, nil
}
func labelsMatch(have, want map[string]string) bool {
	for key, value := range want {
		if have[key] != value {
			return false
		}
	}
	return true
}
