// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Katakate/k7/drivers/k7d/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Storage is how the driver reaches object storage. The zero value has none.
type Storage struct {
	// Mover is k7d's program that copies a bundle to and from a bucket.
	Mover string
	// Args name the bucket and the files that hold the keys.
	Args []string
	// PullDir holds a downloaded bundle until k7d has imported it.
	PullDir string
	// GID is the group of k7d, which runs as another user than the driver.
	GID int
}

// mover runs one command. Each snapshot has its own folder in the bucket, so
// deleting one never touches another.
func (s Storage) mover(ctx context.Context, command, keyframe string, args ...string) error {
	args = slices.Concat([]string{command, "--tenant", keyframe}, s.Args, args)
	out, err := exec.CommandContext(ctx, s.Mover, args...).CombinedOutput()
	if err != nil {
		return status.Errorf(codes.Unavailable, "object storage %s: %v: %.300s", command, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// pull downloads the bundle that belongs at hold when this node does not have
// it, and returns where the bundle is and how to remove the download.
func (s Storage) pull(hold string) (string, func(), error) {
	if _, err := os.Stat(hold); err == nil || len(s.Args) == 0 || !wire.ExportHold(hold) {
		return hold, func() {}, nil
	}
	keyframe := filepath.Base(hold)
	parent := filepath.Join(s.PullDir, "pull-"+keyframe)
	dir := filepath.Join(parent, "bundle")
	remove := func() { _ = os.RemoveAll(parent) }
	remove() // What an earlier driver left.
	// A bundle holds guest memory: only k7d may enter.
	if err := errors.Join(os.Mkdir(parent, 0o750), os.Chown(parent, -1, s.GID)); err != nil {
		return dir, remove, status.Errorf(codes.Unavailable, "object storage pull: %v", err)
	}
	// k7d checks the CPU when it imports.
	err := s.mover(context.Background(), "pull", keyframe, "--snapshot", keyframe, "--dest", dir,
		"--no-cache", "--no-cpu-check", "--images-dir", "/nonexistent")
	return dir, remove, err
}
