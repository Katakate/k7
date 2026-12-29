// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/Katakate/k7/internal/sparse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const stagingDirMode = 0o770

func (s *Server) copyHold(id, staging string) error {
	if s.ExportRoot == "" || !filepath.IsAbs(s.ExportRoot) {
		return status.Error(codes.FailedPrecondition, "k7d driver export root is required")
	}
	if id == "" || id != filepath.Base(id) || id == "." || id == ".." {
		return status.Errorf(codes.InvalidArgument, "keyframe id %q is not a hold name", id)
	}
	src := filepath.Join(s.ExportRoot, id)
	info, err := os.Lstat(src)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "export hold %s: %v", src, err)
	}
	if !info.IsDir() {
		return status.Errorf(codes.FailedPrecondition, "export hold %s is not a directory", src)
	}
	if filepath.Clean(staging) == filepath.Clean(src) {
		return nil
	}
	if err := ensureStagingWritable(staging); err != nil {
		return err
	}
	return copyTree(src, staging)
}

func ensureStagingWritable(staging string) error {
	info, err := os.Lstat(staging)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(staging, stagingDirMode); err != nil {
			return status.Errorf(codes.Internal, "staging %s: %v", staging, err)
		}
		if os.Geteuid() == 0 {
			if err := os.Chown(staging, -1, nodeAgentGID); err != nil {
				return status.Errorf(codes.Internal, "chown staging %s: %v", staging, err)
			}
		}
		if err := os.Chmod(staging, stagingDirMode); err != nil {
			return status.Errorf(codes.Internal, "chmod staging %s: %v", staging, err)
		}
	} else if err != nil {
		return status.Errorf(codes.Internal, "staging %s: %v", staging, err)
	} else if !info.IsDir() {
		return status.Errorf(codes.FailedPrecondition, "staging %s is not a directory", staging)
	}
	probe, err := os.CreateTemp(staging, ".writable-")
	if err != nil {
		return status.Errorf(codes.Internal, "staging %s is not writable: %v", staging, err)
	}
	name := probe.Name()
	if err := probe.Close(); err != nil {
		_ = os.Remove(name)
		return status.Errorf(codes.Internal, "staging %s: %v", staging, err)
	}
	if err := os.Remove(name); err != nil {
		return status.Errorf(codes.Internal, "staging %s: %v", staging, err)
	}
	return nil
}

func copyTree(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return status.Errorf(codes.Internal, "walk %s: %v", path, err)
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return status.Errorf(codes.Internal, "rel %s: %v", path, err)
		}
		target := dst
		if rel != "." {
			target = filepath.Join(dst, rel)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return status.Errorf(codes.FailedPrecondition, "export hold contains symlink %s", path)
		}
		if info.IsDir() {
			if rel == "." {
				return nil
			}
			if err := os.MkdirAll(target, stagingDirMode); err != nil {
				return status.Errorf(codes.Internal, "mkdir %s: %v", target, err)
			}
			if err := os.Chmod(target, stagingDirMode); err != nil {
				return status.Errorf(codes.Internal, "chmod %s: %v", target, err)
			}
			return nil
		}
		if !info.Mode().IsRegular() {
			return status.Errorf(codes.FailedPrecondition, "export hold contains non-file %s", path)
		}
		if err := os.MkdirAll(filepath.Dir(target), stagingDirMode); err != nil {
			return status.Errorf(codes.Internal, "mkdir %s: %v", filepath.Dir(target), err)
		}
		if err := sparse.Copy(path, target, info.Mode()); err != nil {
			return status.Errorf(codes.Internal, "copy %s: %v", path, err)
		}
		if err := os.Chmod(target, 0o644); err != nil {
			return status.Errorf(codes.Internal, "chmod %s: %v", target, err)
		}
		return nil
	})
}
