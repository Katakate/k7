// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package bundle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Katakate/k7/internal/mover"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type Ops interface {
	ReplicaAdd(ctx context.Context, podUID, stagingDir, targetNode string) (string, string, error)
	ReplicaDelta(ctx context.Context, podUID, keyframeID, stagingDir string) (int64, string, error)
	ExportBundle(ctx context.Context, keyframeID, stagingDir string) (string, int64, error)
	ImportBundle(ctx context.Context, stagingDir, digest string) (string, string, error)
}

func Confine(root, rel string) (string, error) {
	if root == "" || !filepath.IsAbs(root) {
		return "", fmt.Errorf("data root must be absolute")
	}
	if rel == "" || rel == "." || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q is outside the data root", rel)
	}
	for _, part := range strings.Split(rel, "/") {
		if part == ".." {
			return "", fmt.Errorf("path %q is outside the data root", rel)
		}
	}
	clean := filepath.Clean(rel)
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) || filepath.IsAbs(clean) {
		return "", fmt.Errorf("path %q is outside the data root", rel)
	}
	rootFile, err := os.OpenFile(root, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", fmt.Errorf("data root: %w", err)
	}
	rootInfo, statErr := rootFile.Stat()
	_ = rootFile.Close()
	if statErr != nil || !rootInfo.IsDir() {
		return "", fmt.Errorf("data root is not a directory")
	}
	cur := root
	parts := strings.Split(clean, string(filepath.Separator))
	for i, part := range parts {
		if part == "" || part == "." {
			return "", fmt.Errorf("path %q is outside the data root", rel)
		}
		next := filepath.Join(cur, part)
		f, err := os.OpenFile(next, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			if os.IsNotExist(err) {
				return filepath.Join(append([]string{cur}, parts[i:]...)...), nil
			}
			if errors.Is(err, syscall.ELOOP) {
				return "", fmt.Errorf("path %q is a symlink", rel)
			}
			return "", fmt.Errorf("path %q: %w", rel, err)
		}
		info, statErr := f.Stat()
		_ = f.Close()
		if statErr != nil {
			return "", statErr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("path %q is a symlink", rel)
		}
		if i < len(parts)-1 && !info.IsDir() {
			return "", fmt.Errorf("path %q is outside the data root", rel)
		}
		cur = next
	}
	back, err := filepath.Rel(root, cur)
	if err != nil || back == ".." || strings.HasPrefix(back, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q is outside the data root", rel)
	}
	return cur, nil
}

func Run(ctx context.Context, drv Ops, node, root, op string, args map[string]string) (json.RawMessage, error) {
	for _, key := range []string{"stagingDir", "root"} {
		if args[key] == "" {
			continue
		}
		if (op == "importBundle" || op == "exportBundle") && key == "stagingDir" && ExportHold(args[key]) {
			continue
		}
		abs, err := Confine(root, args[key])
		if err != nil {
			return nil, err
		}
		args[key] = abs
	}
	switch op {
	case "replicaAdd":
		a, b, err := drv.ReplicaAdd(ctx, args["podUID"], args["stagingDir"], args["targetNode"])
		if err != nil {
			return nil, err
		}
		return json.Marshal(struct{ A, B string }{a, b})
	case "replicaDelta":
		n, b, err := drv.ReplicaDelta(ctx, args["podUID"], args["keyframeID"], args["stagingDir"])
		if err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			B string
			N int64
		}{b, n})
	case "exportBundle":
		digest, n, err := drv.ExportBundle(ctx, args["keyframeID"], args["stagingDir"])
		if err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			Digest string
			N      int64
		}{digest, n})
	case "importBundle":
		a, b, err := drv.ImportBundle(ctx, args["stagingDir"], args["digest"])
		if err != nil {
			return nil, err
		}
		return json.Marshal(struct{ A, B string }{a, b})
	case "stage":
		if args["node"] != node {
			return nil, fmt.Errorf("stage node %s is not %s", args["node"], node)
		}
		got, err := mover.Stage(ctx, drv, args["podUID"], args["root"], node)
		if err != nil {
			return nil, err
		}
		return json.Marshal(got)
	default:
		return nil, fmt.Errorf("unknown exec %s", op)
	}
}

// ExportRoot is where k7d keeps the bundle of each exported snapshot.
const ExportRoot = "/var/lib/k7d/exports"

// ExportHold reports a k7d snapshot_export directory the host daemon can import.
func ExportHold(path string) bool {
	if path == "" || !filepath.IsAbs(path) {
		return false
	}
	clean := filepath.Clean(path)
	rel, err := filepath.Rel(ExportRoot, clean)
	return err == nil && rel != "." && rel != ".." && !strings.Contains(rel, string(filepath.Separator)) && !strings.HasPrefix(rel, "..")
}

func Under(root, path string) (string, error) {
	if root == "" || !filepath.IsAbs(root) || !filepath.IsAbs(path) {
		return "", fmt.Errorf("path %q is outside the data root", path)
	}
	rel, err := filepath.Rel(root, filepath.Clean(path))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q is outside the data root", path)
	}
	return rel, nil
}

func UnderKeys(root string, in map[string]string, keys ...string) (map[string]string, error) {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	for _, key := range keys {
		if out[key] == "" {
			continue
		}
		rel, err := Under(root, out[key])
		if err != nil {
			return nil, err
		}
		out[key] = rel
	}
	return out, nil
}
