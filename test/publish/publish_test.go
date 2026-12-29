// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package publish

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPublishedWorkflowsOmitPrivatePrefix(t *testing.T) {
	root := repoRoot(t)
	script := filepath.Join(root, "hack", "publish-to-public.sh")
	if _, err := os.Stat(script); err != nil {
		t.Skip("publish script is not in this tree")
	}

	prefix := "spec" + "s/"
	for _, name := range []string{"ci.yml", "dco.yml"} {
		body, err := os.ReadFile(filepath.Join(root, ".github", "workflows", name))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), prefix) {
			t.Fatalf("private %s no longer ignores that path", name)
		}
	}

	stage := t.TempDir()
	cmd := exec.Command("bash", script, "--stage", stage)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("stage published tree: %v\n%s", err, out)
	}

	for _, name := range []string{"ci.yml", "dco.yml"} {
		body, err := os.ReadFile(filepath.Join(stage, ".github", "workflows", name))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(body), prefix) {
			t.Fatalf("published %s still contains the private path prefix", name)
		}
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}
