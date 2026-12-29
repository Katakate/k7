// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package chart

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestInstallRendersBothRuntimeClasses(t *testing.T) {
	for _, class := range []string{"k7", "k7-fc"} {
		out := helm(t, "template", "k7", chartDir(t), "--set", "driver.runtimeClass="+class)
		if !strings.Contains(out, "--runtime-class="+class) {
			t.Fatalf("install render for %s is missing the runtime class", class)
		}
		if !strings.Contains(out, "kind: DaemonSet") || !strings.Contains(out, "kind: Deployment") {
			t.Fatalf("install render for %s is missing the controller or node agent", class)
		}
		if !strings.Contains(out, `runtimeClassName in [\"k7\", \"k7-fc\"]`) {
			t.Fatalf("install render for %s does not admit both runtime classes", class)
		}
	}
}

func TestUpgradeReuseValuesKeepsTheReleaseName(t *testing.T) {
	install := helm(t, "template", "k7", chartDir(t), "--set", "driver.runtimeClass=k7-fc")
	upgrade := helm(t, "template", "k7", chartDir(t), "--set", "driver.runtimeClass=k7", "--set", "image.tag=0.1.0")
	if !strings.Contains(install, "name: k7-controller") || !strings.Contains(upgrade, "name: k7-controller") {
		t.Fatal("upgrade render lost the controller")
	}
	if !strings.Contains(upgrade, "--runtime-class=k7") {
		t.Fatal("upgrade render did not take the new runtime class")
	}
}

func TestUninstallLeavesCRDsOutOfTemplates(t *testing.T) {
	out := helm(t, "template", "k7", chartDir(t))
	if strings.Contains(out, "kind: CustomResourceDefinition") {
		t.Fatal("templated chart includes CRDs; helm uninstall would not match the documented CRD keep")
	}
	entries, err := os.ReadDir(filepath.Join(chartDir(t), "crds"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 8 {
		t.Fatalf("chart has %d CRDs, want 8", len(entries))
	}
}

func TestRefusedInstallValuesFailCleanly(t *testing.T) {
	cases := [][]string{
		{"--set", "driver.name=other"},
		{"--set", "image.tag=latest"},
		{"--set", "controller.replicaCount=1"},
		{"--set", "driver.runtimeClass=other"},
		{"--set", "driver.runtimeClass="},
	}
	for _, args := range cases {
		cmd := exec.Command(helmBin(t), append([]string{"template", "k7", chartDir(t)}, args...)...)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("helm template %v succeeded", args)
		}
		if len(out) == 0 {
			t.Fatalf("helm template %v failed with no message", args)
		}
	}
}

func helm(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command(helmBin(t), args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

func helmBin(t *testing.T) string {
	t.Helper()
	if p, err := exec.LookPath("helm"); err == nil {
		return p
	}
	p := filepath.Join(repoRoot(t), ".tools", "helm")
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("helm is not on PATH and %s is missing", p)
	}
	return p
}

func chartDir(t *testing.T) string {
	t.Helper()
	return filepath.Join(repoRoot(t), "charts", "k7")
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
