// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package chart

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestChartDependsOnK7dWithoutRepository(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(chartDir(t), "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, "name: k7d") || !strings.Contains(text, `version: "0.12.0"`) {
		t.Fatal("Chart.yaml does not depend on k7d 0.12.0")
	}
	if strings.Contains(text, "repository:") {
		t.Fatal("k7d dependency must not invent a repository URL")
	}
	if _, err := os.Stat(filepath.Join(chartDir(t), "charts", "k7d", "Chart.yaml")); err != nil {
		t.Fatal(err)
	}
}

func TestFakeValuesTouchNoNode(t *testing.T) {
	out := helm(t, "template", "k7", chartDir(t), "-f", filepath.Join(chartDir(t), "ci", "fake-values.yaml"))
	if !strings.Contains(out, "name: fake-driver") {
		t.Fatal("fake values are missing the fake driver")
	}
	for _, bad := range []string{"k7d-driver", "node-installer", "privileged: true"} {
		if strings.Contains(out, bad) {
			t.Fatalf("fake values rendered %q", bad)
		}
	}
}

func TestDefaultInstallsEverything(t *testing.T) {
	out := helm(t, "template", "k7", chartDir(t))
	for _, want := range []string{"name: k7-k7d-node-installer", "name: k7d-driver", "name: agent-sandbox-controller"} {
		if !strings.Contains(out, want) {
			t.Fatalf("default chart is missing %q", want)
		}
	}
}
