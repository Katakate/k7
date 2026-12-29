// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package agent

import (
	"testing"

	"github.com/Katakate/k7/internal/driverapi"
)

func TestLabelsFromRuntimes(t *testing.T) {
	got, err := LabelsFromRuntimes([]*driverapi.RuntimeCapabilities{{
		RuntimeClass: "k7-fc",
		CpuPool:      "fake",
		Capabilities: []string{"pause", "snapshot"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got[CPUPoolLabel] != "fake" {
		t.Fatalf("cpu pool: %v", got)
	}
	pause, err := CapabilityLabel("k7-fc", "pause")
	if err != nil {
		t.Fatal(err)
	}
	if got[pause] != "true" {
		t.Fatalf("pause label missing: %v", got)
	}
	caps, ok := CapabilitiesOf(got, "k7-fc")
	if !ok || len(caps) != 2 || caps[0] != "pause" || caps[1] != "snapshot" {
		t.Fatalf("capabilities: %v %v", caps, ok)
	}
}

func TestLabelsFromRuntimesRejectsTwoPools(t *testing.T) {
	_, err := LabelsFromRuntimes([]*driverapi.RuntimeCapabilities{
		{RuntimeClass: "k7-fc", CpuPool: "fake", Capabilities: []string{"pause"}},
		{RuntimeClass: "gvisor", CpuPool: "other", Capabilities: []string{"pause"}},
	})
	if err == nil {
		t.Fatal("two cpu pools must fail")
	}
}

func TestApplyRemovesStaleCapability(t *testing.T) {
	stale, err := CapabilityLabel("k7-fc", "migrate")
	if err != nil {
		t.Fatal(err)
	}
	keep, err := CapabilityLabel("k7-fc", "pause")
	if err != nil {
		t.Fatal(err)
	}
	current := map[string]string{
		stale:              "true",
		"kubernetes.io/os": "linux",
	}
	desired := map[string]string{keep: "true", CPUPoolLabel: "fake"}
	got, changed := Apply(current, desired)
	if !changed {
		t.Fatal("expected a change")
	}
	if _, ok := got[stale]; ok {
		t.Fatalf("stale label kept: %v", got)
	}
	if got[keep] != "true" || got[CPUPoolLabel] != "fake" || got["kubernetes.io/os"] != "linux" {
		t.Fatalf("labels: %v", got)
	}
	again, changed := Apply(got, desired)
	if changed {
		t.Fatalf("second apply changed labels: %v", again)
	}
}
