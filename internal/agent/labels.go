// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package agent

import (
	"fmt"
	"github.com/Katakate/k7/internal/driverapi"
	"maps"
	"regexp"
	"slices"
	"strings"
)

const (
	Domain                = "k7.katakate.org"
	CPUPoolLabel          = Domain + "/cpu-pool"
	CapabilityLabelPrefix = Domain + "/cap."
)

var labelName = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9_.-]*[A-Za-z0-9])?$`)

func CapabilityLabel(runtimeClass, capability string) (string, error) {
	if err := labelToken("runtime class", runtimeClass); err != nil {
		return "", err
	}
	if err := labelToken("capability", capability); err != nil {
		return "", err
	}
	name := "cap." + runtimeClass + "." + capability
	if len(name) > 63 {
		return "", fmt.Errorf("capability label %q is longer than 63 characters", name)
	}
	return Domain + "/" + name, nil
}
func LabelsFromRuntimes(runtimes []*driverapi.RuntimeCapabilities) (map[string]string, error) {
	if len(runtimes) == 0 {
		return nil, fmt.Errorf("driver reported no runtimes")
	}
	out := make(map[string]string, 8)
	var pool string
	for i, rt := range runtimes {
		if rt == nil {
			return nil, fmt.Errorf("driver runtime %d is nil", i)
		}
		class := rt.GetRuntimeClass()
		if err := labelToken("runtime class", class); err != nil {
			return nil, fmt.Errorf("driver runtime %d: %w", i, err)
		}
		cpu := rt.GetCpuPool()
		if err := labelToken("cpu pool", cpu); err != nil {
			return nil, fmt.Errorf("driver runtime %d: %w", i, err)
		}
		if pool == "" {
			pool = cpu
		} else if pool != cpu {
			return nil, fmt.Errorf("driver runtime %s cpu pool %s differs from %s", class, cpu, pool)
		}
		if len(rt.GetCapabilities()) == 0 {
			return nil, fmt.Errorf("driver runtime %s reported no capabilities", class)
		}
		seen := map[string]struct{}{}
		for _, cap := range rt.GetCapabilities() {
			key, err := CapabilityLabel(class, cap)
			if err != nil {
				return nil, fmt.Errorf("driver runtime %s: %w", class, err)
			}
			if _, dup := seen[cap]; dup {
				return nil, fmt.Errorf("driver runtime %s capability %s is repeated", class, cap)
			}
			seen[cap] = struct{}{}
			out[key] = "true"
		}
	}
	out[CPUPoolLabel] = pool
	return out, nil
}
func CapabilitiesOf(labels map[string]string, runtimeClass string) ([]string, bool) {
	prefix := CapabilityLabelPrefix + runtimeClass + "."
	var caps []string
	for key, value := range labels {
		if value != "true" || !strings.HasPrefix(key, prefix) {
			continue
		}
		cap := strings.TrimPrefix(key, prefix)
		if cap == "" {
			continue
		}
		caps = append(caps, cap)
	}
	slices.Sort(caps)
	return caps, len(caps) > 0
}
func Apply(current, desired map[string]string) (map[string]string, bool) {
	out := maps.Clone(current)
	if out == nil {
		out = map[string]string{}
	}
	changed := false
	for key, value := range desired {
		if out[key] != value {
			out[key] = value
			changed = true
		}
	}
	for key := range out {
		if !OwnedLabel(key) {
			continue
		}
		if _, keep := desired[key]; !keep {
			delete(out, key)
			changed = true
		}
	}
	return out, changed
}
func OwnedLabel(key string) bool {
	return key == CPUPoolLabel || strings.HasPrefix(key, CapabilityLabelPrefix)
}
func labelToken(what, value string) error {
	if value == "" || len(value) > 63 || !labelName.MatchString(value) {
		return fmt.Errorf("%s %q is not a label token", what, value)
	}
	return nil
}
