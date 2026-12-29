// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package handshake

import (
	"context"
	"fmt"
	"slices"

	"github.com/Katakate/k7/internal/driverapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	ProtoName    = "k7d-control"
	ProtoVersion = 4
)

var vocabulary = map[string]struct{}{
	"pause": {}, "snapshot": {}, "rollback": {},
	"fork-live": {}, "fork-snapshot": {}, "fork-cross-node": {},
	"replicate": {}, "migrate": {}, "snapshot-export": {},
	"group-fork": {}, "clock-warp": {}, "egress-fqdn": {},
	"docker": {}, "vm-isolation": {}, "share-memory": {},
}

type Dial func(path string, req any) (map[string]any, error)

func Accept(proto string, peer uint32) error {
	if proto != ProtoName {
		return fmt.Errorf("control protocol %q refused; this side speaks %s version %d (and %d)", proto, ProtoName, ProtoVersion, ProtoVersion-1)
	}
	if peer == ProtoVersion || peer+1 == ProtoVersion {
		return nil
	}
	return fmt.Errorf("protocol version %d refused; this side is %d and accepts %d or %d", peer, ProtoVersion, ProtoVersion, ProtoVersion-1)
}

func Read(dial Dial, path string) (map[string][]string, string, error) {
	bits, probe, _, err := read(dial, path)
	return bits, probe, err
}

func read(dial Dial, path string) (map[string][]string, string, uint32, error) {
	peer, err := hello(dial, path)
	if err != nil {
		return nil, "", 0, err
	}
	bits, probe, err := capabilities(dial, path)
	return bits, probe, peer, err
}

func capabilities(dial Dial, path string) (map[string][]string, string, error) {
	resp, err := dial(path, map[string]string{"op": "capabilities"})
	if err != nil {
		return nil, "", fmt.Errorf("capabilities: %w", err)
	}
	if resp["status"] != "capabilities" {
		return nil, "", fmt.Errorf("capabilities: k7d status %v", resp["status"])
	}
	rows, _ := resp["backends"].([]any)
	if len(rows) == 0 {
		return nil, "", fmt.Errorf("capabilities: no backends")
	}
	out := map[string][]string{}
	for _, item := range rows {
		row, ok := item.(map[string]any)
		if !ok {
			return nil, "", fmt.Errorf("capabilities: backend %T", item)
		}
		kind, _ := row["kind"].(string)
		bits, _ := row["capabilities"].(map[string]any)
		if kind == "" || bits == nil || out[kind] != nil {
			return nil, "", fmt.Errorf("capabilities: backend %q", kind)
		}
		var names []string
		for name, bit := range bits {
			on, ok := bit.(bool)
			if !ok {
				return nil, "", fmt.Errorf("capabilities: %s %s is %T", kind, name, bit)
			}
			if on {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		out[kind] = names
	}
	probe, ok := resp["dilation_probe_error"].(string)
	if resp["dilation_probe_error"] != nil && !ok {
		return nil, "", fmt.Errorf("capabilities: dilation probe is %T", resp["dilation_probe_error"])
	}
	return out, probe, nil
}

func hello(dial Dial, path string) (uint32, error) {
	resp, err := dial(path, map[string]any{"op": "hello", "proto": ProtoName, "version": ProtoVersion})
	if err != nil {
		return 0, fmt.Errorf("hello: %w", err)
	}
	if resp["status"] != "hello" {
		return 0, fmt.Errorf("hello: k7d status %v", resp["status"])
	}
	proto, _ := resp["proto"].(string)
	peer, ok := whole(resp["version"])
	if !ok {
		return 0, fmt.Errorf("hello: protocol version %v refused; this side is %d and accepts %d or %d", resp["version"], ProtoVersion, ProtoVersion, ProtoVersion-1)
	}
	if err := Accept(proto, peer); err != nil {
		return 0, fmt.Errorf("hello: %w", err)
	}
	return peer, nil
}

func whole(v any) (uint32, bool) {
	n, ok := v.(float64)
	if !ok || n < 0 || n != float64(uint32(n)) {
		return 0, false
	}
	return uint32(n), true
}

type Server struct {
	driverapi.UnimplementedDriverServer
	Socket       string
	RuntimeClass string
	// Backend is the k7d backend kind that serves RuntimeClass, for
	// example native or firecracker; k7d reports capabilities per kind.
	Backend string
	CPUPool string
	Dial    Dial
}

func (s *Server) GetCapabilities(context.Context, *driverapi.GetCapabilitiesRequest) (*driverapi.GetCapabilitiesResponse, error) {
	if s.Dial == nil || s.Socket == "" || s.RuntimeClass == "" || s.Backend == "" || s.CPUPool == "" {
		return nil, status.Error(codes.FailedPrecondition, "k7d driver requires a socket, runtime class, backend, cpu pool, and dialer")
	}
	bits, _, peer, err := read(s.Dial, s.Socket)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	names, ok := bits[s.Backend]
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "k7d backend %s for runtime class %s has no capabilities", s.Backend, s.RuntimeClass)
	}
	kept := keep(names, peer)
	if len(kept) == 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "runtime class %s has no k7 capabilities", s.RuntimeClass)
	}
	return &driverapi.GetCapabilitiesResponse{Runtimes: []*driverapi.RuntimeCapabilities{{
		RuntimeClass: s.RuntimeClass,
		CpuPool:      s.CPUPool,
		Capabilities: kept,
	}}}, nil
}

// suspend means a snapshot outlives its pod. k7d keeps a sandbox snapshot
// after the pod is deleted from control protocol 4 on.
func keep(names []string, peer uint32) []string {
	var out []string
	for _, name := range names {
		if _, ok := vocabulary[name]; ok {
			out = append(out, name)
		}
	}
	if peer >= 4 && slices.Contains(out, "snapshot") {
		out = append(out, "suspend")
		slices.Sort(out)
	}
	return out
}
