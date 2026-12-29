// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package handshake_test

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Katakate/k7/drivers/k7d"
	"github.com/Katakate/k7/drivers/k7d/handshake"
	"github.com/Katakate/k7/internal/agent"
)

func TestFixtureTwoBehindIsRefused(t *testing.T) {
	var hello struct {
		Proto   string `json:"proto"`
		Version uint32 `json:"version"`
	}
	raw := readFixture(t, "control-hello-two-behind.json")
	if err := json.Unmarshal(raw, &hello); err != nil {
		t.Fatal(err)
	}
	err := handshake.Accept(hello.Proto, hello.Version)
	if err == nil || !namesBoth(err.Error(), hello.Version) {
		t.Fatalf("hello fixture: %v", err)
	}
	var pong struct {
		ProtoVersion uint32 `json:"proto_version"`
	}
	if err := json.Unmarshal(readFixture(t, "agent-pong-two-behind.json"), &pong); err != nil {
		t.Fatal(err)
	}
	err = handshake.Accept(handshake.ProtoName, pong.ProtoVersion)
	if err == nil || !namesBoth(err.Error(), pong.ProtoVersion) {
		t.Fatalf("pong fixture: %v", err)
	}
}

func TestLiveReplyKeepsDilationAndDoesNotLabelIt(t *testing.T) {
	var reply map[string]any
	if err := json.Unmarshal(readFixture(t, "live-reply.json"), &reply); err != nil {
		t.Fatal(err)
	}
	var ops []string
	path := listen(t, func(req map[string]any) map[string]any {
		op, _ := req["op"].(string)
		ops = append(ops, op)
		if op == "hello" {
			if req["proto"] != handshake.ProtoName || req["version"] != float64(handshake.ProtoVersion) {
				return map[string]any{"status": "error", "message": "bad hello"}
			}
			return map[string]any{"status": "hello", "proto": handshake.ProtoName, "version": float64(handshake.ProtoVersion), "daemon_version": "test"}
		}
		if op != "capabilities" {
			return map[string]any{"status": "error", "message": "unexpected op"}
		}
		return reply
	})
	got, probe, err := handshake.Read(k7d.Dial, path)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) < 2 || ops[0] != "hello" || ops[1] != "capabilities" {
		t.Fatalf("ops %v", ops)
	}
	if !slices.Contains(got["native"], "dilation") || !slices.IsSorted(got["native"]) || probe == "" {
		t.Fatalf("bits %v probe %q", got["native"], probe)
	}
	srv := &handshake.Server{Socket: path, RuntimeClass: "k7", Backend: "native", CPUPool: "shared", Dial: k7d.Dial}
	resp, err := srv.GetCapabilities(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	names := resp.GetRuntimes()[0].GetCapabilities()
	for _, banned := range []string{"dilation", "dilation_kvm_patch", "pci", "ksm", "virtio_fs", "guest_debug"} {
		if slices.Contains(names, banned) {
			t.Fatalf("label vocabulary includes %s: %v", banned, names)
		}
	}
	if !slices.Contains(names, "pause") || !slices.Contains(names, "share-memory") || !slices.Contains(names, "suspend") || !slices.IsSorted(names) {
		t.Fatalf("native row %v", names)
	}
	labels, err := agent.LabelsFromRuntimes(resp.GetRuntimes())
	if err != nil {
		t.Fatal(err)
	}
	for key := range labels {
		if strings.Contains(key, "dilation") || strings.Contains(key, "pci") || strings.Contains(key, "ksm") {
			t.Fatalf("daemon fact label %s", key)
		}
	}
	fc := &handshake.Server{Socket: path, RuntimeClass: "k7-fc", Backend: "firecracker", CPUPool: "shared", Dial: k7d.Dial}
	fcResp, err := fc.GetCapabilities(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := fcResp.GetRuntimes()[0].GetRuntimeClass(); got != "k7-fc" {
		t.Fatalf("firecracker row is published for runtime class %q, want k7-fc", got)
	}
	fcNames := fcResp.GetRuntimes()[0].GetCapabilities()
	if !slices.Contains(fcNames, "vm-isolation") || slices.Contains(fcNames, "share-memory") || slices.Contains(fcNames, "dilation") {
		t.Fatalf("firecracker row %v", fcNames)
	}
	missing := &handshake.Server{Socket: path, RuntimeClass: "gvisor", Backend: "gvisor", CPUPool: "shared", Dial: k7d.Dial}
	if _, err := missing.GetCapabilities(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "gvisor") {
		t.Fatalf("missing runtime class: %v", err)
	}
}

func TestSuspendFollowsSnapshotOnProtocolFour(t *testing.T) {
	for _, tc := range []struct {
		version float64
		bits    map[string]any
		want    bool
	}{
		{4, map[string]any{"pause": true, "snapshot": true}, true},
		{3, map[string]any{"pause": true, "snapshot": true}, false},
		{4, map[string]any{"pause": true, "suspend": true}, false},
	} {
		path := listen(t, func(req map[string]any) map[string]any {
			if req["op"] == "hello" {
				return map[string]any{"status": "hello", "proto": handshake.ProtoName, "version": tc.version}
			}
			return map[string]any{"status": "capabilities", "backends": []any{map[string]any{"kind": "firecracker", "capabilities": tc.bits}}}
		})
		srv := &handshake.Server{Socket: path, RuntimeClass: "k7-fc", Backend: "firecracker", CPUPool: "fake", Dial: k7d.Dial}
		resp, err := srv.GetCapabilities(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		names := resp.GetRuntimes()[0].GetCapabilities()
		if slices.Contains(names, "suspend") != tc.want || !slices.Contains(names, "pause") || !slices.IsSorted(names) {
			t.Fatalf("version %v bits %v published %v", tc.version, tc.bits, names)
		}
	}
}

func namesBoth(msg string, peer uint32) bool {
	return strings.Contains(msg, jsonNumber(peer)) && strings.Contains(msg, jsonNumber(handshake.ProtoVersion)) && strings.Contains(msg, jsonNumber(handshake.ProtoVersion-1))
}

func jsonNumber(n uint32) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func listen(t *testing.T, handle func(map[string]any) map[string]any) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "k7d.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				line, err := bufio.NewReader(conn).ReadBytes('\n')
				if err != nil {
					return
				}
				var req map[string]any
				if json.Unmarshal(line, &req) != nil {
					return
				}
				raw, _ := json.Marshal(handle(req))
				_, _ = conn.Write(append(raw, '\n'))
			}()
		}
	}()
	return path
}
