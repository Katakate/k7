// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package k7d

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Katakate/k7/drivers/k7d/handshake"
)

func Capabilities(path string) (map[string][]string, string, error) {
	return handshake.Read(Dial, path)
}

func TestCapabilitiesReadsReportedBits(t *testing.T) {
	path := serve(t, func(req map[string]any) map[string]any {
		if req["op"] != "capabilities" {
			return map[string]any{"status": "error", "message": "unexpected op"}
		}
		return map[string]any{"status": "capabilities", "backends": []any{
			map[string]any{"kind": "native", "capabilities": map[string]any{"pause": true, "fork-snapshot": true, "snapshot-export": false, "egress-fqdn": false}},
			map[string]any{"kind": "firecracker", "capabilities": map[string]any{"vm-isolation": true, "pause": true, "egress-fqdn": false}},
		}}
	})
	got, probe, err := Capabilities(path)
	if err != nil || probe != "" {
		t.Fatalf("bits %v probe %q: %v", got, probe, err)
	}
	if strings.Join(got["native"], ",") != "fork-snapshot,pause" || strings.Join(got["firecracker"], ",") != "pause,vm-isolation" {
		t.Fatalf("bits %v", got)
	}
	if _, ok := got["native"]; !ok || len(got) != 2 {
		t.Fatalf("backends %v", got)
	}
}

func TestCapabilitiesNamesAMissingOp(t *testing.T) {
	path := serve(t, func(map[string]any) map[string]any {
		return map[string]any{"status": "error", "message": "unknown variant capabilities, expected ping"}
	})
	_, _, err := Capabilities(path)
	if err == nil || !strings.Contains(err.Error(), "capabilities") {
		t.Fatalf("missing op: %v", err)
	}
}

func TestCapabilitiesKeepsAProbeFailure(t *testing.T) {
	probe := serve(t, func(map[string]any) map[string]any {
		return map[string]any{"status": "capabilities", "dilation_probe_error": "kvm patch missing", "backends": []any{
			map[string]any{"kind": "native", "capabilities": map[string]any{"pause": true}},
		}}
	})
	got, text, err := Capabilities(probe)
	if err != nil || text != "kvm patch missing" || strings.Join(got["native"], ",") != "pause" {
		t.Fatalf("probe %q bits %v: %v", text, got, err)
	}
	bad := serve(t, func(map[string]any) map[string]any {
		return map[string]any{"status": "capabilities", "backends": []any{
			map[string]any{"kind": "native", "capabilities": map[string]any{"pause": "yes"}},
		}}
	})
	if _, _, err := Capabilities(bad); err == nil || !strings.Contains(err.Error(), "pause") {
		t.Fatalf("bit: %v", err)
	}
}

func TestLiveSocket(t *testing.T) {
	path := os.Getenv("K7D_SOCKET")
	if path == "" {
		t.Skip("K7D_SOCKET is not set")
	}
	got, probe, err := Capabilities(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("capabilities %v probe %q", got, probe)
}

func serve(t *testing.T, handle func(map[string]any) map[string]any) string {
	t.Helper()
	return listen(t, func(req map[string]any) map[string]any {
		if req["op"] == "hello" {
			if req["proto"] != handshake.ProtoName || req["version"] != float64(handshake.ProtoVersion) {
				return map[string]any{"status": "error", "message": "bad hello"}
			}
			return map[string]any{"status": "hello", "proto": handshake.ProtoName, "version": float64(handshake.ProtoVersion), "daemon_version": "test"}
		}
		return handle(req)
	})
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
