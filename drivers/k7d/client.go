// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package k7d

import (
	"encoding/json"
	"fmt"
	"net"
)

func Dial(path string, req any) (map[string]any, error) {
	if path == "" {
		return nil, fmt.Errorf("k7d socket path is required")
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		return nil, fmt.Errorf("dial k7d socket: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if err = json.NewEncoder(conn).Encode(req); err != nil {
		return nil, fmt.Errorf("write k7d socket: %w", err)
	}
	var resp map[string]any
	if err = json.NewDecoder(conn).Decode(&resp); err != nil {
		return nil, fmt.Errorf("read k7d socket: %w", err)
	}
	status, _ := resp["status"].(string)
	if status == "error" {
		message, _ := resp["message"].(string)
		if message == "" {
			message = "k7d returned an error without a message"
		}
		return nil, fmt.Errorf("k7d: %s", message)
	}
	if status == "" {
		return nil, fmt.Errorf("k7d response has no status")
	}
	return resp, nil
}
