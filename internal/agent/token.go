// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package agent

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
)

func NodeNameFromToken(raw string) (string, error) {
	parts := strings.Split(strings.TrimSpace(raw), ".")
	if len(parts) != 3 {
		return "", fmt.Errorf("service account token has no node name; ServiceAccountTokenPodNodeInfo is required")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", fmt.Errorf("service account token has no node name; ServiceAccountTokenPodNodeInfo is required")
	}
	var claims struct {
		Kubernetes struct {
			Node struct {
				Name string `json:"name"`
			} `json:"node"`
		} `json:"kubernetes.io"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Kubernetes.Node.Name == "" {
		return "", fmt.Errorf("service account token has no node name; ServiceAccountTokenPodNodeInfo is required")
	}
	return claims.Kubernetes.Node.Name, nil
}
