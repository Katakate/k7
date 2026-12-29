// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package usage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	usageEventsPath  = "/v1/usage/events"
	batchContentType = "application/cloudevents-batch+json"
)

func loadHeaders(dir, key string) (map[string]string, error) {
	if dir == "" || key == "" || strings.Contains(key, "/") || key == "." || key == ".." {
		return nil, fmt.Errorf("usage headers key %q is not a secret key", key)
	}
	raw, err := os.ReadFile(filepath.Join(dir, key))
	if err != nil {
		return nil, fmt.Errorf("usage headers %s/%s: %w", dir, key, err)
	}
	var headers map[string]string
	if err := json.Unmarshal(raw, &headers); err != nil {
		return nil, fmt.Errorf("usage headers %s/%s: %w", dir, key, err)
	}
	if len(headers) == 0 {
		return nil, fmt.Errorf("usage headers %s/%s is empty", dir, key)
	}
	for name, value := range headers {
		if name == "" || value == "" {
			return nil, fmt.Errorf("usage headers %s/%s has an empty name or value", dir, key)
		}
	}
	return headers, nil
}

func (s *Sampler) flushBatch(ctx context.Context) error {
	if len(s.pending) == 0 {
		return nil
	}
	headers, err := loadHeaders(s.cfg.HeadersFile, s.cfg.HeadersKey)
	if err != nil {
		return err
	}
	events := make([]json.RawMessage, len(s.pending))
	for i, raw := range s.pending {
		events[i] = json.RawMessage(raw)
	}
	body, err := json.Marshal(events)
	if err != nil {
		return err
	}
	if err := s.post(ctx, body, batchContentType, headers); err != nil {
		return err
	}
	for _, raw := range s.pending {
		if err := s.disk.drop(raw); err != nil {
			return err
		}
	}
	s.pending = nil
	return nil
}
