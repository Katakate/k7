// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package wire

import (
	"embed"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
)

//go:embed schemas/*.json
var raw embed.FS

const stateDir = "/var/lib/k7d"

var (
	once       sync.Once
	loadErr    error
	reqSchema  map[string]any
	respSchema map[string]any
	reqDefs    map[string]any
	respDefs   map[string]any
)

func load() error {
	once.Do(func() { loadErr = loadFS() })
	return loadErr
}

func loadFS() error {
	var err error
	reqSchema, reqDefs, err = schema("schemas/k7d-control-request.schema.json")
	if err != nil {
		return err
	}
	respSchema, respDefs, err = schema("schemas/k7d-control-response.schema.json")
	return err
}

func schema(name string) (map[string]any, map[string]any, error) {
	body, err := raw.ReadFile(name)
	if err != nil {
		return nil, nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", name, err)
	}
	defs, _ := doc["definitions"].(map[string]any)
	if defs == nil || doc["oneOf"] == nil {
		return nil, nil, fmt.Errorf("%s: schema has no oneOf", name)
	}
	return doc, defs, nil
}

const exportRoot = "/var/lib/k7d/exports"

// ExportHold reports a snapshot_export directory under /var/lib/k7d/exports.
func ExportHold(name string) bool {
	if name == "" {
		return false
	}
	clean := filepath.Clean(name)
	rel, err := filepath.Rel(exportRoot, clean)
	return err == nil && rel != "." && rel != ".." && !strings.Contains(rel, string(filepath.Separator)) && !strings.HasPrefix(rel, "..")
}

// RefuseState rejects a path the driver must not touch.
func RefuseState(name string) error {
	if name == "" {
		return nil
	}
	clean := filepath.Clean(name)
	if clean == stateDir || strings.HasPrefix(clean, stateDir+string(filepath.Separator)) {
		return fmt.Errorf("refusing %s under /var/lib/k7d", name)
	}
	return nil
}
