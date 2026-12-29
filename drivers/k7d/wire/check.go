// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package wire

import (
	"fmt"
	"math"
)

// ValidateRequest checks a control request against the published schema.
func ValidateRequest(v any) error {
	if err := load(); err != nil {
		return err
	}
	return validate(reqSchema, v, reqDefs)
}

// ValidateResponse checks a control reply against the published schema.
func ValidateResponse(v any) error {
	if err := load(); err != nil {
		return err
	}
	return validate(respSchema, v, respDefs)
}

func validate(schema, v any, defs map[string]any) error {
	s, ok := schema.(map[string]any)
	if !ok {
		return fmt.Errorf("schema %T", schema)
	}
	if ref, ok := s["$ref"].(string); ok {
		const prefix = "#/definitions/"
		if len(ref) <= len(prefix) || ref[:len(prefix)] != prefix || defs[ref[len(prefix):]] == nil {
			return fmt.Errorf("unresolved %s", ref)
		}
		return validate(defs[ref[len(prefix):]], v, defs)
	}
	if all, ok := s["allOf"].([]any); ok {
		for i, arm := range all {
			if err := validate(arm, v, defs); err != nil {
				return fmt.Errorf("allOf %d: %w", i, err)
			}
		}
	}
	if err := match("oneOf", s, v, defs); err != nil {
		return err
	}
	if err := match("anyOf", s, v, defs); err != nil {
		return err
	}
	if enum, ok := s["enum"].([]any); ok && !inEnum(enum, v) {
		return fmt.Errorf("%v is not in the enum", v)
	}
	if typ, ok := s["type"]; ok {
		if err := checkType(typ, v); err != nil {
			return err
		}
	}
	if n, ok := v.(float64); ok {
		if min, ok := s["minimum"].(float64); ok && n < min {
			return fmt.Errorf("%v is below %v", n, min)
		}
	}
	if obj, ok := v.(map[string]any); ok {
		if err := checkObject(s, obj, defs); err != nil {
			return err
		}
	}
	if arr, ok := v.([]any); ok {
		if items, ok := s["items"]; ok && items != nil {
			for i, item := range arr {
				if err := validate(items, item, defs); err != nil {
					return fmt.Errorf("[%d]: %w", i, err)
				}
			}
		}
	}
	return nil
}

func match(key string, s map[string]any, v any, defs map[string]any) error {
	arms, ok := s[key].([]any)
	if !ok {
		return nil
	}
	var failed error
	saw := false
	for _, arm := range arms {
		armMap, ok := arm.(map[string]any)
		if !ok || !discriminates(armMap, v) {
			continue
		}
		saw = true
		if err := validate(arm, v, defs); err != nil {
			failed = err
			continue
		}
		return nil
	}
	if saw {
		if failed != nil {
			return failed
		}
		return fmt.Errorf("no %s arm matched", key)
	}
	for _, arm := range arms {
		if err := validate(arm, v, defs); err == nil {
			return nil
		}
	}
	return fmt.Errorf("no %s arm matched", key)
}

func discriminates(arm map[string]any, v any) bool {
	props, _ := arm["properties"].(map[string]any)
	obj, _ := v.(map[string]any)
	if props == nil || obj == nil {
		return false
	}
	for _, key := range []string{"op", "status"} {
		spec, ok := props[key].(map[string]any)
		if !ok {
			continue
		}
		enum, ok := spec["enum"].([]any)
		if !ok || len(enum) != 1 {
			continue
		}
		return obj[key] == enum[0]
	}
	return false
}

func inEnum(enum []any, v any) bool {
	for _, item := range enum {
		if item == v {
			return true
		}
	}
	return false
}

func checkType(typ, v any) error {
	switch t := typ.(type) {
	case string:
		return oneType(t, v)
	case []any:
		for _, item := range t {
			name, _ := item.(string)
			if oneType(name, v) == nil {
				return nil
			}
		}
		return fmt.Errorf("%T is not %v", v, typ)
	default:
		return fmt.Errorf("schema type %T", typ)
	}
}

func oneType(name string, v any) error {
	switch name {
	case "string":
		if _, ok := v.(string); ok {
			return nil
		}
	case "boolean":
		if _, ok := v.(bool); ok {
			return nil
		}
	case "integer":
		n, ok := v.(float64)
		if ok && !math.IsInf(n, 0) && n == math.Trunc(n) {
			return nil
		}
	case "number":
		if _, ok := v.(float64); ok {
			return nil
		}
	case "object":
		if _, ok := v.(map[string]any); ok {
			return nil
		}
	case "array":
		if _, ok := v.([]any); ok {
			return nil
		}
	case "null":
		if v == nil {
			return nil
		}
	default:
		return fmt.Errorf("unknown schema type %s", name)
	}
	return fmt.Errorf("%T is not %s", v, name)
}

func checkObject(s map[string]any, obj map[string]any, defs map[string]any) error {
	if req, ok := s["required"].([]any); ok {
		for _, key := range req {
			name, _ := key.(string)
			if _, present := obj[name]; !present {
				return fmt.Errorf("missing %s", name)
			}
		}
	}
	props, _ := s["properties"].(map[string]any)
	addl, hasAddl := s["additionalProperties"]
	for key, val := range obj {
		if ps, ok := props[key]; ok {
			if err := validate(ps, val, defs); err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			continue
		}
		if !hasAddl {
			continue
		}
		if allow, ok := addl.(bool); ok && !allow {
			return fmt.Errorf("unexpected %s", key)
		}
		if sub, ok := addl.(map[string]any); ok {
			if err := validate(sub, val, defs); err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
		}
	}
	return nil
}
