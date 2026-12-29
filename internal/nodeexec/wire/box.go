// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package wire

import (
	"encoding/json"
	"fmt"
)

func Wrap(v any) ([]byte, error) {
	inner, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		V json.RawMessage `json:"v"`
	}{inner})
}
func Unwrap(raw []byte) (json.RawMessage, error) {
	var box struct {
		V json.RawMessage `json:"v"`
	}
	if err := json.Unmarshal(raw, &box); err != nil || len(box.V) == 0 {
		return nil, fmt.Errorf("task payload is not an object")
	}
	return box.V, nil
}
