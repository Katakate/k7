// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package wire

import (
	"encoding/json"
	"fmt"

	"github.com/Katakate/k7/drivers/k7d"
	"github.com/Katakate/k7/drivers/k7d/handshake"
)

// Exchange sends hello, then req. req is a typed control request. The
// reply is checked against the published schema and unmarshalled into dst.
func Exchange(socket string, req any, want string, dst any) error {
	if err := load(); err != nil {
		return err
	}
	if err := hello(socket); err != nil {
		return err
	}
	doc, op, err := document(req)
	if err != nil {
		return err
	}
	if err := validate(reqSchema, doc, reqDefs); err != nil {
		return fmt.Errorf("op %s: request: %w", op, err)
	}
	resp, err := k7d.Dial(socket, doc)
	if err != nil {
		return fmt.Errorf("op %s: %w", op, err)
	}
	if err := validate(respSchema, resp, respDefs); err != nil {
		return fmt.Errorf("op %s: response: %w", op, err)
	}
	if resp["status"] != want {
		return fmt.Errorf("op %s: k7d status %v", op, resp["status"])
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("op %s: response: %w", op, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("op %s: response: %w", op, err)
	}
	return nil
}

// Absent sends hello and reports that op is not in the published protocol.
// It does not send op.
func Absent(socket, op string) error {
	switch op {
	case "replica_add", "replica_delta", "replica_rebase", "replica_remove":
	default:
		return fmt.Errorf("op %s: not an unpublished driver op", op)
	}
	if err := load(); err != nil {
		return err
	}
	if err := hello(socket); err != nil {
		return err
	}
	return fmt.Errorf("op %s: daemon has no %s", op, op)
}

func hello(socket string) error {
	req := HelloRequest{Op: "hello", Proto: handshake.ProtoName, Version: handshake.ProtoVersion}
	doc, _, err := document(req)
	if err != nil {
		return err
	}
	if err := validate(reqSchema, doc, reqDefs); err != nil {
		return fmt.Errorf("hello: request: %w", err)
	}
	resp, err := k7d.Dial(socket, doc)
	if err != nil {
		return fmt.Errorf("hello: %w", err)
	}
	if err := validate(respSchema, resp, respDefs); err != nil {
		return fmt.Errorf("hello: response: %w", err)
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("hello: response: %w", err)
	}
	var got HelloReply
	if err := json.Unmarshal(raw, &got); err != nil {
		return fmt.Errorf("hello: response: %w", err)
	}
	if err := handshake.Accept(got.Proto, got.Version); err != nil {
		return fmt.Errorf("hello: %w", err)
	}
	if got.Status != "hello" {
		return fmt.Errorf("hello: k7d status %s", got.Status)
	}
	return nil
}

func document(req any) (map[string]any, string, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, "", err
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, "", err
	}
	op, _ := doc["op"].(string)
	if op == "" {
		return nil, "", fmt.Errorf("request has no op")
	}
	return doc, op, nil
}
