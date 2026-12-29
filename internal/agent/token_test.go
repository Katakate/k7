// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package agent

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestNodeNameFromToken(t *testing.T) {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"kubernetes.io":{"node":{"name":"node-a"}}}`))
	got, err := NodeNameFromToken("e30." + payload + ".sig")
	if err != nil || got != "node-a" {
		t.Fatalf("node %q: %v", got, err)
	}
	if _, err := NodeNameFromToken("e30.e30.sig"); err == nil || !strings.Contains(err.Error(), "ServiceAccountTokenPodNodeInfo") {
		t.Fatalf("missing claim: %v", err)
	}
}
