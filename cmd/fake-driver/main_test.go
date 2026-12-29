// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package main

import "testing"

func TestParseFlags(t *testing.T) {
	cfg, err := parseFlags([]string{
		"--socket=/run/k7/drivers/fake.sock",
		"--health-bind-address=0.0.0.0:8082",
		"--runtime-class=k7-fc",
		"--cpu-pool=fake",
		"--node-name=node-a",
		"--capabilities=pause,snapshot",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.capabilities) != 2 || cfg.runtimeClass != "k7-fc" {
		t.Fatalf("config: %+v", cfg)
	}
	if _, err := parseFlags([]string{
		"--socket=/run/k7/drivers/fake.sock",
		"--health-bind-address=0.0.0.0:8082",
		"--runtime-class=k7-fc",
		"--cpu-pool=fake",
		"--node-name=node-a",
		"--capabilities=pause,,snapshot",
	}); err == nil {
		t.Fatal("empty capability entry must fail")
	}
	if _, err := parseFlags(nil); err == nil {
		t.Fatal("missing flags must fail")
	}
}
