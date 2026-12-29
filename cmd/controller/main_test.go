// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package main

import "testing"

func TestParseFlagsRequiresEveryFlag(t *testing.T) {
	if _, err := parseFlags(nil); err == nil {
		t.Fatal("missing flags must fail")
	}
}

func TestParseFlags(t *testing.T) {
	cfg, err := parseFlags([]string{
		"--metrics-bind-address=127.0.0.1:8080",
		"--health-probe-bind-address=0.0.0.0:8081",
		"--leader-elect=false",
		"--leader-election-namespace=k7-system",
		"--cluster-name=k7",
		"--staging-dir=/var/lib/k7/staging",
		"--rpc-timeout=10s",
		"--webhook-port=9443",
		"--webhook-cert-dir=/certs",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.leaderElect || cfg.leaderNamespace != "k7-system" {
		t.Fatalf("config: %+v", cfg)
	}
	if _, err := parseFlags([]string{
		"--metrics-bind-address=127.0.0.1:8080",
		"--health-probe-bind-address=0.0.0.0:8081",
		"--leader-elect=maybe",
		"--leader-election-namespace=k7-system",
		"--cluster-name=k7",
		"--staging-dir=/var/lib/k7/staging",
		"--rpc-timeout=10s",
		"--webhook-port=9443",
		"--webhook-cert-dir=/certs",
	}); err == nil {
		t.Fatal("leader-elect=maybe must fail")
	}
}
