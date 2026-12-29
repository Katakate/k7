// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/Katakate/k7/internal/driver/fake"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

type config struct {
	socket       string
	health       string
	runtimeClass string
	cpuPool      string
	nodeName     string
	capabilities []string
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("k7-fake-driver", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	socket := fs.String("socket", "", "absolute path of the driver Unix socket")
	health := fs.String("health-bind-address", "", "health listen address, for example 0.0.0.0:8082")
	runtimeClass := fs.String("runtime-class", "", "runtime class this driver serves")
	cpuPool := fs.String("cpu-pool", "", "cpu pool reported for that runtime class")
	nodeName := fs.String("node-name", "", "node name written on fork pod patches")
	caps := fs.String("capabilities", "", "comma-separated capabilities this process can perform")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if *socket == "" || *health == "" || *runtimeClass == "" || *cpuPool == "" || *nodeName == "" || *caps == "" {
		return config{}, errors.New("socket, health-bind-address, runtime-class, cpu-pool, node-name, and capabilities are required")
	}
	parts := strings.Split(*caps, ",")
	clean := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return config{}, fmt.Errorf("capabilities %q contains an empty entry", *caps)
		}
		clean = append(clean, part)
	}
	return config{
		socket:       *socket,
		health:       *health,
		runtimeClass: *runtimeClass,
		cpuPool:      *cpuPool,
		nodeName:     *nodeName,
		capabilities: clean,
	}, nil
}
func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	err = fake.Serve(ctx, cfg.socket, cfg.health, fake.Config{
		RuntimeClass: cfg.runtimeClass,
		CPUPool:      cfg.cpuPool,
		NodeName:     cfg.nodeName,
		Capabilities: cfg.capabilities,
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
