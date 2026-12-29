// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/Katakate/k7/drivers/k7d/server"
	"github.com/Katakate/k7/drivers/k7d/wire"
)

type config struct {
	socket    string
	k7dSocket string
	health    string
	runtime   string
	backend   string
	pool      string
	node      string
	export    string
	cri       string
	storage   []string
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("k7d-driver", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	socket := fs.String("socket", "", "absolute path of the driver gRPC socket")
	k7dSocket := fs.String("k7d-socket", "", "absolute path of the k7d control socket")
	health := fs.String("health-bind-address", "", "health listen address, for example 0.0.0.0:8082")
	runtime := fs.String("runtime-class", "", "runtime class this driver serves")
	backend := fs.String("k7d-backend", "", "k7d backend kind that serves the runtime class, for example native or firecracker")
	pool := fs.String("cpu-pool", "", "cpu pool reported for that runtime class; auto names it after this node's cpu vendor, family and model")
	node := fs.String("node-name", "", "node name written on fork pod patches")
	export := fs.String("k7d-export-root", "", "absolute path of the k7d snapshot export hold")
	cri := fs.String("cri-state-dir", "", "comma-separated absolute paths of the directories where the container runtime keeps sandbox OCI configs")
	storage := fs.String("object-storage", "", "arguments for k7d-snapshot-mover that name the bucket and the key files; empty uses no object storage")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	cfg := config{socket: *socket, k7dSocket: *k7dSocket, health: *health, runtime: *runtime, backend: *backend, pool: *pool, node: *node, export: *export, cri: *cri, storage: strings.Fields(*storage)}
	if cfg.socket == "" || cfg.k7dSocket == "" || cfg.health == "" || cfg.runtime == "" || cfg.backend == "" || cfg.pool == "" || cfg.node == "" || cfg.export == "" || cfg.cri == "" {
		return config{}, errors.New("socket, k7d-socket, health-bind-address, runtime-class, k7d-backend, cpu-pool, node-name, k7d-export-root, and cri-state-dir are required")
	}
	if !filepath.IsAbs(cfg.export) {
		return config{}, errors.New("k7d-export-root must be an absolute path")
	}
	if !filepath.IsAbs(cfg.socket) || !filepath.IsAbs(cfg.k7dSocket) {
		return config{}, errors.New("socket and k7d-socket must be absolute paths")
	}
	if err := wire.RefuseState(cfg.socket); err != nil {
		return config{}, err
	}
	if err := wire.RefuseState(cfg.k7dSocket); err != nil {
		return config{}, err
	}
	return cfg, nil
}

// cpuPool names this node's CPU from the text of /proc/cpuinfo.
func cpuPool(cpuinfo string) (string, error) {
	var parts []string
	for _, key := range []string{"vendor_id", "cpu family", "model"} {
		m := regexp.MustCompile(`(?m)^` + key + `\s*: (\w+)$`).FindStringSubmatch(cpuinfo)
		if m == nil {
			return "", fmt.Errorf("cpu-pool auto: /proc/cpuinfo has no %s", key)
		}
		parts = append(parts, m[1])
	}
	return strings.Join(parts, "-"), nil
}

// joinSocketGroup joins the groups of the k7d socket and, first, of its folder. Their ids differ between nodes.
func joinSocketGroup(socket string) (gid int, err error) {
	for _, path := range []string{filepath.Dir(socket), socket} {
		info, err := os.Stat(path)
		if err != nil {
			return 0, err
		}
		gid = int(info.Sys().(*syscall.Stat_t).Gid)
		groups, err := os.Getgroups()
		if err == nil && !slices.Contains(groups, gid) {
			err = syscall.Setgroups(append(groups, gid))
		}
		if err != nil {
			return 0, err
		}
	}
	return gid, nil
}

func prepareStaging(dir string) error {
	if dir == "" || !filepath.IsAbs(dir) {
		return errors.New("prepare-staging requires an absolute directory")
	}
	if err := os.MkdirAll(dir, 0o770); err != nil {
		return err
	}
	// k7d, another user, reaches the one folder that is meant for it.
	if err := os.Chmod(dir, 0o771); err != nil {
		return err
	}
	probe, err := os.CreateTemp(dir, ".writable-")
	if err != nil {
		return err
	}
	return errors.Join(probe.Close(), os.Remove(probe.Name()))
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "prepare-staging" {
		if err := prepareStaging(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if cfg.pool == "auto" {
		raw, readErr := os.ReadFile("/proc/cpuinfo")
		if cfg.pool, err = cpuPool(string(raw)); readErr != nil || err != nil {
			fmt.Fprintln(os.Stderr, errors.Join(readErr, err))
			os.Exit(1)
		}
	}
	gid, err := joinSocketGroup(cfg.k7dSocket)
	if err != nil {
		fmt.Fprintf(os.Stderr, "join the group of %s: %v\n", cfg.k7dSocket, err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	err = server.Serve(ctx, cfg.socket, cfg.k7dSocket, cfg.health, server.Config{
		RuntimeClass: cfg.runtime, Backend: cfg.backend, CPUPool: cfg.pool, NodeName: cfg.node, ExportRoot: cfg.export, CRIStateDir: cfg.cri,
		Storage: server.Storage{Mover: "/k7d-snapshot-mover", Args: cfg.storage, PullDir: "/var/lib/k7/staging", GID: gid},
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
