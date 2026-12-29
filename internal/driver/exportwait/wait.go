// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
// Package exportwait polls ExportBundle and ImportBundle until they finish or the size-based limit expires.
package exportwait

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	Running       = "ExportBundle: still running"
	ImportRunning = "ImportBundle: still running"
	cap           = 30 * time.Minute
	rate          = 8 << 20
)

func Pending(err error) bool {
	if err == nil {
		return false
	}
	// A gRPC client deadline cancels the stream before the driver can
	// return still-running, so a timeout is still an in-flight import or export.
	if status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	msg := err.Error()
	if status.Code(err) == codes.Unavailable && (strings.Contains(msg, Running) || strings.Contains(msg, ImportRunning)) {
		return true
	}
	return strings.Contains(msg, Running) || strings.Contains(msg, ImportRunning)
}

func ErrRunning() error {
	return status.Error(codes.Unavailable, Running)
}

func ErrImportRunning() error {
	return status.Error(codes.Unavailable, ImportRunning)
}

// Limit is rpc plus one second per 8 MiB of bundle, capped at 30 minutes.
func Limit(rpc time.Duration, bytes int64) time.Duration {
	if rpc <= 0 {
		return 0
	}
	if bytes < 1 {
		bytes = 1
	}
	extra := time.Duration(bytes/rate+1) * time.Second
	limit := rpc + extra
	if limit > cap {
		return cap
	}
	return limit
}

func Poll(ctx context.Context, rpc, limit time.Duration, call func(context.Context) (string, int64, error)) (string, int64, error) {
	if rpc <= 0 || limit <= 0 || call == nil {
		return "", 0, fmt.Errorf("ExportBundle poll requires rpc timeout, limit, and call")
	}
	deadline := time.Now().Add(limit)
	for {
		if !time.Now().Before(deadline) {
			return "", 0, fmt.Errorf("ExportBundle exceeded %s", limit)
		}
		callCtx, cancel := context.WithTimeout(ctx, rpc)
		digest, n, err := call(callCtx)
		cancel()
		if err == nil {
			return digest, n, nil
		}
		if !Pending(err) {
			return "", 0, err
		}
		wait := rpc / 5
		if wait < 20*time.Millisecond {
			wait = 20 * time.Millisecond
		}
		remain := time.Until(deadline)
		if remain < wait {
			wait = remain
		}
		if wait <= 0 {
			return "", 0, fmt.Errorf("ExportBundle exceeded %s", limit)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", 0, ctx.Err()
		case <-timer.C:
		}
	}
}

func PollPair(ctx context.Context, rpc, limit time.Duration, call func(context.Context) (string, string, error)) (string, string, error) {
	if rpc <= 0 || limit <= 0 || call == nil {
		return "", "", fmt.Errorf("ImportBundle poll requires rpc timeout, limit, and call")
	}
	deadline := time.Now().Add(limit)
	for {
		if !time.Now().Before(deadline) {
			return "", "", fmt.Errorf("ImportBundle exceeded %s", limit)
		}
		callCtx, cancel := context.WithTimeout(ctx, rpc)
		a, b, err := call(callCtx)
		cancel()
		if err == nil {
			return a, b, nil
		}
		if !Pending(err) {
			return "", "", err
		}
		wait := rpc / 5
		if wait < 20*time.Millisecond {
			wait = 20 * time.Millisecond
		}
		remain := time.Until(deadline)
		if remain < wait {
			wait = remain
		}
		if wait <= 0 {
			return "", "", fmt.Errorf("ImportBundle exceeded %s", limit)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", "", ctx.Err()
		case <-timer.C:
		}
	}
}
