// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package exportwait

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPollWaitsUntilTheSlowCallFinishes(t *testing.T) {
	start := time.Now()
	n := 0
	digest, bytes, err := Poll(context.Background(), 50*time.Millisecond, 2*time.Second, func(context.Context) (string, int64, error) {
		n++
		if time.Since(start) < 180*time.Millisecond {
			return "", 0, ErrRunning()
		}
		return "sha256:ab", 12, nil
	})
	if err != nil || digest != "sha256:ab" || bytes != 12 || n < 2 {
		t.Fatalf("poll %s %d %v calls %d", digest, bytes, err, n)
	}
}

func TestPollStopsAtTheLimit(t *testing.T) {
	_, _, err := Poll(context.Background(), 30*time.Millisecond, 80*time.Millisecond, func(context.Context) (string, int64, error) {
		return "", 0, ErrRunning()
	})
	if err == nil {
		t.Fatal("expected limit error")
	}
}

func TestLimitGrowsWithBundleSize(t *testing.T) {
	small := Limit(10*time.Second, 4096)
	large := Limit(10*time.Second, 11<<30)
	if small <= 10*time.Second || large <= small {
		t.Fatalf("limits small %s large %s", small, large)
	}
}

func TestPollPairWaitsUntilTheSlowImportFinishes(t *testing.T) {
	start := time.Now()
	n := 0
	id, pool, err := PollPair(context.Background(), 50*time.Millisecond, 2*time.Second, func(context.Context) (string, string, error) {
		n++
		if time.Since(start) < 180*time.Millisecond {
			return "", "", ErrImportRunning()
		}
		return "snap-1", "pool-a", nil
	})
	if err != nil || id != "snap-1" || pool != "pool-a" || n < 2 {
		t.Fatalf("poll %s %s %v calls %d", id, pool, err, n)
	}
}

func TestPollPairTreatsDeadlineExceededAsStillRunning(t *testing.T) {
	start := time.Now()
	n := 0
	deadline := status.Error(codes.DeadlineExceeded, "ImportBundle: rpc error: code = DeadlineExceeded desc = stream terminated by RST_STREAM with error code: CANCEL")
	id, pool, err := PollPair(context.Background(), 50*time.Millisecond, 2*time.Second, func(context.Context) (string, string, error) {
		n++
		if time.Since(start) < 180*time.Millisecond {
			return "", "", deadline
		}
		return "snap-1", "pool-a", nil
	})
	if err != nil || id != "snap-1" || pool != "pool-a" || n < 2 {
		t.Fatalf("poll %s %s %v calls %d", id, pool, err, n)
	}
}
