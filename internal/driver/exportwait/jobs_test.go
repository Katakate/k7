// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package exportwait

import (
	"context"
	"errors"
	"testing"
)

func TestJobsRunAFailedJobAgainAndKeepAResult(t *testing.T) {
	var jobs Jobs[string]
	runs := 0
	do := func(err error) (string, error) {
		return jobs.Do(t.Context(), "a", ErrRunning(), func() (string, error) {
			runs++
			return "out", err
		})
	}
	if _, err := do(errors.New("disk full")); err == nil {
		t.Fatal("the failure was not returned")
	}
	for range 2 {
		if out, err := do(nil); err != nil || out != "out" {
			t.Fatalf("after a failure: %q %v", out, err)
		}
	}
	if runs != 2 {
		t.Fatalf("ran %d times, want 2", runs)
	}
	jobs.Forget(func(id string, out string) bool { return id == "a" && out == "out" })
	if _, err := do(nil); err != nil || runs != 3 {
		t.Fatalf("after Forget: runs %d %v", runs, err)
	}
}

func TestJobsReturnRunningAndDeliverTheLateFailure(t *testing.T) {
	var jobs Jobs[int]
	release := make(chan struct{})
	run := func() (int, error) {
		<-release
		return 0, errors.New("late")
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := jobs.Do(ended, "a", ErrRunning(), run); !Pending(err) {
		t.Fatalf("running job: %v", err)
	}
	jobs.Forget(func(string, int) bool { return true })
	close(release)
	if _, err := jobs.Do(t.Context(), "a", ErrRunning(), func() (int, error) { return 1, nil }); err == nil || err.Error() != "late" {
		t.Fatalf("the running job was replaced: %v", err)
	}
}
