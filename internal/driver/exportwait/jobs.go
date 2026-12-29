// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package exportwait

import (
	"context"
	"sync"
)

// Jobs runs a bundle copy past the deadline of the RPC that started it.
// The zero value is ready.
type Jobs[T any] struct {
	mu   sync.Mutex
	jobs map[string]*job[T]
}

type job[T any] struct {
	done chan struct{}
	out  T
	err  error
}

// Do joins the job named id, or starts it, and returns running when ctx
// ends first. A result stays until Forget. An error is returned once and
// dropped, so the next call runs the job again.
func (j *Jobs[T]) Do(ctx context.Context, id string, running error, run func() (T, error)) (T, error) {
	j.mu.Lock()
	cur := j.jobs[id]
	if cur == nil {
		cur = &job[T]{done: make(chan struct{})}
		if j.jobs == nil {
			j.jobs = map[string]*job[T]{}
		}
		j.jobs[id] = cur
		go func() {
			cur.out, cur.err = run()
			close(cur.done)
		}()
	}
	j.mu.Unlock()
	select {
	case <-cur.done:
	case <-ctx.Done():
		select {
		case <-cur.done:
		default:
			var none T
			return none, running
		}
	}
	if cur.err != nil {
		j.mu.Lock()
		if j.jobs[id] == cur {
			delete(j.jobs, id)
		}
		j.mu.Unlock()
	}
	return cur.out, cur.err
}

// Forget drops each finished job that match selects. A running job stays:
// a second copy must not write the same directory.
func (j *Jobs[T]) Forget(match func(id string, out T) bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for id, cur := range j.jobs {
		select {
		case <-cur.done:
			if match(id, cur.out) {
				delete(j.jobs, id)
			}
		default:
		}
	}
}
