// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package sched

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/nodeexec/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sync"
	"time"
)

const TaskRetain = 2 * time.Minute

type Bell struct {
	mu sync.Mutex
	n  uint64
	ch chan struct{}
}

func NewBell() *Bell { return &Bell{ch: make(chan struct{})} }
func (b *Bell) Ring() {
	b.mu.Lock()
	b.n++
	close(b.ch)
	b.ch = make(chan struct{})
	b.mu.Unlock()
}
func (b *Bell) Wait(ctx context.Context, seen uint64) (uint64, error) {
	b.mu.Lock()
	if b.n != seen {
		n := b.n
		b.mu.Unlock()
		return n, nil
	}
	ch := b.ch
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return seen, ctx.Err()
	case <-ch:
		b.mu.Lock()
		n := b.n
		b.mu.Unlock()
		return n, nil
	}
}

type Gate struct {
	mu sync.Mutex
	m  map[string]*sync.Mutex
}

func (g *Gate) Lock(id string) func() {
	if id == "" {
		return func() {}
	}
	g.mu.Lock()
	if g.m == nil {
		g.m = map[string]*sync.Mutex{}
	}
	got := g.m[id]
	if got == nil {
		got = &sync.Mutex{}
		g.m[id] = got
	}
	g.mu.Unlock()
	got.Lock()
	return got.Unlock
}

func SandboxID(op string, raw json.RawMessage) string {
	switch op {
	case "pause", "resume", "deleteSnapshot", "createSnapshot":
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return s
		}
	case "rollback":
		var pair [2]string
		if json.Unmarshal(raw, &pair) == nil {
			return pair[0]
		}
	default:
		var probe struct {
			PodUID string `json:"podUID"`
			PodUid string `json:"podUid"`
		}
		if json.Unmarshal(raw, &probe) == nil {
			if probe.PodUID != "" {
				return probe.PodUID
			}
			return probe.PodUid
		}
	}
	return ""
}

func Call(ctx context.Context, c client.Client, changed *Bell, op string, args, out any) error {
	node := agent.NodeOf(ctx)
	if _, timed := ctx.Deadline(); node == "" || !timed {
		return fmt.Errorf("%s: exec node or deadline is not set", op)
	}
	pod, err := onePod(ctx, c, node)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	rawArgs, err := wire.Wrap(args)
	if err != nil {
		return err
	}
	var buf [8]byte
	if _, err = rand.Read(buf[:]); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	task := &k7v1.NodeTask{ObjectMeta: metav1.ObjectMeta{Name: hex.EncodeToString(buf[:]), Namespace: pod.Namespace}, Spec: k7v1.NodeTaskSpec{NodeName: node, Op: op, Args: runtime.RawExtension{Raw: rawArgs}, Deadline: metav1.NewTime(deadline)}}
	if changed == nil {
		return fmt.Errorf("%s: task watch is not set", op)
	}
	if err = c.Create(ctx, task); err != nil {
		return err
	}
	defer func() { _ = c.Delete(context.WithoutCancel(ctx), task) }()
	key := client.ObjectKeyFromObject(task)
	var seen uint64
	for {
		var cur k7v1.NodeTask
		err = c.Get(ctx, key, &cur)
		if err == nil && cur.Status.Complete {
			return decode(op, cur.Status, out)
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		seen, err = changed.Wait(ctx, seen)
		if err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
	}
}

func decode(op string, st k7v1.NodeTaskStatus, out any) error {
	if st.Error != "" || st.Code != 0 {
		code := codes.Code(st.Code)
		if code == codes.OK {
			code = codes.Unknown
		}
		return status.Error(code, st.Error)
	}
	if out != nil && len(st.Body.Raw) > 0 {
		body, err := wire.Unwrap(st.Body.Raw)
		if err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
		if err := json.Unmarshal(body, out); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
	}
	return nil
}

func Finish(c client.Client, task *k7v1.NodeTask, body []byte, runErr error) error {
	task.Status.Complete = true
	if runErr != nil {
		st, ok := status.FromError(runErr)
		if !ok {
			st = status.New(codes.Unknown, runErr.Error())
		}
		task.Status.Code, task.Status.Error = int32(st.Code()), st.Message()
	} else if len(body) > 0 {
		wrapped, err := wire.Wrap(json.RawMessage(body))
		if err != nil {
			return err
		}
		task.Status.Body = runtime.RawExtension{Raw: wrapped}
	}
	return c.Status().Update(context.Background(), task)
}

type Cleaner struct{ client.Client }

func (c *Cleaner) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var task k7v1.NodeTask
	if err := c.Get(ctx, req.NamespacedName, &task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	expired := !task.Spec.Deadline.IsZero() && time.Now().After(task.Spec.Deadline.Time)
	if !task.Status.Complete && !expired {
		if task.Spec.Deadline.IsZero() {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{RequeueAfter: time.Until(task.Spec.Deadline.Time)}, nil
	}
	age := time.Since(task.CreationTimestamp.Time)
	if age >= TaskRetain {
		return ctrl.Result{}, c.Delete(ctx, &task)
	}
	return ctrl.Result{RequeueAfter: TaskRetain - age}, nil
}
func (c *Cleaner) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("nodetaskgc").For(&k7v1.NodeTask{}).Complete(c)
}

func onePod(ctx context.Context, c client.Client, node string) (*corev1.Pod, error) {
	var list corev1.PodList
	if err := c.List(ctx, &list, client.MatchingLabels{agent.ComponentLabel: agent.NodeAgentComponent}, client.MatchingFields{agent.PodNodeIndex: node}); err != nil {
		return nil, err
	}
	if len(list.Items) != 1 {
		return nil, fmt.Errorf("node %s has %d node-agent pods", node, len(list.Items))
	}
	return &list.Items[0], nil
}
