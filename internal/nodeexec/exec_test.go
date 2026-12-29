// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package nodeexec

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/nodeexec/sched"
	"github.com/Katakate/k7/internal/nodeexec/wire"
	"google.golang.org/grpc/codes"
)

type pauseDriver struct {
	mu     sync.Mutex
	paused map[string]bool
}

func (d *pauseDriver) Pause(_ context.Context, podUID string, raw []byte) error {
	var pod corev1.Pod
	if err := json.Unmarshal(raw, &pod); err != nil || string(pod.UID) != podUID {
		return fmt.Errorf("pod %s of %s: %w", pod.UID, podUID, err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.paused == nil {
		d.paused = map[string]bool{}
	}
	d.paused[podUID] = true
	return nil
}
func (d *pauseDriver) Resume(context.Context, string) error           { return nil }
func (d *pauseDriver) Rollback(context.Context, string, string) error { return nil }
func (d *pauseDriver) CreateSnapshot(context.Context, string) (*driverapi.CreateSnapshotResponse, error) {
	return nil, nil
}
func (d *pauseDriver) DeleteSnapshot(context.Context, string) error { return nil }
func (d *pauseDriver) PrepareFork(context.Context, *driverapi.PrepareForkRequest) (*driverapi.PrepareForkResponse, error) {
	return nil, nil
}
func (d *pauseDriver) PostFork(context.Context, string, *driverapi.PostForkFixups) (*driverapi.PostForkFixups, error) {
	return nil, nil
}
func (d *pauseDriver) ReplicaAdd(context.Context, string, string, string) (string, string, error) {
	return "", "", nil
}
func (d *pauseDriver) ReplicaDelta(context.Context, string, string, string) (int64, string, error) {
	return 0, "", nil
}
func (d *pauseDriver) ExportBundle(context.Context, string, string) (string, int64, error) {
	return "", 0, nil
}
func (d *pauseDriver) ImportBundle(context.Context, string, string) (string, string, error) {
	return "", "", nil
}
func (d *pauseDriver) ReplicateFork(context.Context, string, string, string, string, string) error {
	return nil
}
func (d *pauseDriver) PodIdentity(context.Context, string) (string, string, error) {
	return "", "", nil
}

func TestPauseRoundTrip(t *testing.T) {
	exec, remote, drv, c := newExec(t)
	if err := runPause(exec, remote, c, "pod-1"); err != nil {
		t.Fatal(err)
	}
	if !drv.paused["pod-1"] {
		t.Fatalf("paused %v", drv.paused)
	}
}

func TestTenConcurrentPauses(t *testing.T) {
	exec, remote, drv, c := newExec(t)
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := range 10 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- runPause(exec, remote, c, fmt.Sprintf("pod-%d", i))
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	drv.mu.Lock()
	defer drv.mu.Unlock()
	if len(drv.paused) != 10 {
		t.Fatalf("paused %v", drv.paused)
	}
}

// agentClient sees only the agent's namespace, like the node agent's cache.
type agentClient struct{ client.Client }

func (c agentClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.Client.List(ctx, list, append(opts, client.InNamespace("k7-system"))...)
}

func newExec(t *testing.T) (*Executor, *Remote, *pauseDriver, client.Client) {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := k7v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: "k7-system", Labels: map[string]string{agent.ComponentLabel: agent.NodeAgentComponent}}, Spec: corev1.PodSpec{NodeName: "node-a"}}
	objs := []client.Object{pod}
	for i := range 10 {
		objs = append(objs, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("s%d", i), Namespace: "t", UID: types.UID(fmt.Sprintf("pod-%d", i))}, Spec: corev1.PodSpec{NodeName: "node-a"}})
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&k7v1.NodeTask{}).WithObjects(objs...).WithIndex(&corev1.Pod{}, agent.PodNodeIndex, func(obj client.Object) []string {
		item := obj.(*corev1.Pod)
		if item.Spec.NodeName == "" {
			return nil
		}
		return []string{item.Spec.NodeName}
	}).Build()
	drv := &pauseDriver{}
	root := t.TempDir()
	return &Executor{Client: agentClient{c}, API: c, Driver: drv, Node: "node-a", Root: root, Timeout: time.Second}, &Remote{Client: c, Root: root, Changed: sched.NewBell()}, drv, c
}

func runPause(exec *Executor, remote *Remote, c client.Client, id string) error {
	ctx, cancel := context.WithTimeout(agent.WithNode(context.Background(), "node-a"), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- remote.Pause(ctx, id) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var list k7v1.NodeTaskList
		if err := c.List(context.Background(), &list); err != nil {
			return err
		}
		for i := range list.Items {
			item := &list.Items[i]
			if item.Status.Complete || string(item.Spec.Args.Raw) != `{"v":"`+id+`"}` {
				continue
			}
			if _, err := exec.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: item.Namespace, Name: item.Name}}); err != nil {
				return err
			}
			remote.Changed.Ring()
		}
		select {
		case err := <-done:
			return err
		default:
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("pause %s was not executed", id)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestDeadlineSkipsTheDriver(t *testing.T) {
	exec, _, drv, c := newExec(t)
	if err := putTask(t, c, "late", "pause", "pod-1", metav1.NewTime(time.Now().Add(-time.Second)), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := exec.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "k7-system", Name: "late"}}); err != nil {
		t.Fatal(err)
	}
	if drv.paused["pod-1"] {
		t.Fatal("a task past its deadline ran")
	}
	got := taskOf(t, c, "late")
	if !got.Status.Complete || got.Status.Error != "expired" || got.Status.Code != int32(codes.DeadlineExceeded) {
		t.Fatalf("status: %+v", got.Status)
	}
}

func TestRestartLeavesTheTaskAborted(t *testing.T) {
	exec, _, drv, c := newExec(t)
	started := metav1.Now()
	if err := putTask(t, c, "again", "pause", "pod-1", metav1.NewTime(time.Now().Add(time.Minute)), &started); err != nil {
		t.Fatal(err)
	}
	if _, err := exec.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "k7-system", Name: "again"}}); err != nil {
		t.Fatal(err)
	}
	if drv.paused["pod-1"] {
		t.Fatal("a restarted task ran twice")
	}
	got := taskOf(t, c, "again")
	if !got.Status.Complete || got.Status.Error != "Aborted" || got.Status.Code != int32(codes.Aborted) {
		t.Fatalf("status: %+v", got.Status)
	}
}

func TestMkdirCreatesGroupWritableStaging(t *testing.T) {
	exec, remote, _, c := newExec(t)
	dir := filepath.Join(remote.Root, "suspend", "ns", "snap")
	ctx, cancel := context.WithTimeout(agent.WithNode(context.Background(), "node-a"), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- remote.Mkdir(ctx, dir) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var list k7v1.NodeTaskList
		if err := c.List(context.Background(), &list); err != nil {
			t.Fatal(err)
		}
		for i := range list.Items {
			item := &list.Items[i]
			if item.Status.Complete || item.Spec.Op != "mkdir" {
				continue
			}
			if _, err := exec.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: item.Namespace, Name: item.Name}}); err != nil {
				t.Fatal(err)
			}
			remote.Changed.Ring()
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != 0o770 {
				t.Fatalf("staging mode %04o, want 0770", info.Mode().Perm())
			}
			parent, err := os.Stat(filepath.Dir(dir))
			if err != nil {
				t.Fatal(err)
			}
			if parent.Mode().Perm() != 0o770 {
				t.Fatalf("parent mode %04o, want 0770", parent.Mode().Perm())
			}
			return
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("mkdir was not executed")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestCopyRefusesAPathOutsideTheRoot(t *testing.T) {
	exec, _, _, c := newExec(t)
	for i, pair := range [][2]string{{"../outside", "inside"}, {"/etc/passwd", "inside"}} {
		name := fmt.Sprintf("copy-%d", i)
		if err := putTask(t, c, name, "copy", pair, metav1.NewTime(time.Now().Add(time.Minute)), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := exec.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "k7-system", Name: name}}); err != nil {
			t.Fatal(err)
		}
		got := taskOf(t, c, name)
		if !got.Status.Complete || !strings.Contains(got.Status.Error, "outside the data root") {
			t.Fatalf("%v: %+v", pair, got.Status)
		}
	}
}

func putTask(t *testing.T, c client.Client, name, op string, args any, deadline metav1.Time, started *metav1.Time) error {
	t.Helper()
	raw, err := wire.Wrap(args)
	if err != nil {
		return err
	}
	task := &k7v1.NodeTask{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "k7-system"}, Spec: k7v1.NodeTaskSpec{NodeName: "node-a", Op: op, Args: runtime.RawExtension{Raw: raw}, Deadline: deadline}}
	if err := c.Create(context.Background(), task); err != nil {
		return err
	}
	if started == nil {
		return nil
	}
	task.Status.Started = started
	return c.Status().Update(context.Background(), task)
}

func taskOf(t *testing.T, c client.Client, name string) k7v1.NodeTask {
	t.Helper()
	var got k7v1.NodeTask
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "k7-system", Name: name}, &got); err != nil {
		t.Fatal(err)
	}
	return got
}
