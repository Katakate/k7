// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package suspend

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/controller/pause"
	"github.com/Katakate/k7/internal/controller/snapshot"
	"github.com/Katakate/k7/internal/driver/fake"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/resume"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

// forever is a number of reads that is never reached: an informer cache that never
// catches up.
const forever = 1 << 20

// staleCache is a replica's informer cache. Each kind is a copy taken at one
// moment, any number of writes behind, and catches up on its own: the next
// reads Gets of that kind serve the copy, later ones serve the object as it
// is now.
type staleCache struct {
	copies map[string]client.Object
	reads  map[string]int
}

func newStaleCache() *staleCache {
	return &staleCache{copies: map[string]client.Object{}, reads: map[string]int{}}
}

// take keeps a copy of each shell for its next reads Gets.
func (s *staleCache) take(t *testing.T, c client.Client, reads int, shells ...client.Object) *staleCache {
	t.Helper()
	for _, shell := range shells {
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(shell), shell); err != nil {
			t.Fatalf("take a copy of %T %s: %v", shell, shell.GetName(), err)
		}
		slot := slotOf(shell, client.ObjectKeyFromObject(shell))
		s.copies[slot] = shell.DeepCopyObject().(client.Object)
		s.reads[slot] = reads
	}
	return s
}

func (s *staleCache) client(c client.Client) client.Client {
	return &laggingReads{Client: c, cache: s}
}

type laggingReads struct {
	client.Client
	cache *staleCache
}

func (l *laggingReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	slot := slotOf(obj, key)
	if l.cache.reads[slot] > 0 {
		l.cache.reads[slot]--
		return copyInto(obj, l.cache.copies[slot])
	}
	return l.Client.Get(ctx, key, obj, opts...)
}

// patchHook runs before the first Patch of a reconcile, so a test can make a
// newer write land between a reconcile's decision and one of its writes.
type patchHook struct {
	client.Client
	before func(ctx context.Context, c client.Client) error
}

func (h *patchHook) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if h.before != nil {
		before := h.before
		h.before = nil
		if err := before(ctx, h.Client); err != nil {
			return err
		}
	}
	return h.Client.Patch(ctx, obj, patch, opts...)
}

func slotOf(obj client.Object, key client.ObjectKey) string {
	return fmt.Sprintf("%T/%s/%s", obj, key.Namespace, key.Name)
}

func copyInto(dst, src client.Object) error {
	switch d := dst.(type) {
	case *k7v1.SandboxRuntime:
		*d = *src.(*k7v1.SandboxRuntime).DeepCopy()
	case *sandboxv1.Sandbox:
		*d = *src.(*sandboxv1.Sandbox).DeepCopy()
	case *corev1.Pod:
		*d = *src.(*corev1.Pod).DeepCopy()
	case *k7v1.SandboxSnapshot:
		*d = *src.(*k7v1.SandboxSnapshot).DeepCopy()
	default:
		return fmt.Errorf("no copy for %T", dst)
	}
	return nil
}

func runtimeShell() *k7v1.SandboxRuntime {
	return &k7v1.SandboxRuntime{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"}}
}

func sandboxShell() *sandboxv1.Sandbox {
	return &sandboxv1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"}}
}

func podShell() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "sb", Namespace: "ns"}}
}

func snapshotShell(name string) *k7v1.SandboxSnapshot {
	return &k7v1.SandboxSnapshot{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}}
}

func reconcileSuspend(t *testing.T, r *Reconciler, box types.NamespacedName) {
	t.Helper()
	// A fixed reconciler refuses a write whose copy has moved on with a
	// conflict, so a conflict is not a failure of the test.
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: box}); err != nil && !apierrors.IsConflict(err) {
		t.Fatal(err)
	}
}

func reconcilePause(t *testing.T, r *pause.Reconciler, box types.NamespacedName) {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
}

func reconcileSnapshot(t *testing.T, r *snapshot.Reconciler, box types.NamespacedName) {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: box}); err != nil {
		t.Fatal(err)
	}
}

func setRequest(t *testing.T, c client.Client, box types.NamespacedName, requested bool) {
	t.Helper()
	var sb sandboxv1.Sandbox
	if err := c.Get(context.Background(), box, &sb); err != nil {
		t.Fatal(err)
	}
	if requested {
		sb.Annotations = map[string]string{k7v1.AnnotationSuspendRequested: "true"}
	} else {
		delete(sb.Annotations, k7v1.AnnotationSuspendRequested)
	}
	if err := c.Update(context.Background(), &sb); err != nil {
		t.Fatal(err)
	}
}

// cycleReady pauses the runtime, opens the cycle and drives the cycle's
// snapshot to Ready, and returns the snapshot's key.
func cycleReady(t *testing.T, c client.Client, sus *Reconciler, snaps *snapshot.Reconciler, pauses *pause.Reconciler, box types.NamespacedName) types.NamespacedName {
	t.Helper()
	ctx := context.Background()
	reconcileSuspend(t, sus, box)
	reconcilePause(t, pauses, box)
	reconcileSuspend(t, sus, box)
	reconcileSuspend(t, sus, box)
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	var sb sandboxv1.Sandbox
	if err := c.Get(ctx, box, &sb); err != nil {
		t.Fatal(err)
	}
	name, err := resume.CycleName(&sb, rt.Status.SuspendIndex)
	if err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Namespace: box.Namespace, Name: name}
	reconcileSnapshot(t, snaps, key)
	reconcileSnapshot(t, snaps, key)
	return key
}

// markCycle runs the reconcile that marks the pod template and the one that
// records the cycle's snapshot on the runtime.
func markCycle(t *testing.T, sus *Reconciler, box types.NamespacedName) {
	t.Helper()
	reconcileSuspend(t, sus, box)
	reconcileSuspend(t, sus, box)
}

func setMode(t *testing.T, c client.Client, box types.NamespacedName, mode sandboxv1.SandboxOperatingMode) {
	t.Helper()
	ctx := context.Background()
	var sb sandboxv1.Sandbox
	if err := c.Get(ctx, box, &sb); err != nil {
		t.Fatal(err)
	}
	old := sb.DeepCopy()
	sb.Spec.OperatingMode = mode
	if mode == sandboxv1.SandboxOperatingModeSuspended {
		if _, err := (&Validator{Client: c}).ValidateUpdate(ctx, old, &sb); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Update(ctx, &sb); err != nil {
		t.Fatal(err)
	}
}

func deletePod(t *testing.T, c client.Client, box types.NamespacedName) {
	t.Helper()
	var pod corev1.Pod
	if err := c.Get(context.Background(), box, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), &pod); err != nil {
		t.Fatal(err)
	}
}

// startRestore creates the pod agent-sandbox makes from the marked template
// and boots it from the cycle's keyframe.
func startRestore(t *testing.T, c client.Client, drv *fake.Server, box types.NamespacedName, uid string) {
	t.Helper()
	ctx := context.Background()
	var sb sandboxv1.Sandbox
	if err := c.Get(ctx, box, &sb); err != nil {
		t.Fatal(err)
	}
	yes := true
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "sb", Namespace: "ns", UID: types.UID(uid),
		Annotations: sb.Spec.PodTemplate.ObjectMeta.Annotations,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxv1.GroupVersion.String(), Kind: "Sandbox", Name: "sb", UID: sb.UID, Controller: &yes,
		}},
	}, Spec: corev1.PodSpec{NodeName: sb.Spec.PodTemplate.Spec.NodeName}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := drv.Boot(uid, pod.Annotations); err != nil {
		t.Fatal(err)
	}
}

func cycleKeyframe(t *testing.T, c client.Client, key types.NamespacedName) string {
	t.Helper()
	var cut k7v1.SandboxSnapshot
	if err := c.Get(context.Background(), key, &cut); err != nil {
		t.Fatal(err)
	}
	if cut.Status.KeyframeID == "" {
		t.Fatal("the cycle's snapshot has no keyframe")
	}
	return cut.Status.KeyframeID
}

func keyframeOnNode(drv *fake.Server, keyframe string) bool {
	_, err := drv.PrepareFork(context.Background(), &driverapi.PrepareForkRequest{
		Count:     1,
		Placement: string(k7v1.ForkPlacementSameNode),
		Source:    &driverapi.PrepareForkRequest_KeyframeId{KeyframeId: keyframe},
	})
	return err == nil
}

// openCycle decides to open a suspend cycle from the copy the reconcile read,
// then writes suspendSince and suspendIndex onto a second copy from the cache.
// A request the user withdrew is invisible to the decision copy, so the cycle
// is opened on a runtime that is running again.
func TestOpenCycleDoesNotOpenACycleForAWithdrawnRequest(t *testing.T) {
	ctx := context.Background()
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	_, c, sus, _, pauses, _ := newSuspendFixture(t)
	setRequest(t, c, box, true)
	// The runtime is paused and the cycle is not open yet.
	reconcileSuspend(t, sus, box)
	reconcilePause(t, pauses, box)

	// The copies this reconcile decides from still show the paused runtime and
	// the request; the copy its status update is applied to is current.
	stale := newStaleCache().
		take(t, c, forever, sandboxShell()).
		take(t, c, 2, runtimeShell())
	// The user withdraws the request and the runtime runs again.
	setRequest(t, c, box, false)
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	rt.Spec.State = k7v1.SandboxStateRunning
	if err := c.Update(ctx, &rt); err != nil {
		t.Fatal(err)
	}
	rt.Status.Conditions = []metav1.Condition{{
		Type: k7v1.ConditionPaused, Status: metav1.ConditionFalse, Reason: k7v1.ReasonRunning,
		Message: "sandbox is running", ObservedGeneration: rt.Generation,
	}}
	if err := c.Status().Update(ctx, &rt); err != nil {
		t.Fatal(err)
	}

	sus.Client = stale.client(c)
	reconcileSuspend(t, sus, box)

	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.SuspendSince != "" || rt.Status.SuspendIndex != 0 {
		t.Fatalf("openCycle decided from a copy that still had the withdrawn request and opened cycle %d (since %q) on the runtime that is running again", rt.Status.SuspendIndex, rt.Status.SuspendSince)
	}
}

// writeSnapshot decides the cycle's snapshot name from the copy the reconcile
// read, then writes status.suspendSnapshot onto a second copy from the cache.
// A newer cycle that already recorded its own snapshot is overwritten.
func TestWriteSnapshotDoesNotOverwriteANewerCyclesSnapshot(t *testing.T) {
	ctx := context.Background()
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	_, c, sus, snaps, pauses, _ := newSuspendFixture(t)
	setRequest(t, c, box, true)
	key := cycleReady(t, c, sus, snaps, pauses, box)
	reconcileSuspend(t, sus, box)

	// The copies this reconcile decides from are from before the cycle's
	// snapshot was recorded, and the pod template is already marked; the copy
	// its status update is applied to is current.
	stale := newStaleCache().
		take(t, c, forever, sandboxShell(), snapshotShell(key.Name), podShell()).
		take(t, c, 2, runtimeShell())
	// A newer cycle has already recorded its own snapshot.
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	rt.Status.SuspendSnapshot = "suspend-uid-sb-2"
	rt.Status.SuspendSince = time.Now().UTC().Format(time.RFC3339Nano)
	rt.Status.SuspendIndex = 2
	if err := c.Status().Update(ctx, &rt); err != nil {
		t.Fatal(err)
	}

	sus.Client = stale.client(c)
	reconcileSuspend(t, sus, box)

	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.SuspendSnapshot != "suspend-uid-sb-2" {
		t.Fatalf("writeSnapshot decided %q from a stale copy and replaced the snapshot a newer cycle recorded: %q", key.Name, rt.Status.SuspendSnapshot)
	}
}

// finish clears the cycle's bookkeeping with a status update on a copy taken
// from the cache. A copy that still shows the finished cycle clears the
// bookkeeping of a cycle that opened after it.
func TestFinishDoesNotClearANewerCyclesBookkeeping(t *testing.T) {
	ctx := context.Background()
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	_, c, sus, snaps, pauses, _ := newSuspendFixture(t)
	setRequest(t, c, box, true)
	key := cycleReady(t, c, sus, snaps, pauses, box)
	markCycle(t, sus, box)
	// The user withdraws the request: this reconcile finishes the cycle
	// without a restore.
	setRequest(t, c, box, false)

	since := time.Now().UTC().Format(time.RFC3339Nano)
	sus.Client = &patchHook{Client: c, before: func(ctx context.Context, c client.Client) error {
		var rt k7v1.SandboxRuntime
		if err := c.Get(ctx, box, &rt); err != nil {
			return err
		}
		rt.Status.SuspendSnapshot = "suspend-uid-sb-2"
		rt.Status.SuspendSince = since
		rt.Status.SuspendIndex = 2
		return c.Status().Update(ctx, &rt)
	}}
	reconcileSuspend(t, sus, box)

	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Status.SuspendSnapshot != "suspend-uid-sb-2" || rt.Status.SuspendSince != since {
		t.Fatalf("finish of cycle %s cleared the bookkeeping of the cycle that opened after it: snapshot %q since %q", key.Name, rt.Status.SuspendSnapshot, rt.Status.SuspendSince)
	}
}

// A capture after a restore runs from caches that have not seen finish. The
// plan it makes re-pauses the restored VM and marks the pod template with the
// keyframe finish deleted, which no longer exists on the node.
func TestCaptureFromCachesThatMissedFinishDoesNotPauseOrMarkADeletedKeyframe(t *testing.T) {
	ctx := context.Background()
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	drv, c, sus, snaps, pauses, _ := newSuspendFixture(t)
	setRequest(t, c, box, true)
	// Caches from before the pause and before markTemplate.
	beforePause := newStaleCache().take(t, c, forever, runtimeShell())
	beforeMark := newStaleCache().take(t, c, forever, sandboxShell())
	key := cycleReady(t, c, sus, snaps, pauses, box)
	// Caches from before finish: the cycle is open and recorded, the snapshot
	// is Ready and exported, and the pod is the suspended one.
	beforeFinish := newStaleCache().take(t, c, forever, runtimeShell(), snapshotShell(key.Name), podShell())
	markCycle(t, sus, box)
	keyframe := cycleKeyframe(t, c, key)

	// The user sets Suspended, the pod goes, the user sets Running and a
	// restored pod starts. finish clears the cycle and deletes the snapshot.
	setMode(t, c, box, sandboxv1.SandboxOperatingModeSuspended)
	deletePod(t, c, box)
	setMode(t, c, box, sandboxv1.SandboxOperatingModeRunning)
	startRestore(t, c, drv, box, "pod-2")
	reconcileSuspend(t, sus, box)

	// A capture whose Sandbox cache still holds the finished request, against
	// a runtime cache from before the pause.
	beforeMark.copies[slotOf(runtimeShell(), box)] = beforePause.copies[slotOf(runtimeShell(), box)]
	beforeMark.reads[slotOf(runtimeShell(), box)] = forever
	sus.Client = beforeMark.client(c)
	reconcileSuspend(t, sus, box)
	reconcilePause(t, pauses, box)
	var problems []string
	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	if rt.Spec.State != k7v1.SandboxStateRunning {
		problems = append(problems, fmt.Sprintf("paused the restored VM again: state=%s annotations=%v", rt.Spec.State, rt.Annotations))
	}

	// The user asks to suspend again, and a capture runs from caches that all
	// still hold the finished cycle. The keyframe is still on the node, so
	// the capture marks the pod template with it.
	setRequest(t, c, box, true)
	beforeFinish.copies[slotOf(sandboxShell(), box)] = beforeMark.copies[slotOf(sandboxShell(), box)]
	beforeFinish.reads[slotOf(sandboxShell(), box)] = forever
	sus.Client = beforeFinish.client(c)
	reconcileSuspend(t, sus, box)
	// The snapshot reconciler removes the finalizer of the snapshot finish
	// deleted, and deletes its keyframe from the node.
	reconcileSnapshot(t, snaps, key)
	if keyframeOnNode(drv, keyframe) {
		t.Fatalf("premise: keyframe %s is still on the node", keyframe)
	}
	var sb sandboxv1.Sandbox
	if err := c.Get(ctx, box, &sb); err != nil {
		t.Fatal(err)
	}
	if resume.TemplateMarked(&sb, "node-a", keyframe) {
		problems = append(problems, fmt.Sprintf("marked the pod template with keyframe %s, which is now gone: %v", keyframe, sb.Spec.PodTemplate.ObjectMeta.Annotations))
	}
	if len(problems) > 0 {
		t.Fatalf("a capture from caches that had not seen finish %s", strings.Join(problems, " and "))
	}
}

// A user makes a request after a finish, and a reconcile runs from caches of
// before that finish. Its finish must not touch the new request.
func TestAReplayedFinishKeepsANewSuspendRequest(t *testing.T) {
	ctx := context.Background()
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	_, c, sus, snaps, pauses, _ := newSuspendFixture(t)
	setRequest(t, c, box, true)
	cycleReady(t, c, sus, snaps, pauses, box)
	markCycle(t, sus, box)
	// The user withdraws the request. The template marks are still set, so
	// finish has something to clear on the Sandbox.
	setRequest(t, c, box, false)
	stale := newStaleCache().take(t, c, forever, sandboxShell(), runtimeShell(), podShell())
	reconcileSuspend(t, sus, box)
	setRequest(t, c, box, true)
	var before sandboxv1.Sandbox
	if err := c.Get(ctx, box, &before); err != nil {
		t.Fatal(err)
	}

	sus.Client = stale.client(c)
	reconcileSuspend(t, sus, box)

	var after sandboxv1.Sandbox
	if err := c.Get(ctx, box, &after); err != nil {
		t.Fatal(err)
	}
	if after.Annotations[k7v1.AnnotationSuspendRequested] == "" || after.ResourceVersion != before.ResourceVersion {
		t.Fatalf("a finish decided before the new request changed the Sandbox: annotations=%v", after.Annotations)
	}
}

// finish deletes any suspend request it finds. A request the user made after
// the cycle it finishes is deleted with it, and nothing reports it.
func TestFinishKeepsASuspendRequestMadeAfterTheCycle(t *testing.T) {
	// The first cycle's request is still set here, so the second one changes
	// nothing in the Sandbox: the controller cannot tell them apart.
	t.Skip("needs a decision: a suspend request that names its cycle or its time")
	ctx := context.Background()
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	drv, c, sus, snaps, pauses, _ := newSuspendFixture(t)
	setRequest(t, c, box, true)
	key := cycleReady(t, c, sus, snaps, pauses, box)
	markCycle(t, sus, box)
	setMode(t, c, box, sandboxv1.SandboxOperatingModeSuspended)
	deletePod(t, c, box)
	setMode(t, c, box, sandboxv1.SandboxOperatingModeRunning)
	startRestore(t, c, drv, box, "pod-2")
	// The user asks to suspend again before the previous cycle's finish runs.
	setRequest(t, c, box, true)
	reconcileSuspend(t, sus, box)

	var sb sandboxv1.Sandbox
	if err := c.Get(ctx, box, &sb); err != nil {
		t.Fatal(err)
	}
	if sb.Annotations[k7v1.AnnotationSuspendRequested] == "" {
		t.Fatalf("finish of cycle %s deleted the suspend request the user made after it, and nothing reports it: annotations=%v", key.Name, sb.Annotations)
	}
}

// Setting Suspended and then Running before agent-sandbox deletes the pod
// leaves the runtime paused with the request set: Running is never reached.
func TestRunningBeforeThePodIsDeletedIsReached(t *testing.T) {
	// The objects are the same as for a finished capture that still waits for
	// Suspended: Running is set, the request is set and the pod is alive.
	t.Skip("needs a decision: how a Running that follows Suspended is told from the wait for Suspended")
	ctx := context.Background()
	box := types.NamespacedName{Namespace: "ns", Name: "sb"}
	_, c, sus, snaps, pauses, _ := newSuspendFixture(t)
	setRequest(t, c, box, true)
	cycleReady(t, c, sus, snaps, pauses, box)
	markCycle(t, sus, box)
	// The user sets Suspended, then Running again before the pod is deleted.
	setMode(t, c, box, sandboxv1.SandboxOperatingModeSuspended)
	setMode(t, c, box, sandboxv1.SandboxOperatingModeRunning)
	reconcileSuspend(t, sus, box)
	reconcilePause(t, pauses, box)

	var rt k7v1.SandboxRuntime
	if err := c.Get(ctx, box, &rt); err != nil {
		t.Fatal(err)
	}
	var sb sandboxv1.Sandbox
	if err := c.Get(ctx, box, &sb); err != nil {
		t.Fatal(err)
	}
	requested := sb.Annotations[k7v1.AnnotationSuspendRequested] != ""
	if rt.Spec.State != k7v1.SandboxStateRunning || requested {
		t.Fatalf("Running set before the pod was deleted was never reached: the runtime is %s with annotations %v and the suspend request is still %v", rt.Spec.State, rt.Annotations, requested)
	}
}
