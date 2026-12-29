# Why k7 is not part of agent-sandbox

k7 and k7d are one project. k7d is the runtime. This repository is
the Kubernetes control plane that drives it.

[agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox)
(`sigs.k8s.io/agent-sandbox` v1.0.12, the version this module
requires) owns `Sandbox`, `SandboxTemplate`, `SandboxClaim`, and
`SandboxWarmPool`. k7 does not reimplement create, delete, warm
pools, or the in-sandbox protocol. A sandbox under k7 is an
agent-sandbox `Sandbox`. Its `runtimeClassName` selects the runtime,
including k7d.

## What agent-sandbox provides

`spec.operatingMode: Suspended` deletes the backing pod and keeps the
sandbox object, its volumes, and its Service. `Running` creates a new
pod from the pod template. That is
[KEP-694](https://github.com/kubernetes-sigs/agent-sandbox/blob/main/docs/keps/694-kep-for-suspend-and-resume-for-beta/README.md)
as implemented for beta. The new pod does not resume the old
process's memory.

Memory snapshots that do exist are a GKE extension,
[`podsnapshot.gke.io`](https://agent-sandbox.sigs.k8s.io/docs/sandbox/snapshots/),
documented for gVisor on GKE. They are not a `Sandbox` field, and
they are not a live fork.

The wider design — `SnapshotClass`, a snapshot driver, and Freeze /
Hibernate strategies that would keep or restore memory — was proposed
in [kubernetes-sigs/agent-sandbox#762](https://github.com/kubernetes-sigs/agent-sandbox/pull/762)
and
[#1077](https://github.com/kubernetes-sigs/agent-sandbox/pull/1077).
Both pull requests were closed without that API. The snapshot-provider
request, [issue #694](https://github.com/kubernetes-sigs/agent-sandbox/issues/694),
is still open.

## What k7 adds beside that API

k7's objects are in `k7.katakate.org/v1alpha1`:

- `SandboxRuntime` `state: Paused` keeps the sandbox's memory on the
  node. It is not `operatingMode`.
- `SandboxSnapshot` and `SandboxFork`, including a live fork and a
  fork from a snapshot, on one node or across nodes.
- Replication, export, `SandboxGroup`, and `EgressPolicy`.

Each operation goes to a driver. The node agent reaches that driver
over a Unix socket. The controller reaches the node agent by a
`NodeTask` through the Kubernetes API server. k7d is the runtime this project
implements for the full capability set. Another runtime can ship a
driver for the subset it can pass in conformance.

## Why it stays a separate project

agent-sandbox remains the workload API: one `Sandbox`, scheduled as a
pod, on a cluster the user already runs. The snapshot, fork, and
memory-pause objects were proposed upstream and were not merged.
Those objects, the driver interface, and the k7d runtime are this
project. Folding the runtime into agent-sandbox would make that
project own a hypervisor. k7 keeps the hypervisor behind the driver
and ships k7d as its runtime component.
