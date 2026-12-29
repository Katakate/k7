# Roadmap

k7 is one project. This repository is the Kubernetes control plane.
k7d is the runtime component: the daemon a node dials for pause,
snapshot, and fork. The in-tree driver is the client of that runtime.
The daemon's tree is [Katakate/k7d](https://github.com/Katakate/k7d).

The 0.x CLI, HTTP API, and installer are on the `release-0.x` branch.

## In v1

The control plane is in this tree. CI exercises it with the in-memory
driver, and a test on two real nodes runs it with k7d:

- Custom resources for `SandboxRuntime`, `SandboxSnapshot`,
  `SandboxFork`, `SandboxGroup`, `SnapshotClass`, `EgressPolicy`,
  `RuntimeProfile`, and `NodeTask`.
- A controller that places forks, compiles egress, and reconciles
  pause, snapshot, replication, and groups.
- A node agent that watches `NodeTask` objects for its own node
  through the Kubernetes API server, publishes capability labels, and
  samples usage.
- A driver gRPC contract on a Unix socket, with a fake driver for the
  kind end-to-end test.
- A k7d daemon client in `drivers/k7d` for lookup, pause, resume,
  fork, and the capabilities handshake.
- One Helm chart.

`SandboxRuntime` pause keeps the sandbox's memory. It is separate
from agent-sandbox's `operatingMode`, which deletes the pod.

## Next

- Pass the conformance suites on a real node for pause, snapshot,
  rollback, live fork, snapshot fork, `docker`, and VM isolation.
- Run `EgressPolicy` end to end on Cilium and on Kubernetes
  `NetworkPolicy`.
- Warm replicas of a snapshot on other nodes. Suspending on one node and
  resuming on another works in alpha.
- Check a pod's namespace before it starts from a snapshot or forks a
  running sandbox.
- A second driver, so a runtime other than k7d can report the
  capabilities it actually passes. The v1 spec names gVisor for
  pause, snapshot, and snapshot fork.

## Out of this repository

The v1 spec leaves the API server, login, tenants, billing, the SDK,
and the cluster installer to k7-platform. This roadmap does not pull
that work back into the control plane.
