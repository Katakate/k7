# Why k7d is not Kata or Kuasar

k7 and k7d are one project. k7d is the runtime component. The
controller and the node agent in this repository drive it. They can
drive another runtime through the same driver, for the capabilities
that runtime's conformance run actually passes.

Kata Containers and Kuasar are container runtimes. They are the layer
under a `RuntimeClass`. They are not this project's control plane,
and they are not the runtime this project ships.

## Kata Containers

[Kata Containers](https://kata-containers.github.io/kata-containers/design/architecture_4.0/architecture/)
is an [Open Container Initiative](https://opencontainers.org/) runtime.
It starts a VM for a pod and runs the pod's containers inside it. The
VM may be Dragonball, QEMU, Cloud Hypervisor, or Firecracker,
depending on configuration. That work ends at the container lifecycle
on one node.

A cluster can keep Kata as a `RuntimeClass`. A Kata driver would
report whichever of pause, snapshot, and fork that runtime passes in
this project's conformance suite. k7 does not treat Kata as the
runtime that implements the full set. That runtime is k7d.

## Kuasar

[Kuasar](https://github.com/kuasar-io/kuasar) is a low-level
multi-sandbox runtime and a CNCF sandbox project. It sits on
containerd's Sandbox API and runs several sandboxers (Cloud
Hypervisor, QEMU, StratoVirt, Wasm, Quark, and runc) behind one
process. Its own docs describe that shape:
<https://kuasar.io/docs/architecture/overview/>.

Kuasar's release notes also document a node-local snapshot path on
Cloud Hypervisor: WarmFork, from a pre-warmed template, and
ContinuationSnapshot, a checkpoint resumed later. See the
[releases](https://github.com/kuasar-io/kuasar/releases).

That is a feature of Kuasar's VMM sandboxer. It does not install
`SandboxSnapshot`, `SandboxFork`, replication, egress compilation, or
usage events, and it is not the daemon this project's driver speaks.
The k7d daemon is. A Kuasar driver could report the capabilities
Kuasar passes in conformance. Until that driver exists and passes,
k7 does not publish those capabilities for a Kuasar `RuntimeClass`.

## What k7d is

k7d is the runtime this project builds for in-place pause that keeps memory, a snapshot,
and a live fork that shares the source's memory and disk. The
control plane places the forks, replicates, and exports. The node
agent reaches the in-tree driver over a Unix-socket gRPC. The k7d
driver reaches the daemon with JSON lines on `/run/k7d/k7d.sock`.

The daemon's source is [Katakate/k7d](https://github.com/Katakate/k7d).
It is a component of this project, with the same maintainers as the
control plane. `drivers/k7d` in this repository is the client. The
kind test still uses the in-memory driver; wiring the node agent at
that daemon is the next step on the [roadmap](../ROADMAP.md).
