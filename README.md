<p align="center">
  <img src="assets/brand/png/k7-social-1280x640.png" alt="k7: self-hosted secure VM sandboxes for AI compute at scale" width="800"/>
</p>

<p align="center">
  <a href="https://github.com/Katakate/k7/actions/workflows/ci.yml"><img src="https://github.com/Katakate/k7/actions/workflows/ci.yml/badge.svg" alt="ci"></a>
  <a href="https://k7d.org/k7"><img src="https://img.shields.io/badge/docs-k7d.org%2Fk7-orange" alt="docs"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="license"></a>
  <a href="https://github.com/Katakate/k7/stargazers"><img src="https://img.shields.io/github/stars/Katakate/k7?style=social" alt="stars"></a>
</p>

<p align="center">
  <a href="https://news.ycombinator.com/item?id=45656952"><img src="https://img.shields.io/badge/Show%20HN-%231%20🔥-orange" alt="Show HN #1"></a>
  <a href="assets/show-hn_nb1_post-id-45656952.png" title="Screenshot proof">📸</a>
  <a href="https://console.dev"><img src="https://img.shields.io/badge/Featured%20on-Console.dev-blue" alt="Featured on Console.dev"></a>
  <a href="assets/k7-console-dev.png" title="Screenshot proof">📸</a>
  <a href="https://www.youtube.com/watch?v=2tgqzZvmbak"><img src="https://img.shields.io/badge/GitHub%20Trending-Oct%2023%2C%202025-black?logo=github" alt="GitHub Trending (Oct 23, 2025)"></a>
</p>

# k7

k7 runs AI agent sandboxes on your own Kubernetes cluster. Each sandbox is a
pod in its own microVM, and k7 can pause, snapshot and fork it while it runs.
k7 builds on [agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox),
the Kubernetes project for sandboxed workloads, and adds what agent-sandbox
does not have, as Kubernetes resources. The microVMs come from
[k7d](https://github.com/Katakate/k7d), which runs on each node.

**A sandbox can run Docker, without Docker-in-Docker and without a privileged
pod.** Fork the sandbox, and its Docker containers keep running in every copy.

## What it does

<img src="assets/readme/life-dark.png" alt="Pause, snapshot, suspend and fork in k7" width="100%">

### Pause and resume a sandbox

A paused sandbox keeps its memory. When it resumes, its processes, open files
and connections are where they were. agent-sandbox's own scale-down deletes
the pod instead. Every container needs a readiness probe, so that Kubernetes
stops sending traffic to the paused sandbox.

### Snapshot and suspend

A snapshot records a running sandbox's memory and disks. Suspend takes a
snapshot, stops the VM to free the node, and resumes the sandbox from that
snapshot later. It pauses the sandbox first, so it needs the readiness probe
too. Snapshots survive the deletion of their pod. To
fork a snapshot, keep the sandbox it was taken from.

### Fork running sandboxes

A fork copies a running sandbox, or a snapshot, into many sandboxes. Each copy
starts from the same memory and disk state. With `postFork: {hook: true}`, each
copy also gets fresh kernel randomness. Files in the container are copied as
they are, so replace any machine ID or SSH host keys in it yourself. Copies can
stay on the same node, go to a node that already holds the snapshot, or spread
over the nodes.

### Run Docker in a sandbox, and fork it too

Agents need Docker: to build an image, start a database, or run a compose
file. In a normal pod that means Docker-in-Docker, with a privileged container
and a Docker daemon nested inside another container.

In k7 the daemon runs in the sandbox's microVM, next to your container and not
inside it. It uses the VM's own kernel and stores images on its own ext4 disk
with `overlay2`. Your container gets the `docker` command and a socket, and
needs no privileges and no added capabilities. Two annotations turn it on:

```yaml
apiVersion: agents.x-k8s.io/v1beta1
kind: Sandbox
metadata:
  name: my-sandbox
spec:
  podTemplate:
    metadata:
      annotations:
        k7d.katakate.org/docker: "true"
        k7d.katakate.org/docker-disk: "20Gi"
    spec:
      runtimeClassName: k7-fc
      containers:
        - name: work
          image: ubuntu:24.04
          command: ["sleep", "infinity"]
```

A fork of the sandbox includes the daemon, the running containers, the images
and the volumes. Start your services once, then fork them into many sandboxes.
No copy pulls an image or starts a container again, and what one copy writes,
the others do not see.

<img src="assets/readme/docker-in-vm-dark.png" alt="The guest agent is PID 1 in the pod's VM and starts dockerd as its child. The pod's container reaches dockerd through a shared socket. The containers Docker starts are guest processes that the cluster's containerd never sees." width="100%">

### Fork a group of sandboxes at one instant

A sandbox group is several sandboxes that work together, such as an agent and
the services it calls. k7 forks the whole group from one consistent cut, so
the copies still find each other.

### Control outbound traffic

An egress policy allows outbound traffic by CIDR or by domain name. When
Cilium is installed, k7 compiles it to a CiliumNetworkPolicy, which covers IP
ranges and domain names. Otherwise k7 compiles it to a Kubernetes
NetworkPolicy, which covers IP ranges only; domain rules need Cilium. A
sandbox does not start until the policy that selects it is in place. The network
plugin that is built into k3s applies a policy a short time later. Use Cilium to
run code that you do not trust.

### Report usage

k7 reports memory, CPU time and state per sandbox as Prometheus metrics and
CloudEvents, for quotas and billing.

### Across nodes (alpha)

k7 can suspend a sandbox on one node and resume it on another. Both nodes need
the same CPU vendor, family, CPU profile and VMM version. This is tested
between two AMD nodes. With an S3 bucket, the sandbox can also resume after its
first node is gone, and k7 can copy a snapshot to other nodes before you fork it
there. The API can also keep live replicas of a running sandbox, but k7d does
not support that yet.

<img src="assets/readme/xnode-dark.png" alt="Moving a sandbox to another node, in alpha, and keeping warm replicas on other nodes, not available yet" width="100%">

## How it works

One Helm chart installs a controller and a node agent. The controller places
forks, compiles egress policy, and handles pause, snapshots and groups. The
node agent runs on every node and drives k7d there. Each sandbox pod runs in a
k7d microVM. RuntimeClass `k7-fc` (Firecracker, one jail per VM) is the
default. RuntimeClass `k7` (k7d's own VMM) is for trusted workloads: it forks
faster and can share host folders with the guest.

<img src="assets/readme/arch-dark.png" alt="k7 controller, node agent, k7d driver and k7d daemon" width="100%">

## Getting started

You need Kubernetes 1.30 or newer and at least one x86-64 node with `/dev/kvm`.
Check which of your nodes can run k7:

```bash
docker run --rm --network host -v ~/.kube/config:/kubeconfig:ro ghcr.io/katakate/k7-check:0.1.0
```

Then install k7, k7d and agent-sandbox with one command:

```bash
helm install k7 oci://ghcr.io/katakate/charts/k7 --namespace k7-system --create-namespace
```

This restarts the container runtime once on each node it uses. The
[installation guide](docs/install.md) shows how to choose nodes by label or
taint, upgrade and uninstall.

## Status

v1 is in alpha. The API group is `k7.katakate.org/v1alpha1` and can change
between alpha releases. v1 replaces the 0.x line (the `k7` CLI, the HTTP API
and the Ansible installer), which stays on the `release-0.x` branch. See the
[roadmap](ROADMAP.md).

## Security

[SECURITY.md](SECURITY.md) says how to report a vulnerability, what k7
isolates, and the known limitations of the alpha. Read the limitations before
you let untrusted users create pods.

## Project

- [Governance](GOVERNANCE.md), [maintainers](MAINTAINERS.md),
  [code of conduct](CODE_OF_CONDUCT.md), [contributing](CONTRIBUTING.md)
- [Why k7 is not part of agent-sandbox](docs/why-not-agent-sandbox.md)
- [Why k7d is not Kata or Kuasar](docs/why-not-kata-kuasar.md)

## License

Apache-2.0. See [LICENSE](LICENSE).
