# Install, upgrade, and uninstall

One Helm command installs k7, k7d and agent-sandbox on a running cluster. You
need Kubernetes 1.30 or newer and at least one x86-64 node that has:

- `/dev/kvm`
- the clock source `tsc`, to fork and resume sandboxes. Servers have it. A
  virtual machine has it when its host passes the invariant TSC through
- systemd and a writable `/usr/local`
- k3s, RKE2, containerd or CRI-O
- 20 GiB free under `/var/lib`

The nodes download the k7d release from GitHub. The installer also adds
`python3`, `curl`, `xfsprogs` and `erofs-utils` where they are missing.

## Check the cluster

This looks at every node and tells you where k7 will run. Give it the same
options you will give to `helm install`:

```sh
docker run --rm --network host -v ~/.kube/config:/kubeconfig:ro \
  ghcr.io/katakate/k7-check:0.1.0
```

```
NODE         RESULT    DETAILS
control-1    not used  tainted (node-role.kubernetes.io/control-plane:NoSchedule), or left out by nodeSelector or affinity
worker-1     ready     runtime containerd, 210 GiB free
worker-2     problem   /dev/kvm is missing: turn on virtualization in the BIOS, or nested virtualization if it is a VM
```

If a node has a problem, it prints the option that leaves the node out. It
starts one short-lived pod per node, with the host's files mounted read-only,
and deletes it afterwards. If your kubeconfig calls a cloud login program, run
`check/k7-check.sh` from this repository instead. It needs `kubectl`, `helm`
and `jq`.

## Install

```sh
helm install k7 oci://ghcr.io/katakate/charts/k7 \
  --namespace k7-system --create-namespace
```

On each node it can use, this installs k7d and registers it with the container
runtime. **That restarts the container runtime once per node.** Running
containers keep running, but plan for it on a busy cluster. Nodes become ready
one by one:

```sh
kubectl get nodes -L katakate.org/k7d-ready
```

A node without `/dev/kvm` is left unchanged, and the log of its installer pod
says why.

If agent-sandbox already runs in the cluster, k7 uses it and does not change
its controller. k7 is tested with agent-sandbox v1.0.12.

## Choose the nodes

By default k7d goes on every Linux x86-64 node that has no taint.

Only nodes with a label:

```yaml
k7d:
  nodeSelector:
    example.com/sandboxes: "true"
```

Every node except those with a label:

```yaml
k7d:
  affinity:
    nodeAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        nodeSelectorTerms:
          - matchExpressions:
              - key: example.com/no-sandboxes
                operator: DoesNotExist
```

Tainted nodes too, for example a single-node cluster whose control plane is
tainted. Sandboxes get the same tolerations:

```yaml
k7d:
  tolerations:
    - key: node-role.kubernetes.io/control-plane
      operator: Exists
```

Narrowing the selection later does not remove k7d from a node that is no longer
selected.

## Other values

| Value | Default | Use |
|---|---|---|
| `driver.runtimeClass` | `k7-fc` | The runtime k7 manages. `k7` is the native one, for trusted workloads. |
| `driver.cpuPool` | `auto` | Nodes with the same name can resume each other's snapshots. `auto` uses the CPU vendor, family and model. |
| `k7d.enabled` | `true` | `false` if k7d 0.12.0 or newer is already on the nodes. |
| `k7d.cri` | `auto` | `k3s`, `rke2`, `containerd` or `crio`, if detection is wrong. |
| `k7d.installPackages` | `true` | `false` skips a node that lacks a needed package instead of installing it. |
| `agentSandbox.enabled` | `true` | `false` to install agent-sandbox yourself. |
| `defaults.create` | `true` | Creates the RuntimeProfile and the SnapshotClass `k7-local`. |
| `defaults.snapshotTTL` | `720h` | Deletes a snapshot after this time, unless it has its own `spec.ttl`. `""` keeps snapshots. |

With `k7d.enabled=false`, choose the node agent's nodes with
`nodeAgent.nodeSelector`, and create its staging folder on each of them:

```sh
install -d -o 65532 -g 65532 -m 0771 /var/lib/k7/staging
```

## Object storage

With an S3 bucket, a suspended sandbox can resume on another node without a
manual copy. It can also resume after its first node is gone.

Create a Secret named `k7-object-storage` in the chart's namespace with the keys
`accessKey`, `secretKey` and `signingKey`. The signing key is any random text.
Then set the bucket:

```yaml
objectStorage:
  endpoint: https://s3.eu-west-1.amazonaws.com
  region: eu-west-1
  bucket: my-snapshots
```

A bundle holds the memory of a sandbox, and k7 does not encrypt it. Use a private
bucket with encryption, and an `https` endpoint. k7 checks each bundle with the
signing key and refuses one that was changed.

To move a suspended sandbox, name the node and set the sandbox to `Running`:

```bash
kubectl annotate sandbox my-sandbox k7.katakate.org/resume-on=node-b
kubectl patch sandbox my-sandbox --type merge -p '{"spec":{"operatingMode":"Running"}}'
```

To copy a snapshot to other nodes before you need it there, create it with
`spec.export: true` and name the nodes:

```bash
kubectl annotate sandboxsnapshot my-snapshot k7.katakate.org/copy-to=node-b,node-c
```

`status.availableOn` lists the nodes that have it. A SandboxFork of that snapshot
runs on the node in its `spec.nodeName`. The source sandbox must still exist.

## Disk space

| What | Limit | Deleted |
|---|---|---|
| Snapshots, in `/var/lib/k7d/disks/snapshots` | 32 GiB per sandbox, 64 GiB per node | With the SandboxSnapshot: after its `spec.ttl`, or after `defaults.snapshotTTL` |
| Suspend snapshots, same folder | Same | After the sandbox resumes, or with the sandbox |
| Snapshots that a fork of a running sandbox takes, same folder | Same | After the SandboxFork and all of its sandboxes are gone |
| Bundles for a move, in `/var/lib/k7d/exports` | None | After the upload to object storage. Without object storage, with their snapshot, on both nodes |
| Bundles in object storage | None | With their snapshot |
| Without object storage, copies for a snapshot with `export: true`, in `/var/lib/k7/staging/export` and at the path you chose | None | By you |

At a limit, k7d refuses a new snapshot and k7 tries again. The reason is in the
`status.message` of the SandboxSnapshot. k7d never deletes a snapshot to make
room.

k7 deletes a bundle that you copied to another node only if you copied it to
`/var/lib/k7d/exports/<keyframe>`.

If a node leaves the cluster for good, k7 cannot delete the bundles of snapshots
that were only on that node. A lifecycle rule on the bucket can remove them.

A refused value fails the render, and the release is not created.

## Upgrade

`--reset-then-reuse-values` keeps the values you set and takes the defaults of
the new chart. `--reuse-values` leaves out a value the new chart added, and
the values schema then refuses the upgrade.

```sh
helm upgrade k7 oci://ghcr.io/katakate/charts/k7 \
  --namespace k7-system \
  --reset-then-reuse-values
```

Change the runtime class on upgrade the same way:

```sh
helm upgrade k7 oci://ghcr.io/katakate/charts/k7 \
  --namespace k7-system \
  --reset-then-reuse-values \
  --set driver.runtimeClass=k7
```

## Uninstall

```sh
helm uninstall k7 --namespace k7-system
```

Delete your sandboxes first: a node with a running sandbox keeps k7d. Uninstall
removes k7d from the nodes and restarts their container runtime again. Helm says
that it kept a service account and a role; the installer deletes them when the
last node is done. The CRDs stay, and so do your k7 and
agent-sandbox objects.

On a k3s cluster with one server, the restart also stops the API server for a
few seconds. If Helm then reports `connection refused`, run the command again.

## Limits in this alpha

- A sandbox moves only between nodes with the same CPU model and the same number
  of processors. The `cpu-pool` label shows the model, not the number, so check
  it yourself when the nodes are VMs of different sizes.
- Restarting k7d ends every microVM on that node. The installer keeps
  `needrestart` from doing so during system updates.
- Force-deleting a sandbox's pod can leave the old microVM running next to the
  new one.
- A sandbox set to `Running` right after `Suspended` can stay paused. Wait until
  its pod is gone.
- A second suspend request made while the first is in progress can be lost.
  Request it again.

## Without microVMs

For tests on kind or CI, k7 has an in-memory driver that needs nothing on the
nodes:

```sh
helm install k7 charts/k7 -f charts/k7/ci/fake-values.yaml \
  --namespace k7-system --create-namespace --set createNamespace=false
```
