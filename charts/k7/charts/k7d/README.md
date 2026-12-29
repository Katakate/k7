# k7d

Helm chart that turns selected cluster nodes into k7d nodes. A privileged
DaemonSet runs `k7d doctor` on the host, installs a pinned release (daemon,
shim, and the guest images `vmlinux` and `initramfs.cpio.gz`), and configures
containerd or CRI-O. The chart creates RuntimeClasses `k7` and `k7-fc`
when those classes are not already in the cluster. An existing class
that this release does not own is left in place. Set
`runtimeClass.create: false` to skip both.
The chart name is `k7d` and the chart version is `0.12.0`.

No image is published for the installer. The DaemonSet uses a stock Ubuntu
image and downloads the release tarball on the node.

## Install

k7's chart installs this one. To install k7d alone:

```bash
helm install k7d charts/k7d --namespace k7d --create-namespace
kubectl -n k7d rollout status ds/k7d-node-installer
```

The installer labels a node `katakate.org/k7d-ready=true` after doctor passes
and the runtime is configured. Both RuntimeClasses select on that label.
`k7-fc` sets the measured PodOverhead (32Mi memory, 50m CPU). `k7` sets none.

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: sandbox
spec:
  runtimeClassName: k7-fc
  containers:
    - name: c
      image: busybox:1.36
      command: ["sleep", "infinity"]
```

## Socket group

`socketGroup.gid` has no default. If group `k7d` already exists, the
installer adopts its gid. If not, it creates the group with the value, or
with a free system gid when there is none. It refuses a gid that belongs to
a different group.
`/run/k7d/k7d.sock` is mode `0660` and group `k7d`. A client that needs
a numeric gid sets the same `socketGroup.gid`; that number is the
group's gid only when this chart created the group.

`enabled` defaults to `true`. Set it `false` to render no objects. A parent
chart can skip this chart with `condition: k7d.enabled`.

`nodeSelector`, `affinity` and `tolerations` pick the nodes. The default is
every Linux x86-64 node without a taint. A node without `/dev/kvm` or systemd
is left unchanged, and the installer's log says why. The installer adds
`python3`, `curl`, `xfsprogs` and `erofs-utils` where they are missing; with
`installPackages: false` it skips such a node instead.

`cri` is `auto` (k3s, else CRI-O, else containerd). Set `k3s`, `crio`, or
`containerd` to skip detection.

Guest images come from the release tarball. Set `guestImages.kernel.url`
or `guestImages.initrd.url` (each with a sha256) to replace one file.

## Upgrade

Change `release.url`, `release.sha256`, and `release.version`, then
`helm upgrade`. The new pod runs `k7d upgrade-checkpoint` while the old
daemon is still serving, then restarts k7d so those sandboxes are forked
back. A release whose `k7d` has no `upgrade-checkpoint` command is refused
when a daemon is already running.

The CRI process is restarted only when its config changed.

## Uninstall

```bash
helm uninstall k7d --namespace k7d
```

The DaemonSet pod sees the DaemonSet being deleted and restores the node:
stops k7d, removes the payload it wrote, deletes the runtime config it
added, restarts that CRI, and removes `katakate.org/k7d-ready`. It refuses,
and leaves the node in place, while a `k7` or `k7-fc` pod is still running
there. `/var/lib/k7d/disks.img` is not deleted. Group `k7d` is left
in place. A later install adopts that gid.

`helm uninstall` during a rolling upgrade does not restore the node: the
DaemonSet object is still present, so the old pod exits and the new one
installs.

## OCI

The chart is an application chart (`apiVersion: v2`) and packages for an
OCI registry. This repository does not push it.

```bash
helm package charts/k7d
helm push k7d-0.12.0.tgz oci://<registry>/charts
```

Install from a registry you pushed to:

```bash
helm install k7d oci://<registry>/charts/k7d --version 0.12.0 --namespace k7d --create-namespace
```

## OpenShift

`examples/machineconfig.yaml` is a MachineConfig for the CRI-O drop-in, for
clusters that want the Machine Config Operator to own that file. The chart
does not apply it. The DaemonSet remains the path with no manual host steps.
