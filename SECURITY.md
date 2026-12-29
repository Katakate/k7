# Security Policy

## Supported Versions

k7 v1 is in alpha. Security fixes land on the latest v1 release. The 0.x
line has its own policy on the `release-0.x` branch.

## Reporting a Vulnerability

If you believe you have found a security vulnerability, please email:

- **security@katakate.org** (preferred)
- Or open a private security advisory via GitHub
  (Security → Advisories → Report a vulnerability)

Please include:

- A detailed description of the issue and potential impact
- Steps to reproduce or proof-of-concept
- Affected versions / commit SHAs and environment details

We aim to acknowledge reports within 72 hours and provide a remediation
plan or mitigation timeline when applicable.

Do **not** open a public issue for security-sensitive reports.

## What k7 isolates

- **Sandbox and node.** Each sandbox pod runs in a k7d microVM.
  RuntimeClass `k7-fc`, the default, gives each VM its own jailed
  Firecracker process. RuntimeClass `k7` runs all VMs of a node in one
  daemon process, so use it only for workloads that trust each other. See
  k7d's [SECURITY.md](https://github.com/Katakate/k7d/blob/main/SECURITY.md).
- **Who may do what.** k7 has no login and no users of its own. It acts on
  Kubernetes objects, and Kubernetes RBAC decides who can create, read or
  delete them.
- **Outbound traffic.** An `EgressPolicy` limits it by IP range, and by
  domain name when Cilium is installed. A sandbox with no policy has the
  network access your cluster gives any pod.
- **The node agent.** Admission policies in the chart stop it from changing
  nodes, pod specs, or the tasks of another node. Its k7d driver container
  runs as root without capabilities and holds the k7d socket, which
  controls every sandbox on that node.

A fork and a resumed sandbox start with a copy of the source's memory and
disk, including any credentials in them.

## Known limitations

- **A pod can start from another namespace's snapshot.** The
  `k7.katakate.org/resume` pod annotation names a k7d snapshot, and k7d
  does not check that the pod's namespace is the one the snapshot was
  taken in. It affects anyone who can create pods with a k7 RuntimeClass
  (`k7` or `k7-fc`), directly or through a workload or `Sandbox` pod
  template. They need the snapshot's id, which has 64 random bits, and
  the pod has to run on the node that stores the snapshot. The id is not
  a secret in the cluster: anyone who can read the snapshot or the
  resumed pod sees it. The pod then runs a copy of that sandbox, with its
  memory, its disk and any credentials in them. Until this is fixed, do
  not let untrusted users create pods or `Sandbox` objects directly, and
  do not let them read snapshots or pods in other namespaces. A
  restriction is planned for the next version.
- **A pod can also fork another namespace's running sandbox.** k7d has pod
  annotations that name a running sandbox to fork, and does not check
  that sandbox's namespace. The same people are affected, and they need
  its sandbox id and cluster id, on the same node. The effect and the
  advice are the same as for snapshots. Both will be restricted together
  in the next version.
- **A withdrawn suspend can leave the sandbox paused.** If you set a
  sandbox to `Suspended` and back to `Running` before its pod is deleted,
  it stays paused. Remove the `k7.katakate.org/suspend-requested`
  annotation to resume it. A new suspend request made while the last
  resume is still finishing can be dropped; make it again.
- **A failed snapshot call can leave files on the node.** If the
  controller stops, or the call times out, while k7d takes a snapshot, its
  files can stay on the node with no Kubernetes object. Deleting a suspend
  snapshot also leaves its exported bundle, which holds guest memory, in
  `/var/lib/k7/staging`.
- **Copies share secrets and identity.** Every copy has the machine ID and
  the SSH host keys of its source's container. A copy gets fresh kernel
  randomness only if its `SandboxFork` sets `postFork`, and the copies of a
  group fork never do.
- **On plain k3s, a new sandbox can connect before its rules apply.** The
  network plugin that is built into k3s applies a policy a short time after
  a sandbox or a fork starts. In our tests most forks opened one or two
  connections in that time. With Cilium none did.
- **A snapshot needs its sandbox.** After the sandbox is deleted, its
  snapshots cannot be forked.
- **No independent audit.** The project is young and has not had one.

## Responsible Disclosure

Do not publicly disclose vulnerabilities before we have had a reasonable
time to investigate and release fixes. We appreciate coordinated
disclosure and will credit reporters unless anonymity is requested.
