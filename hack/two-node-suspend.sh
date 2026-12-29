#!/usr/bin/env bash
# Two-node suspend on the first node and resume on the second.
# Builds k7d from a recorded commit, installs it on both nodes, suspends
# a sandbox on the first node, copies /var/lib/k7d/exports/<keyframe>/
# to the second, and resumes there from that hold.
#
#   hack/two-node-suspend.sh [k7d commit]
#
# The default commit is 41c3e87ad65193c7bf853e38f37d7cb5dd5a41c3.
# A release tarball is not required.
#
# Required env:
#   K7_NODE_IPS      comma-separated; first address suspends, second resumes
#   K7_LEASE_OWNER   owner of the node lock
#   K7_LEASE_SH      path to the node lock helper
#   K7_LOCK_FILE     absolute path of the node lock file
#   K7_SSH_KEY_FILE  private key for root on the nodes
#   LANE_OUT         local directory for results, logs, and the kubeconfig
# Optional env:
#   K7D_COMMIT       k7d commit when no argument is given
#   K7D_REPO         git URL to clone (default: https://github.com/Katakate/k7d.git)
#
# The lock is acquired on both addresses before the first node command
# and released on exit. The script never hard-resets a node. A resume
# node that is still a k3s server is cleared with
# /usr/local/bin/k3s-uninstall.sh before it joins as an agent; a missing
# or failed uninstall refuses the run. After a successful join, k3s, k7d,
# and k7 stay installed. Every mutating node command is appended to
# mutations.log.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
# shellcheck disable=SC1091
source "$root/hack/versions.env"
export PATH="$root/.tools/go/bin:$root/.tools:$PATH"

commit=${1:-${K7D_COMMIT:-41c3e87ad65193c7bf853e38f37d7cb5dd5a41c3}}
: "${K7_NODE_IPS:?}" "${K7_LEASE_OWNER:?}" "${K7_LEASE_SH:?}" "${K7_LOCK_FILE:?}" "${K7_SSH_KEY_FILE:?}" "${LANE_OUT:?}"
if [[ ! "$commit" =~ ^[0-9a-f]{40}$ ]]; then
  echo "k7d commit must be a 40-character lowercase hex SHA, got ${commit}" >&2
  exit 1
fi
IFS=',' read -r amd0 amd1 extra <<<"$K7_NODE_IPS"
amd0=${amd0//[[:space:]]/}
amd1=${amd1//[[:space:]]/}
extra=${extra//[[:space:]]/}
if [[ -z "$amd0" || -z "$amd1" || -n "$extra" || "$amd0" == "$amd1" ]]; then
  echo "K7_NODE_IPS must be exactly two distinct addresses" >&2
  exit 1
fi
if [[ ! -f "$root/charts/k7/templates/node-agent.yaml" ]] || ! grep -q -- '--k7d-export-root=/var/lib/k7d/exports' "$root/charts/k7/templates/node-agent.yaml"; then
  echo "this tree does not mount /var/lib/k7d/exports on the k7d driver" >&2
  exit 1
fi
if ! grep -q 'AnnotationResumeOn' "$root/api/v1alpha1/sandboxruntime_types.go"; then
  echo "this tree does not resume a sandbox on another node" >&2
  exit 1
fi

k7d_repo=${K7D_REPO:-https://github.com/Katakate/k7d.git}
k3s_version="v1.36.5+k3s1"
k3s_install_sha256="46177d4c99440b4c0311b67233823a8e8a2fc09693f6c89af1a7161e152fbfad"
cpu_pool=two-node
class=k7-fc
backend=firecracker
ns=k7-two-node
sandbox=cross
snap_class=two-node-local
remote=/root/k7-two-node
tunnel_port=16444
tmpl=/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl
hold_root=/var/lib/k7d/exports

mkdir -p "$LANE_OUT"
out=$(cd "$LANE_OUT" && pwd)
tarball="$out/k7d.tar.gz"
src_dir="$out/k7d-src"
commit_file="$out/k7d-commit.txt"
sha_file="$out/k7d-tarball.sha256"
ssh_opts=(-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ServerAliveInterval=30 -i "$K7_SSH_KEY_FILE")

on() {
  local ip=$1
  shift
  ssh "${ssh_opts[@]}" "root@${ip}" "$@"
}
mut() {
  local ip=$1
  shift
  printf '%s %s %s\n' "$(date -u +%FT%TZ)" "$ip" "$*" >>"$out/mutations.log"
  on "$ip" "$@"
}
say() { printf '==> %s\n' "$*"; }
die() { echo "$*" >&2; exit 1; }

tunnel="" leased0=0 leased1=0
# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
cleanup() {
  [[ -n "$tunnel" ]] && kill "$tunnel" 2>/dev/null
  if [[ "$leased1" -eq 1 ]]; then
    "$K7_LEASE_SH" release "$amd1"
    printf '%s lock released on %s\n' "$(date -u +%FT%TZ)" "$amd1" | tee -a "$out/mutations.log"
  fi
  if [[ "$leased0" -eq 1 ]]; then
    "$K7_LEASE_SH" release "$amd0"
    printf '%s lock released on %s\n' "$(date -u +%FT%TZ)" "$amd0" | tee -a "$out/mutations.log"
  fi
  return 0
}
trap cleanup EXIT

need_local() {
  command -v "$1" >/dev/null || die "$1 is required on this machine"
}
need_local git
need_local go
need_local helm
need_local kubectl
need_local curl
need_local sha256sum
need_local ssh
need_local scp
need_local python3

fetch_k7d() {
  if [[ -f "$tarball" && -f "$commit_file" && -f "$sha_file" ]]; then
    local recorded
    recorded=$(tr -d '[:space:]' <"$commit_file")
    if [[ "$recorded" == "$commit" ]]; then
      local sha
      sha=$(cut -d' ' -f1 "$sha_file")
      [[ "$sha" =~ ^[0-9a-f]{64}$ ]] || die "recorded k7d sha256 ${sha} is not a hex digest"
      echo "${sha}  ${tarball}" | sha256sum -c - >/dev/null
      say "reusing k7d ${commit} tarball"
      return 0
    fi
  fi
  need_local cargo
  need_local make
  rm -f "$tarball" "$commit_file" "$sha_file"
  if [[ ! -d "$src_dir/.git" ]]; then
    git clone --filter=blob:none "$k7d_repo" "$src_dir"
  fi
  git -C "$src_dir" fetch origin "$commit"
  git -C "$src_dir" checkout --detach "$commit"
  local got
  got=$(git -C "$src_dir" rev-parse HEAD)
  [[ "$got" == "$commit" ]] || die "k7d checkout ${got} is not ${commit}"
  make -C "$src_dir" release
  mapfile -t found < <(find "$src_dir/dist" -maxdepth 1 -name 'k7d-v*-x86_64-linux.tar.gz')
  [[ ${#found[@]} -eq 1 ]] || die "k7d ${commit} produced ${#found[@]} tarballs, want 1"
  cp "${found[0]}" "$tarball"
  printf '%s\n' "$commit" >"$commit_file"
  sha256sum "$tarball" | tee "$sha_file"
  say "k7d ${commit} built and recorded"
}

fetch_k7d
recorded=$(tr -d '[:space:]' <"$commit_file")
[[ "$recorded" == "$commit" ]] || die "recorded k7d commit ${recorded} is not ${commit}"
K7D_SHA256=$(cut -d' ' -f1 "$sha_file")
[[ "$K7D_SHA256" =~ ^[0-9a-f]{64}$ ]] || die "recorded k7d sha256 ${K7D_SHA256} is not a hex digest"
echo "${K7D_SHA256}  ${tarball}" | sha256sum -c - >/dev/null

"$K7_LEASE_SH" acquire "$amd0"
leased0=1
printf '%s lock acquired on %s by %s\n' "$(date -u +%FT%TZ)" "$amd0" "$K7_LEASE_OWNER" | tee -a "$out/mutations.log"
"$K7_LEASE_SH" acquire "$amd1"
leased1=1
printf '%s lock acquired on %s by %s\n' "$(date -u +%FT%TZ)" "$amd1" "$K7_LEASE_OWNER" | tee -a "$out/mutations.log"

k3s_install="$out/k3s-install.sh"
curl -fsSL --retry 3 -o "$k3s_install" "https://raw.githubusercontent.com/k3s-io/k3s/${k3s_version/+/%2B}/install.sh"
echo "${k3s_install_sha256}  ${k3s_install}" | sha256sum -c --quiet -

k3s_ok() {
  local ip=$1
  on "$ip" "command -v k3s >/dev/null && k3s --version | grep -qF 'k3s version ${k3s_version} '"
}

seed_tmpl() {
  local ip=$1
  mut "$ip" "mkdir -p $(dirname "$tmpl"); if [[ ! -f ${tmpl} ]]; then printf '%s\n' '# version = 3' '{{ template \"base\" . }}' >${tmpl}; fi"
}

install_k3s_server() {
  if k3s_ok "$amd0" && on "$amd0" 'systemctl is-active k3s >/dev/null'; then
    say "k3s ${k3s_version} already serving on ${amd0}"
  else
    if on "$amd0" 'command -v k3s >/dev/null'; then
      die "${amd0} has k3s, but it is not ${k3s_version} server"
    fi
    printf '%s scp k3s install.sh to %s\n' "$(date -u +%FT%TZ)" "$amd0" >>"$out/mutations.log"
    scp "${ssh_opts[@]}" -q "$k3s_install" "root@${amd0}:${remote}-k3s-install.sh"
    mut "$amd0" "INSTALL_K3S_VERSION='${k3s_version}' INSTALL_K3S_EXEC='server --write-kubeconfig-mode=0600 --disable=traefik' sh ${remote}-k3s-install.sh"
  fi
  seed_tmpl "$amd0"
  on "$amd0" 'systemctl is-active k3s >/dev/null' || die "k3s is not active on ${amd0}"
}

install_k3s_agent() {
  local token
  token=$(on "$amd0" 'cat /var/lib/rancher/k3s/server/node-token')
  [[ -n "$token" ]] || die "k3s node token on ${amd0} is empty"
  if k3s_ok "$amd1" && on "$amd1" 'systemctl is-active k3s-agent >/dev/null'; then
    say "k3s ${k3s_version} agent already running on ${amd1}"
  else
    if on "$amd1" 'command -v k3s >/dev/null && systemctl is-active k3s >/dev/null'; then
      on "$amd1" 'test -x /usr/local/bin/k3s-uninstall.sh' || die "${amd1} is running a k3s server and /usr/local/bin/k3s-uninstall.sh is missing; the resume node must join as an agent"
      say "clearing k3s server on ${amd1} with /usr/local/bin/k3s-uninstall.sh"
      mut "$amd1" '/usr/local/bin/k3s-uninstall.sh' || die "${amd1} /usr/local/bin/k3s-uninstall.sh failed; the resume node must join as an agent"
      if on "$amd1" 'command -v k3s >/dev/null && systemctl is-active k3s >/dev/null'; then
        die "${amd1} is still running a k3s server after uninstall; the resume node must join as an agent"
      fi
    fi
    if on "$amd1" 'command -v k3s >/dev/null' && ! k3s_ok "$amd1"; then
      die "${amd1} has k3s, but it is not ${k3s_version}"
    fi
    printf '%s scp k3s install.sh to %s\n' "$(date -u +%FT%TZ)" "$amd1" >>"$out/mutations.log"
    scp "${ssh_opts[@]}" -q "$k3s_install" "root@${amd1}:${remote}-k3s-install.sh"
    printf '%s join %s to k3s on %s\n' "$(date -u +%FT%TZ)" "$amd1" "$amd0" >>"$out/mutations.log"
    on "$amd1" "INSTALL_K3S_VERSION='${k3s_version}' K3S_URL='https://${amd0}:6443' K3S_TOKEN='${token}' INSTALL_K3S_EXEC='agent' sh ${remote}-k3s-install.sh"
  fi
  seed_tmpl "$amd1"
  on "$amd1" 'systemctl is-active k3s-agent >/dev/null' || die "k3s-agent is not active on ${amd1}"
}

k7d_disk_sha() {
  on "$1" 'sha256sum /usr/local/bin/k7d | cut -d" " -f1'
}

k7d_running_sha() {
  on "$1" 'pid=$(systemctl show -p MainPID --value k7d.service)
    [[ "$pid" =~ ^[1-9][0-9]*$ ]] || { echo "k7d MainPID is ${pid}" >&2; exit 1; }
    sha256sum "/proc/${pid}/exe" | cut -d" " -f1'
}

require_running_k7d() {
  local ip=$1 disk running
  disk=$(k7d_disk_sha "$ip")
  running=$(k7d_running_sha "$ip")
  [[ "$disk" =~ ^[0-9a-f]{64}$ ]] || die "installed k7d hash on ${ip} is ${disk}"
  [[ "$running" =~ ^[0-9a-f]{64}$ ]] || die "running k7d hash on ${ip} is ${running}"
  [[ "$running" == "$disk" ]] || die "running k7d on ${ip} does not match /usr/local/bin/k7d"
}

# The agent has no local apiserver. install.sh --with-k3s runs kubectl
# apply RuntimeClass after the daemon restart, so the agent needs the
# server kubeconfig or a successful install still exits non-zero.
stage_agent_kubeconfig() {
  printf '%s write k3s kubeconfig on %s for install.sh\n' "$(date -u +%FT%TZ)" "$amd1" >>"$out/mutations.log"
  on "$amd0" 'cat /etc/rancher/k3s/k3s.yaml' \
    | sed "s#https://127.0.0.1:6443#https://${amd0}:6443#" \
    | on "$amd1" "umask 077 && mkdir -p ${remote} && cat > ${remote}/k3s.yaml"
}

k7d_restarted=0
install_k7d() {
  local ip=$1
  local want have disk running
  # A bundle names the guest kernel and initramfs by digest, so both nodes
  # need the same ones. The k7d test suite installs its own.
  want=$(for f in k7d containerd-shim-k7-v1 vmlinux initramfs.cpio.gz; do tar xzOf "$tarball" --wildcards "k7d-v*/$f" | sha256sum | cut -d' ' -f1; done)
  have=$(on "$ip" 'cd /usr/local && sha256sum bin/k7d bin/containerd-shim-k7-v1 share/k7d/vmlinux share/k7d/initramfs.cpio.gz 2>/dev/null | cut -d" " -f1' || true)
  if [[ "$want" == "$have" ]]; then
    disk=$(k7d_disk_sha "$ip" || true)
    running=$(k7d_running_sha "$ip" || true)
    if [[ "$disk" =~ ^[0-9a-f]{64}$ && "$running" == "$disk" ]]; then
      say "${ip} already runs this k7d; not reinstalling"
      return 0
    fi
    say "${ip} has this k7d on disk, but the running daemon does not match; reinstalling"
  fi
  k7d_restarted=1
  mut "$ip" "rm -rf ${remote}/k7d && mkdir -p ${remote}/k7d"
  printf '%s scp k7d tarball to %s:%s/k7d\n' "$(date -u +%FT%TZ)" "$ip" "$remote" >>"$out/mutations.log"
  scp "${ssh_opts[@]}" -q "$tarball" "root@${ip}:${remote}/k7d/k7d.tar.gz"
  local log install_env=""
  log="$out/k7d-install-${ip}.log"
  if [[ "$ip" == "$amd1" ]]; then
    install_env="KUBECONFIG=${remote}/k3s.yaml "
  fi
  if ! mut "$ip" "cd ${remote}/k7d && echo '${K7D_SHA256}  k7d.tar.gz' | sha256sum -c - && tar xzf k7d.tar.gz && cd k7d-v*-x86_64-linux && ${install_env}./install.sh --with-k3s" 2>&1 | tee "$log"; then
    die "k7d install failed on ${ip}"
  fi
  on "$ip" 'k7d --version'
  require_running_k7d "$ip"
}

install_k3s_server
install_k3s_agent
stage_agent_kubeconfig
on "$amd0" 'command -v docker >/dev/null' || die "docker is required on ${amd0} to wrap the k7 image"
install_k7d "$amd0"
install_k7d "$amd1"
require_running_k7d "$amd0"
require_running_k7d "$amd1"

on "$amd0" 'k3s kubectl apply -f - <<EOF
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata:
  name: k7
handler: k7
---
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata:
  name: k7-fc
handler: k7-fc
overhead:
  podFixed:
    cpu: 50m
    memory: 32Mi
EOF'
on "$amd0" 'k3s kubectl wait --for=condition=Ready node --all --timeout=300s'
on "$amd0" 'for rc in k7 k7-fc; do test "$(k3s kubectl get runtimeclass "$rc" -o jsonpath={.handler})" = "$rc"; done'

kubeconfig="$out/kubeconfig"
on "$amd0" 'cat /etc/rancher/k3s/k3s.yaml' | sed "s#https://127.0.0.1:6443#https://127.0.0.1:${tunnel_port}#" >"$kubeconfig"
chmod 600 "$kubeconfig"
export KUBECONFIG="$kubeconfig"
ssh "${ssh_opts[@]}" -N -o ExitOnForwardFailure=yes -L "${tunnel_port}:127.0.0.1:6443" "root@${amd0}" &
tunnel=$!
for _ in $(seq 30); do
  kubectl get --raw /readyz >/dev/null 2>&1 && break
  sleep 1
done
kubectl get --raw /readyz >/dev/null

if [[ $(kubectl get nodes -o name | wc -l) -ne 2 ]]; then
  die "the two-node job needs exactly two nodes"
fi

node_for_ip() {
  local ip=$1 name addrs addr
  local -a ips
  while read -r name addrs; do
    read -ra ips <<<"$addrs"
    for addr in "${ips[@]}"; do
      if [[ "$addr" == "$ip" ]]; then
        printf '%s\n' "$name"
        return 0
      fi
    done
  done < <(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}')
  die "no Ready node has InternalIP ${ip}"
}
node0=$(node_for_ip "$amd0")
node1=$(node_for_ip "$amd1")
[[ "$node0" != "$node1" ]] || die "both addresses resolved to node ${node0}"
say "suspend node ${node0} (${amd0}); resume node ${node1} (${amd1})"

gid0=$(on "$amd0" 'stat -c %g /run/k7d/k7d.sock')
gid1=$(on "$amd1" 'stat -c %g /run/k7d/k7d.sock')
[[ "$gid0" =~ ^[1-9][0-9]*$ ]] || die "k7d socket gid on ${amd0} is ${gid0}"
[[ "$gid0" == "$gid1" ]] || die "k7d socket gid ${gid0} on ${amd0} is not ${gid1} on ${amd1}"

tag="two-node-$(git rev-parse --short=12 HEAD)$(git diff --quiet HEAD -- . || echo -dirty)"
image="${K7_IMAGE_REPOSITORY}:${tag}"

manifest="$out/agent-sandbox-${AGENT_SANDBOX_VERSION}.yaml"
curl -fsSL -o "$manifest" "$AGENT_SANDBOX_MANIFEST"
echo "${AGENT_SANDBOX_MANIFEST_SHA256}  ${manifest}" | sha256sum -c -
printf '%s kubectl apply agent-sandbox %s\n' "$(date -u +%FT%TZ)" "$AGENT_SANDBOX_VERSION" >>"$out/mutations.log"
kubectl apply --server-side --force-conflicts -f "$manifest"
kubectl wait --for=condition=Established crd/sandboxes.agents.x-k8s.io --timeout=180s
kubectl -n agent-sandbox-system rollout status deploy/agent-sandbox-controller --timeout=300s

img="$out/image"
rm -rf "$img" && mkdir -p "$img"
for cmd in controller node-agent fake-driver k7d-driver; do
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$img/$cmd" "./cmd/$cmd"
done
printf 'FROM scratch\nCOPY controller node-agent fake-driver k7d-driver /\nUSER 65532:65532\nENTRYPOINT ["/controller"]\n' >"$img/Dockerfile"
mut "$amd0" "rm -rf ${remote}/image && mkdir -p ${remote}/image"
printf '%s tar binaries to %s:%s/image\n' "$(date -u +%FT%TZ)" "$amd0" "$remote" >>"$out/mutations.log"
tar -C "$img" -czf - . | on "$amd0" "tar -C ${remote}/image -xzf -"
mut "$amd0" "cd ${remote}/image && docker build -q -t ${image} . && docker save ${image} | k3s ctr -n k8s.io images import -"
printf '%s docker save %s from %s to %s\n' "$(date -u +%FT%TZ)" "$image" "$amd0" "$amd1" >>"$out/mutations.log"
on "$amd0" "docker save ${image}" | on "$amd1" "k3s ctr -n k8s.io images import -"
printf '%s kubectl apply k7 CRDs\n' "$(date -u +%FT%TZ)" >>"$out/mutations.log"
kubectl apply --server-side --force-conflicts -f "$root/charts/k7/crds"
say "k7 ${image} built and imported on both nodes"

# hostPath DirectoryOrCreate leaves the directory root:root 0755, and
# kubelet does not apply fsGroup to hostPath. The pod user must own it
# before prepare-staging runs as 65532.
mut "$amd0" 'install -d -o 65532 -g 65532 -m 0771 /var/lib/k7/staging'
mut "$amd1" 'install -d -o 65532 -g 65532 -m 0771 /var/lib/k7/staging'

# A k7d restart replaces /run/k7d/k7d.sock. The node-agent bind-mount keeps
# the old inode until the DaemonSet is restarted.
agent_socket_stale() {
  local ip=$1 id pid host_ino pod_ino
  id=$(on "$ip" 'k3s crictl ps --name k7d-driver --state Running -q | head -n1' || true)
  [[ -n "$id" ]] || return 1
  pid=$(on "$ip" "k3s crictl inspect ${id}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["pid"])' || true)
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || return 1
  host_ino=$(on "$ip" 'stat -c %i /run/k7d/k7d.sock')
  pod_ino=$(on "$ip" "stat -c %i /proc/${pid}/root/run/k7d/k7d.sock" || true)
  [[ "$host_ino" =~ ^[1-9][0-9]*$ && "$pod_ino" =~ ^[1-9][0-9]*$ && "$host_ino" != "$pod_ino" ]]
}
agent_cannot_dial() {
  kubectl -n k7-system get ds/k7-node-agent >/dev/null 2>&1 || return 1
  if kubectl -n k7-system logs ds/k7-node-agent --all-containers --tail=80 2>/dev/null | grep -q 'dial k7d socket'; then
    return 0
  fi
  agent_socket_stale "$amd0" || agent_socket_stale "$amd1"
}
if kubectl -n k7-system get ds/k7-node-agent >/dev/null 2>&1; then
  if [[ "$k7d_restarted" -eq 1 ]] || agent_cannot_dial; then
    printf '%s kubectl -n k7-system rollout restart ds/k7-node-agent\n' "$(date -u +%FT%TZ)" >>"$out/mutations.log"
    kubectl -n k7-system rollout restart ds/k7-node-agent >/dev/null
    kubectl -n k7-system rollout status ds/k7-node-agent --timeout=300s
  fi
fi
printf '%s helm upgrade --install k7 driver=k7d runtimeClass=%s image=%s\n' "$(date -u +%FT%TZ)" "$class" "$image" >>"$out/mutations.log"
helm upgrade --install k7 "$root/charts/k7" --namespace k7-system --create-namespace \
  --set k7d.enabled=false --set agentSandbox.enabled=false --set defaults.create=false --set clusterName=k7-two-node \
  --set image.tag="$tag" --set image.pullPolicy=Never \
  --set driver.name=k7d --set driver.socketPath=/run/k7/drivers/k7d.sock \
  --set driver.runtimeClass="$class" --set driver.k7dBackend="$backend" --set driver.cpuPool="$cpu_pool" \
  --set driver.k7dSocketGroup="$gid0" \
  --set driver.criStateDir=/run/k3s/containerd \
  --wait --timeout 300s
kubectl -n k7-system rollout restart ds/k7-node-agent >/dev/null
kubectl -n k7-system rollout status ds/k7-node-agent --timeout=300s
kubectl -n k7-system rollout status deploy/k7-controller --timeout=300s

wait_cap() {
  local node=$1 cap=$2
  local label="k7.katakate.org/cap.${class}.${cap}"
  for _ in $(seq 60); do
    kubectl get node "$node" -o json | grep -q "\"${label}\"" && return 0
    sleep 2
  done
  kubectl -n k7-system logs ds/k7-node-agent --all-containers --tail=100 >&2 || true
  die "node ${node} never published ${label}"
}
for n in "$node0" "$node1"; do
  wait_cap "$n" pause
  wait_cap "$n" suspend
  wait_cap "$n" snapshot-export
done
say "k7 installed with driver k7d on ${node0} and ${node1}"

kubectl delete namespace "$ns" --wait=true --timeout=180s >/dev/null 2>&1 || true
if kubectl get namespace "$ns" >/dev/null 2>&1; then
  die "namespace ${ns} is still present"
fi
kubectl apply -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: ${ns}
---
apiVersion: k7.katakate.org/v1alpha1
kind: SnapshotClass
metadata:
  name: ${snap_class}
spec:
  provisioner: k7d
---
apiVersion: k7.katakate.org/v1alpha1
kind: RuntimeProfile
metadata:
  name: ${class}
spec:
  driver: k7d
  memorySharing: Namespace
  defaultSnapshotClass: ${snap_class}
---
apiVersion: agents.x-k8s.io/v1beta1
kind: Sandbox
metadata:
  name: ${sandbox}
  namespace: ${ns}
spec:
  podTemplate:
    spec:
      runtimeClassName: ${class}
      nodeName: ${node0}
      tolerations:
        - key: node-role.kubernetes.io/control-plane
          operator: Exists
          effect: NoSchedule
      containers:
        - name: work
          image: ${LANE_WORKLOAD_IMAGE}
          command: ["sh", "-c", "echo base > /tmp/marker; i=0; while true; do i=\$((i+1)); echo \$i > /tmp/counter; sleep 1; done"]
          readinessProbe:
            exec:
              command: ["cat", "/tmp/marker"]
            periodSeconds: 2
            timeoutSeconds: 1
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
            limits:
              cpu: "1"
              memory: 512Mi
EOF

pod_name() {
  local annotated
  annotated=$(kubectl -n "$ns" get sandbox "$sandbox" -o jsonpath='{.metadata.annotations.agents\.x-k8s\.io/pod-name}')
  if [[ -n "$annotated" ]]; then
    printf '%s\n' "$annotated"
  else
    printf '%s\n' "$sandbox"
  fi
}

wait_pod_running() {
  local node=$1
  local deadline=$((SECONDS + 180))
  local pod phase got
  while (( SECONDS < deadline )); do
    pod=$(pod_name)
    phase=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    got=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)
    if [[ "$phase" == "Running" && "$got" == "$node" ]]; then
      printf '%s\n' "$pod"
      return 0
    fi
    sleep 2
  done
  kubectl -n "$ns" get pods -o wide >&2 || true
  kubectl -n k7-system logs deploy/k7-controller --tail=80 >&2 || true
  die "sandbox pod never became Running on ${node}"
}

pod=$(wait_pod_running "$node0")
marker=$(kubectl -n "$ns" exec "$pod" -c work -- cat /tmp/marker)
[[ "$marker" == "base" ]] || die "guest marker on ${node0} is ${marker}"
kept=$(kubectl -n "$ns" exec "$pod" -c work -- cat /tmp/counter)
[[ "$kept" =~ ^[1-9][0-9]*$ ]] || die "guest counter on ${node0} is ${kept}"
token="k7fork-$(date -u +%s)-${RANDOM}${RANDOM}"
kubectl -n "$ns" exec "$pod" -c work -- sh -c "printf '%s\n' '${token}' >/tmp/fork-token"
got_token=$(kubectl -n "$ns" exec "$pod" -c work -- cat /tmp/fork-token)
[[ "$got_token" == "$token" ]] || die "guest fork token on ${node0} is ${got_token}"
say "sandbox Running on ${node0} with guest marker, counter ${kept}, and fork token"

require_running_k7d "$amd0"
require_running_k7d "$amd1"

kept=$(kubectl -n "$ns" exec "$pod" -c work -- cat /tmp/counter)
[[ "$kept" =~ ^[1-9][0-9]*$ ]] || die "guest counter before suspend is ${kept}"
kubectl -n "$ns" annotate sandbox "$sandbox" k7.katakate.org/suspend-requested=two-node --overwrite
deadline=$((SECONDS + 180))
snap=""
while (( SECONDS < deadline )); do
  snap=$(kubectl -n "$ns" get sandboxruntime "$sandbox" -o jsonpath='{.status.suspendSnapshot}' 2>/dev/null || true)
  [[ -n "$snap" ]] && break
  sleep 2
done
[[ -n "$snap" ]] || die "suspend snapshot was not recorded"
digest=$(kubectl -n "$ns" get sandboxsnapshot "$snap" -o jsonpath='{.metadata.annotations.k7\.katakate\.org/export-digest}')
keyframe=$(kubectl -n "$ns" get sandboxsnapshot "$snap" -o jsonpath='{.status.keyframeID}')
[[ -n "$digest" ]] || die "snapshot ${snap} has no export digest"
[[ -n "$keyframe" && "$keyframe" == "$(basename "$keyframe")" && "$keyframe" != "." && "$keyframe" != ".." ]] || die "keyframe id ${keyframe} is not a hold name"
on "$amd0" "test -d ${hold_root}/${keyframe} && test -n \"\$(ls -A ${hold_root}/${keyframe})\"" || die "export hold ${hold_root}/${keyframe} is missing on ${amd0}"
say "suspend snapshot ${snap} keyframe ${keyframe} digest ${digest}"

hold_sum() {
  local ip=$1
  on "$ip" "cd ${hold_root}/${keyframe} && find . -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum | cut -d' ' -f1"
}
hold_alloc() {
  local ip=$1
  on "$ip" "du -sb ${hold_root}/${keyframe} | cut -f1"
}
src_sum=$(hold_sum "$amd0")
[[ "$src_sum" =~ ^[0-9a-f]{64}$ ]] || die "export hold checksum on ${amd0} is ${src_sum}"
src_alloc=$(hold_alloc "$amd0")
[[ "$src_alloc" =~ ^[1-9][0-9]*$ ]] || die "export hold allocated size on ${amd0} is ${src_alloc}"
printf '%s copy %s/%s from %s to %s\n' "$(date -u +%FT%TZ)" "$hold_root" "$keyframe" "$amd0" "$amd1" >>"$out/mutations.log"
on "$amd1" "mkdir -p ${hold_root} && rm -rf ${hold_root}/${keyframe}"
on "$amd0" "tar --sparse -C ${hold_root} -cf - ${keyframe}" | on "$amd1" "tar --sparse -C ${hold_root} -xf -"
on "$amd1" "test -d ${hold_root}/${keyframe} && test -n \"\$(ls -A ${hold_root}/${keyframe})\"" || die "export hold ${hold_root}/${keyframe} is missing on ${amd1}"
dst_sum=$(hold_sum "$amd1")
[[ "$dst_sum" == "$src_sum" ]] || die "export hold checksum ${dst_sum} on ${amd1} is not ${src_sum}"
dst_alloc=$(hold_alloc "$amd1")
[[ "$dst_alloc" =~ ^[1-9][0-9]*$ ]] || die "export hold allocated size on ${amd1} is ${dst_alloc}"
if (( dst_alloc > src_alloc + 1048576 && dst_alloc > src_alloc * 2 )); then
  die "export hold on ${amd1} allocated ${dst_alloc} bytes; source allocated ${src_alloc}"
fi
say "copied ${hold_root}/${keyframe}/ to ${amd1}"

kubectl -n "$ns" patch sandbox "$sandbox" --type merge -p '{"spec":{"operatingMode":"Suspended"}}'
deadline=$((SECONDS + 180))
gone=0
while (( SECONDS < deadline )); do
  if ! kubectl -n "$ns" get pod "$pod" >/dev/null 2>&1; then
    gone=1
    break
  fi
  sleep 2
done
[[ "$gone" -eq 1 ]] || die "pod ${pod} is still present after suspend"

kubectl -n "$ns" annotate sandbox "$sandbox" \
  k7.katakate.org/resume-on="$node1" \
  k7.katakate.org/resume-from="${hold_root}/${keyframe}" \
  --overwrite
deadline=$((SECONDS + 180))
marked=0
while (( SECONDS < deadline )); do
  pinned=$(kubectl -n "$ns" get sandbox "$sandbox" -o jsonpath='{.spec.podTemplate.spec.nodeName}')
  fork=$(kubectl -n "$ns" get sandbox "$sandbox" -o jsonpath='{.spec.podTemplate.metadata.annotations.k7\.katakate\.org/fork-of}')
  resume=$(kubectl -n "$ns" get sandbox "$sandbox" -o jsonpath='{.spec.podTemplate.metadata.annotations.k7\.katakate\.org/resume}')
  if [[ "$pinned" == "$node1" && "$fork" == "$keyframe" && "$resume" == "$keyframe" ]]; then
    marked=1
    break
  fi
  sleep 2
done
[[ "$marked" -eq 1 ]] || die "sandbox ${sandbox} template is not marked for ${node1}"
kubectl -n "$ns" patch sandbox "$sandbox" --type merge -p '{"spec":{"operatingMode":"Running"}}'

pod=$(wait_pod_running "$node1")
sid=""
netns=""
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  sid=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.metadata.annotations.io\.kubernetes\.cri\.sandbox-id}')
  netns=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.metadata.annotations.k7\.katakate\.org/pod-netns}')
  if [[ -n "$sid" && "$netns" == /* ]]; then
    break
  fi
  sleep 2
done
[[ -n "$sid" ]] || die "pod ${pod} is missing io.kubernetes.cri.sandbox-id"
[[ "$netns" == /* ]] || die "pod ${pod} netns ${netns} is not absolute"
marker=$(kubectl -n "$ns" exec "$pod" -c work -- cat /tmp/marker)
[[ "$marker" == "base" ]] || die "restored guest marker is ${marker}"
if ! got_token=$(kubectl -n "$ns" exec "$pod" -c work -- cat /tmp/fork-token); then
  die "restored guest is missing the fork token; fresh boot"
fi
[[ "$got_token" == "$token" ]] || die "restored guest fork token is ${got_token}, want ${token}"
got=$(kubectl -n "$ns" exec "$pod" -c work -- cat /tmp/counter)
[[ "$got" =~ ^[1-9][0-9]*$ ]] || die "restored guest counter is ${got}"
(( got >= kept )) || die "restored guest counter ${got} is below ${kept}; fresh boot"
say "resumed on ${node1} from ${hold_root}/${keyframe}; guest counter ${kept} -> ${got} and fork token kept"
printf 'pass suspend %s resume %s keyframe %s\n' "$node0" "$node1" "$keyframe" | tee "$out/two-node-result.txt"
