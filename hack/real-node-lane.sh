#!/usr/bin/env bash
# Real-node end-to-end lane: k7d cloned at a recorded commit and built
# into a tarball, k7 v1 from this tree with the k7d driver, and
# test/realnode run once per runtime class.
#
#   hack/real-node-lane.sh [k7d commit]
#
# The default commit is 41c3e87ad65193c7bf853e38f37d7cb5dd5a41c3.
# A release tarball is not required.
#
# Required env:
#   K7_NODE_IP       node under test; ids and IPs come from the environment
#   K7_LEASE_OWNER   owner of the node lock
#   K7_LEASE_SH      path to the node lock helper
#   K7_LOCK_FILE     absolute path of the node lock file
#   K7_SSH_KEY_FILE  private key for root on the node
#   LANE_OUT         local directory for results, logs, and the kubeconfig
# Optional env:
#   K7D_COMMIT       k7d commit when no argument is given
#   K7D_REPO         git URL to clone (default: https://github.com/Katakate/k7d.git)
#   LANE_PHASES      subset of "fetch k7d stack test" (default: all four)
#   LANE_CLASSES     class=backend pairs to test (default: "k7=native k7-fc=firecracker",
#                    as k7d's install.sh registers them)
#   LANE_RUN         go test -run pattern, to rerun failing steps only
#   LANE_HANDOVER_TO owner who takes the node after the tests have run
#
# The lock is acquired before the first node command. On exit it is
# released, unless the tests ran and LANE_HANDOVER_TO is set: then the
# lock is renewed and kept, and /root/handover.json names the receiver.
# The lane never tears down; k3s, k7d, and k7 stay installed. Every
# mutating node command is appended to mutations.log.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
# shellcheck disable=SC1091
source "$root/hack/versions.env"
export PATH="$root/.tools/go/bin:$root/.tools:$PATH"

commit=${1:-${K7D_COMMIT:-41c3e87ad65193c7bf853e38f37d7cb5dd5a41c3}}
: "${K7_NODE_IP:?}" "${K7_LEASE_OWNER:?}" "${K7_LEASE_SH:?}" "${K7_LOCK_FILE:?}" "${K7_SSH_KEY_FILE:?}" "${LANE_OUT:?}"
if [[ ! "$commit" =~ ^[0-9a-f]{40}$ ]]; then
  echo "k7d commit must be a 40-character lowercase hex SHA, got ${commit}" >&2
  exit 1
fi
phases=${LANE_PHASES:-fetch k7d stack test}
classes=${LANE_CLASSES:-k7=native k7-fc=firecracker}
run=${LANE_RUN:-TestLane}
k7d_repo=${K7D_REPO:-https://github.com/Katakate/k7d.git}
remote=/root/k7-lane
tunnel_port=16443

mkdir -p "$LANE_OUT"
out=$(cd "$LANE_OUT" && pwd)
tarball="$out/k7d.tar.gz"
src_dir="$out/k7d-src"
commit_file="$out/k7d-commit.txt"
sha_file="$out/k7d-tarball.sha256"
ssh_opts=(-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ServerAliveInterval=30 -i "$K7_SSH_KEY_FILE")
node="root@${K7_NODE_IP}"

on() { ssh "${ssh_opts[@]}" "$node" "$@"; }
mut() {
  printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" >>"$out/mutations.log"
  on "$@"
}
has() { [[ " $phases " == *" $1 "* ]]; }
tunnel="" leased=0 handover=0
# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
cleanup() {
  [[ -n "$tunnel" ]] && kill "$tunnel" 2>/dev/null
  if [[ "$leased" -eq 1 && "$handover" -eq 1 ]]; then
    hand_over
  elif [[ "$leased" -eq 1 ]]; then
    "$K7_LEASE_SH" release "$K7_NODE_IP"
    printf '%s lock released on %s\n' "$(date -u +%FT%TZ)" "$K7_NODE_IP" | tee -a "$out/mutations.log"
  fi
  return 0
}
trap cleanup EXIT
say() { printf '==> %s\n' "$*"; }
# Invoked from cleanup.
# shellcheck disable=SC2329
hand_over() {
  local commit end
  commit=$(git rev-parse HEAD)
  "$K7_LEASE_SH" renew "$K7_NODE_IP"
  lock_q=$(printf '%q' "$K7_LOCK_FILE")
  end=$(on "date -u -d \"@\$(sed -n 's/^expires=//p' ${lock_q})\" +%FT%TZ")
  mut "printf '%s\\n' '{\"from\":\"${K7_LEASE_OWNER}\",\"to\":\"${LANE_HANDOVER_TO}\",\"commit\":\"${commit}\",\"kubeconfig\":\"/etc/rancher/k3s/k3s.yaml\",\"leaseEnd\":\"${end}\"}' >/root/handover.json"
  printf '%s lock kept for %s until %s; /root/handover.json written\n' "$(date -u +%FT%TZ)" "$LANE_HANDOVER_TO" "$end" | tee -a "$out/mutations.log"
}

if has fetch; then
  rm -f "$tarball" "$commit_file" "$sha_file"
  if [[ ! -d "$src_dir/.git" ]]; then
    git clone --filter=blob:none "$k7d_repo" "$src_dir"
  fi
  git -C "$src_dir" fetch origin "$commit"
  git -C "$src_dir" checkout --detach "$commit"
  got=$(git -C "$src_dir" rev-parse HEAD)
  if [[ "$got" != "$commit" ]]; then
    echo "k7d checkout ${got} is not ${commit}" >&2
    exit 1
  fi
  make -C "$src_dir" release
  mapfile -t found < <(find "$src_dir/dist" -maxdepth 1 -name 'k7d-v*-x86_64-linux.tar.gz')
  if [[ ${#found[@]} -ne 1 ]]; then
    echo "k7d ${commit} produced ${#found[@]} tarballs, want 1" >&2
    exit 1
  fi
  cp "${found[0]}" "$tarball"
  printf '%s\n' "$commit" >"$commit_file"
  sha256sum "$tarball" | tee "$sha_file"
  say "k7d ${commit} built and recorded"
fi
if [[ ! -f "$tarball" || ! -f "$commit_file" || ! -f "$sha_file" ]]; then
  echo "LANE_OUT is missing the k7d tarball, commit, or sha256; run the fetch phase" >&2
  exit 1
fi
recorded=$(tr -d '[:space:]' <"$commit_file")
if [[ "$recorded" != "$commit" ]]; then
  echo "recorded k7d commit ${recorded} is not ${commit}" >&2
  exit 1
fi
K7D_SHA256=$(cut -d' ' -f1 "$sha_file")
if [[ ! "$K7D_SHA256" =~ ^[0-9a-f]{64}$ ]]; then
  echo "recorded k7d sha256 ${K7D_SHA256} is not a hex digest" >&2
  exit 1
fi
echo "${K7D_SHA256}  ${tarball}" | sha256sum -c - >/dev/null

"$K7_LEASE_SH" acquire "$K7_NODE_IP"
leased=1
printf '%s lock acquired on %s by %s\n' "$(date -u +%FT%TZ)" "$K7_NODE_IP" "$K7_LEASE_OWNER" | tee -a "$out/mutations.log"

if has k7d; then
  if [[ ! -f "$out/previous-k7d.txt" ]]; then
    on 'k7d --version; sha256sum /usr/local/bin/k7d /usr/local/bin/containerd-shim-k7-v1 /usr/local/share/k7d/vmlinux /usr/local/share/k7d/initramfs.cpio.gz' >"$out/previous-k7d.txt"
  fi
  say "previous k7d: $(head -1 "$out/previous-k7d.txt")"
  want=$(for f in k7d containerd-shim-k7-v1; do tar xzOf "$tarball" --wildcards "*/$f" | sha256sum | cut -d' ' -f1; done)
  have=$(on 'sha256sum /usr/local/bin/k7d /usr/local/bin/containerd-shim-k7-v1 | cut -d" " -f1')
  if [[ "$want" == "$have" ]]; then
    say "node already runs this k7d; not reinstalling"
  else
    mut "rm -rf ${remote}/k7d && mkdir -p ${remote}/k7d"
    printf '%s scp k7d tarball to %s/k7d\n' "$(date -u +%FT%TZ)" "$remote" >>"$out/mutations.log"
    scp "${ssh_opts[@]}" -q "$tarball" "$node:${remote}/k7d/k7d.tar.gz"
    tmpl=/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl
    before=$(on "sha256sum ${tmpl}")
    if ! mut "cd ${remote}/k7d && echo '${K7D_SHA256}  k7d.tar.gz' | sha256sum -c - && tar xzf k7d.tar.gz && cd k7d-v*-x86_64-linux && ./install.sh --with-k3s" 2>&1 | tee "$out/k7d-install.log"; then
      # install.sh's grep -A20 BinaryName check also matches the comment above
      # the k7-fc block and exits before restarting k3s. Accept only that.
      grep -q 'k7 runtime block must not set BinaryName' "$out/k7d-install.log"
      on "python3 -c 'import sys,tomllib; r=tomllib.loads(\"\".join(l for l in open(sys.argv[1]) if not l.startswith(\"{{\")))[\"plugins\"][\"io.containerd.cri.v1.runtime\"][\"containerd\"][\"runtimes\"]; sys.exit(any(\"BinaryName\" in r[c].get(\"options\", {}) for c in (\"k7\", \"k7-fc\")))' ${tmpl}"
      say "install.sh BinaryName check is a false positive (k7d bug); no k7 block sets BinaryName"
      [[ "$(on "sha256sum ${tmpl}")" == "$before" ]] || mut "systemctl restart k3s"
    fi
  fi
  on 'k3s kubectl wait --for=condition=Ready node --all --timeout=300s'
  on 'k7d --version; for rc in k7 k7-fc; do test "$(k3s kubectl get runtimeclass "$rc" -o jsonpath={.handler})" = "$rc"; done'
  say "k7d installed; RuntimeClasses k7 and k7-fc present"
fi

kubeconfig="$out/kubeconfig"
on 'cat /etc/rancher/k3s/k3s.yaml' | sed "s#https://127.0.0.1:6443#https://127.0.0.1:${tunnel_port}#" >"$kubeconfig"
chmod 600 "$kubeconfig"
export KUBECONFIG="$kubeconfig"
ssh "${ssh_opts[@]}" -N -o ExitOnForwardFailure=yes -L "${tunnel_port}:127.0.0.1:6443" "$node" &
tunnel=$!
for _ in $(seq 30); do
  kubectl get --raw /readyz >/dev/null 2>&1 && break
  sleep 1
done
kubectl get --raw /readyz >/dev/null

node_name=$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')
if [[ $(kubectl get nodes -o name | wc -l) -ne 1 ]]; then
  echo "the lane needs a single-node cluster" >&2
  exit 1
fi
socket_gid=$(on 'stat -c %g /run/k7d/k7d.sock')
tag="lane-$(git rev-parse --short=12 HEAD)$(git diff --quiet HEAD -- . || echo -dirty)"
image="${K7_IMAGE_REPOSITORY}:${tag}"

chart() {
  local class=$1 backend=$2
  # hostPath DirectoryOrCreate leaves the directory root:root 0755, and
  # kubelet does not apply fsGroup to hostPath. The pod user must own it
  # before prepare-staging runs as 65532.
  mut 'install -d -o 65532 -g 65532 -m 0771 /var/lib/k7/staging'
  printf '%s helm upgrade --install k7 driver=k7d runtimeClass=%s image=%s\n' "$(date -u +%FT%TZ)" "$class" "$image" >>"$out/mutations.log"
  helm upgrade --install k7 "$root/charts/k7" --namespace k7-system --create-namespace \
    --set k7d.enabled=false --set agentSandbox.enabled=false --set defaults.create=false --set clusterName=k7-lane \
    --set image.tag="$tag" --set image.pullPolicy=Never \
    --set driver.name=k7d --set driver.socketPath=/run/k7/drivers/k7d.sock \
    --set driver.runtimeClass="$class" --set driver.k7dBackend="$backend" --set driver.cpuPool="$node_name" \
    --set driver.k7dSocketGroup="$socket_gid" \
    --set driver.criStateDir=/run/k3s/containerd \
    --wait --timeout 300s
  # The driver bind-mounts the socket inode; a k7d restart replaces it.
  kubectl -n k7-system rollout restart ds/k7-node-agent >/dev/null
  kubectl -n k7-system rollout status ds/k7-node-agent --timeout=300s
  kubectl -n k7-system rollout status deploy/k7-controller --timeout=300s
  for _ in $(seq 60); do
    kubectl get node "$node_name" -o json | grep -q "\"k7.katakate.org/cap.${class}.pause\"" && return 0
    sleep 2
  done
  echo "node never published ${class} capabilities" >&2
  kubectl -n k7-system logs ds/k7-node-agent --all-containers --tail=100 >&2 || true
  return 1
}

if has stack; then
  manifest="$out/agent-sandbox-${AGENT_SANDBOX_VERSION}.yaml"
  curl -fsSL -o "$manifest" "$AGENT_SANDBOX_MANIFEST"
  echo "${AGENT_SANDBOX_MANIFEST_SHA256}  ${manifest}" | sha256sum -c -
  printf '%s kubectl apply agent-sandbox %s\n' "$(date -u +%FT%TZ)" "$AGENT_SANDBOX_VERSION" >>"$out/mutations.log"
  kubectl apply --server-side --force-conflicts -f "$manifest"
  kubectl wait --for=condition=Established crd/sandboxes.agents.x-k8s.io --timeout=180s
  kubectl -n agent-sandbox-system rollout status deploy/agent-sandbox-controller --timeout=300s

  # Compile here, not on the node: the node only wraps the binaries in the
  # same scratch layout as the Dockerfile's final stage.
  img="$out/image"
  rm -rf "$img" && mkdir -p "$img"
  for cmd in controller node-agent fake-driver k7d-driver; do
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$img/$cmd" "./cmd/$cmd"
  done
  printf 'FROM scratch\nCOPY controller node-agent fake-driver k7d-driver /\nUSER 65532:65532\nENTRYPOINT ["/controller"]\n' >"$img/Dockerfile"
  mut "rm -rf ${remote}/image && mkdir -p ${remote}/image"
  printf '%s tar binaries to %s/image\n' "$(date -u +%FT%TZ)" "$remote" >>"$out/mutations.log"
  tar -C "$img" -czf - . | on "tar -C ${remote}/image -xzf -"
  mut "cd ${remote}/image && docker build -q -t ${image} . && docker save ${image} | k3s ctr -n k8s.io images import -"
  printf '%s kubectl apply k7 CRDs\n' "$(date -u +%FT%TZ)" >>"$out/mutations.log"
  kubectl apply --server-side --force-conflicts -f "$root/charts/k7/crds"
  say "k7 ${image} built and imported"
fi

if has test; then
  results="$out/results.jsonl"
  status=0
  for pair in $classes; do
    class=${pair%%=*}
    chart "$class" "${pair#*=}"
    say "testing ${class}"
    K7_LANE_RUNTIME_CLASS="$class" K7_LANE_IMAGE="$LANE_WORKLOAD_IMAGE" K7_NAMESPACE=k7-system K7_LANE_RESULTS="$results" \
      go test -tags realnode -count=1 -timeout 60m -v -run "$run" ./test/realnode 2>&1 | tee "$out/test-${class}.log" || status=1
    kubectl -n k7-system logs deploy/k7-controller --all-containers --tail=-1 >"$out/controller-${class}.log" 2>&1 || true
    kubectl -n k7-system logs ds/k7-node-agent --all-containers --tail=-1 >"$out/node-agent-${class}.log" 2>&1 || true
  done
  {
    echo "| Step | Runtime class | Result | Seconds | Note |"
    echo "|---|---|---|---|---|"
    jq -rs 'group_by(.step + .runtimeClass) | map(last) | .[] | "| \(.step) | \(.runtimeClass) | \(.outcome) | \(.seconds | floor) | \(.note | gsub("\\|"; "/")) |"' "$results"
  } >"$out/table.md"
  [[ -n "${LANE_HANDOVER_TO:-}" ]] && handover=1
  cat "$out/table.md"
  exit "$status"
fi
