#!/usr/bin/env bash
# Kind end-to-end test with the fake driver.
# Installs agent-sandbox v1.0.12, the k7 chart, the controller, and the
# node agent with the fake driver, then runs the Go test in this directory.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
# shellcheck disable=SC1091
source "$root/hack/versions.env"
export PATH="$root/.tools/go/bin:$root/.tools:$PATH"

if ! grep -Fq "$GOLANG_IMAGE" Dockerfile; then
  echo "Dockerfile does not pin ${GOLANG_IMAGE}" >&2
  exit 1
fi

cluster=k7-e2e
export KUBECONFIG="$root/.tools/kubeconfig-k7-e2e"
export K7_E2E=1
export K7_NAMESPACE=k7-system

# kind load passes ctr --all-platforms, which fails on this Docker
# when the saved index references a blob the save did not include.
load_image() {
  local image=$1
  local -a nodes=()
  mapfile -t nodes < <(kind get nodes --name "$cluster")
  if [[ ${#nodes[@]} -ne 1 ]]; then
    echo "expected one kind node, got ${#nodes[*]}" >&2
    exit 1
  fi
  docker save "$image" | docker exec -i "${nodes[0]}" ctr --namespace=k8s.io images import --digests -
}

# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
cleanup() {
  kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
  rm -f "$KUBECONFIG"
}
trap cleanup EXIT

rm -f "$KUBECONFIG"
kind create cluster --name "$cluster" --image "$KIND_NODE_IMAGE"

manifest="$root/.tools/agent-sandbox-${AGENT_SANDBOX_VERSION}.yaml"
if [[ ! -f "$manifest" ]] || ! echo "${AGENT_SANDBOX_MANIFEST_SHA256}  ${manifest}" | sha256sum -c - >/dev/null; then
  curl -fsSL -o "$manifest" "$AGENT_SANDBOX_MANIFEST"
  echo "${AGENT_SANDBOX_MANIFEST_SHA256}  ${manifest}" | sha256sum -c -
fi
if ! grep -Fq "image: ${AGENT_SANDBOX_CONTROLLER_IMAGE}" "$manifest"; then
  echo "manifest does not reference ${AGENT_SANDBOX_CONTROLLER_IMAGE}" >&2
  exit 1
fi
docker pull "$AGENT_SANDBOX_CONTROLLER_IMAGE"
got=$(docker image inspect "$AGENT_SANDBOX_CONTROLLER_IMAGE" --format '{{index .RepoDigests 0}}')
case "$got" in
  *"@${AGENT_SANDBOX_CONTROLLER_DIGEST}") ;;
  *)
    echo "agent-sandbox controller digest is ${got}, want ${AGENT_SANDBOX_CONTROLLER_DIGEST}" >&2
    exit 1
    ;;
esac
load_image "$AGENT_SANDBOX_CONTROLLER_IMAGE"

docker pull "$PAUSE_IMAGE"
got=$(docker image inspect "$PAUSE_IMAGE" --format '{{index .RepoDigests 0}}')
case "$got" in
  *"@${PAUSE_IMAGE_DIGEST}") ;;
  *)
    echo "pause digest is ${got}, want ${PAUSE_IMAGE_DIGEST}" >&2
    exit 1
    ;;
esac
load_image "$PAUSE_IMAGE"

kubectl apply --server-side --force-conflicts -f "$manifest"
kubectl wait --for=condition=Established "crd/sandboxes.agents.x-k8s.io" --timeout=180s
if ! kubectl -n agent-sandbox-system rollout status deploy/agent-sandbox-controller --timeout=180s; then
  kubectl -n agent-sandbox-system get pods -o wide || true
  kubectl -n agent-sandbox-system describe deploy/agent-sandbox-controller || true
  kubectl -n agent-sandbox-system describe pods -l app=agent-sandbox-controller || true
  kubectl -n agent-sandbox-system logs -l app=agent-sandbox-controller --all-containers --tail=200 || true
  exit 1
fi

image="${K7_IMAGE_REPOSITORY}:${K7_IMAGE_TAG}"
docker build -t "$image" "$root"
load_image "$image"

dump_k7() {
  kubectl -n "$K7_NAMESPACE" get pods -o wide || true
  kubectl -n "$K7_NAMESPACE" describe deploy/k7-controller || true
  kubectl -n "$K7_NAMESPACE" describe ds/k7-node-agent || true
  kubectl -n "$K7_NAMESPACE" describe pods -l app.kubernetes.io/name=k7 || true
  kubectl -n "$K7_NAMESPACE" logs deploy/k7-controller --all-containers --tail=200 || true
  kubectl -n "$K7_NAMESPACE" logs ds/k7-node-agent --all-containers --tail=200 || true
}

# Helm creates the namespace. The chart's own Namespace object would
# then fail with "already exists", so this install turns that off.
if ! helm upgrade --install k7 "$root/charts/k7" \
  --namespace "$K7_NAMESPACE" \
  --create-namespace \
  -f "$root/charts/k7/ci/fake-values.yaml" --set createNamespace=false \
  --set image.pullPolicy=Never \
  --set clusterName=k7-e2e \
  --set nodeAgent.usageSampleInterval=2s \
  --wait --timeout 180s; then
  dump_k7
  exit 1
fi

if ! kubectl -n "$K7_NAMESPACE" rollout status deploy/k7-controller --timeout=180s; then
  dump_k7
  exit 1
fi
if ! kubectl -n "$K7_NAMESPACE" rollout status ds/k7-node-agent --timeout=180s; then
  dump_k7
  exit 1
fi

set +e
go test -tags e2e -count=1 -timeout 10m ./test/e2e
status=$?
set -e
if [[ "$status" -ne 0 ]]; then
  kubectl -n "$K7_NAMESPACE" logs deploy/k7-controller --all-containers --tail=200 || true
  kubectl -n "$K7_NAMESPACE" logs ds/k7-node-agent --all-containers --tail=200 || true
  kubectl get nodes --show-labels || true
  kubectl get runtimeclass || true
  kubectl get sandboxes -A || true
  kubectl get pods -A -o wide || true
fi
exit "$status"
