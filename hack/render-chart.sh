#!/usr/bin/env bash
# Render the chart and refuse strings that do not belong in it.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
out=$(mktemp)
trap 'rm -f "$out" "$out.err"' EXIT

fake=(-f charts/k7/ci/fake-values.yaml)
helm lint charts/k7
helm lint charts/k7 "${fake[@]}"
helm template k7 charts/k7 --include-crds "${fake[@]}" >"$out"

if grep -Ei 'ansible|cisco|:latest' "$out"; then
  echo "rendered chart contains a forbidden string" >&2
  exit 1
fi

for kind in Namespace ServiceAccount ClusterRole ClusterRoleBinding Deployment DaemonSet CustomResourceDefinition; do
  if ! grep -q "^kind: ${kind}$" "$out"; then
    echo "rendered chart is missing kind ${kind}" >&2
    exit 1
  fi
done

count=$(grep -c '^kind: CustomResourceDefinition$' "$out")
if [[ "$count" -ne 8 ]]; then
  echo "rendered chart has ${count} CRDs, want 8" >&2
  exit 1
fi
if ! grep -q 'nodetasks.k7.katakate.org' "$out"; then
  echo "rendered chart is missing NodeTask" >&2
  exit 1
fi
if ! grep -q 'sandboxgroups.k7.katakate.org' "$out"; then
  echo "rendered chart is missing SandboxGroup" >&2
  exit 1
fi
if ! grep -q '^kind: ValidatingWebhookConfiguration$' "$out"; then
  echo "rendered chart is missing the suspend webhook" >&2
  exit 1
fi
if ! grep -q 'k7.katakate.org/start-gated' "$out" || ! grep -q '/validate-k7-suspend' "$out"; then
  echo "rendered chart is missing the suspend admission rules" >&2
  exit 1
fi
if ! grep -q 'k7.katakate.org/start-gated" in object.metadata.annotations' "$out"; then
  echo "start gate indexes an annotation key without checking it is present" >&2
  exit 1
fi
if ! grep -q 'lookup "v1" "Secret"' charts/k7/templates/webhook.yaml || ! grep -q 'k7-webhook-cert is missing ca.crt' charts/k7/templates/webhook.yaml; then
  echo "webhook cert is not reused from the existing Secret" >&2
  exit 1
fi
if ! grep -q 'object.spec.podTemplate.spec.runtimeClassName' charts/k7/templates/webhook.yaml || ! grep -q 'object.spec.podTemplate.spec.runtimeClassName' "$out"; then
  echo "suspend webhook does not require runtimeClassName" >&2
  exit 1
fi
if ! grep -q '/mutate-k7-start-gate' charts/k7/templates/webhook.yaml || ! grep -q '/mutate-k7-start-gate' "$out"; then
  echo "start gate is not applied at sandbox creation" >&2
  exit 1
fi
if ! grep -q 'kind: PodDisruptionBudget' "$out" || ! grep -q 'leader-elect=true' "$out" || ! grep -q 'replicas: 2' "$out"; then
  echo "controller is not two replicas with leader election and a disruption limit" >&2
  exit 1
fi
if [[ "$(grep -c 'name: k7-runtime' "$out")" -ne 2 ]] || ! grep -Fq 'runtimeClassName in [\"k7\", \"k7-fc\"]' "$out"; then
  echo "webhooks are not limited to the k7 runtime classes" >&2
  exit 1
fi

if ! grep -q 'name: fake-driver' "$out"; then
  echo "fake chart is missing the fake driver" >&2
  exit 1
fi
if ! grep -q -- '--staging-dir=/var/lib/k7/staging' "$out" || ! grep -q -- '--data-root=/var/lib/k7/staging' "$out"; then
  echo "chart staging is not /var/lib/k7/staging" >&2
  exit 1
fi
if grep -q -- '/run/k7/staging' "$out"; then
  echo "chart still stages bundles under /run" >&2
  exit 1
fi
if grep -q 'mountPath: /var/lib/k7/staging' "$out"; then
  echo "fake chart mounts the staging volume on the data root" >&2
  exit 1
fi
if ! grep -q 'mountPath: /var/lib/k7$' "$out"; then
  echo "fake chart does not mount the staging parent /var/lib/k7" >&2
  exit 1
fi
if grep -q 'k7d-driver\|/var/lib/k7d\|/run/k7d/k7d.sock' "$out"; then
  echo "fake chart installs the k7d driver" >&2
  exit 1
fi
if ! grep -q 'name: k7d' charts/k7/Chart.yaml || ! grep -q 'version: "0.12.0"' charts/k7/Chart.yaml; then
  echo "k7 chart does not depend on k7d 0.12.0" >&2
  exit 1
fi
if grep -A6 'name: k7d' charts/k7/Chart.yaml | grep -q 'repository:'; then
  echo "k7d dependency invented a repository URL" >&2
  exit 1
fi

# The default install: agent-sandbox, k7d and k7 from one command.
one=$(helm template k7 charts/k7 --namespace k7-system --include-crds)
for want in 'name: k7d-driver' 'name: agent-sandbox-controller' 'name: sandboxes.agents.x-k8s.io' 'name: k7-k7d-node-installer' \
  'katakate.org/k7d-ready: "true"' 'kubernetes.io/arch: amd64' '--cpu-pool=auto' '--k7d-backend=firecracker' 'add: \["SETGID"\]' \
  '/var/lib/k7/staging:65532:65532:0771' 'kind: RuntimeProfile' 'path: /run/containers/storage/overlay-containers'; do
  if ! grep -q -- "$want" <<<"$one"; then
    echo "default chart is missing: ${want}" >&2
    exit 1
  fi
done
if grep -qE '^kind: Namespace$' <(helm template k7 charts/k7 --set agentSandbox.enabled=false); then
  echo "default chart renders its own namespace, which --create-namespace makes" >&2
  exit 1
fi
picked=$(helm template k7 charts/k7 --set 'k7d.nodeSelector.example\.com/kvm=yes' --set 'k7d.tolerations[0].key=kvm' --set 'k7d.tolerations[0].operator=Exists')
if [[ "$(grep -c 'key: kvm' <<<"$picked")" -ne 4 ]] || ! grep -q 'example.com/kvm: "\?yes' <<<"$picked"; then
  echo "node choice does not reach the installer, the node agent and both runtime classes" >&2
  exit 1
fi

k7d=$(helm template k7 charts/k7 --include-crds --set k7d.enabled=false --set agentSandbox.enabled=false --set driver.k7dSocketGroup=770 --set driver.criStateDir=/run/k3s/containerd)
if helm template k7 charts/k7 --set driver.runtimeClass=other >/dev/null 2>"$out.err" || ! grep -q 'driver.k7dBackend' "$out.err"; then
  echo "an unknown runtime class renders without the k7d backend" >&2
  exit 1
fi
if ! grep -q -- '--k7d-backend=firecracker' <<<"$k7d"; then
  echo "k7d chart does not pass the k7d backend" >&2
  exit 1
fi
if ! grep -A2 'supplementalGroups:' <<<"$k7d" | grep -q -- '- 770'; then
  echo "k7d chart does not add the k7d socket group" >&2
  exit 1
fi
if ! grep -A2 'supplementalGroups:' <<<"$k7d" | grep -q -- '- 65532'; then
  echo "k7d chart does not add group 65532 so the driver can chown its socket" >&2
  exit 1
fi
if ! grep -q 'name: k7d-driver' <<<"$k7d"; then
  echo "k7d chart is missing the k7d-driver container" >&2
  exit 1
fi
if ! grep -q 'path: /run/k7d$' <<<"$k7d" || ! grep -q 'mountPath: /run/k7d$' <<<"$k7d"; then
  echo "k7d chart does not mount the control socket" >&2
  exit 1
fi
if ! grep -q 'path: /var/lib/k7d/exports' <<<"$k7d" || ! grep -q 'mountPath: /var/lib/k7d/exports' <<<"$k7d"; then
  echo "k7d chart does not mount the export hold" >&2
  exit 1
fi
if ! grep -q 'path: /run/k3s/containerd' <<<"$k7d" || ! grep -q 'mountPath: /run/k3s/containerd' <<<"$k7d" || ! grep -q -- '--cri-state-dir=/run/k3s/containerd' <<<"$k7d"; then
  echo "k7d chart does not mount the containerd state directory" >&2
  exit 1
fi
if ! awk '
  $1 == "-" && $2 == "name:" && $3 == "k7d-driver" { indrv=1; next }
  indrv && $1 == "initContainers:" { indrv=0 }
  indrv && $1 == "runAsUser:" && $2 == "0" { found=1 }
  END { exit found ? 0 : 1 }
' <<<"$k7d"; then
  echo "k7d driver must run as uid 0 to enter root-owned 0700 CRI sandbox directories" >&2
  exit 1
fi
if awk '
  $1 == "-" && $2 == "name:" && $3 == "k7d-driver" { indrv=1; next }
  indrv && $1 == "initContainers:" { indrv=0 }
  indrv && $1 == "runAsUser:" && $2 == "65532" { found=1 }
  END { exit found ? 0 : 1 }
' <<<"$k7d"; then
  echo "k7d driver runAsUser 65532 leaves added capabilities in CapBnd with CapEff=0" >&2
  exit 1
fi
if ! grep -q 'path: /var/lib/k7/staging' <<<"$k7d" || ! grep -q 'mountPath: /var/lib/k7/staging' <<<"$k7d"; then
  echo "k7d chart does not mount staging on the hold filesystem" >&2
  exit 1
fi
if grep -E '/var/lib/k7d(/|$)' <<<"$k7d" | grep -v '/var/lib/k7d/exports'; then
  echo "k7d chart mounts /var/lib/k7d outside the export hold" >&2
  exit 1
fi
if grep -q 'name: fake-driver' <<<"$k7d"; then
  echo "k7d chart still installs the fake driver" >&2
  exit 1
fi
if ! grep -q 'name: prepare-staging' <<<"$k7d"; then
  echo "k7d chart is missing the prepare-staging init container" >&2
  exit 1
fi

# node-agent, fake-driver, and prepare-staging set runAsNonRoot. An init
# container with runAsUser 0 is rejected by kubelet under that policy.
# The k7d-driver container runs as uid 0 so it owns the CRI sandbox dirs.
refuse_root_init() {
  local rendered=$1 label=$2
  if ! grep -q 'runAsNonRoot: true' <<<"$rendered"; then
    echo "${label} node-agent is missing runAsNonRoot" >&2
    exit 1
  fi
  if awk '
    $1 == "initContainers:" { ininit=1; next }
    ininit && $1 == "volumes:" { ininit=0 }
    ininit && $1 == "runAsUser:" && $2 == "0" { found=1 }
    END { exit found ? 0 : 1 }
  ' <<<"$rendered"; then
    echo "${label} init container sets runAsUser 0 under runAsNonRoot" >&2
    exit 1
  fi
}
refuse_root_init "$(cat "$out")" "fake chart"
refuse_root_init "$k7d" "k7d chart"
if ! awk '
  $1 == "initContainers:" { ininit=1 }
  ininit && $1 == "volumes:" { ininit=0 }
  ininit && $1 == "runAsUser:" && $2 == "65532" { found=1 }
  END { exit found ? 0 : 1 }
' <<<"$k7d"; then
  echo "k7d prepare-staging does not run as the pod user" >&2
  exit 1
fi

for class in k7 k7-fc; do
  rendered=$(helm template k7 charts/k7 "${fake[@]}" --set driver.runtimeClass="$class")
  if ! grep -q -- "--runtime-class=${class}" <<<"$rendered"; then
    echo "chart render for runtime class ${class} is missing --runtime-class" >&2
    exit 1
  fi
done

# A missing required value must fail the render, not be filled in.
if helm template k7 charts/k7 --include-crds --set driver.name=other >/dev/null 2>"$out.err"; then
  echo "driver.name=other was accepted" >&2
  exit 1
fi
if ! grep -Eq "driver.name must be fake or k7d|value must be one of 'fake', 'k7d'" "$out.err"; then
  echo "driver.name=other failed for the wrong reason:" >&2
  cat "$out.err" >&2
  exit 1
fi

batch=$(helm template k7 charts/k7 "${fake[@]}" --set 'metering.sinks[0].name=platform' --set 'metering.sinks[0].type=http' --set 'metering.sinks[0].url=http://platform.example:8080' --set 'metering.sinks[0].headersSecretRef.name=k7-metering-headers' --set 'metering.sinks[0].headersSecretRef.key=platform')
if ! grep -q -- '--usage-sink-batch' <<<"$batch" || ! grep -q -- '--usage-sink-url=http://platform.example:8080/v1/usage/events' <<<"$batch" || ! grep -q 'secretName: k7-metering-headers' <<<"$batch"; then
  echo "http metering sink is not rendered as a batch post to /v1/usage/events" >&2
  exit 1
fi
if helm template k7 charts/k7 "${fake[@]}" --set 'metering.sinks[0].name=platform' --set 'metering.sinks[0].type=http' --set 'metering.sinks[0].url=http://platform.example:8080' --set 'metering.sinks[0].headersSecretRef.name=other' --set 'metering.sinks[0].headersSecretRef.key=platform' >/dev/null 2>"$out.err"; then
  echo "metering sink with the wrong headers secret was accepted" >&2
  exit 1
fi
