#!/usr/bin/env bash
# Tell before an install which nodes k7 will run on, and what to change.
#
#   docker run --rm --network host -v ~/.kube/config:/kubeconfig:ro \
#     ghcr.io/katakate/k7-check:0.1.0 [helm options: --set, -f, --version ...]
#   k7-check.sh [--chart CHART] [helm options: --set, -f, --version ...]
#
# Give it the options you will give to "helm install". It renders the chart
# with them, starts one short-lived pod on each node they select, reads the
# host, and deletes the pods. It changes nothing else. Exit code 0 means that
# at least one node can run k7 and no selected node has a problem.
set -euo pipefail

chart=${K7_CHART:-oci://ghcr.io/katakate/charts/k7}
image=${K7_CHECK_IMAGE:-docker.io/library/busybox:1.37}
opts=()
while [[ $# -gt 0 ]]; do
  case $1 in
    -h | --help) sed -n '2,12s/^# \{0,1\}//p' "$0"; exit 0 ;;
    --chart) chart=$2; shift 2 ;;
    *) opts+=("$1"); shift ;;
  esac
done
for c in kubectl helm jq; do
  command -v "$c" >/dev/null || { echo "k7-check needs $c" >&2; exit 2; }
done
kubectl version -o json >/dev/null 2>&1 || { echo "kubectl cannot reach the cluster. Check your kubeconfig." >&2; exit 2; }

ns=k7-check-$RANDOM
tmp=$(mktemp -d)
trap 'kubectl delete ns "$ns" --wait=false >/dev/null 2>&1 || true; rm -rf "$tmp"' EXIT

# The installer DaemonSet of the rendered chart says where k7d will go.
helm template k7 "$chart" --namespace k7-system "${opts[@]}" --show-only charts/k7d/templates/daemonset.yaml >"$tmp/ds.yaml" ||
  { echo "The chart does not render with these options, or k7d.enabled is false." >&2; exit 2; }
kubectl create --dry-run=client -o json -f "$tmp/ds.yaml" >"$tmp/ds.json"
packages=$(jq -r '.. | objects | select(.name? == "K7D_INSTALL_PACKAGES") | .value' "$tmp/ds.json")
kubectl create ns "$ns" >/dev/null
kubectl label ns "$ns" pod-security.kubernetes.io/enforce=privileged >/dev/null
if kubectl api-versions | grep -qx security.openshift.io/v1; then
  kubectl -n "$ns" create rolebinding scc --clusterrole=system:openshift:scc:privileged --serviceaccount="$ns:default" >/dev/null
fi

# The same placement, with a pod that only reads the host.
# shellcheck disable=SC2016
probe='h=/host; e() { [ -e "$h$1" ] && echo "$2=yes" || echo "$2=no"; }
e /dev/kvm kvm; e /run/systemd/system systemd
c="apt-get dnf zypper"; [ -e "$h/run/ostree-booted" ] && c=""
for c in python3 curl mkfs.xfs mkfs.erofs $c; do r=no; for d in usr/bin bin usr/sbin sbin usr/local/bin; do [ -e "$h/$d/$c" ] || [ -L "$h/$d/$c" ] && r=yes; done; echo "$c=$r"; done
grep -qE "^flags.* (vmx|svm)( |$)" /proc/cpuinfo && echo cpuvirt=yes || echo cpuvirt=no
echo "clock=$(cat /sys/devices/system/clocksource/clocksource0/current_clocksource)"
echo "free=$(df -Pk $h/var/lib | tail -n1 | tr -s " " | cut -d" " -f4)"
if [ -w "$h/usr" ] || [ -L "$h/usr/local" ] || ! grep -qE " $h/usr ro[, ]" /proc/mounts; then echo usr=ok; else echo usr=ro; fi
r=none; for f in run/k3s/containerd:k3s run/crio/crio.sock:crio run/containerd/containerd.sock:containerd; do [ -e "$h/${f%%:*}" ] && [ $r = none ] && r=${f##*:}; done; echo "cri=$r"; echo done=yes; sleep 3600'
jq --arg ns "$ns" --arg image "$image" --arg probe "$probe" '
  .metadata = {name: "k7-check", namespace: $ns}
  | .spec.selector.matchLabels = {app: "k7-check"}
  | .spec.template.metadata = {labels: {app: "k7-check"}}
  | .spec.template.spec |= ({nodeSelector, affinity, tolerations} | with_entries(select(.value != null)))
  | .spec.template.spec += {
      automountServiceAccountToken: false, terminationGracePeriodSeconds: 0,
      securityContext: {seLinuxOptions: {type: "spc_t"}},
      containers: [{name: "check", image: $image, command: ["sh", "-c", $probe],
        volumeMounts: [{name: "host", mountPath: "/host", readOnly: true}]}],
      volumes: [{name: "host", hostPath: {path: "/"}}]}' "$tmp/ds.json" | kubectl create -f - >/dev/null

kubectl get nodes -o json >"$tmp/nodes.json"
want=0
for _ in $(seq 60); do
  read -r seen want ready < <(kubectl -n "$ns" get ds k7-check -o json |
    jq -r '"\(.status.observedGeneration // 0) \(.status.desiredNumberScheduled // 0) \(.status.numberReady // 0)"')
  [[ "$seen" -ge 1 && "$ready" -ge "$want" ]] && break
  sleep 2
done
sleep 1
kubectl -n "$ns" get pods -o json >"$tmp/pods.json"

good=0 bad=0
printf '%-32s %-9s %s\n' NODE RESULT DETAILS
while read -r node; do
  pod=$(jq -r --arg n "$node" '.items[] | select(.spec.nodeName == $n) | .metadata.name' "$tmp/pods.json" | head -n 1)
  arch=$(jq -r --arg n "$node" '.items[] | select(.metadata.name == $n) | .status.nodeInfo.architecture' "$tmp/nodes.json")
  taints=$(jq -r --arg n "$node" '[.items[] | select(.metadata.name == $n) | .spec.taints[]? | select(.effect != "PreferNoSchedule") | "\(.key)\(if .value then "=" + .value else "" end):\(.effect)"] | join(", ")' "$tmp/nodes.json")
  if [[ -z "$pod" ]]; then
    why="your nodeSelector or affinity leaves it out"
    [[ -z "$taints" ]] || why="tainted ($taints), or left out by nodeSelector or affinity"
    [[ "$arch" == amd64 ]] || why="the CPU is $arch; k7d needs amd64"
    printf '%-32s %-9s %s\n' "$node" "not used" "$why"
    continue
  fi
  got=$(kubectl -n "$ns" logs "$pod" 2>/dev/null || true)
  v() { sed -n "s/^$1=//p" <<<"$got"; }
  why=()
  if [[ "$(v "done")" != yes ]]; then
    why+=("the check pod did not start; run: kubectl describe node $node")
  else
    if [[ "$(v kvm)" != yes ]]; then
      if [[ "$(v cpuvirt)" == yes ]]; then
        why+=("/dev/kvm is missing: load the module with 'modprobe kvm_intel' or 'modprobe kvm_amd'")
      else
        why+=("/dev/kvm is missing: turn on virtualization in the BIOS, or nested virtualization if it is a VM")
      fi
    fi
    [[ "$(v systemd)" == yes ]] || why+=("systemd is not running")
    note=""
    for c in python3:python3 curl:curl mkfs.xfs:xfsprogs mkfs.erofs:erofs-utils; do
      [[ "$(v "${c%%:*}")" == yes ]] && continue
      if [[ "$packages" == true && "$(v apt-get)$(v dnf)$(v zypper)" == *yes* ]]; then
        note="${note:-, the installer will add:} ${c#*:}"
      else
        why+=("${c#*:} is not installed")
      fi
    done
    case $(v clock) in
      tsc | hyperv_clocksource_tsc_page) ;;
      *) note+=". Its clock source is $(v clock), not tsc: sandboxes run, but fork and resume fail. If it is a VM, let it use the invariant TSC of the CPU" ;;
    esac
    [[ "$(v usr)" == ok ]] || why+=("/usr is read-only")
    [[ "$(v cri)" != none ]] || why+=("no k3s, RKE2, containerd or CRI-O was found")
    [[ "$(v free)" -ge 20971520 ]] || why+=("less than 20 GiB free under /var/lib")
  fi
  if [[ ${#why[@]} -eq 0 ]]; then
    good=$((good + 1))
    printf '%-32s %-9s %s\n' "$node" "ready" "runtime $(v cri), $(($(v free) / 1048576)) GiB free$note"
  else
    bad=$((bad + 1)) skip+=("$node")
    printf '%-32s %-9s %s\n' "$node" "problem" "$(printf '%s; ' "${why[@]}" | sed 's/; $//')"
  fi
done < <(jq -r '.items[].metadata.name' "$tmp/nodes.json")

echo
if [[ $good -eq 0 ]]; then
  echo "k7 cannot run anywhere with these options."
  if [[ $want -eq 0 ]]; then
    cat <<'X'
No node is selected. Change k7d.nodeSelector or k7d.affinity, or tolerate the
taint shown above, for example:
  --set k7d.tolerations[0].key=KEY --set k7d.tolerations[0].operator=Exists
X
  fi
  exit 1
fi
echo "k7 will run on $good node(s)."
if [[ $bad -gt 0 ]]; then
  echo "The other $bad selected node(s) need a fix, or can be left out:"
  jq -rn '"  --set-json '"'"'k7d.affinity={\"nodeAffinity\":{\"requiredDuringSchedulingIgnoredDuringExecution\":{\"nodeSelectorTerms\":[{\"matchExpressions\":[{\"key\":\"kubernetes.io/hostname\",\"operator\":\"NotIn\",\"values\":\($ARGS.positional | tojson)}]}]}}}'"'"'"' --args "${skip[@]}"
  exit 1
fi
echo "Install with:"
echo "  helm install k7 ${K7_CHART_NAME:-$chart} --namespace k7-system --create-namespace${opts[*]:+ ${opts[*]}}"
