#!/usr/bin/env bash
# Host half of the k7d node installer. The container entrypoint copies
# this onto the node and runs it with nsenter into pid 1.
#
# install: k7d doctor, pinned release + guest images, containerd or
# CRI-O, ready label. A running daemon is snapshotted with
# `k7d upgrade-checkpoint` before it is restarted.
# uninstall: restore the CRI config and remove the payload when the
# DaemonSet is going away and no k7 / k7-fc pod remains.
set -euo pipefail

BEGIN_MARK="# BEGIN k7d-node-installer"
END_MARK="# END k7d-node-installer"
STATE=/var/lib/k7d/node-installer-state
MANIFEST=/var/lib/k7d/node-installer-manifest
READY=/var/lib/k7d/node-installer-ready
QUEUED=/run/k7d-node-installer-cri-queued
LOG=/var/log/k7d-node-installer.log
CACHE=/var/cache/k7d
SHIM_TOML=/etc/k7d/shim-k7-fc.toml
CRIO_DROPIN=/etc/crio/crio.conf.d/50-k7.conf
SOCKET_DROPIN=/etc/systemd/system/k7d.service.d/socket-group.conf
SOCKET_GROUP_SH=/usr/local/libexec/k7d-socket-group.sh

log() {
    echo "k7d-node-installer: $*"
    echo "$(date -u +%FT%TZ) $*" >>"$LOG" 2>/dev/null || true
}

die() {
    log "ERROR: $*"
    exit 1
}

# Print the non-comment lines of one runtime's tables. Same rule as
# packaging/install.sh: a comment that mentions BinaryName is not a key.
k7d_runtime_block_keys() {
    local config="$1"
    local runtime="$2"
    awk -v runtime="$runtime" '
        function strip_comment(s,    i, q, c, out, dq) {
            q = 0
            out = ""
            dq = sprintf("%c", 34)
            for (i = 1; i <= length(s); i++) {
                c = substr(s, i, 1)
                if (c == dq) q = !q
                if (c == "#" && q == 0) return out
                out = out c
            }
            return out
        }
        function is_table(s) {
            return s ~ /^[ \t]*\[/
        }
        function ours(s) {
            return s ~ ("runtimes\\." runtime "\\]") || s ~ ("runtimes\\." runtime "\\.")
        }
        BEGIN { inblock = 0 }
        {
            code = strip_comment($0)
            if (is_table(code)) {
                if (ours(code)) {
                    inblock = 1
                    next
                } else if (inblock) {
                    exit
                }
            }
            if (inblock) print code
        }
    ' "$config"
}

k7d_reject_binary_name_in_runtime_blocks() {
    local config="$1"
    local runtime keys
    for runtime in k7 k7-fc; do
        keys="$(k7d_runtime_block_keys "$config" "$runtime")" || {
            echo "ERROR: could not read ${runtime} runtime block in ${config}" >&2
            return 1
        }
        if grep -qE '^[[:space:]]*"?BinaryName"?[[:space:]]*=' <<<"$keys"; then
            echo "ERROR: ${runtime} runtime block must not set BinaryName (breaks shim cgroup path)" >&2
            return 1
        fi
    done
}

# Insert or replace the marked block. Prints "changed" or "unchanged".
# Refuses a pre-existing k7 runtime that is not inside the marker.
k7d_apply_marker() {
    local file="$1"
    local block="$2"
    python3 - "$file" "$block" <<'PY'
import pathlib, sys
path, block = sys.argv[1], sys.argv[2]
begin = "# BEGIN k7d-node-installer\n"
end = "# END k7d-node-installer\n"
if not block.endswith("\n"):
    block += "\n"
payload = begin + block + end
p = pathlib.Path(path)
text = p.read_text() if p.exists() else ""
if begin in text:
    start = text.index(begin)
    try:
        stop = text.index(end, start) + len(end)
    except ValueError:
        sys.exit("k7d-node-installer marker has no END line in " + path)
    new = text[:start] + payload + text[stop:]
else:
    if "runtimes.k7]" in text or "runtimes.k7-fc]" in text:
        sys.exit(path + " already registers k7 or k7-fc outside a k7d-node-installer marker")
    if text and not text.endswith("\n"):
        text += "\n"
    sep = "\n" if text else ""
    new = text + sep + payload
if new != text:
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(new)
    print("changed")
else:
    print("unchanged")
PY
}

# Remove the marked block. Prints "changed" or "unchanged".
k7d_remove_marker() {
    local file="$1"
    python3 - "$file" <<'PY'
import pathlib, sys
path = sys.argv[1]
begin = "# BEGIN k7d-node-installer\n"
end = "# END k7d-node-installer\n"
p = pathlib.Path(path)
if not p.exists():
    print("unchanged")
    sys.exit(0)
text = p.read_text()
if begin not in text:
    print("unchanged")
    sys.exit(0)
start = text.index(begin)
try:
    stop = text.index(end, start) + len(end)
except ValueError:
    sys.exit("k7d-node-installer marker has no END line in " + path)
if start >= 1 and text[start - 1] == "\n":
    start -= 1
p.write_text(text[:start] + text[stop:])
print("changed")
PY
}

k7d_containerd_runtime_block() {
    local plugin="$1"
    cat <<EOF
[plugins."${plugin}".containerd.runtimes.k7]
  runtime_type = "io.containerd.k7.v1"
  pod_annotations = ["k7d.katakate.org/*", "k7.katakate.org/resume"]
  privileged_without_host_devices = true
  snapshotter = "overlayfs"

[plugins."${plugin}".containerd.runtimes.k7-fc]
  runtime_type = "io.containerd.k7.v1"
  pod_annotations = ["k7d.katakate.org/*", "k7.katakate.org/resume"]
  privileged_without_host_devices = true
  snapshotter = "overlayfs"
  [plugins."${plugin}".containerd.runtimes.k7-fc.options]
    ConfigPath = "/etc/k7d/shim-k7-fc.toml"
EOF
}

k7d_fetch() {
    local url="$1" dest="$2" sha="$3"
    local tmp="${dest}.partial"
    if [[ -f "$dest" ]] && echo "${sha}  ${dest}" | sha256sum -c --status; then
        log "cached $(basename "$dest")"
        return 0
    fi
    rm -f "$tmp"
    case "$url" in
        file://*)
            local src="${url#file://}"
            [[ -f "$src" ]] || die "not a file: $src"
            cp -- "$src" "$tmp"
            ;;
        https://*|http://*)
            curl -fL --retry 5 --retry-delay 2 --retry-connrefused -o "$tmp" "$url" \
                || die "download failed: $url"
            ;;
        *)
            die "URL must be http(s) or file: $url"
            ;;
    esac
    echo "${sha}  ${tmp}" | sha256sum -c --status || die "sha256 mismatch for $url"
    mv -f "$tmp" "$dest"
}

k7d_apply_guest_file() {
    local url="$1" sha="$2" dest="$3" label="$4"
    [[ -n "$url" ]] || return 0
    [[ -n "$sha" ]] || die "$label URL is set and sha256 is empty"
    local tmp
    tmp="$(mktemp)"
    k7d_fetch "$url" "$tmp" "$sha"
    install -m 0644 "$tmp" "$dest"
    rm -f "$tmp"
    log "guest image $label replaced from $url"
}

# Effective gid of group k7d. Set by ensure_socket_group.
SOCKET_GID=""

# An existing group k7d keeps its gid. socketGroup.gid is used only
# when the name is absent, and there is no built-in gid to fall back on.
ensure_socket_group() {
    local cur owner gid
    if getent group k7d >/dev/null; then
        cur="$(getent group k7d | cut -d: -f3)"
        [[ "$cur" =~ ^[1-9][0-9]*$ ]] || die "group k7d has gid ${cur}, which is not a usable gid"
        (( cur >= 1 && cur <= 65533 )) || die "group k7d has gid ${cur}, which is outside 1-65533"
        SOCKET_GID="$cur"
        log "group k7d already exists; adopting gid ${cur}"
        return 0
    fi
    gid="${K7D_SOCKET_GID:-}"
    if [[ -z "$gid" ]]; then
        groupadd --system k7d || die "groupadd --system k7d failed"
        SOCKET_GID="$(getent group k7d | cut -d: -f3)"
        log "created group k7d (gid ${SOCKET_GID})"
        return 0
    fi
    [[ "$gid" =~ ^[1-9][0-9]*$ ]] || die "socketGroup.gid must be a positive integer"
    (( gid >= 1 && gid <= 65533 )) || die "socketGroup.gid ${gid} is outside 1-65533"
    owner="$(getent group "$gid" | cut -d: -f1 || true)"
    if [[ -n "$owner" ]]; then
        die "gid ${gid} belongs to group ${owner}; not running groupadd -g ${gid} k7d"
    fi
    groupadd -g "$gid" k7d || die "groupadd -g ${gid} k7d failed"
    SOCKET_GID="$gid"
    log "groupadd -g ${gid} k7d"
}

# Sourced by charts/k7d/scripts/test-installer.sh.
write_shim_toml() {
    install -d -m 0755 "$(dirname "$SHIM_TOML")"
    local want='backend = "firecracker"'
    if [[ -f "$SHIM_TOML" ]]; then
        [[ "$(cat "$SHIM_TOML")" == "$want" ]] || die "$SHIM_TOML exists and is not the firecracker backend line"
        return 0
    fi
    printf '%s\n' "$want" >"$SHIM_TOML"
}

if [[ "${BASH_SOURCE[0]}" != "$0" ]]; then
    return 0
fi

cmd="${1:-install}"
[[ "$(id -u)" -eq 0 ]] || die "must run as root on the host"
command -v python3 >/dev/null || die "python3 is required"
command -v curl >/dev/null || die "curl is required"
command -v sha256sum >/dev/null || die "sha256sum is required"
command -v systemctl >/dev/null || die "systemctl is required"

: "${K7D_RELEASE_URL:?}"
: "${K7D_RELEASE_SHA256:?}"
: "${K7D_RELEASE_VERSION:?}"
: "${K7D_NODE_NAME:?}"
: "${K7D_DS_NAMESPACE:?}"
: "${K7D_DS_NAME:?}"
: "${K7D_READY_LABEL_KEY:?}"
: "${K7D_READY_LABEL_VALUE:?}"
: "${K7D_INSTALLER_ID:?}"
K7D_SOCKET_GID="${K7D_SOCKET_GID:-}"
: "${K7D_SA_TOKEN:?}"
: "${K7D_SA_CA:?}"
: "${KUBERNETES_SERVICE_HOST:?}"
K7D_CRI="${K7D_CRI:-auto}"
PREFIX="${K7D_PREFIX:-/usr/local}"
BIN="${PREFIX}/bin"

api_base() {
    local h="${KUBERNETES_SERVICE_HOST}" p="${KUBERNETES_SERVICE_PORT:-443}"
    if [[ "$h" == *:* && "$h" != \[* ]]; then
        h="[$h]"
    fi
    echo "https://${h}:${p}"
}

api() {
    local method="$1" path="$2"
    local body="${3:-}"
    local extra=()
    [[ -n "$body" ]] && extra+=(-H "Content-Type: application/merge-patch+json" --data "$body")
    curl -sS -o /tmp/k7d-api.body -w '%{http_code}' \
        --cacert "$K7D_SA_CA" \
        -H "Authorization: Bearer $(cat "$K7D_SA_TOKEN")" \
        -X "$method" \
        "${extra[@]}" \
        "$(api_base)${path}"
}

label_node() {
    local code
    code="$(api PATCH "/api/v1/nodes/$(python3 -c 'import urllib.parse,os; print(urllib.parse.quote(os.environ["K7D_NODE_NAME"], safe=""))')" \
        "{\"metadata\":{\"labels\":{\"${K7D_READY_LABEL_KEY}\":\"${K7D_READY_LABEL_VALUE}\"}}}")"
    [[ "$code" == "200" ]] || die "label node HTTP $code ($(head -c 300 /tmp/k7d-api.body))"
    log "labelled node ${K7D_READY_LABEL_KEY}=${K7D_READY_LABEL_VALUE}"
}

unlabel_node() {
    local code
    code="$(api PATCH "/api/v1/nodes/$(python3 -c 'import urllib.parse,os; print(urllib.parse.quote(os.environ["K7D_NODE_NAME"], safe=""))')" \
        "{\"metadata\":{\"labels\":{\"${K7D_READY_LABEL_KEY}\":null}}}")"
    [[ "$code" == "200" ]] || die "remove label HTTP $code"
    log "removed ${K7D_READY_LABEL_KEY}"
}

# Helm keeps the installer's account and role on uninstall, so that this node
# could be restored. The last node deletes the role; the other two follow it,
# because it owns them.
forget_access() {
    local code uid rbac=/apis/rbac.authorization.k8s.io/v1 owner
    code="$(api GET "/api/v1/nodes?limit=1&labelSelector=${K7D_READY_LABEL_KEY}")"
    [[ "$code" == 200 ]] || { log "list nodes HTTP $code"; return 0; }
    python3 -c 'import json,sys; sys.exit(1 if json.load(open("/tmp/k7d-api.body")).get("items") else 0)' || return 0
    code="$(api GET "$rbac/clusterroles/$K7D_CLUSTER_ROLE")"
    [[ "$code" == 200 ]] || return 0
    uid="$(python3 -c 'import json; print(json.load(open("/tmp/k7d-api.body"))["metadata"]["uid"])')"
    owner="{\"metadata\":{\"ownerReferences\":[{\"apiVersion\":\"rbac.authorization.k8s.io/v1\",\"kind\":\"ClusterRole\",\"name\":\"$K7D_CLUSTER_ROLE\",\"uid\":\"$uid\"}]}}"
    api PATCH "/api/v1/namespaces/$K7D_DS_NAMESPACE/serviceaccounts/$K7D_DS_NAME" "$owner" >/dev/null
    api PATCH "$rbac/clusterrolebindings/$K7D_CLUSTER_ROLE" "$owner" >/dev/null
    code="$(api DELETE "$rbac/clusterroles/$K7D_CLUSTER_ROLE")"
    log "last node: removed the installer's access (HTTP $code)"
}

# 0 deleting or gone, 1 still present, 2 unknown.
ds_going_away() {
    local code
    code="$(api GET "/apis/apps/v1/namespaces/${K7D_DS_NAMESPACE}/daemonsets/${K7D_DS_NAME}")" || return 2
    if [[ "$code" == "404" ]]; then
        return 0
    fi
    if [[ "$code" != "200" ]]; then
        log "daemonset GET HTTP $code"
        return 2
    fi
    if python3 -c 'import json,sys; sys.exit(0 if json.load(open("/tmp/k7d-api.body")).get("metadata",{}).get("deletionTimestamp") else 1)'; then
        return 0
    fi
    return 1
}

# Pods on this node whose runtimeClass is k7 or k7-fc and that are not finished.
live_k7_pods() {
    local code node
    node="$(python3 -c 'import urllib.parse,os; print(urllib.parse.quote(os.environ["K7D_NODE_NAME"], safe=""))')"
    code="$(api GET "/api/v1/pods?fieldSelector=spec.nodeName=${node}")" || die "list pods failed"
    [[ "$code" == "200" ]] || die "list pods HTTP $code"
    python3 - <<'PY'
import json, sys
data = json.load(open("/tmp/k7d-api.body"))
bad = []
for p in data.get("items") or []:
    spec = p.get("spec") or {}
    rc = spec.get("runtimeClassName")
    phase = (p.get("status") or {}).get("phase")
    if rc in ("k7", "k7-fc") and phase not in ("Succeeded", "Failed"):
        meta = p.get("metadata") or {}
        bad.append(f"{meta.get('namespace')}/{meta.get('name')} runtimeClass={rc} phase={phase}")
if bad:
    print("\n".join(bad))
    sys.exit(1)
PY
}

k3s_template() {
    local dir="/var/lib/rancher/$1/agent/etc/containerd"
    local v3="$dir/config-v3.toml.tmpl" legacy="$dir/config.toml.tmpl"
    if [[ -f "$v3" ]]; then
        echo "$v3"
        return 0
    fi
    if [[ -f "$legacy" ]]; then
        echo "$legacy"
        return 0
    fi
    # A fresh install has no template. This one renders the default config,
    # in the version the running containerd reads.
    [[ -f "$dir/config.toml" ]] || die "no containerd config in $dir"
    local new="$legacy"
    grep -qE '^version *= *3' "$dir/config.toml" && new="$v3"
    printf '{{ template "base" . }}\n' >"$new"
    echo "$new"
}

k3s_unit() {
    local u
    for u in k3s k3s-agent rke2-server rke2-agent; do
        if [[ "$u" == "$1"* ]] && systemctl is-active --quiet "$u"; then
            echo "$u"
            return 0
        fi
    done
    die "no $1 service is active"
}

plugin_key_for() {
    local file="$1"
    if [[ "$file" == *config-v3* ]]; then
        echo 'io.containerd.cri.v1.runtime'
        return 0
    fi
    if [[ -f "$file" ]] && grep -q 'io.containerd.cri.v1.runtime' "$file"; then
        echo 'io.containerd.cri.v1.runtime'
    elif [[ -f "$file" ]] && grep -q 'io.containerd.grpc.v1.cri' "$file"; then
        echo 'io.containerd.grpc.v1.cri'
    elif containerd --version 2>/dev/null | grep -q ' 2\.'; then
        echo 'io.containerd.cri.v1.runtime'
    else
        echo 'io.containerd.grpc.v1.cri'
    fi
}

detect_cri() {
    case "$K7D_CRI" in
        k3s|rke2|crio|containerd) echo "$K7D_CRI"; return 0 ;;
        auto) ;;
        *) die "K7D_CRI must be auto, k3s, rke2, crio, or containerd" ;;
    esac
    if systemctl is-active --quiet k3s || systemctl is-active --quiet k3s-agent; then
        echo k3s
        return 0
    fi
    if systemctl is-active --quiet rke2-server || systemctl is-active --quiet rke2-agent; then
        echo rke2
        return 0
    fi
    if systemctl is-active --quiet crio; then
        echo crio
        return 0
    fi
    if systemctl is-active --quiet containerd; then
        echo containerd
        return 0
    fi
    die "no CRI: k3s, crio, and containerd are all inactive"
}

crio_dropin_body() {
    cat <<EOF
# k7d-node-installer
[crio.runtime.runtimes.k7]
runtime_path = "${BIN}/containerd-shim-k7-v2"
runtime_type = "vm"
runtime_root = "/run/k7"
privileged_without_host_devices = true

[crio.runtime.runtimes.k7-fc]
runtime_path = "${BIN}/containerd-shim-k7-v2"
runtime_type = "vm"
runtime_root = "/run/k7-fc"
runtime_config_path = "${SHIM_TOML}"
privileged_without_host_devices = true
EOF
}

ensure_cri() {
    local kind file unit key result
    kind="$(detect_cri)"
    write_shim_toml
    [[ -x "${BIN}/containerd-shim-k7-v1" ]] || die "shim was not installed at ${BIN}/containerd-shim-k7-v1"
    if [[ ! -x "${BIN}/containerd-shim-k7-v2" ]]; then
        install -m 0755 "${BIN}/containerd-shim-k7-v1" "${BIN}/containerd-shim-k7-v2"
    fi
    case "$kind" in
        k3s|rke2)
            file="$(k3s_template "$kind")"
            unit="$(k3s_unit "$kind")"
            key="$(plugin_key_for "$file")"
            result="$(k7d_apply_marker "$file" "$(k7d_containerd_runtime_block "$key")")"
            k7d_reject_binary_name_in_runtime_blocks "$file"
            ;;
        crio)
            file="$CRIO_DROPIN"
            unit=crio
            command -v crio >/dev/null || die "crio is not installed"
            install -d -m 0755 /etc/crio/crio.conf.d
            local body
            body="$(crio_dropin_body)"
            if [[ -f "$file" && "$(cat "$file")" == "$body" ]]; then
                result=unchanged
            elif [[ -f "$file" && "$(head -n 1 "$file")" != "# k7d-node-installer" ]]; then
                die "$file exists and was not written by k7d-node-installer"
            else
                printf '%s' "$body" >"$file"
                result=changed
            fi
            ;;
        containerd)
            unit=containerd
            command -v containerd >/dev/null || die "containerd is not installed"
            file=/etc/containerd/config.toml
            local generated=0
            if [[ ! -f "$file" ]]; then
                install -d -m 0755 /etc/containerd
                containerd config default >"$file"
                generated=1
            fi
            key="$(plugin_key_for "$file")"
            result="$(k7d_apply_marker "$file" "$(k7d_containerd_runtime_block "$key")")"
            k7d_reject_binary_name_in_runtime_blocks "$file"
            if [[ "$generated" -eq 1 ]]; then
                result=changed
            fi
            ;;
        *) die "unknown CRI $kind" ;;
    esac
    CRI_KIND="$kind"
    CRI_FILE="$file"
    CRI_UNIT="$unit"
    CRI_RESULT="$result"
    if [[ "${generated:-0}" -eq 1 ]]; then
        CRI_GENERATED=1
    else
        CRI_GENERATED=0
    fi
    log "CRI $kind config $file ($result)"
}

snapshot_paths() {
    local out="$1"
    : >"$out"
    local p
    shopt -s nullglob
    for p in \
        "${BIN}/k7d" \
        "${BIN}/containerd-shim-k7-v1" \
        "${BIN}/containerd-shim-k7-v2" \
        "${BIN}/k7d-snapshot-mover" \
        /usr/local/bin/firecracker \
        /usr/local/bin/jailer \
        /usr/local/bin/firecracker-* \
        /usr/local/bin/jailer-* \
        /usr/local/libexec/k7d-mount-disks \
        /opt/k7d/runc.amd64 \
        /etc/systemd/system/k7d.service \
        /etc/udev/rules.d/60-k7d.rules \
        /etc/modules-load.d/k7d.conf \
        /etc/needrestart/conf.d/k7d.conf \
        "$SHIM_TOML" \
        "$CRIO_DROPIN"
    do
        [[ -e "$p" ]] && echo "$p" >>"$out"
    done
    shopt -u nullglob
    if [[ -d /usr/local/lib/k7d/firecracker ]]; then
        find /usr/local/lib/k7d/firecracker -mindepth 1 -maxdepth 1 -type d -print >>"$out"
    fi
    sort -u -o "$out" "$out"
}

save_link() {
    local link="$1" save="$2"
    if [[ -e "$link" || -L "$link" ]]; then
        readlink -f "$link" >"$save"
    else
        echo absent >"$save"
    fi
}

write_state() {
    local fc_dest=""
    if [[ -L /usr/local/bin/firecracker ]]; then
        fc_dest="$(dirname "$(readlink -f /usr/local/bin/firecracker)")"
    fi
    local cri="${CRI_KIND:-${st_cri:-}}"
    local file="${CRI_FILE:-${st_cri_config:-}}"
    local unit="${CRI_UNIT:-${st_cri_unit:-}}"
    local generated="${CRI_GENERATED:-${st_cri_generated:-0}}"
    [[ "${st_cri_generated:-0}" -eq 0 ]] || generated=1
    local pending="${CRI_PENDING:-0}"
    [[ -n "${SOCKET_GID:-}" ]] || die "socket gid was not chosen"
    install -d -m 0755 /var/lib/k7d
    cat >"$STATE" <<EOF
st_release_sha256=${K7D_RELEASE_SHA256}
st_release_version=${K7D_RELEASE_VERSION}
st_installer_id=${K7D_INSTALLER_ID}
st_cri=${cri}
st_cri_config=${file}
st_cri_unit=${unit}
st_cri_generated=${generated}
st_cri_pending=${pending}
st_socket_gid=${SOCKET_GID}
st_fc_dest=${fc_dest}
EOF
    chmod 0644 "$STATE"
}

load_state() {
    st_release_sha256=""
    st_release_version=""
    st_installer_id=""
    st_cri=""
    st_cri_config=""
    st_cri_unit=""
    st_cri_generated=0
    st_cri_pending=0
    st_socket_gid=""
    st_fc_dest=""
    [[ -f "$STATE" ]] || return 1
    # shellcheck source=/dev/null
    source "$STATE"
}

# True when the CRI process has observed the config we wrote.
# k3s renders the template into config.toml at start, so the rendered
# file gains runtimes.k7 only after that restart.
cri_loaded() {
    case "${st_cri}" in
        k3s|rke2)
            local cand
            for cand in "/var/lib/rancher/${st_cri}/agent/etc/containerd/config.toml" \
                "/var/lib/rancher/${st_cri}/agent/etc/containerd/config-v3.toml"; do
                if [[ -f "$cand" ]] && grep -q 'runtimes\.k7]' "$cand"; then
                    return 0
                fi
            done
            return 1
            ;;
        crio|containerd)
            local start_raw start mtime
            [[ -n "${st_cri_unit}" && -f "${st_cri_config}" ]] || return 1
            start_raw="$(systemctl show -p ExecMainStartTimestamp --value "$st_cri_unit" 2>/dev/null || true)"
            [[ -n "$start_raw" && "$start_raw" != "n/a" ]] || return 1
            start="$(date -d "$start_raw" +%s)"
            mtime="$(stat -c %Y "$st_cri_config")"
            [[ "$start" -gt "$mtime" ]]
            ;;
        *)
            return 1
            ;;
    esac
}

queue_cri_restart() {
    local unit="$1"
    touch "$QUEUED"
    log "queuing restart of $unit so it loads the k7 shim"
    systemd-run --on-active=1s --unit="k7d-node-installer-cri-$$" --collect \
        systemctl restart "$unit" \
        || die "could not queue restart of $unit"
}

install_socket_dropin() {
    install -d -m 0755 /etc/systemd/system/k7d.service.d /usr/local/libexec
    cat >"$SOCKET_GROUP_SH" <<'EOF'
#!/bin/sh
i=0
while [ ! -S /run/k7d/k7d.sock ] && [ "$i" -lt 200 ]; do
    i=$((i + 1))
    sleep 0.1
done
if [ ! -S /run/k7d/k7d.sock ]; then
    echo "k7d-socket-group: /run/k7d/k7d.sock did not appear" >&2
    exit 1
fi
chgrp k7d /run/k7d /run/k7d/k7d.sock
chmod g+rx /run/k7d
chmod 0660 /run/k7d/k7d.sock
EOF
    chmod 0755 "$SOCKET_GROUP_SH"
    cat >"$SOCKET_DROPIN" <<EOF
[Service]
ExecStartPost=+$SOCKET_GROUP_SH
EOF
    if [[ -e /etc/systemd/system/k7d.service ]]; then
        systemctl daemon-reload
    fi
}

apply_socket_group() {
    [[ -x "$SOCKET_GROUP_SH" ]] || die "socket group script missing"
    "$SOCKET_GROUP_SH" || die "could not set /run/k7d/k7d.sock to mode 0660 group k7d"
    local mode group
    mode="$(stat -c '%a' /run/k7d/k7d.sock)"
    group="$(stat -c '%G' /run/k7d/k7d.sock)"
    [[ "$mode" == "660" ]] || die "socket mode ${mode}, want 660"
    [[ "$group" == "k7d" ]] || die "socket group ${group}, want k7d"
    log "socket /run/k7d/k7d.sock mode 0660 group k7d (gid ${SOCKET_GID})"
}

already_installed() {
    load_state || return 1
    [[ "$st_release_sha256" == "$K7D_RELEASE_SHA256" ]] || return 1
    [[ "$st_installer_id" == "$K7D_INSTALLER_ID" ]] || return 1
    [[ -n "${SOCKET_GID:-}" && "$st_socket_gid" == "$SOCKET_GID" ]] || return 1
    [[ -S /run/k7d/k7d.sock ]] || return 1
    systemctl is-active --quiet k7d || return 1
    [[ -n "$st_cri_config" && -f "$st_cri_config" ]] || return 1
    grep -q 'k7d-node-installer' "$st_cri_config" || return 1
    [[ -s "${PREFIX}/share/k7d/vmlinux" ]] || return 1
    [[ -s "${PREFIX}/share/k7d/initramfs.cpio.gz" ]] || return 1
}

finish_ready() {
    label_node
    install -d -m 0755 /var/lib/k7d
    : >"$READY"
    log "node ready (${K7D_RELEASE_VERSION})"
}

host_dirs() {
    local d path uid gid mode
    for d in ${K7D_HOST_DIRS:-}; do
        IFS=: read -r path uid gid mode <<<"$d"
        install -d -o "$uid" -g "$gid" -m "$mode" "$path"
    done
}

# The packages k7d and this script use, when the node lacks them.
host_packages() {
    local c pkgs=()
    for c in python3:python3 curl:curl mkfs.xfs:xfsprogs mkfs.erofs:erofs-utils; do
        command -v "${c%%:*}" >/dev/null || pkgs+=("${c#*:}")
    done
    [[ ${#pkgs[@]} -gt 0 ]] || return 0
    log "installing packages: ${pkgs[*]}"
    if command -v apt-get >/dev/null; then
        apt-get -o DPkg::Lock::Timeout=300 update -qq || true
        DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=300 install -y -qq "${pkgs[@]}" >/dev/null
    elif command -v dnf >/dev/null; then
        dnf install -y -q "${pkgs[@]}"
    else
        zypper --non-interactive --quiet install "${pkgs[@]}"
    fi || die "could not install ${pkgs[*]}; install them on this node by hand"
}

# Finish an install that waits for the container runtime to restart. The
# restart is queued again if it has not happened after two minutes.
cmd_settle() {
    load_state || return 0
    [[ "${st_cri_pending:-0}" == 1 ]] || return 0
    if cri_loaded; then
        log "CRI ${st_cri_unit} has loaded the k7 shim"
        SOCKET_GID="$st_socket_gid"
        # Labelled first: right after a restart the API server can refuse
        # the label, and only a pending install is tried again.
        finish_ready
        CRI_PENDING=0
        write_state
    elif [[ -z "$(find "$QUEUED" -mmin -2 2>/dev/null)" ]]; then
        log "CRI restart still pending"
        queue_cri_restart "$st_cri_unit"
    fi
}

cmd_install() {
    host_packages
    host_dirs
    ensure_socket_group
    install_socket_dropin
    if already_installed; then
        apply_socket_group
        "${BIN}/k7d" doctor
        if [[ "${st_cri_pending:-0}" == 1 ]]; then
            cmd_settle
            return 0
        fi
        log "release ${K7D_RELEASE_VERSION} already installed"
        finish_ready
        return 0
    fi

    # Until the new release is installed, or the update goes on to the next node.
    rm -f "$READY"
    install -d -m 0755 "$CACHE" /var/lib/k7d
    local tarball="$CACHE/k7d-${K7D_RELEASE_VERSION}-x86_64-linux.tar.gz"
    log "fetching pinned release ${K7D_RELEASE_VERSION}"
    k7d_fetch "$K7D_RELEASE_URL" "$tarball" "$K7D_RELEASE_SHA256"

    local stage root inst
    stage="$(mktemp -d /var/tmp/k7d-node-installer.XXXXXX)"
    tar -xzf "$tarball" -C "$stage"
    inst="$(find "$stage" -name install.sh -type f -print -quit)"
    [[ -n "$inst" ]] || die "release tarball has no install.sh"
    root="$(dirname "$inst")"
    [[ -x "$root/k7d" ]] || die "release tarball has no k7d"
    [[ -s "$root/vmlinux" && -s "$root/initramfs.cpio.gz" ]] \
        || die "release tarball is missing guest images (vmlinux, initramfs.cpio.gz)"

    k7d_apply_guest_file "${K7D_GUEST_KERNEL_URL:-}" "${K7D_GUEST_KERNEL_SHA256:-}" \
        "$root/vmlinux" kernel
    k7d_apply_guest_file "${K7D_GUEST_INITRD_URL:-}" "${K7D_GUEST_INITRD_SHA256:-}" \
        "$root/initramfs.cpio.gz" initrd
    log "guest images: vmlinux and initramfs.cpio.gz"

    log "k7d doctor"
    "$root/k7d" doctor

    local before after
    before="$(mktemp)"
    after="$(mktemp)"
    snapshot_paths "$before"
    # An upgrade keeps what the first install noted about the node.
    if [[ ! -f "$MANIFEST" ]]; then
        save_link /usr/local/bin/firecracker /var/lib/k7d/node-installer-before-firecracker
        save_link /usr/local/bin/jailer /var/lib/k7d/node-installer-before-jailer
    fi

    if [[ -S /run/k7d/k7d.sock ]]; then
        if ! "$root/k7d" --help 2>&1 | grep -q upgrade-checkpoint; then
            die "k7d is running and this release has no upgrade-checkpoint; refusing to restart it"
        fi
        if grep -q upgrade-checkpoint "$root/install.sh"; then
            log "upgrade path: install.sh runs k7d upgrade-checkpoint before restart"
        else
            log "upgrade path: k7d upgrade-checkpoint before install.sh restarts the daemon"
            "$root/k7d" upgrade-checkpoint
        fi
    fi

    log "installing release ${K7D_RELEASE_VERSION} and guest images"
    (cd "$root" && bash ./install.sh --prefix "$PREFIX")
    rm -rf "$stage"
    apply_socket_group

    [[ -s "${PREFIX}/share/k7d/vmlinux" ]] || die "guest kernel was not installed"
    [[ -s "${PREFIX}/share/k7d/initramfs.cpio.gz" ]] || die "guest initramfs was not installed"
    log "k7d doctor (installed binary)"
    "${BIN}/k7d" doctor

    ensure_cri
    snapshot_paths "$after"
    comm -13 "$before" "$after" >>"$MANIFEST"
    rm -f "$before" "$after"
    # Payload paths install.sh overwrites rather than creates.
    {
        echo "${BIN}/k7d"
        echo "${BIN}/containerd-shim-k7-v1"
        echo "${BIN}/containerd-shim-k7-v2"
        echo "${BIN}/k7d-snapshot-mover"
        echo /usr/local/libexec/k7d-mount-disks
        echo /opt/k7d/runc.amd64
        echo /etc/systemd/system/k7d.service
        echo "$SOCKET_DROPIN"
        echo "$SOCKET_GROUP_SH"
        echo /etc/udev/rules.d/60-k7d.rules
        echo /etc/modules-load.d/k7d.conf
        [[ ! -e /etc/needrestart/conf.d/k7d.conf ]] || echo /etc/needrestart/conf.d/k7d.conf
        echo "$SHIM_TOML"
        find "${PREFIX}/share/k7d" -print
    } >>"$MANIFEST"
    sort -u -o "$MANIFEST" "$MANIFEST"

    if [[ "$CRI_RESULT" == changed || "$CRI_GENERATED" -eq 1 ]]; then
        # The ready file and the ready label are written on the next
        # start, once the rendered CRI config contains the shim. Queue
        # the restart in systemd so it still runs when this process dies
        # with kubelet.
        CRI_PENDING=1
        write_state
        queue_cri_restart "$CRI_UNIT"
        log "restart of $CRI_UNIT queued; ready file waits until the shim is loaded"
        return 0
    fi
    CRI_PENDING=0
    write_state
    log "CRI config unchanged; not restarting $CRI_UNIT"
    finish_ready
}

restore_link() {
    local link="$1" save="$2"
    [[ -f "$save" ]] || return 0
    local prev
    prev="$(cat "$save")"
    if [[ "$prev" == absent ]]; then
        rm -f "$link"
    elif [[ -e "$prev" ]]; then
        ln -sfn "$prev" "$link"
    else
        rm -f "$link"
    fi
    rm -f "$save"
}

keep_path() {
    case "$1" in
        *disks.img|*l1.qcow2|/var/lib/k7d/disks|/var/lib/k7d/disks/*) return 0 ;;
        *) return 1 ;;
    esac
}

cmd_uninstall() {
    local going=0
    if ds_going_away; then
        going=1
    else
        local rc=$?
        if [[ "$rc" -eq 1 ]]; then
            log "daemonset still present; leaving the node installed"
            exit 0
        fi
        log "could not tell whether the daemonset is being deleted; leaving the node installed"
        exit 0
    fi
    [[ "$going" -eq 1 ]] || exit 0

    local pods
    if ! pods="$(live_k7_pods)"; then
        log "refusing to restore the node; k7 pods still running:"
        log "$pods"
        exit 1
    fi

    if ! load_state; then
        log "no installer state on this node; not removing host files"
        exit 0
    fi

    rm -f "$READY"
    if systemctl is-active --quiet k7d || systemctl is-enabled --quiet k7d 2>/dev/null; then
        systemctl disable --now k7d || die "systemctl disable --now k7d failed"
    fi
    systemctl reset-failed k7d 2>/dev/null || true
    local changed=unchanged
    if [[ -n "${st_cri_config:-}" && -f "$st_cri_config" ]]; then
        if [[ "${st_cri_generated:-0}" -eq 1 ]]; then
            rm -f "$st_cri_config"
            changed=changed
            log "removed generated $st_cri_config"
        elif [[ "$st_cri_config" == "$CRIO_DROPIN" ]]; then
            if [[ -f "$CRIO_DROPIN" && "$(head -n 1 "$CRIO_DROPIN")" == "# k7d-node-installer" ]]; then
                rm -f "$CRIO_DROPIN"
                changed=changed
            fi
        else
            changed="$(k7d_remove_marker "$st_cri_config")"
        fi
    fi

    restore_link /usr/local/bin/firecracker /var/lib/k7d/node-installer-before-firecracker
    restore_link /usr/local/bin/jailer /var/lib/k7d/node-installer-before-jailer

    if [[ -f "$MANIFEST" ]]; then
        local path
        while IFS= read -r path; do
            [[ -z "$path" ]] && continue
            if keep_path "$path"; then
                log "keeping $path"
                continue
            fi
            if [[ -L "$path" || -f "$path" ]]; then
                rm -f -- "$path"
            elif [[ -d "$path" && "$path" == /usr/local/lib/k7d/firecracker/* ]]; then
                rm -rf -- "$path"
            fi
        done <"$MANIFEST"
    fi
    rm -rf "${PREFIX}/share/k7d"
    rm -f \
        "${BIN}/k7d" \
        "${BIN}/containerd-shim-k7-v1" \
        "${BIN}/containerd-shim-k7-v2" \
        "${BIN}/k7d-snapshot-mover" \
        /usr/local/libexec/k7d-mount-disks \
        /usr/local/libexec/k7d-node-installer.sh \
        /opt/k7d/runc.amd64 \
        /etc/systemd/system/k7d.service \
        "$SOCKET_DROPIN" \
        "$SOCKET_GROUP_SH" \
        /etc/udev/rules.d/60-k7d.rules \
        /etc/modules-load.d/k7d.conf \
        /etc/needrestart/conf.d/k7d.conf \
        "$SHIM_TOML" \
        "$MANIFEST" \
        "$STATE" \
        "$READY"
    rmdir /etc/systemd/system/k7d.service.d 2>/dev/null || true
    rmdir /etc/k7d 2>/dev/null || true
    rmdir /opt/k7d 2>/dev/null || true
    systemctl daemon-reload || true

    unlabel_node
    forget_access
    if [[ "$changed" == changed && -n "${st_cri_unit:-}" ]]; then
        log "queuing restart of ${st_cri_unit} to drop the k7 shim"
        systemd-run --on-active=1s --unit="k7d-node-installer-cri-rm-$$" --collect \
            systemctl restart "$st_cri_unit" \
            || systemctl restart "$st_cri_unit" \
            || log "restart ${st_cri_unit} failed"
    fi
    log "node restored"
}

case "$cmd" in
    install) cmd_install ;;
    settle) cmd_settle ;;
    uninstall) cmd_uninstall ;;
    *) die "unknown command: $cmd" ;;
esac
