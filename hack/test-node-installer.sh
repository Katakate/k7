#!/usr/bin/env bash
# Host-free checks for the node-installer functions. Not part of the chart package.
set -euo pipefail

here="$(cd "$(dirname "$0")/../charts/k7/charts/k7d/scripts" && pwd)"
# shellcheck source=../charts/k7/charts/k7d/scripts/node-installer.sh
source "$here/node-installer.sh"
bash -n "$here/node-installer.sh"
bash -n "$here/entrypoint.sh"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

block=$'[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.k7]\n  runtime_type = "io.containerd.k7.v1"\n'
printf 'base\n' >"$tmp/t"
out="$(k7d_apply_marker "$tmp/t" "$block")"
[[ "$out" == changed ]]
out="$(k7d_apply_marker "$tmp/t" "$block")"
[[ "$out" == unchanged ]]
grep -q 'BEGIN k7d-node-installer' "$tmp/t"
k7d_reject_binary_name_in_runtime_blocks "$tmp/t"
out="$(k7d_remove_marker "$tmp/t")"
[[ "$out" == changed ]]
# Command substitution strips trailing newlines, so compare with a sentinel.
[[ "$(cat "$tmp/t"; printf x)" == $'base\nx' ]]
out="$(k7d_remove_marker "$tmp/t")"
[[ "$out" == unchanged ]]

printf 'runtimes.k7]\n' >"$tmp/foreign"
if k7d_apply_marker "$tmp/foreign" "runtime_type = \"io.containerd.k7.v1\"\n" >"$tmp/out" 2>"$tmp/err"; then
    echo "foreign k7 block was accepted" >&2
    exit 1
fi
grep -q 'already registers' "$tmp/err"

# A comment that mentions BinaryName is not a key. A real key is.
cat >"$tmp/comment.toml" <<'EOF'
[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.k7]
  runtime_type = "io.containerd.k7.v1"
# Do NOT add BinaryName
[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.k7-fc]
  runtime_type = "io.containerd.k7.v1"
  [plugins."io.containerd.cri.v1.runtime".containerd.runtimes.k7-fc.options]
    ConfigPath = "/etc/k7d/shim-k7-fc.toml"
EOF
k7d_reject_binary_name_in_runtime_blocks "$tmp/comment.toml"

cat >"$tmp/bad.toml" <<'EOF'
[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.k7]
  runtime_type = "io.containerd.k7.v1"
  BinaryName = "/usr/local/bin/containerd-shim-k7-v1"
EOF
if k7d_reject_binary_name_in_runtime_blocks "$tmp/bad.toml" >"$tmp/out" 2>"$tmp/err"; then
    echo "BinaryName key was accepted" >&2
    exit 1
fi
grep -q 'must not set BinaryName' "$tmp/err"

# An upgrade finds the file that the first install wrote. Another file is refused.
SHIM_TOML="$tmp/etc/shim.toml"
write_shim_toml
write_shim_toml
[[ "$(cat "$SHIM_TOML"; printf x)" == $'backend = "firecracker"\nx' ]]
echo 'backend = "native"' >"$SHIM_TOML"
if (write_shim_toml) >"$tmp/out" 2>&1; then
    echo "a foreign shim file was accepted" >&2
    exit 1
fi

echo hello >"$tmp/src"
sha="$(sha256sum "$tmp/src" | awk '{print $1}')"
k7d_fetch "file://${tmp}/src" "$tmp/dest" "$sha"
cmp "$tmp/src" "$tmp/dest"
if (k7d_fetch "file://${tmp}/src" "$tmp/dest2" "0000000000000000000000000000000000000000000000000000000000000000") >"$tmp/out" 2>"$tmp/err"; then
    echo "bad sha256 was accepted" >&2
    exit 1
fi
grep -q 'sha256 mismatch' "$tmp/out" "$tmp/err"

stub="$(mktemp -d)"
groups="$tmp/groups"
glog="$tmp/groupadd.log"
: >"$groups"
: >"$glog"
cat >"$stub/getent" <<'EOF'
#!/bin/bash
key="${2:-}"
while IFS=: read -r name gid; do
    if [[ "$name" == "$key" || "$gid" == "$key" ]]; then
        echo "${name}:x:${gid}:"
        exit 0
    fi
done <"$GROUPS_FILE"
exit 2
EOF
cat >"$stub/groupadd" <<'EOF'
#!/bin/bash
printf '%s\n' "$*" >>"$GROUPADD_LOG"
[[ "$1" != --system ]] || echo "$2:990" >>"$GROUPS_FILE"
EOF
chmod 0755 "$stub/getent" "$stub/groupadd"

run_group() {
    local gid="$1"
    local rc=0
    PATH="$stub:$PATH" GROUPS_FILE="$groups" GROUPADD_LOG="$glog" K7D_SOCKET_GID="$gid" \
        SOCKET_GID="" \
        bash -c '
            source "$1"
            ensure_socket_group
            printf "gid=%s\n" "$SOCKET_GID"
        ' bash "$here/node-installer.sh" >"$tmp/gout" 2>"$tmp/gerr" || rc=$?
    echo "$rc"
}

# Existing group k7d is adopted, even when the chart value differs.
printf 'k7d:770\n' >"$groups"
: >"$glog"
rc="$(run_group 2707)"
[[ "$rc" == 0 ]]
grep -q '^gid=770$' "$tmp/gout"
[[ ! -s "$glog" ]]

# No group and no gid: a system gid is picked.
: >"$groups"
: >"$glog"
rc="$(run_group "")"
[[ "$rc" == 0 ]]
grep -q '^--system k7d$' "$glog"
grep -q '^gid=990$' "$tmp/gout"

# No group, free gid: groupadd -g that gid.
: >"$groups"
: >"$glog"
rc="$(run_group 2707)"
[[ "$rc" == 0 ]]
grep -q '^gid=2707$' "$tmp/gout"
grep -q '^-g 2707 k7d$' "$glog"

# No group, gid taken by another name: do not groupadd.
printf 'other:2707\n' >"$groups"
: >"$glog"
rc="$(run_group 2707)"
[[ "$rc" != 0 ]]
grep -q 'belongs to group other' "$tmp/gout"
[[ ! -s "$glog" ]]
rm -rf "$stub"

echo "ok"
