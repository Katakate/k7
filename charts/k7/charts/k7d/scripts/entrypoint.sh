#!/bin/bash
# Pid 1 of the node-installer container. The host script runs under
# nsenter so doctor, systemd, and the CRI config see the node.
set -euo pipefail

HOST_BIN=/host/usr/local/libexec
HOST_RUN=/host/run/k7d-node-installer
SA=/var/run/secrets/kubernetes.io/serviceaccount

# A node that cannot run k7d is not an error: say why, change nothing on
# it, and look again every minute.
missing() {
    [[ "$(uname -m)" == x86_64 ]] || echo "the CPU is $(uname -m), not x86_64"
    [[ -e /host/dev/kvm ]] || echo "/dev/kvm is missing (enable virtualization, or nested virtualization in a VM)"
    [[ -d /host/run/systemd/system ]] || echo "systemd is not running"
    local c
    # The installer adds missing packages where it knows how.
    has() { chroot /host sh -c "command -v $1" >/dev/null 2>&1; }
    if [[ "${K7D_INSTALL_PACKAGES:-}" == true && ! -e /host/run/ostree-booted ]] && { has apt-get || has dnf || has zypper; }; then
        return 0
    fi
    for c in python3:python3 curl:curl mkfs.xfs:xfsprogs mkfs.erofs:erofs-utils; do
        has "${c%%:*}" || echo "${c#*:} is not installed"
    done
}
stop=0
trap 'stop=1' TERM INT
while why="$(missing)" && [[ -n "$why" ]]; do
    [[ -f /tmp/skipped ]] || echo "k7d-node-installer: skipping this node: ${why//$'\n'/; }"
    touch /tmp/skipped
    for _ in {1..12}; do
        [[ "$stop" -eq 0 ]] || exit 0
        sleep 5 &
        wait $! || true
    done
done
rm -f /tmp/skipped
trap - TERM INT

copy_sa() {
    [[ -f "$SA/token" && -f "$SA/ca.crt" ]] || {
        echo "k7d-node-installer: service account token is not mounted" >&2
        exit 1
    }
    install -m 0600 "$SA/token" "$HOST_RUN/token"
    install -m 0644 "$SA/ca.crt" "$HOST_RUN/ca.crt"
}

nsenter_run() {
    nsenter -t 1 -m -u -i -p -- /usr/local/libexec/k7d-node-installer.sh "$@"
}

install -d -m 0755 "$HOST_BIN"
install -d -m 0700 "$HOST_RUN"
install -m 0755 /opt/k7d/node-installer.sh "$HOST_BIN/k7d-node-installer.sh"
copy_sa
export K7D_SA_TOKEN=/run/k7d-node-installer/token
export K7D_SA_CA=/run/k7d-node-installer/ca.crt

nsenter_run install
stop=0
trap 'stop=1' TERM INT
while [[ "$stop" -eq 0 ]]; do
    # A runtime restart is queued outside this process. The node is marked
    # ready once the runtime has loaded the shim.
    if [[ ! -f /host/var/lib/k7d/node-installer-ready ]]; then
        copy_sa
        nsenter_run settle || true
    fi
    sleep 5 &
    wait $! || true
done

# Re-copy: the projected token rotates while this pod is up.
copy_sa
nsenter_run uninstall
rm -rf "$HOST_RUN"
