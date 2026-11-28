#!/usr/bin/env bash
# Run on each VM without resetting Kubernetes or deleting data.
set -euo pipefail

fail() {
    echo "Error: $*" >&2
    exit 1
}

persistent_swap() {
    awk '$1 !~ /^#/ && $3 == "swap"' /etc/fstab
}

disable_swap() {
    local active_swap configured_swap answer backup

    active_swap=$(swapon --noheadings --show=NAME)
    configured_swap=$(persistent_swap)

    [[ -n "$active_swap" || -n "$configured_swap" ]] || return 0

    echo "Disabling swap requires sufficient available RAM."
    read -r -p "Type DISABLE-SWAP to proceed: " answer
    [[ "$answer" == DISABLE-SWAP ]] || fail "Operation cancelled."

    if [[ -n "$active_swap" ]]; then
        sudo swapoff -a
    fi

    if [[ -n "$configured_swap" ]]; then
        backup="/etc/fstab.banking-$(date +%Y%m%d-%H%M%S-%N).bak"
        sudo cp -a /etc/fstab "$backup"
        sudo sed -i -E \
            '/^[[:space:]]*[^#[:space:]]+[[:space:]]+[^[:space:]]+[[:space:]]+swap([[:space:]]|$)/s/^/# /' \
            /etc/fstab
        sudo systemctl daemon-reload
    fi
}

mode=${1:-check}

case "$mode" in
    check|--disable-swap)
        ;;
    *)
        echo "Usage: node-check.sh [check|--disable-swap]" >&2
        exit 2
        ;;
esac

hostname
ip -br addr
free -h
df -h /

if [[ "$mode" == --disable-swap ]]; then
    disable_swap
    sudo systemctl enable kubelet containerd
fi

swapon --show
active_swap=$(swapon --noheadings --show=NAME)
configured_swap=$(persistent_swap)

[[ -z "$active_swap" && -z "$configured_swap" ]] ||
    fail "Active or persistent swap detected. Review --disable-swap."

for service in kubelet containerd; do
    systemctl is-active "$service" || fail "$service is not active."
    systemctl is-enabled "$service" || fail "$service is not enabled."
done

echo "PASS: Node prerequisites verified (not a Kubernetes readiness test)."
