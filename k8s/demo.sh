#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

cd "$ROOT"
activate_venv

# Show help without requiring a Kubernetes cluster.
case "${1:-}" in
    ""|-h|--help)
        exec python -m scripts bonus --help
        ;;
    restore-check)
        exec python -u -m scripts bonus "$@"
        ;;
esac

stage="${BANKING_BONUS:-bonus1}"

case "$stage" in
    bonus1|bonus2) ;;
    *) fail "Invalid bonus stage: $stage" ;;
esac

check_context
export BANKING_NAMESPACE="$NAMESPACE"

if [[ -z "${GATEWAY_URL:-}" ]]; then
    control_plane_ip=$(k get nodes \
        -l node-role.kubernetes.io/control-plane \
        -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')

    : "${control_plane_ip:?No control-plane IP found; export GATEWAY_URL manually}"

    export GATEWAY_URL="http://${control_plane_ip}:30080"
fi

umask 077

log_dir="evidence/$stage"
timestamp=$(date +%Y%m%d-%H%M%S)

mkdir -p "$log_dir"

log_file=$(mktemp "$log_dir/demo-$timestamp-XXXXXX.log")

echo "Evidence: $log_file"

python -u -m scripts bonus "$@" 2>&1 | tee "$log_file"
