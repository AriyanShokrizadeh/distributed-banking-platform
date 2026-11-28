#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/../lib.sh"
cd "$ROOT"

BONUS_DIR=k8s/bonus1
STORAGE_URL=https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.37/deploy/local-path-storage.yaml

check_workers() {
    local nodes control_plane labeled node ready

    nodes=$(k get nodes -o name)
    control_plane=$(k get nodes -l node-role.kubernetes.io/control-plane -o name)

    [[ $(wc -w <<< "$nodes") == 3 &&
        $(wc -w <<< "$control_plane") == 1 ]] ||
        fail "Expected exactly one control plane and two workers."

    for node in "$@"; do
        [[ "node/$node" != "$control_plane" ]] ||
            fail "$node is a control-plane node."

        ready=$(k get node "$node" \
            -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')

        [[ "$ready" == True ]] || fail "$node is not Ready."
    done

    labeled=$(k get nodes -l banking-worker=true -o name)
    if grep -Fxq "$control_plane" <<< "$labeled"; then
        fail "Control-plane node already has the banking-worker label."
    fi
}

check_database_clusters() {
    local database_crd existing_clusters

    database_crd=$(k get crd clusters.postgresql.cnpg.io --ignore-not-found -o name)
    [[ -n "$database_crd" ]] || return 0

    existing_clusters=$(bank get clusters --ignore-not-found -o name)
    [[ -z "$existing_clusters" ]] ||
        fail "Existing clusters: use demo check/align instead."
}

[[ $# == 2 ]] || fail "Usage: bash k8s/bonus1/deploy.sh WORKER_1 WORKER_2"
[[ "$1" != "$2" ]] || fail "Worker nodes must be different."

require_commands kubectl python
require_paths .env
check_bonus_context

if grep -q CHANGE_ME "$BONUS_DIR/kustomization.yaml"; then
    fail "Configure Docker Hub images first."
fi

check_database_clusters
check_workers "$@"

# Render before making changes; the manifest contains secrets.
umask 077
manifest_file=$(mktemp)
trap 'rm -f -- "$manifest_file"' EXIT
bash k8s/render.sh bonus1 > "$manifest_file"

k label node "$@" banking-worker=true --overwrite
banking_workers=$(k get nodes -l banking-worker=true -o name)
[[ $(wc -w <<< "$banking_workers") == 2 ]] ||
    fail "Exactly 2 banking workers are required."

k apply -f "$STORAGE_URL"
k -n local-path-storage rollout status deployment/local-path-provisioner \
    --timeout=240s
install_cnpg

k apply -f "$manifest_file"
wait_banking

bash "$BONUS_DIR/demo.sh" align --apply
bash "$BONUS_DIR/demo.sh" check

echo "Bonus I cluster is ready for worker-failure testing."
