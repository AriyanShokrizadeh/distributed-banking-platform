#!/usr/bin/env bash

# Shared deployment helpers. All kubectl operations use the selected context.
K8S_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(dirname -- "$K8S_DIR")
NAMESPACE=banking
CNPG_URL=https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.1.yaml

DATABASES=(db-a db-b db-coordinator)
APPS=(bank-a bank-b coordinator gateway)

fail() {
    echo "Error: $*" >&2
    exit 1
}

confirm() {
    local answer
    read -r -p "$1 Type YES: " answer
    [[ "$answer" == YES ]] || fail "Operation cancelled."
}

require_commands() {
    local cmd
    for cmd in "$@"; do
        command -v "$cmd" >/dev/null || fail "Missing command: $cmd"
    done
}

require_paths() {
    local path
    for path in "$@"; do
        [[ -e "$path" ]] || fail "Missing path: $path"
    done
}

k() {
    kubectl --context "$BANKING_CONTEXT" "$@"
}

bank() {
    k -n "$NAMESPACE" "$@"
}

check_context() {
    : "${BANKING_CONTEXT:?Set BANKING_CONTEXT to the intended context}"
    [[ $(kubectl config current-context) == "$BANKING_CONTEXT" ]] ||
        fail "Wrong Kubernetes context."
}

check_bonus_context() {
    check_context
    case "${BANKING_CONTEXT,,}" in
        *minikube*|banking-cluster)
            fail "Bonus requires a separate kubeadm cluster."
            ;;
    esac
}

activate_venv() {
    if [[ -z "${VIRTUAL_ENV:-}" && -f .venv/bin/activate ]]; then
        source .venv/bin/activate
    fi
}

install_cnpg() {
    local namespace=cnpg-system
    local deployment=deployment/cnpg-controller-manager

    if [[ ${1:-} == --force ]] ||
        ! k -n "$namespace" get "$deployment" >/dev/null 2>&1; then
        k apply --server-side -f "$CNPG_URL"
    fi
    k -n "$namespace" rollout status "$deployment" --timeout=300s
}

wait_banking() {
    local database app
    for database in "${DATABASES[@]}"; do
        bank wait "cluster/$database" --for=condition=Ready --timeout=900s
    done
    for app in "${APPS[@]}"; do
        if [[ ${1:-} == --restart ]]; then
            bank rollout restart "deployment/$app"
        fi
        bank rollout status "deployment/$app" --timeout=300s
    done
}
