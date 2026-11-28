#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

cd "$ROOT"

PROFILE="${MINIKUBE_PROFILE:-banking-cluster}"
METRICS_IMAGE="docker.io/rancher/mirrored-metrics-server:v0.9.0"
METRICS_DEPLOYMENT="deployment/metrics-server"
SYSTEM_NAMESPACE="kube-system"

SERVICES=(banking coordinator gateway)

install_metrics_server() {
    minikube -p "$PROFILE" addons enable metrics-server \
        --images="MetricsServer=$METRICS_IMAGE" \
        --refresh

    local installed_metrics_image
    installed_metrics_image=$(k -n "$SYSTEM_NAMESPACE" get "$METRICS_DEPLOYMENT" \
        -o jsonpath='{.spec.template.spec.containers[0].image}')

    [[ "$installed_metrics_image" == "$METRICS_IMAGE" ]] ||
        fail "Unexpected Metrics Server image: $installed_metrics_image"

    if ! k -n "$SYSTEM_NAMESPACE" wait "$METRICS_DEPLOYMENT" \
        --for=condition=Available \
        --timeout=360s; then

        docker pull "$METRICS_IMAGE"
        minikube -p "$PROFILE" image load "$METRICS_IMAGE"

        k -n "$SYSTEM_NAMESPACE" rollout restart "$METRICS_DEPLOYMENT"
        k -n "$SYSTEM_NAMESPACE" rollout status "$METRICS_DEPLOYMENT" \
            --timeout=360s
    fi
}

export BANKING_CONTEXT="$PROFILE"

require_commands docker minikube kubectl

require_paths \
    .env \
    kustomization.yaml \
    Dockerfile \
    requirements.txt \
    shared \
    config/shard_map.k8s.json \
    services/{banking,coordinator,gateway}/app.py \
    database/{banking_schema,coordinator_schema,seed_a,seed_b}.sql

if ! minikube -p "$PROFILE" status >/dev/null 2>&1; then
    minikube start -p "$PROFILE" --cpus=6 --memory=10240 --cni=calico
fi

kubectl config use-context "$PROFILE"

k -n "$SYSTEM_NAMESPACE" rollout status daemonset/calico-node --timeout=900s

k -n "$SYSTEM_NAMESPACE" wait deployment/calico-kube-controllers \
    --for=condition=Available \
    --timeout=900s

install_metrics_server

install_cnpg --force

for service in "${SERVICES[@]}"; do
    service_image="${service}-banking-platform:local"

    docker build --tag "$service_image" --build-arg "SERVICE=$service" .

    minikube -p "$PROFILE" image load "$service_image"
done

k apply -k .
wait_banking --restart

bank get pods,svc,pvc,hpa

echo "Gateway: kubectl --context $PROFILE -n $NAMESPACE port-forward svc/gateway 8000:8000"
