#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

cd "$ROOT"

mode="${1:-bonus1}"

case "$mode" in
    base)
        exec kubectl kustomize .
        ;;
    bonus1|bonus2)
        ;;
    *)
        fail "Usage: render.sh [base|bonus1|bonus2]"
        ;;
esac

umask 077

workspace=$(mktemp -d)
trap 'rm -rf -- "$workspace"' EXIT

base_dir="$workspace/base"
bonus1_dir="$workspace/bonus1"

mkdir -p "$base_dir"

kubectl kustomize . > "$base_dir/resources.yaml"

cat > "$base_dir/kustomization.yaml" <<'YAML'
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - resources.yaml
YAML

cp -R k8s/bonus1 "$bonus1_dir"

sed -i 's|^  - \.\./\.\.$|  - ../base|' \
    "$bonus1_dir/kustomization.yaml"

if [[ "$mode" == "bonus2" ]]; then
    cp -R k8s/bonus2 "$workspace/bonus2"
fi

kubectl kustomize "$workspace/$mode"
