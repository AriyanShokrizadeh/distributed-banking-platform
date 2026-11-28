#!/usr/bin/env bash
# Single stacked-etcd kubeadm lab; replacement must reuse hostname and IP.
set -euo pipefail
umask 077

fail() {
    echo "Error: $*" >&2
    exit 1
}

confirm() {
    local answer
    read -r -p "$1 Type YES: " answer || fail 'Cancelled'
    [[ $answer == YES ]] || fail 'Cancelled'
}

backup() {
    command -v etcdctl >/dev/null || fail 'Install matching etcdctl.'
    [[ -f /etc/kubernetes/manifests/etcd.yaml ]] ||
        fail 'Expected stacked kubeadm etcd.'
    [[ ! -e $folder ]] || fail 'Choose a new directory.'

    confirm 'Directory is on storage outside ALL three VMs; no cluster configuration changes during backup?'
    mkdir -m 700 -p "$folder"

    etcdctl \
        --endpoints=https://127.0.0.1:2379 \
        --cacert=/etc/kubernetes/pki/etcd/ca.crt \
        --cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt \
        --key=/etc/kubernetes/pki/etcd/healthcheck-client.key \
        snapshot save "$folder/etcd.db"

    etcdutl snapshot status "$folder/etcd.db" -w json > "$folder/snapshot-status.json"
    hostname > "$folder/hostname"
    kubeadm version -o short > "$folder/kubeadm-version"
    kubelet --version > "$folder/kubelet-version"
    etcdutl version > "$folder/etcdutl-version"

    # External encryption/KMS configuration and nonstandard mounts need separate backup.
    tar -C / -czf "$folder/control-plane.tar.gz" \
        etc/kubernetes \
        var/lib/kubelet/config.yaml \
        var/lib/kubelet/kubeadm-flags.env \
        var/lib/kubelet/pki

    (
        cd "$folder"
        sha256sum etcd.db snapshot-status.json hostname kubeadm-version \
            kubelet-version etcdutl-version control-plane.tar.gz > SHA256SUMS
    )

    echo "Backup created at $folder; protect it as a cluster administrator credential."
}

restore() {
    local manifest peer name ip addresses

    [[ -f $folder/SHA256SUMS ]] || fail 'Missing backup manifest.'
    (cd "$folder" && sha256sum -c SHA256SUMS)

    [[ $(hostname) == $(cat "$folder/hostname") ]] ||
        fail 'Replacement must reuse the original hostname.'
    [[ $(kubeadm version -o short) == $(cat "$folder/kubeadm-version") ]] ||
        fail 'Kubeadm version mismatch.'
    [[ $(kubelet --version) == $(cat "$folder/kubelet-version") ]] ||
        fail 'Kubelet version mismatch.'
    [[ $(etcdutl version) == $(cat "$folder/etcdutl-version") ]] ||
        fail 'etcdutl version mismatch.'
    [[ ! -e /var/lib/etcd && ! -e /etc/kubernetes/manifests/etcd.yaml ]] ||
        fail 'Restore only onto a fresh replacement, never an existing etcd.'

    # Verify the original etcd identity before writing to the replacement.
    manifest=$(tar -xOzf "$folder/control-plane.tar.gz" etc/kubernetes/manifests/etcd.yaml)
    peer=$(sed -n 's/^[[:space:]]*- --initial-advertise-peer-urls=//p' <<< "$manifest")
    name=$(sed -n 's/^[[:space:]]*- --name=//p' <<< "$manifest")
    [[ -n $name && -n $peer ]] || fail 'Cannot read etcd identity from kubeadm manifest.'
    grep -q -- '--data-dir=/var/lib/etcd' <<< "$manifest" ||
        fail 'Nonstandard etcd data directory.'

    ip=${peer#https://}
    ip=${ip%:*}
    addresses=$(ip -o addr show)
    grep -Fq " $ip/" <<< "$addresses" ||
        fail 'Original etcd IP not assigned to replacement.'

    confirm 'Original control plane AND disk permanently lost/fenced; replacement has SAME IP, hostname, runtime, kubelet and network?'

    systemctl stop kubelet
    tar -C / -xzf "$folder/control-plane.tar.gz"

    etcdutl snapshot restore "$folder/etcd.db" \
        --data-dir=/var/lib/etcd \
        --name="$name" \
        --initial-cluster="$name=$peer" \
        --initial-advertise-peer-urls="$peer" \
        --initial-cluster-token=banking-restored \
        --bump-revision=1000000000 \
        --mark-compacted

    systemctl enable --now kubelet
    echo 'Wait for API /readyz and Nodes Ready; then run control-verify on management host.'
}

[[ $EUID == 0 ]] || fail 'Run as root on the control-plane VM.'
[[ $# == 2 ]] || fail 'Usage: control-plane.sh backup|restore /mounted/external/directory'

mode=$1
folder=$(realpath -m "$2")
[[ $folder != / && $folder != /etc* && $folder != /var* ]] ||
    fail 'Use a private external mount.'

for cmd in etcdutl tar sha256sum kubeadm kubelet; do
    command -v "$cmd" >/dev/null || fail "Missing $cmd"
done

case "$mode" in
    backup) backup ;;
    restore) restore ;;
    *) fail 'Expected backup or restore.' ;;
esac
