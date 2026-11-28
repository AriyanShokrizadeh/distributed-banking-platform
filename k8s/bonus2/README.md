# Bonus II — Permanent VM Loss & Disaster Recovery

## Architecture

```mermaid
flowchart LR
    A[(db-a)] --> B[Barman Cloud]
    D[(db-b)] --> B
    C[(db-coordinator)] --> B
    B --> S[(External S3)]
    S --> R[Isolated restore clusters]
    E[(Control plane etcd)] --> H[External snapshot + PKI]
    H --> N[Replacement control plane]
```

| Recovery target | Method |
|---|---|
| Worker and disks | Surviving synchronous replicas + new worker/PVCs |
| Database backup | Physical backup + WAL + common restore point |
| Control plane | etcd snapshot + original kubeadm PKI/configuration |

> Isolated lab only, not Minikube. Keep management host, backups and S3 outside all VMs. Preserve Bonus I's `ANY 2`, required durability, failover quorum and independent PVCs. Never force promotion or lower quorum.

## 1. Enable physical backups

**Prerequisites:** healthy Bonus I, compatible Barman Cloud Plugin/CRD and CNPG CLI, external versioned S3 bucket, credentials and capacity for three extra PostgreSQL instances. Set distinct `destinationPath` prefixes in `objectstores.yaml`; configure endpoint and CA/TLS for S3-compatible storage.

```bash
export BANKING_CONTEXT=kubernetes-admin@kubernetes
kubectl config use-context "$BANKING_CONTEXT"
export GATEWAY_URL=http://CONTROL_PLANE_IP:30080
kubectl -n banking create secret generic backup-s3-credentials \
  --from-file=ACCESS_KEY_ID=/secure/path/access-key.txt \
  --from-file=ACCESS_SECRET_KEY=/secure/path/secret-key.txt
bash k8s/bonus2/deploy.sh
kubectl -n banking get scheduledbackups,backups,objectstores
```

Replace context, IP and paths. Daily backups run at 02:00, 02:15 and 02:30 (controller timezone), plus continuous WAL archiving.

Existing compatible Bonus II cluster: review and apply only `kubectl -n banking apply -f k8s/bonus2/scheduled-backups.yaml`. Do not rerun guarded deploy or reapply Bonus I to live DBs.

## 2. Restore rehearsal

Stop other clients. Use a new external directory and keep data unchanged until the worker test.

```bash
DR=/mnt/external/banking-dr-001
python -m scripts bonus physical-checkpoint "$DR"
python -m scripts bonus physical-restore "$DR"
```

| Step | Verification |
|---|---|
| Checkpoint | Three completed backups; exact IDs; common named restore point; WAL archive progress; quiescent fingerprints |
| Restore | Three new isolated single-instance clusters with fresh PVCs, no archiver |
| Audit | Matching application-table fingerprints, zero prepared transactions |
| Evidence | `physical.json`, `physical-verified.json` |

Never route live traffic to rehearsal clusters. Remove only printed restore clusters after verification. WAL counters alone do not prove restore. Unrelated PITR points can break 2PC; a quiet checkpoint does not prove zero RPO under concurrent writes.

## 3. Scenario A — Permanent worker loss

```bash
python -m scripts bonus permanent-worker "$DR" ACTUAL_WORKER_NAME
```

```mermaid
flowchart TD
    L[Start deposits and cross-shard transfers] --> D[Destroy worker and disks at prompt]
    D --> Q{Safe CNPG election?}
    Q -->|No| X[Stop and investigate]
    Q -->|Yes| J[Join fresh worker]
    J --> R[Rebuild DB redundancy]
    R --> V[Verify financial integrity]
```

| Stage | Operator / CLI action |
|---|---|
| Destroy | Hypervisor: destroy VM and disks; confirm only afterward; old VM must never return |
| Elect | Observe NotReady and survivor roles; stop if safe quorum election fails |
| Replace | Approve old Node removal; fresh VM, unique hostname/disks, compatible runtime/network; join with `kubeadm token create --print-join-command` |
| Rebuild | CLI verifies old Pod/PVC/PV UIDs and bindings, removes only captured lost groups, labels replacement, waits for 3 instances per DB |
| Verify | New Pod/PVC/PV UIDs (reused names allowed), independent PVCs, 2 streaming standbys, exactly 1 writer per DB, applications on both workers |

Financial audit: verify original acknowledged/accepted IDs and decisions before replay; retry unknown IDs unchanged; committed transfer = one debit + one credit; aborted transfer = no ledger effect. Check exact balances, total money adjusted for deposits and zero unresolved 2PC. Never edit balances or decisions. Use a matching CNPG CLI (1.30 series); the name-based destroy command is not an atomic UID-preconditioned operation, so freeze other administrative changes during cleanup and investigate any identity mismatch.

Evidence: private journals and `permanent-worker-*.json` in `$DR`; record real hypervisor destruction, outage duration and restored topology. If no traffic overlaps outage, repeat with a fresh checkpoint. Temporary write blocking is expected; `passed: true` does not imply uninterrupted availability.

## 4. Scenario B — Permanent control-plane loss

**Scope:** standard single stacked-etcd kubeadm control plane. Replacement requires original hostname/IP/network identity, matching Kubernetes/etcd tool versions, runtime/CRI socket and fresh disk. Back up nonstandard mounts and external KMS/encryption config separately.

```mermaid
flowchart LR
    A[Financial checkpoint] --> B[etcd + PKI backup]
    B --> D[Destroy old control plane]
    D --> R[Restore on matching fresh VM]
    R --> W[Workers reconnect]
    W --> V[API, scheduling and financial audit]
```

Stop other writers and freeze cluster configuration changes.

**Management host:**

```bash
AUDIT=/mnt/external/banking-cp-audit-001
python -m scripts bonus control-checkpoint "$AUDIT"
```

**Original control plane (root, external mounted storage):**

```bash
sudo bash k8s/bonus2/control-plane.sh backup /mnt/external/cp-backup-001
```

Destroy the old VM/disks only after confirming external backup. Verify API down. Prepare matching replacement; **do not run `kubeadm init`**.

**Replacement control plane:**

```bash
sudo bash k8s/bonus2/control-plane.sh restore /mnt/external/cp-backup-001
```

**Management host:**

```bash
kubectl get --raw=/readyz
kubectl get nodes -o wide
python -m scripts bonus control-verify "$AUDIT"
```

| Check | Evidence |
|---|---|
| Backup | Consistent snapshot, PKI, manifests, kubeconfigs, kubelet config, versions, SHA256 |
| Restore | Revision bump + mark-compacted, original identity, kubelet started |
| API / scheduling | Original credentials work, workers reconnect, new Bank A Pod scheduled |
| Integrity | Namespace/CNPG UIDs, fingerprints, money total; `control-verified.json` |

Protect backups as administrator credentials. Use matching `etcdctl`/`etcdutl` supporting revision bump/compaction. Keep worker PVCs untouched. If restore fails midway, inspect the replacement; do not overwrite state or rerun blindly.

## Acceptance and limitations

| Requirement | Limitation |
|---|---|
| Real VM loss | Hypervisor destruction/join manual; retain external evidence |
| Worker recovery | Fails closed if safe election impossible |
| Physical restore | No zero-RPO guarantee from stale archives |
| Control-plane recovery | No guarantee for changes after snapshot; different IP/external etcd needs separate plan |
| Verification | Run both real loss scenarios and restore rehearsal; scripts are not proof of successful experiments |

References: [Barman Cloud](https://cloudnative-pg.io/plugin-barman-cloud/docs/usage/) · [CNPG recovery](https://cloudnative-pg.io/docs/devel/recovery/) · [CNPG CLI](https://cloudnative-pg.io/docs/1.28/kubectl-plugin/) · [Kubernetes etcd](https://kubernetes.io/docs/tasks/administer-cluster/configure-upgrade-etcd/) · [etcd recovery](https://etcd.io/docs/v3.6/op-guide/recovery/).
