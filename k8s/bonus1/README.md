# Bonus I — Multi-VM Kubernetes

## Architecture

```mermaid
flowchart TB
    H[External management host]
    CP[VM 1: Control plane]
    H --> CP
    subgraph W1[Worker 1]
        A1[Application replicas]
        P[(Primary)]
        L[(Local standby)]
    end
    subgraph W2[Worker 2]
        A2[Application replicas]
        R[(Remote standby)]
    end
    CP --> A1
    CP --> A2
    P -. WAL .-> L
    P -. WAL .-> R
    P --> H
```

Database layout is repeated for `db-a`, `db-b` and `db-coordinator`; primary placement may change.

| Component | Configuration |
|---|---|
| Cluster | 1 kubeadm control plane + 2 workers |
| Applications | Bank A/B, Gateway, Coordinator spread across workers; reschedule and rebalance |
| Databases | 3 instances each, 2+1 placement, independent local PVCs |
| Safety | `ANY 2`, required durability, failover quorum; coordinator advisory locks |
| Backup | Quiescent logical checkpoint on external host, isolated Docker restore |

> Worker loss can block writes until redundancy returns. Never reduce quorum, force promotion or delete surviving PVCs. Logical checkpoints are not physical backups or PITR; stop external clients (no automatic distributed write fence).

## 1. Deploy

**Prerequisites:** three VMs, containerd, kubeadm, Calico (or equivalent policy-capable CNI), kubectl, CNPG CLI, Metrics Server, private `.env` and published images. Set exact immutable image tags in `k8s/bonus1/kustomization.yaml`. Build and push matching Compose images first (`docker compose build`, `docker compose push`); `*-v2` tags are not published by this archive. Choose fresh tags if already used.

```bash
python -m pip install -r requirements-dev.txt
export BANKING_CONTEXT=kubernetes-admin@kubernetes
kubectl config use-context "$BANKING_CONTEXT"
kubectl get nodes -o wide
bash k8s/bonus1/deploy.sh worker-1 worker-2
```

Replace context and node names. New clusters only: the script rejects Minikube and existing DB clusters.

For an existing healthy Bonus I/II cluster with worker nodeSelector already installed, stop other clients and apply only the application patches:

```bash
for app in bank-a bank-b gateway coordinator; do
  kubectl -n banking patch deployment "$app" --type=json --patch-file "k8s/bonus1/patches/$app.yaml"
  kubectl -n banking rollout status "deployment/$app" --timeout=300s
done
python -m scripts bonus topology
```

## 2. Connect from management host

Use a private network, secure kubeconfig and stable NodePort, not a Pod-pinned port-forward. Keep Docker Desktop available for restore.

```powershell
python -m pip install -r requirements-dev.txt
$env:BANKING_CONTEXT = "kubernetes-admin@kubernetes"
$env:BANKING_NAMESPACE = "banking"
kubectl config use-context $env:BANKING_CONTEXT
$cp = kubectl get nodes -l node-role.kubernetes.io/control-plane -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'
$env:GATEWAY_URL = "http://${cp}:30080"
Invoke-RestMethod "$env:GATEWAY_URL/health/ready"
python -m scripts bonus check
python -m scripts bonus topology
python -m scripts bonus cross-shard
```

Set `GATEWAY_URL` manually if the internal IP is not reachable.

## 3. Backup and worker experiment

Stop all other clients. Use a fresh private backup directory physically outside all VMs. Do not change data between backup and experiment.

```powershell
$backup = "D:\BankingBackups\bonus1-$(Get-Date -Format yyyyMMdd-HHmmss)"
python -m scripts bonus backup $backup
if ($LASTEXITCODE -ne 0) { throw "Backup failed" }
python -m scripts bonus restore-check $backup
if ($LASTEXITCODE -ne 0) { throw "Restore verification failed" }
python -m scripts bonus worker --backup-dir $backup --outage-seconds 90
```

```mermaid
flowchart LR
    B[Logical backup] --> R[Isolated restore check]
    R --> L[Concurrent deposits + transfers]
    L --> O[Power off worker]
    O --> S[Observe survivor for 90s]
    S --> N[Power on worker]
    N --> V[Recover and audit]
```

| Stage | Verification |
|---|---|
| Backup | Three `pg_dump -Fc` files; no unresolved/prepared transactions; row fingerprints and SHA256 |
| Restore | Disposable isolated PostgreSQL 16 container; `pg_restore --exit-on-error`; compare rows |
| Outage | Select worker; physically power off at prompt, type `OFF`; wait for NotReady and observation window |
| Recovery | Power on at prompt; wait for DB/application replicas; verify acknowledged IDs before replay |
| Audit | Retry unknown IDs unchanged; verify receipts, decisions, ACKs, ledger, untouched accounts and total money |

If the script fails while the VM is off, power it on and run `bonus check`. A 202 means accepted, not committed. Backups contain application data, not cluster credentials, roles/ACLs or etcd; protect them and keep credentials/manifests separately.

## 4. Evidence and checks

| Output | Meaning |
|---|---|
| `manifest.json`, `restore-verified.json` | Backup and restore evidence |
| `evidence/bonus1/worker-requests-*.json` | Original request outcomes |
| `worker-transfers-*.jsonl` | Transfer intents and results |
| `worker-outage-*.json` | Roles, probes, boundaries and counts |
| `audit_passed` | Financial audit after recovery |
| `survivor_recovery_observed` | Observed recovery while other worker was off |

The two flags are independent; sampled roles do not prove continuous fencing. Report blocked writes and preserve real hypervisor evidence. Repeat on the other worker with a new checkpoint. Stop clients before alignment.

| Task | Command |
|---|---|
| Plan alignment | `python -m scripts bonus align` |
| Healthy switchover | `python -m scripts bonus align --apply` |
| Verify placement | `python -m scripts bonus topology` |
| CLI help | `python -m scripts bonus --help` |
| Inspect lost resources only | `python -m scripts bonus lost-worker NODE` |

Linux wrapper: `bash k8s/bonus1/demo.sh <command>`. Run backup/restore/worker from the external host.

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q tests
```

Offline tests are not live VM validation. Validate manifests against Kubernetes/CNPG and execute real worker power-off tests before claiming Bonus I. See [Bonus II](../bonus2/README.md) for permanent loss.
