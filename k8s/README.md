# Assignment 3 — Kubernetes

## Architecture

```mermaid
flowchart LR
    U[Client] --> G[Gateway]
    G --> A[Bank A]
    G --> B[Bank B]
    G --> C[Coordinator]
    C --> A
    C --> B
    A --> DA[(db-a)]
    B --> DB[(db-b)]
    C --> DC[(db-coordinator)]
    DA -. WAL .-> SA[2 standbys]
    DB -. WAL .-> SB[2 standbys]
    DC -. WAL .-> SC[2 standbys]
```

| Component | Purpose |
|---|---|
| `app/` | Deployments, Services, shared patches |
| `databases.yaml`, `database-common.yaml` | CNPG clusters, persistence and HA |
| `hpa.yaml` | CPU autoscaling |
| `network-policy.yaml` | Network restrictions |
| `start.sh`, `lib.sh` | Setup and shared helpers |
| `render.sh` | Render Kustomize profiles |

## Quick start

From the project root, configure `.env` and use a dedicated Minikube profile.

```bash
MINIKUBE_PROFILE=banking-cluster bash k8s/start.sh
kubectl -n banking get pods,svc,pvc,hpa,clusters
kubectl -n banking port-forward svc/gateway 8000:8000
```

Keep port-forward running in another terminal. If Calico is missing, use a new profile; never delete valuable data.

| Task | Command |
|---|---|
| List experiments | `python -m scripts a3 --list` |
| Run all | `python -m scripts a3` |
| Run selected | `python -m scripts a3 1 3` |
| Health check | `python -m scripts check` |
| Scaling | `kubectl -n banking get hpa` |
| Events | `kubectl -n banking get events --sort-by=.lastTimestamp` |
| Logs | `kubectl -n banking logs deployment/coordinator` |

## Validation

```bash
make install
python -m pytest -q tests
bash k8s/render.sh base >/dev/null
bash k8s/render.sh bonus1 >/dev/null
bash k8s/render.sh bonus2 >/dev/null
```

| Check | Requirement |
|---|---|
| Kubernetes schema | `kubectl apply --dry-run=server -k .` on test cluster with CNPG CRDs |
| Transaction correctness | Verify balances, receipts, decisions and SQL roles |
| Rolling update | Default: configuration change, invalid image, rollback. For real upgrade, build/load second image and set `ROLLING_UPDATE_IMAGE`. |
| Metrics | Metrics Server for HPA; separate Prometheus for retention |

> Use the full project root, `.env`, four SQL files and root `kustomization.yaml`. Do not apply partial YAML files individually or commit rendered Secrets. Offline tests do not prove live cluster behavior.

## Multi-VM extensions

| Profile | Guide |
|---|---|
| Bonus I | [Multi-VM Kubernetes](bonus1/README.md) |
| Bonus II | [Disaster recovery](bonus2/README.md) |

Both bonuses require a separate kubeadm cluster, not the Core Minikube cluster.

### Experiment evidence

| Experiment | What to verify |
|---|---|
| Pod failure | At least one successful reply inside replacement window; durable receipts |
| DB failure | Deposit survives; both PREPARED states survive promotion; exact ledger effects |
| Coordinator failure | Restart after PREPARED and after COMMIT decision |
| Autoscaling | HPA samples, before/during/after request metrics, return to minimum |

Metrics and request journals are stored in `evidence/assignment3/`. Requests are
attributed to phases by completion time. Empty measurement windows are not
successful measurements. An HPA sampling interval can miss a very fast scaling
transition; rerun if the during phase is empty. Do not fabricate evidence.
