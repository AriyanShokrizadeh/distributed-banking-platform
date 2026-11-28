# Distributed Banking Platform

Python 3.12 · FastAPI · PostgreSQL · Docker Compose · Kubernetes

Sharded accounts, replicated applications, durable receipts and cross-shard 2PC.

```mermaid
flowchart LR
    Client --> Gateway
    Gateway --> A[Bank A]
    Gateway --> B[Bank B]
    Gateway --> C[Coordinator]
    C -->|2PC| A
    C -->|2PC| B
    A --> DA[(db-a)]
    B --> DB[(db-b)]
    C --> DC[(db-coordinator)]
```

| Directory | Purpose |
|---|---|
| `services/` | Gateway, banking, coordinator APIs |
| `shared/`, `config/` | Contracts, utilities and shard maps |
| `database/` | SQL schemas and non-resetting seed |
| `k8s/` | Base manifests, Minikube and bonus overlays |
| `scripts/` | Experiments, SQL audits and recovery helpers |
| `tests/` | Offline unit tests |
| `evidence/` | Generated logs (not committed) |

## Service code layout

- Banking: `accounts.py` contains local balance changes and transfers; `receipts.py` owns the atomic idempotency transaction; `participant.py` contains the durable 2PC participant and its state lookup. `routes.py` exposes the internal API.
- Coordinator: `store.py` owns transaction creation, decisions, acknowledgments and fault markers. `protocol.py` drives the 2PC state and sends participant messages; `engine.py` schedules recovery. Pure state-machine rules remain independently testable.
- Gateway: `app.py` exposes the public API, `proxy.py` forwards requests with the original idempotency key, and `routing.py` selects healthy endpoints in the owning shard.

The service entrypoints, API paths, database schema, money representation, durable decision ordering and advisory locks remain unchanged. Readiness additionally rejects a PostgreSQL standby. Kubernetes manifests and both disaster recovery workflows are included in this project.

Run `make format` to apply isort and Black, `make lint` to check them, Ruff and Pyright, and `make unit` for offline regression tests. The database-dependent mocked tests require Psycopg; neither they nor the pure tests replace the live SQL and VM failure experiments.

## Setup

Create `.env` from `.env.example` only for a new checkout; preserve the existing `.env` when upgrading. Set local credentials (DB passwords: letters, digits, `_`, `-`).

```bash
python -m venv .venv
source .venv/bin/activate
cp .env.example .env    # new checkout only
make install
make preflight
```

| Stage | Start / run | Guide |
|---|---|---|
| Assignment 2 | `make up`, `make a2` | Compose; `make down` preserves volumes |
| Assignment 3 | `make k8s`, `make a3` | [Minikube](k8s/README.md) |
| Bonus I | `bash k8s/bonus1/demo.sh check` | [Three-VM cluster](k8s/bonus1/README.md) |
| Bonus II | `bash k8s/bonus2/deploy.sh` | [DR setup](k8s/bonus2/README.md) |
| Manual backup | `python -m scripts bonus physical-checkpoint "$DR"` | Physical checkpoint (Bonus II; external directory) |

For Minikube, keep `kubectl -n banking port-forward svc/gateway 8000:8000` running in a separate terminal. Use a separate kubeadm context for bonuses; never redeploy an existing healthy cluster just to run experiments.

| Command | Purpose |
|---|---|
| `make a3-list` | List seven required experiments and the network policy check |
| `make a3-pause` | Run with pauses |
| `python -m scripts a3 2 4 6` | Selected experiments |
| `make a3-check` | Live SQL audit |
| `make unit` / `make lint` | Offline tests / lint |
| `python -m scripts bonus --help` | Backup and recovery options |

## API

Gateway: `http://127.0.0.1:8000` · OpenAPI: `/docs`

| Method | Path |
|---|---|
| GET | `/v1/accounts/{account_id}/balance` |
| POST | `/v1/accounts/{account_id}/deposits` |
| POST | `/v1/accounts/{account_id}/withdrawals` |
| POST | `/v1/transfers` |
| GET | `/v1/transactions/{transaction_id}` |
| GET | `/v1/internal/replicas` |
| GET | `/health/live`, `/health/ready`, `/metrics` |

Accounts A0001–A1000 belong to Bank A; A1001–A2000 belong to Bank B. Amounts are integer minor units. Every write requires a UUID `Idempotency-Key`; retries must reuse the same key and body. A timeout or `202 PENDING` is not success. Cross-shard writes use PREPARE, durable COMMIT/ABORT and participant acknowledgments. Internal APIs require `X-Internal-Token`.

## Safety

Base Kubernetes uses ANY 1; Bonus I uses ANY 2 synchronous acknowledgments. Keep backups outside all three VMs. Bonus II deploy configures continuous WAL archiving and scheduled physical backups; use `physical-checkpoint` for an explicit recovery boundary. Verify isolated restore before permanent failure tests. Never force unsafe promotion, edit balances/decisions manually, or delete live PVCs.

## Final verification

Run the seven required experiments and the enforced network restriction check:

```bash
python -m scripts a3
python -m scripts a3 8
```

For a real image rollout, set `ROLLING_UPDATE_IMAGE` to a different built image.
For Bonus I/II, build and push the new service tags before deployment:
`docker compose build` and `docker compose push` (authenticate to your registry
and configure your own repository if needed). The new default tags are `*-v2`;
if already published, choose fresh tags in both Compose and the Bonus I overlay.
They are not published by this source archive.

| Experiment | Evidence / added check |
|---|---|
| 1 | Request journal and successful replies during Pod replacement |
| 2 | Acknowledged deposit and prepared 2PC state survive primary replacement |
| 3 | Parallel transfers sharing a source and destination |
| 4 | Crashes after PREPARED and after durable COMMIT |
| 5 | Before/during/after throughput, latency, errors, HPA samples, scale-down |

Experiment 2 temporarily sets `DEMO_PAUSE_PREPARED=1` and clears it in `finally`.
Use only in an isolated lab; if the CLI is interrupted, remove the flag and wait
for coordinator recovery. The new experiment metrics are in `evidence/assignment3/`.

SQL finalization is not subject to a statement timeout. Canceled synchronous
replication is treated as uncertain, never as a successful vote or acknowledgment.
Replays use a transactional WAL message (`pg_logical_emit_message`) to confirm
previous WAL without changing financial rows. Verify this on PostgreSQL 16 with
the application role and actual CNPG quorum; no schema migration is needed.
The coordinator keeps the same session for locking and durable state writes.
For experiments 1–7, use an isolated lab with no unrelated writers. Experiment 7
submits concurrent duplicate deposits and cross-shard transfers, checks conflict
responses for reused keys with different payloads, and verifies durable SQL state.

The final source includes the latest service and Kubernetes refactors, the
reviewed experiment scripts, and both bonus recovery workflows. Offline checks
are not proof of real Kubernetes failover, permanent VM loss, or etcd recovery.
Run the live experiments on the target cluster and record the actual evidence
before claiming completion. See the two bonus README files for the guarded
backup, worker-loss and control-plane procedures.
