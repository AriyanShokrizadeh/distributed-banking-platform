"""Kubernetes inspection and live PostgreSQL correctness helpers.

Find the current primary before every database query.
"""

import json
import os
import re
import subprocess
from collections.abc import Sequence
from uuid import UUID

from scripts.common import psql_args

CONTEXT = os.getenv("BANKING_CONTEXT")
NAMESPACE = os.getenv("BANKING_NAMESPACE", "banking")
DATABASES = {"db-a": "banking", "db-b": "banking", "db-coordinator": "coordinator"}
BANK_DATABASES = ("db-a", "db-b")


def kubectl_command(*args: str) -> list[str]:
    flags = ["-n", NAMESPACE]
    if CONTEXT:
        flags = ["--context", CONTEXT, *flags]
    # Plugins use their own flag parser.
    if args and args[0] == "cnpg":
        return ["kubectl", *args, *flags]
    return ["kubectl", *flags, *args]


def run_kubectl(*args: str, timeout: int = 60) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        kubectl_command(*args),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


def kubectl(*args: str, timeout: int = 60) -> str:
    result = run_kubectl(*args, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"kubectl {' '.join(args)}: {result.stderr.strip()}")
    return result.stdout.strip()


def resource(kind: str, name: str) -> dict:
    return json.loads(kubectl("get", kind, name, "-o", "json"))


def items(kind: str, selector: str = "") -> list[dict]:
    args = ["get", kind, "-o", "json"]
    if selector:
        args.extend(("-l", selector))
    return json.loads(kubectl(*args))["items"]


def pods(selector: str) -> list[dict]:
    return items("pods", selector)


def ready(pod: dict) -> bool:
    return pod.get("status", {}).get("phase") == "Running" and any(
        c.get("type") == "Ready" and c.get("status") == "True"
        for c in pod.get("status", {}).get("conditions", [])
    )


def ready_pods(selector: str) -> list[dict]:
    return [pod for pod in pods(selector) if ready(pod)]


def wait_rollout(deployment: str, seconds: int = 180) -> None:
    kubectl(
        "rollout",
        "status",
        f"deployment/{deployment}",
        f"--timeout={seconds}s",
        timeout=seconds + 20,
    )


def database_name(cluster: str) -> str:
    try:
        return DATABASES[cluster]
    except KeyError as exc:
        raise ValueError(f"Unknown database: {cluster}") from exc


def primary(cluster: str) -> str:
    database_name(cluster)
    matches = pods(f"cnpg.io/cluster={cluster},cnpg.io/instanceRole=primary")
    return (
        matches[0]["metadata"]["name"]
        if len(matches) == 1 and ready(matches[0])
        else ""
    )


def sql(cluster: str, query: str) -> str:
    """Run SQL on the current primary, not a cached Pod name."""
    name = database_name(cluster)
    pod = primary(cluster)
    if not pod:
        raise RuntimeError(f"No unique PostgreSQL primary for {cluster}")
    return pod_sql(pod, query, database=name, timeout=60)


def pod_sql(
    pod: str, query: str, database: str = "postgres", *, timeout: int = 20
) -> str:
    """Execute SQL on an explicitly selected instance."""
    return kubectl(
        "exec",
        pod,
        "-c",
        "postgres",
        "--",
        *psql_args(database, "postgres", query),
        timeout=timeout,
    )


def sql_int(cluster: str, query: str) -> int:
    return int(sql(cluster, query))


def shard_database(account: str) -> str:
    """Resolve a validated account to its owning database."""
    if not re.fullmatch(r"A[0-9]{4}", account):
        raise ValueError(f"Invalid account ID: {account}")
    number = int(account[1:])
    if not 1 <= number <= 2000:
        raise ValueError(f"Account is outside both shards: {account}")
    return "db-a" if number <= 1000 else "db-b"


def balance(account: str) -> int:
    return sql_int(
        shard_database(account),
        f"SELECT balance_minor FROM accounts WHERE account_id='{account}'",
    )


def total_money() -> int:
    return sum(
        sql_int(db, "SELECT COALESCE(SUM(balance_minor), 0) FROM accounts")
        for db in BANK_DATABASES
    )


def receipt_count(cluster: str, keys: Sequence[UUID]) -> int:
    """Count completed receipts for this experiment (200 IDs per query)."""
    if cluster not in BANK_DATABASES:
        raise ValueError("Receipts exist only in banking databases")
    total = 0
    for offset in range(0, len(keys), 200):
        ids = ",".join(f"'{UUID(str(key))}'" for key in keys[offset : offset + 200])
        total += sql_int(
            cluster,
            f"SELECT COUNT(*) FROM request_receipts WHERE status='COMPLETED' AND request_id IN ({ids})",
        )
    return total
