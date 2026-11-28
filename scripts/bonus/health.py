"""Bonus: Health."""

import re

from scripts.assignment3 import cluster
from scripts.assignment3.cluster import (
    DATABASES,
    items,
    pod_sql,
    ready,
    resource,
    sql_int,
)
from scripts.assignment3.demo_utils import wait_until


def instances(db: str) -> list[dict]:
    return items("pods", f"cnpg.io/cluster={db},cnpg.io/podRole=instance")


def healthy_primary(db: str, *, caught_up: bool = False) -> str:
    """Return the primary only after verifying all instances and strict quorum."""
    status = resource("cluster", db)["status"]
    primary = status.get("currentPrimary")
    if not isinstance(primary, str) or not primary:
        return ""
    if primary != status.get("targetPrimary"):
        return ""

    pods = instances(db)
    if len(pods) != 3 or not all(ready(pod) for pod in pods):
        return ""
    names = {pod["metadata"]["name"] for pod in pods}
    if primary not in names:
        return ""

    for name in sorted(names):
        expected = "f|off" if name == primary else "t|on"
        role = pod_sql(
            name, "SELECT pg_is_in_recovery(), current_setting('transaction_read_only')"
        )
        if role != expected:
            return ""

    if pod_sql(primary, "SHOW synchronous_commit") != "on":
        return ""
    quorum = pod_sql(primary, "SHOW synchronous_standby_names")
    if not re.match(r"^ANY\s+2\s*\(", quorum, re.I):
        return ""

    query = "SELECT application_name FROM pg_stat_replication WHERE state='streaming' AND sync_state='quorum'"
    if caught_up:
        query += " AND flush_lsn = pg_current_wal_lsn() AND replay_lsn = pg_current_wal_lsn()"
    if set(pod_sql(primary, query).splitlines()) != names - {primary}:
        return ""

    # Discard the result if a failover started during inspection.
    latest = resource("cluster", db)["status"]
    if latest.get("currentPrimary") == latest.get("targetPrimary") == primary:
        return primary
    return ""


def wait_database(db: str, seconds: int = 300, *, caught_up: bool = False) -> str:
    return wait_until(
        lambda: healthy_primary(db, caught_up=caught_up), seconds=seconds, interval=5
    )


def wait_all(seconds: int = 300) -> dict[str, str]:
    primaries = {}
    for db in DATABASES:
        primary = wait_database(db, seconds)
        primaries[db] = primary
        print(
            f"PASS: {db}: writable primary {primary}, two streaming quorum standbys",
            flush=True,
        )
    return primaries


def require_quiet() -> None:
    """Call only after stopping external write clients; this is not a write fence."""
    for db in DATABASES:
        pod = wait_database(db)
        if pod_sql(pod, "SELECT count(*) FROM pg_prepared_xacts") != "0":
            raise RuntimeError(f"{db}: prepared transactions remain")
        if (
            pod_sql(
                pod, "SELECT count(*) FROM pg_stat_activity WHERE wait_event='SyncRep'"
            )
            != "0"
        ):
            raise RuntimeError(f"{db}: synchronous commits are waiting")
    for db in cluster.BANK_DATABASES:
        if sql_int(
            db, "SELECT count(*) FROM request_receipts WHERE status <> 'COMPLETED'"
        ):
            raise RuntimeError(f"{db}: unresolved receipts remain")
    if sql_int(
        "db-coordinator",
        "SELECT count(*) FROM distributed_transactions WHERE status <> 'COMPLETED'",
    ):
        raise RuntimeError("Unresolved distributed transactions remain")


def show_status() -> None:
    for args in (
        ("get", "nodes", "-o", "wide"),
        ("get", "clusters"),
        ("get", "pods", "-o", "wide"),
        ("get", "pvc"),
        ("get", "pv"),
    ):
        print(cluster.kubectl(*args), flush=True)
    for db in cluster.DATABASES:
        print(cluster.kubectl("cnpg", "status", db), flush=True)
