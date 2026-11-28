"""Read-only Kubernetes and PostgreSQL integrity checks for Assignment 3.

Check actual database state, not just HTTP responses or Pod readiness.
"""

from scripts.assignment3.cluster import (
    BANK_DATABASES,
    DATABASES,
    balance,
    primary,
    ready_pods,
    resource,
    sql,
    sql_int,
    total_money,
)
from scripts.assignment3.demo_utils import client, finish, step, verify

EXPECTED_ACCOUNTS = 1000
SHARD_BOUNDS = {"db-a": (1, 1000), "db-b": (1001, 2000)}
APPLICATION_REPLICAS = {"gateway": 1, "coordinator": 1, "bank-a": 2, "bank-b": 2}


def verify_zero(cluster: str, query: str, message: str) -> None:
    verify(sql_int(cluster, query) == 0, message)


def check_database(cluster: str) -> None:
    step(f"Check PostgreSQL primary and replication: {cluster}")
    verify(bool(primary(cluster)), f"{cluster}: exactly one labeled primary")
    verify(
        sql(
            cluster,
            "SELECT pg_is_in_recovery() OR current_setting('transaction_read_only') = 'on'",
        )
        == "f",
        f"{cluster}: primary is writable",
    )
    verify(
        sql_int(
            cluster, "SELECT COUNT(*) FROM pg_stat_replication WHERE state='streaming'"
        )
        == 2,
        f"{cluster}: both standbys are streaming",
    )
    verify(
        resource("cluster", cluster).get("status", {}).get("readyInstances") == 3,
        f"{cluster}: all three database instances are ready",
    )


def check_bank(cluster: str) -> int:
    step(f"Check balances, account placement and durable receipts: {cluster}")
    verify(
        sql_int(cluster, "SELECT COUNT(*) FROM accounts") == EXPECTED_ACCOUNTS,
        f"{cluster}: expected number of accounts exists",
    )
    start, end = SHARD_BOUNDS[cluster]
    invalid_rows = {
        "all accounts belong to this shard": (
            "accounts WHERE NOT (CASE WHEN account_id ~ '^A[0-9]{4}$' THEN "
            f"substring(account_id FROM 2)::integer BETWEEN {start} AND {end} ELSE FALSE END)"
        ),
        "completed receipts have durable responses": (
            "request_receipts WHERE status='COMPLETED' AND "
            "(response_http_status IS NULL OR response_payload IS NULL)"
        ),
        "participant outcomes have valid states": (
            "participant_outcomes WHERE outcome NOT IN ('COMMITTED', 'ABORTED')"
        ),
        "no negative account balances": "accounts WHERE balance_minor < 0",
    }
    for message, condition in invalid_rows.items():
        verify_zero(
            cluster, f"SELECT COUNT(*) FROM {condition}", f"{cluster}: {message}"
        )
    amount = sql_int(cluster, "SELECT COALESCE(SUM(balance_minor), 0) FROM accounts")
    verify(amount >= 0, f"{cluster}: money total is non-negative ({amount})")
    return amount


def check_coordinator() -> None:
    step("Check durable 2PC decisions and acknowledgments")
    verify_zero(
        "db-coordinator",
        "SELECT COUNT(*) FROM distributed_transactions WHERE status='COMPLETED' AND decision IS NULL",
        "Completed transactions always have a durable decision",
    )
    verify_zero(
        "db-coordinator",
        "SELECT COUNT(*) FROM distributed_transactions t "
        "WHERE t.status='COMPLETED' AND ((SELECT COUNT(*) FROM transaction_participants p "
        "WHERE p.transaction_id=t.transaction_id) <> 2 OR EXISTS ("
        "SELECT 1 FROM transaction_participants p WHERE p.transaction_id=t.transaction_id "
        "AND p.decision_ack_at IS NULL))",
        "Completed transactions have participant acknowledgments",
    )
    counts = sql(
        "db-coordinator",
        "SELECT status || ':' || COUNT(*)::text "
        "FROM distributed_transactions GROUP BY status ORDER BY status",
    )
    print(f"  Transaction state counts: {counts or 'no transactions yet'}", flush=True)
    if sql_int(
        "db-coordinator",
        "SELECT COUNT(*) FROM distributed_transactions WHERE status <> 'COMPLETED'",
    ):
        print(
            "  NOTE: unresolved transactions are not counted as successes", flush=True
        )


def check_gateway() -> None:
    step("Check Gateway availability and shard-aware balance reads")
    with client() as http:
        verify(http.get("/health/ready").status_code == 200, "Gateway is reachable")
        for account in ("A0500", "A1500"):
            response = http.get(f"/v1/accounts/{account}/balance")
            verify(response.status_code == 200, f"{account}: balance request succeeded")
            verify(
                int(response.json()["balance_minor"]) == balance(account),
                f"{account}: Gateway balance matches PostgreSQL",
            )


def run_checks() -> int:
    print("\nASSIGNMENT 3 - LIVE PREFLIGHT & DATABASE AUDIT", flush=True)
    for app, required in APPLICATION_REPLICAS.items():
        verify(
            len(ready_pods(f"app={app}")) >= required,
            f"{app}: at least {required} ready application Pod(s)",
        )
    for cluster in DATABASES:
        check_database(cluster)
    shard_total = sum(check_bank(cluster) for cluster in BANK_DATABASES)
    check_coordinator()
    verify(total_money() == shard_total, "Whole-system total matches both shards")
    check_gateway()
    finish()
    return 0


def main() -> int:
    try:
        return run_checks()
    except (AssertionError, RuntimeError, ValueError, OSError) as exc:
        print(f"\nPREFLIGHT FAILED: {exc}", flush=True)
        return 1
