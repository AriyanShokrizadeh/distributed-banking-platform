"""Assignment3: App Failure, Db Failure."""

import json
import time
from pathlib import Path
from uuid import UUID, uuid4

import httpx

from scripts.assignment3.cluster import (
    balance,
    kubectl,
    primary,
    ready_pods,
    receipt_count,
    sql_int,
    wait_rollout,
)
from scripts.assignment3.demo_utils import (
    client,
    finish,
    post,
    step,
    title,
    transaction_id,
    verify,
    verify_committed_transfer,
    wait_until,
)
from scripts.assignment3.load import phase_metrics, run_load
from scripts.common import TEMPORARY_HTTP_CODES, transfer


def ready_names() -> set[str]:
    return {pod["metadata"]["name"] for pod in ready_pods("app=bank-a")}


def app_failure() -> None:
    title(1, "Application Pod failure")
    step("Find two healthy Bank A Pods")
    original = ready_names()
    verify(len(original) >= 2, "At least two replicas are ready")
    victim = sorted(original)[0]

    window: dict[str, float] = {}

    def fail_pod() -> None:
        step(f"Delete {victim} while clients send deposits")
        kubectl("delete", "pod", victim, "--wait=false")
        window["start"] = time.time()

        def replaced() -> bool:
            current = ready_names()
            return (
                victim not in current and len(current) >= 2 and bool(current - original)
            )

        wait_until(replaced, seconds=180)
        window["end"] = time.time()
        verify(True, "A new Pod replaced the failed Pod")

    journal = Path("evidence/assignment3") / f"pod-failure-{uuid4().hex[:12]}.json"
    results = run_load(fail_pod, workers=8, journal=journal)
    metrics = phase_metrics(results, window["start"], window["end"])
    report = {"window": window, "metrics": metrics}
    journal.with_name(journal.stem + "-metrics.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8"
    )
    verify(
        metrics["successful_requests"] > 0,
        "Successful replies during Pod replacement",
    )
    finish()


FAILOVER_ACCOUNT = "A0952"
FAILOVER_AMOUNT = 11


def streaming_standbys() -> int:
    return sql_int(
        "db-a", "SELECT COUNT(*) FROM pg_stat_replication WHERE state='streaming'"
    )


def retry_deposit(http: httpx.Client, path: str, key: UUID) -> httpx.Response:
    """Retry temporary failures with the SAME key, never a new deposit."""

    def attempt():
        response = post(http, path, {"amount_minor": FAILOVER_AMOUNT}, key)
        if response.status_code == 200:
            return response
        if response.status_code not in TEMPORARY_HTTP_CODES:
            raise AssertionError(
                f"Unexpected retry response: HTTP {response.status_code}: {response.text[:250]}"
            )
        return None

    return wait_until(attempt, seconds=120)


def db_failure() -> None:
    title(2, "Primary database failure")
    step("Check PostgreSQL replication")
    verify(streaming_standbys() == 2, "Two standbys are streaming")

    before, key = balance(FAILOVER_ACCOUNT), uuid4()
    path = f"/v1/accounts/{FAILOVER_ACCOUNT}/deposits"
    with client() as http:
        first = post(http, path, {"amount_minor": FAILOVER_AMOUNT}, key)
    verify(first.status_code == 200, f"Deposit acknowledged (HTTP {first.status_code})")
    verify(
        balance(FAILOVER_ACCOUNT) == before + FAILOVER_AMOUNT,
        "Deposit exists in PostgreSQL",
    )

    replace_primary()

    step("Verify durability and replay the original request")
    verify(
        balance(FAILOVER_ACCOUNT) == before + FAILOVER_AMOUNT,
        "Acknowledged balance survived failover",
    )
    verify(receipt_count("db-a", [key]) == 1, "Original receipt survived failover")
    with client() as http:
        replay = retry_deposit(http, path, key)
    verify(replay.status_code == 200, "Idempotent retry returned HTTP 200")
    verify(replay.json() == first.json(), "Retry returned the original saved response")
    verify(
        balance(FAILOVER_ACCOUNT) == before + FAILOVER_AMOUNT,
        "Retry did not deposit twice",
    )
    verify(receipt_count("db-a", [key]) == 1, "Exactly one receipt exists")
    prepared_failover()
    finish()


def replace_primary() -> None:
    step("Delete the current Primary Pod")
    old = primary("db-a")
    verify(bool(old), f"Current primary: {old}")
    kubectl("delete", "pod", old, "--wait=false")
    new = wait_until(
        lambda: p if (p := primary("db-a")) and p != old else None, seconds=300
    )
    verify(new != old, f"New primary: {new}")
    wait_until(lambda: streaming_standbys() == 2, seconds=360)
    verify(True, "Both standbys are streaming again")


def prepared_count(database: str, shard: str, txid: UUID) -> int:
    return sql_int(
        database,
        "SELECT COUNT(*) FROM pg_prepared_xacts WHERE "
        f"database=current_database() AND gid LIKE 'bank:{shard}:{txid}:%'",
    )


def prepared_failover() -> None:
    """Hold 2PC at PREPARED, fail the primary, then resume its durable decision."""
    source, target, amount = "A0952", "A1952", 5
    before = balance(source), balance(target)
    verify(
        sql_int(
            "db-coordinator",
            "SELECT COUNT(*) FROM distributed_transactions WHERE status <> 'COMPLETED'",
        )
        == 0,
        "No other unresolved transactions before pausing the coordinator",
    )
    key = uuid4()
    flag = "DEMO_PAUSE_PREPARED"
    step("Hold a cross-shard transfer before the final decision (isolated lab)")
    kubectl("set", "env", "deployment/coordinator", f"{flag}=1")
    try:
        wait_rollout("coordinator")
        with client() as http:
            deadline = time.monotonic() + 60

            while True:
                response = transfer(http, source, target, amount, key)

                if response.status_code not in (502, 503, 504):
                    break

                if time.monotonic() >= deadline:
                    break

                time.sleep(2)

        verify(
            response.status_code == 202,
            f"Transfer accepted and pending: "
            f"HTTP {response.status_code}: {response.text}",
        )
        txid = UUID(wait_until(lambda: transaction_id(key), seconds=60))
        wait_until(
            lambda: sql_int(
                "db-coordinator",
                "SELECT COUNT(*) FROM distributed_transactions WHERE "
                f"transaction_id='{txid}' AND status='PREPARED' AND decision IS NULL",
            )
            == 1,
            seconds=120,
        )

        verify(prepared_count("db-a", "A", txid) == 1, "Source prepared before failure")
        verify(
            prepared_count("db-b", "B", txid) == 1,
            "Destination prepared before failure",
        )
        replace_primary()
        verify(
            prepared_count("db-a", "A", txid) == 1,
            "Prepared transaction survived promotion",
        )
        verify(prepared_count("db-b", "B", txid) == 1, "Destination is still prepared")
    finally:
        kubectl("set", "env", "deployment/coordinator", f"{flag}-")
        wait_rollout("coordinator")

    verify_committed_transfer(str(txid))
    verify(
        (balance(source), balance(target)) == (before[0] - amount, before[1] + amount),
        "Prepared transfer completed exactly once after DB failover",
    )
    for database, shard, account, delta in (
        ("db-a", "A", source, -amount),
        ("db-b", "B", target, amount),
    ):
        verify(
            prepared_count(database, shard, txid) == 0,
            "No unresolved prepared transaction",
        )
        verify(
            sql_int(
                database,
                f"SELECT COUNT(*) FROM transfer_entries WHERE transaction_id='{txid}' "
                f"AND account_id='{account}' AND delta_minor={delta}",
            )
            == 1,
            f"{database}: exactly one matching ledger entry",
        )
