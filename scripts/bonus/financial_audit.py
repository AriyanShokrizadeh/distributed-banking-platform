"""Shared worker-failure transfer workload and durable financial audit."""

import json
import threading
import time
from collections import Counter
from pathlib import Path
from uuid import UUID, uuid4

import httpx

from scripts.assignment3 import cluster
from scripts.assignment3.demo_utils import client, transaction_id, verify, wait_until
from scripts.bonus import backup
from scripts.common import TEMPORARY_HTTP_CODES, transfer

SOURCE, TARGET = "A0956", "A1956"
AMOUNT = 1


def transfer_load(
    stop: threading.Event, journal: Path, accepted: threading.Event | None = None
) -> list[dict]:
    events = []
    with client() as http, journal.open("x", encoding="utf-8") as stream:
        while not stop.is_set():
            key = uuid4()
            event = {"key": str(key), "started": time.time()}
            # Persist intent before transmission on the independent host.
            stream.write(json.dumps({"intent": event}) + "\n")
            stream.flush()
            status = "transport-error"
            try:
                response = transfer(http, SOURCE, TARGET, AMOUNT, key)
                status = response.status_code
                if status in (200, 202):
                    payload = response.json()
                    event["transaction_id"] = str(UUID(payload["transaction_id"]))
                    event["decision"] = payload.get("decision")
                    event["completed"] = payload.get("status") == "COMPLETED"
            except httpx.RequestError:
                pass
            event.update(status=status, finished=time.time())
            stream.write(json.dumps({"result": event}) + "\n")
            stream.flush()
            events.append(event)
            if accepted is not None and status in (200, 202):
                accepted.set()
            stop.wait(0.5)
    return events


def audit_transfers(events: list[dict], before: tuple[int, int]) -> None:
    verify(bool(events), "Cross-shard requests were sent")
    # Acknowledged success must exist before any retry is sent.
    for event in events:
        key = UUID(event["key"])
        if event["status"] in (200, 202):
            txid = transaction_id(key)
            verify(
                txid == event["transaction_id"],
                f"Acknowledged transaction {key} survived",
            )
            if event.get("decision"):
                verify(
                    cluster.sql(
                        "db-coordinator",
                        f"SELECT decision FROM distributed_transactions WHERE transaction_id='{UUID(txid)}'",
                    )
                    == event["decision"],
                    "Acknowledged decision survived",
                )
    commits = 0
    with client() as http:
        for event in events:
            key = UUID(event["key"])
            verify(
                event["status"] in (200, 202, "transport-error", *TEMPORARY_HTTP_CODES),
                "Expected HTTP outcome",
            )
            # Unknown requests without a durable ID are retried using the original key.
            if not transaction_id(key):

                def submit():
                    response = transfer(http, SOURCE, TARGET, AMOUNT, key)
                    if response.status_code in (200, 202):
                        return transaction_id(key)
                    if response.status_code not in TEMPORARY_HTTP_CODES:
                        raise AssertionError(
                            f"Unexpected transfer status: {response.status_code}"
                        )
                    return None

                wait_until(submit, seconds=180, interval=3)
            txid = UUID(wait_until(lambda: transaction_id(key), seconds=180))
            decision = wait_until(
                lambda: cluster.sql(
                    "db-coordinator",
                    f"SELECT decision FROM distributed_transactions WHERE transaction_id='{txid}' AND status='COMPLETED'",
                ),
                seconds=300,
            )
            verify(decision in ("COMMIT", "ABORT"), f"{txid}: durable final decision")
            if event.get("decision"):
                verify(decision == event["decision"], "Acknowledged decision unchanged")
            verify(
                cluster.sql_int(
                    "db-coordinator",
                    f"SELECT count(*) FROM transaction_participants WHERE transaction_id='{txid}' AND decision_ack_at IS NOT NULL",
                )
                == 2,
                f"{txid}: both participant acknowledgments recorded",
            )
            expected = "COMMITTED" if decision == "COMMIT" else "ABORTED"
            for db, account, delta in (
                ("db-a", SOURCE, -AMOUNT),
                ("db-b", TARGET, AMOUNT),
            ):
                verify(
                    cluster.sql(
                        db,
                        f"SELECT outcome FROM participant_outcomes WHERE transaction_id='{txid}'",
                    )
                    == expected,
                    f"{db}: outcome agrees with Coordinator",
                )
                entries = cluster.sql(
                    db,
                    f"SELECT account_id, delta_minor FROM transfer_entries WHERE transaction_id='{txid}'",
                )
                verify(
                    entries == (f"{account}|{delta}" if decision == "COMMIT" else ""),
                    f"{db}: exactly the expected ledger effect",
                )
            commits += decision == "COMMIT"
    verify(
        (cluster.balance(SOURCE), cluster.balance(TARGET))
        == (before[0] - commits * AMOUNT, before[1] + commits * AMOUNT),
        "Transfer balances reflect exactly one effect per COMMIT",
    )


def historical_rows() -> dict[str, Counter]:
    """Snapshot immutable financial records; account changes are audited separately."""
    result = {}
    for db, tables in backup.TABLES.items():
        for table in tables:
            if table == "accounts":
                continue
            rows = cluster.sql(
                db,
                f"SET TIME ZONE 'UTC'; SELECT md5(to_jsonb(t)::text) FROM public.{table} t",
            )
            result[f"{db}/{table}"] = Counter(
                row for row in rows.splitlines() if len(row) == 32
            )
    return result


def account_snapshot() -> dict[str, int]:
    result = {}
    for db in cluster.BANK_DATABASES:
        for row in cluster.sql(
            db, "SELECT account_id, balance_minor FROM accounts"
        ).splitlines():
            account, balance = row.split("|")
            if account in result:
                raise AssertionError(f"Duplicate account: {account}")
            result[account] = int(balance)
    return result


def audit_history(
    historical: dict[str, Counter], original_accounts: dict[str, int], changed: set[str]
) -> None:
    """Prove preexisting financial records and all untouched accounts survive."""
    current_history = historical_rows()
    for table, records in historical.items():
        verify(
            not (records - current_history[table]),
            f"{table}: preexisting financial rows preserved",
        )
    current_accounts = account_snapshot()
    verify(
        set(current_accounts) == set(original_accounts),
        "All original accounts preserved",
    )
    untouched = set(original_accounts) - changed
    verify(
        all(current_accounts[a] == original_accounts[a] for a in untouched),
        "Every untouched account unchanged",
    )
