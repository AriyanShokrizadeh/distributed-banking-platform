"""Readable HTTP, waiting and database checks for Kubernetes experiments."""

import subprocess
from collections.abc import Callable
from typing import TypeVar
from uuid import UUID

import httpx

from scripts.assignment3 import cluster
from scripts.assignment3.cluster import sql
from scripts.common import (
    TEMPORARY_HTTP_CODES,
)
from scripts.common import account_request as submit_account_request
from scripts.common import client as http_client
from scripts.common import (
    decision_confirmed,
)
from scripts.common import finish as finish
from scripts.common import (
    poll,
)
from scripts.common import post as submit_request
from scripts.common import step as step
from scripts.common import title as title
from scripts.common import (
    transaction_status,
)

T = TypeVar("T")


def verify(ok: bool, message: str) -> None:
    print(f"  {'PASS' if ok else 'FAIL'}: {message}", flush=True)
    if not ok:
        raise AssertionError(message)


def client() -> httpx.Client:
    return http_client(timeout=httpx.Timeout(25, connect=3))


def post(http: httpx.Client, path: str, body: dict, key: UUID) -> httpx.Response:
    if key is None:
        raise ValueError("An explicit idempotency key is required")
    return submit_request(http, path, body, key)


def account_request(
    http: httpx.Client, account: str, operation: str, amount: int, key: UUID
) -> httpx.Response:
    if key is None:
        raise ValueError("An explicit idempotency key is required")
    return submit_account_request(http, account, operation, amount, key)


def wait_until(
    action: Callable[[], T | None], seconds: int = 180, interval: float = 2
) -> T:
    """Poll for a truthy result; report the last transient failure on timeout."""
    return poll(
        action,
        seconds,
        interval,
        retry_errors=(
            RuntimeError,
            ValueError,
            httpx.RequestError,
            subprocess.TimeoutExpired,
        ),
        message=f"Timed out after {seconds}s",
        error_type=AssertionError,
    )


def completed_transaction(txid: str, seconds: int = 180) -> dict:
    """Wait for a final transaction status; PENDING is not a success."""

    with client() as http:
        return wait_until(
            lambda: transaction_status(
                http, txid, temporary_codes=(404, *TEMPORARY_HTTP_CODES)
            ),
            seconds=seconds,
        )


def transaction_id(key: UUID) -> str:
    """Look up a persisted transaction by its validated idempotency key."""
    key = UUID(str(key))
    return sql(
        "db-coordinator",
        f"SELECT transaction_id FROM distributed_transactions WHERE client_request_id='{key}'",
    ).strip()


def verify_committed_transfer(txid: str) -> dict:
    """Prove COMMIT from the API, Coordinator and both participant databases."""
    canonical_id = str(UUID(txid))
    record = completed_transaction(canonical_id)
    verify(
        decision_confirmed(record, "COMMIT"),
        f"{canonical_id}: both participants acknowledged COMMIT",
    )
    verify(
        cluster.sql_int(
            "db-coordinator",
            "SELECT COUNT(*) FROM distributed_transactions WHERE "
            f"transaction_id='{canonical_id}' AND status='COMPLETED' AND decision='COMMIT'",
        )
        == 1,
        f"{canonical_id}: Coordinator COMMIT decision is durable",
    )
    for database_name in ("db-a", "db-b"):
        verify(
            cluster.sql_int(
                database_name,
                "SELECT COUNT(*) FROM participant_outcomes WHERE "
                f"transaction_id='{canonical_id}' AND outcome='COMMITTED'",
            )
            == 1,
            f"{canonical_id}: participant outcome is durable in {database_name}",
        )
    return record
