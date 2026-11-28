"""Helpers shared by Assignment 2 and Assignment 3 checks."""

import os
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, TypeVar
from uuid import UUID, uuid4

import httpx

from scripts.polling import poll as poll

ROOT = Path(__file__).resolve().parents[1]
GATEWAY_URL = os.getenv("GATEWAY_URL", "http://127.0.0.1:8000")
TEMPORARY_HTTP_CODES = (502, 503, 504)


def psql_args(database: str, user: str, query: str) -> tuple[str, ...]:
    """Run psql non-interactively and stop on the first SQL error."""
    return (
        "psql",
        "-X",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        user,
        "-d",
        database,
        "-tA",
        "-c",
        query,
    )


def title(number: int, name: str) -> None:
    print(f"\nExperiment {number}: {name}", flush=True)


def step(message: str) -> None:
    print(f"\n> {message}", flush=True)


def check(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)
    print(f"  PASS: {message}")


def finish() -> None:
    print("\nALL CHECKS PASSED", flush=True)


def client(timeout: float | httpx.Timeout = 15) -> httpx.Client:
    return httpx.Client(base_url=GATEWAY_URL, timeout=timeout)


T = TypeVar("T")
R = TypeVar("R")


def parallel_map(action: Callable[[T], R], jobs: Iterable[T], workers: int) -> list[R]:
    """Run independent requests concurrently and preserve input order."""
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(action, jobs))


def balance(http: httpx.Client, account: str) -> int:
    response = http.get(f"/v1/accounts/{account}/balance")
    response.raise_for_status()
    return int(response.json()["balance_minor"])


def balances(http: httpx.Client, first: str, second: str) -> tuple[int, int]:
    return balance(http, first), balance(http, second)


def check_balances(
    http: httpx.Client, accounts: tuple[str, str], expected: tuple[int, int]
) -> None:
    actual = balances(http, *accounts)
    print(f"  Actual: {actual}; expected: {expected}")
    check(actual == expected, "Account balances match")


def post(
    http: httpx.Client,
    path: str,
    data: dict[str, str | int],
    key: UUID | None = None,
) -> httpx.Response:
    return http.post(
        path,
        json=data,
        headers={"Idempotency-Key": str(key or uuid4())},
    )


def transfer(
    http: httpx.Client,
    source: str,
    destination: str,
    amount: int,
    key: UUID | None = None,
) -> httpx.Response:
    return post(
        http,
        "/v1/transfers",
        {
            "source_account": source,
            "destination_account": destination,
            "amount_minor": amount,
        },
        key,
    )


def account_request(
    http: httpx.Client,
    account: str,
    operation: str,
    amount: int,
    key: UUID | None = None,
) -> httpx.Response:
    return post(
        http, f"/v1/accounts/{account}/{operation}", {"amount_minor": amount}, key
    )


def transaction_status(
    http: httpx.Client,
    transaction_id: str,
    *,
    temporary_codes: tuple[int, ...],
    timeout: float | None = None,
) -> dict | None:
    path = f"/v1/transactions/{transaction_id}"
    if timeout is None:
        response = http.get(path)
    else:
        response = http.get(path, timeout=timeout)
    if response.status_code == 200:
        record = response.json()
        return record if record["status"] == "COMPLETED" else None
    if response.status_code not in temporary_codes:
        response.raise_for_status()
    return None


def wait_for_transaction(
    http: httpx.Client, transaction_id: str, timeout: float = 120
) -> dict[str, Any]:
    return poll(
        lambda: transaction_status(
            http, transaction_id, temporary_codes=TEMPORARY_HTTP_CODES, timeout=5
        ),
        timeout,
        retry_errors=(httpx.RequestError,),
        message=f"Transaction {transaction_id} did not finish",
    )


def completed_transfer(
    http: httpx.Client, source: str, destination: str, amount: int, timeout: float = 120
) -> dict[str, Any]:
    response = transfer(http, source, destination, amount)
    response.raise_for_status()
    return wait_for_transaction(http, response.json()["transaction_id"], timeout)


def decision_confirmed(result: dict[str, Any], decision: str) -> bool:
    """A final 2PC decision requires two explicit acknowledgments."""
    participants = result.get("participants")
    return (
        decision in {"COMMIT", "ABORT"}
        and result.get("status") == "COMPLETED"
        and result.get("decision") == decision
        and isinstance(participants, list)
        and len(participants) == 2
        and all(
            isinstance(p, dict) and p.get("decision_acknowledged") is True
            for p in participants
        )
    )


def require_decision(result: dict[str, Any], decision: str) -> None:
    if not decision_confirmed(result, decision):
        raise RuntimeError(f"Unexpected {decision} decision: {result}")
