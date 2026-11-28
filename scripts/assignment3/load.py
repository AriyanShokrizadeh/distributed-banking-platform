"""Generate deposits during failures and audit their durable database effects.

An HTTP timeout has an unknown outcome, not necessarily a failed transaction.
"""

import json
import math
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path
from uuid import UUID, uuid4

import httpx

from scripts.assignment3.cluster import balance, receipt_count, shard_database
from scripts.assignment3.demo_utils import account_request, client, verify
from scripts.common import TEMPORARY_HTTP_CODES

ACCOUNTS = tuple(f"A{number:04d}" for number in range(930, 938))


@dataclass(slots=True)
class LoadResults:
    account: str
    attempted: list[UUID] = field(default_factory=list)
    acknowledged: list[UUID] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)


def _worker(
    account: str, stop: threading.Event, pause: float, record_events: bool = False
) -> LoadResults:
    results = LoadResults(account)
    with client() as http:
        while not stop.is_set():
            key = uuid4()
            results.attempted.append(key)
            started = time.time()
            status = "transport-error"
            try:
                response = account_request(http, account, "deposits", 1, key)
                status = response.status_code
                if response.status_code == 200:
                    results.acknowledged.append(key)
                elif response.status_code not in TEMPORARY_HTTP_CODES:
                    results.errors.append(str(response.status_code))
            except httpx.RequestError:
                pass
            if record_events:
                results.events.append(
                    {
                        "key": str(key),
                        "started": started,
                        "finished": time.time(),
                        "status": status,
                    }
                )
            stop.wait(pause)
    return results


def _verify_results(before: dict[str, int], results: list[LoadResults]) -> None:
    attempted = [key for result in results for key in result.attempted]
    errors = [error for result in results for error in result.errors]
    verify(bool(attempted), "Load requests were sent")
    verify(
        all(result.account in before for result in results),
        "Every load account has a baseline balance",
    )
    verify(len(set(attempted)) == len(attempted), "Load request IDs are unique")
    verify(not errors, f"No unexpected HTTP statuses: {errors[:5]}")

    stored = acknowledged = 0
    for account, initial in before.items():
        workers = [result for result in results if result.account == account]
        keys = [key for result in workers for key in result.attempted]
        confirmed = [key for result in workers for key in result.acknowledged]
        database = shard_database(account)
        count = receipt_count(database, keys)
        verify(
            len(set(confirmed)) == len(confirmed)
            and set(confirmed) <= set(keys)
            and receipt_count(database, confirmed) == len(confirmed),
            f"{account}: every acknowledged write is durable",
        )
        verify(
            0 <= count <= len(keys) and balance(account) - initial == count,
            f"{account}: balance increase matches durable receipts",
        )
        stored += count
        acknowledged += len(confirmed)

    print(
        f"  Requests: {len(attempted)}; acknowledged: {acknowledged}; receipts: {stored}",
        flush=True,
    )


def run_load(
    action: Callable[[], None],
    workers: int = 16,
    pause: float = 0.02,
    journal: Path | None = None,
    *,
    accounts: tuple[str, ...] = ACCOUNTS,
    settle: Callable[[list[LoadResults]], None] | None = None,
) -> list[LoadResults]:
    """Run an action with concurrent deposits and verify PostgreSQL afterward."""
    if not accounts or len(set(accounts)) != len(accounts) or workers < 1:
        raise ValueError("Expected distinct load accounts and positive worker count")
    before = {account: balance(account) for account in accounts}
    stop = threading.Event()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        jobs = [
            pool.submit(
                _worker, accounts[i % len(accounts)], stop, pause, journal is not None
            )
            for i in range(workers)
        ]
        try:
            time.sleep(1)  # Establish traffic before injecting the failure.
            action()
        finally:
            stop.set()
            results = [job.result() for job in jobs]
            if journal is not None:
                journal.parent.mkdir(parents=True, exist_ok=True)
                with journal.open("x", encoding="utf-8") as stream:
                    json.dump(
                        {
                            "before": before,
                            "workers": [asdict(result) for result in results],
                        },
                        stream,
                        default=str,
                        indent=2,
                    )
                print(f"Request journal: {journal}", flush=True)

    if settle is not None:
        verify(
            not any(result.errors for result in results),
            "No unexpected statuses before replay",
        )
        settle(results)
    _verify_results(before, results)
    return results


def phase_metrics(results: list[LoadResults], start: float, end: float) -> dict:
    """Attribute completed requests to windows by their completion timestamp."""
    if end <= start:
        raise ValueError("Expected a positive measurement window")
    events = [
        event
        for result in results
        for event in result.events
        if start <= event["finished"] < end
    ]
    latencies = sorted((e["finished"] - e["started"]) * 1000 for e in events)
    count = len(events)
    success = sum(e["status"] == 200 for e in events)
    return {
        "seconds": round(end - start, 3),
        "completed_requests": count,
        "successful_requests": success,
        "requests_per_second": round(count / (end - start), 3),
        "successful_per_second": round(success / (end - start), 3),
        "mean_latency_ms": round(sum(latencies) / count, 3) if count else None,
        "p95_latency_ms": (
            round(latencies[math.ceil(0.95 * count) - 1], 3) if count else None
        ),
        "error_rate": (count - success) / count if count else None,
    }
