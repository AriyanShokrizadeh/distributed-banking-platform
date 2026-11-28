"""Assignment3: Concurrency."""

from collections import Counter
from uuid import uuid4

from scripts.assignment3.cluster import balance, receipt_count, total_money
from scripts.assignment3.demo_utils import (
    account_request,
    client,
    finish,
    step,
    title,
    transaction_id,
    verify,
    verify_committed_transfer,
)
from scripts.common import parallel_map
from scripts.common import transfer as submit_transfer_request

CONCURRENT_ACCOUNT = "A0953"
PAIRS = [(f"A{n:04d}", f"A{n + 1000:04d}") for n in range(960, 964)]


def concurrent_writes() -> None:
    before = balance(CONCURRENT_ACCOUNT)
    jobs = [("deposits", 3)] * 60 + [("withdrawals", 2)] * 30
    step("Send 90 parallel updates to one account")

    with client() as http:

        def change(job: tuple[str, int]):
            operation, amount = job
            key = uuid4()
            response = account_request(http, CONCURRENT_ACCOUNT, operation, amount, key)
            return response.status_code, key

        results = parallel_map(change, jobs, workers=12)

    verify(all(code == 200 for code, _ in results), "All 90 writes succeeded")
    verify(balance(CONCURRENT_ACCOUNT) == before + 120, "No lost update")
    verify(
        receipt_count("db-a", [key for _, key in results]) == 90,
        "All 90 receipts were stored",
    )


def concurrent_transfers() -> None:
    step("Send independent and overlapping cross-shard transfers in parallel")
    jobs = PAIRS + [PAIRS[0]] * 3
    initial = {account: balance(account) for pair in PAIRS for account in pair}

    with client() as http:

        def transfer(pair: tuple[str, str]) -> str:
            source, target = pair
            key = uuid4()
            print(f"Transfer {source} -> {target}; request_id={key}", flush=True)
            response = submit_transfer_request(http, source, target, 7, key)
            verify(
                response.status_code in (200, 202), "Transfer submission was accepted"
            )
            return transaction_id(key)

        txids = parallel_map(transfer, jobs, workers=4)

    verify(len(set(txids)) == len(jobs) and all(txids), "Unique transaction IDs")
    for txid in txids:
        verify_committed_transfer(txid)

    for (source, target), count in Counter(jobs).items():
        verify(
            balance(source) == initial[source] - 7 * count
            and balance(target) == initial[target] + 7 * count,
            f"Correct transfer: {source} -> {target}",
        )


def concurrency() -> None:
    title(3, "Concurrent transactions")
    before = total_money()
    concurrent_writes()
    concurrent_transfers()
    verify(total_money() == before + 120, "Transfers conserved total money")
    finish()
