"""Assignment3: Repeated Requests."""

from uuid import uuid4

import httpx

from scripts.assignment3.cluster import balance, receipt_count, sql_int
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


def repeated_deposits() -> None:
    account = "A0956"
    before, key = balance(account), uuid4()
    step("Send the same deposit 12 times in parallel")

    with client() as http:

        def deposit(_index: int) -> int:
            return account_request(http, account, "deposits", 17, key).status_code

        responses = parallel_map(deposit, range(12), workers=8)
        verify(
            all(status == 200 for status in responses),
            "All repetitions returned HTTP 200",
        )
        conflict = account_request(http, account, "deposits", 18, key)
        verify(conflict.status_code == 409, "Conflicting deposit payload rejected")
    verify(balance(account) == before + 17, "Deposit applied only once")
    verify(receipt_count("db-a", [key]) == 1, "One durable receipt exists")


def repeated_transfer() -> None:
    step("Submit the same cross-shard transfer eight times in parallel")
    source, target = "A0957", "A1957"
    before = balance(source), balance(target)
    key = uuid4()

    with client() as http:

        def submit(_index: int) -> httpx.Response:
            return submit_transfer_request(http, source, target, 13, key)

        responses = parallel_map(submit, range(8), workers=8)
        verify(
            all(response.status_code in (200, 202) for response in responses),
            "All repeated submissions accepted",
        )
        ids = {response.json()["transaction_id"] for response in responses}
        verify(len(ids) == 1, "Every retry returned the same transaction ID")
        conflict = submit_transfer_request(http, source, target, 14, key)
        verify(conflict.status_code == 409, "Conflicting transfer payload rejected")

    txid = transaction_id(key)
    verify(ids == {txid}, "Response ID matches durable transaction ID")
    verify_committed_transfer(txid)
    verify(
        balance(source) == before[0] - 13 and balance(target) == before[1] + 13,
        "Transfer changed each account only once",
    )
    count = sql_int(
        "db-coordinator",
        f"SELECT COUNT(*) FROM distributed_transactions WHERE client_request_id='{key}'",
    )
    verify(count == 1, "One durable distributed transaction exists")


def repeated_requests() -> None:
    title(7, "Repeated requests / idempotency")
    repeated_deposits()
    repeated_transfer()
    finish()
