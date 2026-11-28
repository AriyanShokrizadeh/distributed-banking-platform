"""Assignment2: Concurrency, Cross Shard."""

from collections import Counter

import httpx

from scripts.assignment2.compose import total_money
from scripts.common import (
    account_request,
    balance,
    balances,
    check,
    client,
    finish,
    parallel_map,
    require_decision,
    step,
    title,
    transfer,
    wait_for_transaction,
)

ACCOUNT = "A0921"
OVERDRAFT_ACCOUNT = "A0926"


def concurrent_updates(http: httpx.Client) -> None:
    step("20 concurrent deposits and withdrawals on the same account")
    before = balance(http, ACCOUNT)
    jobs = [("deposits", 5)] * 10 + [("withdrawals", 3)] * 10
    responses = parallel_map(
        lambda job: account_request(http, ACCOUNT, *job), jobs, workers=8
    )
    for response in responses:
        response.raise_for_status()

    replicas = Counter(r.headers.get("X-Replica-ID", "missing") for r in responses)
    expected = before + 10 * 5 - 10 * 3
    actual = balance(http, ACCOUNT)
    print(
        f"  {ACCOUNT}: {before} -> {actual} (expected {expected}); replicas: {dict(replicas)}"
    )
    check(actual == expected, "No lost updates")
    check(
        "missing" not in replicas and len(replicas) >= 2,
        "Both replicas processed writes",
    )


def concurrent_withdrawals(http: httpx.Client) -> None:
    step("15 concurrent withdrawals: insufficient funds are rejected")
    current = balance(http, OVERDRAFT_ACCOUNT)
    if current != 1000:
        action = "deposits" if current < 1000 else "withdrawals"
        account_request(
            http, OVERDRAFT_ACCOUNT, action, abs(1000 - current)
        ).raise_for_status()

    responses = parallel_map(
        lambda _: account_request(http, OVERDRAFT_ACCOUNT, "withdrawals", 100),
        range(15),
        workers=10,
    )
    codes = Counter(response.status_code for response in responses)
    final_balance = balance(http, OVERDRAFT_ACCOUNT)
    print(f"  Responses: {dict(codes)}; final balance: {final_balance}")
    check(codes == {200: 10, 409: 5}, "Exactly 10 withdrawals succeeded")
    check(final_balance == 0, "Balance never became negative")


def concurrency() -> None:
    title(3, "Concurrent replica operations")
    with client() as http:
        concurrent_updates(http)
        concurrent_withdrawals(http)
    finish()


def cross_shard() -> None:
    title(7, "Concurrent cross-shard transfers")

    source, destination = "A0925", "A1925"
    transfers = [(source, destination, 3)] * 8 + [(destination, source, 2)] * 8

    with client() as http:
        before = balances(http, source, destination)
        total_before = total_money()

        def send(job: tuple[str, str, int]) -> str:
            from_account, to_account, amount = job
            response = transfer(http, from_account, to_account, amount)
            response.raise_for_status()
            return str(response.json()["transaction_id"])

        step(f"Send {len(transfers)} transfers concurrently in both directions")
        transaction_ids = parallel_map(send, transfers, workers=8)

        step("Wait for every 2PC transaction to finish")
        results = [
            wait_for_transaction(http, txid, timeout=180) for txid in transaction_ids
        ]
        decisions = Counter(result["decision"] for result in results)

        expected: dict[str, int] = {
            source: before[0],
            destination: before[1],
        }
        for (from_account, to_account, amount), result in zip(
            transfers, results, strict=True
        ):
            require_decision(result, result["decision"])
            if result["decision"] == "COMMIT":
                expected[from_account] -= amount
                expected[to_account] += amount

        after = balances(http, source, destination)
        expected_balances = (expected[source], expected[destination])

        print(f"  Decisions: {dict(decisions)}")
        print(f"  Before: {before}; after: {after}")
        print(f"  Expected: {expected_balances}")

        check(decisions["COMMIT"] > 0, "At least one transfer committed")
        check(after == expected_balances, "Balances match committed transfers")
        check(sum(after) == sum(before), "Money is conserved across the two accounts")
        check(
            total_money() == total_before,
            "Total money across both shard databases is unchanged",
        )

    finish()
