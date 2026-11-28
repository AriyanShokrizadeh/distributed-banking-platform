"""Assignment2: Coordinator Failure."""

from uuid import UUID, uuid4

import httpx

from scripts.assignment2.compose import compose, docker, sql
from scripts.common import (
    balances,
    check,
    check_balances,
    client,
    finish,
    poll,
    require_decision,
    step,
    title,
    transfer,
    wait_for_transaction,
)

FAULTS = {
    "prepared": ("CRASH_AFTER_PREPARED_ONCE", "PREPARED", "NULL"),
    "commit": ("CRASH_AFTER_COMMIT_ONCE", "COMMIT_DECIDED", "COMMIT"),
}


def coordinator_container() -> str:
    container = compose("ps", "-a", "-q", "coordinator")
    if not container:
        raise RuntimeError("Coordinator container not found")
    return container


def wait_for_state(template: str, expected: str, timeout: float) -> None:
    container = coordinator_container()
    poll(
        lambda: docker("inspect", "-f", template, container) == expected,
        timeout,
        message=f"Coordinator did not reach {expected}",
    )


def wait_until_healthy(timeout: float = 45) -> None:
    wait_for_state("{{.State.Health.Status}}", "healthy", timeout)


def wait_for_crash(timeout: float = 45) -> None:
    wait_for_state("{{.State.Status}}:{{.State.ExitCode}}", "exited:71", timeout)


def restart_coordinator(flag: str, enabled: bool) -> None:
    compose(
        "up",
        "-d",
        "--no-deps",
        "--force-recreate",
        "coordinator",
        env={flag: str(int(enabled))},
    )
    wait_until_healthy()


def send_transfer(
    http: httpx.Client, source: str, destination: str, amount: int, key: UUID
) -> None:
    """A network error does not mean the transaction was never recorded."""
    error = ""
    try:
        response = transfer(http, source, destination, amount, key)
        if response.status_code < 500:
            response.raise_for_status()
            return
        error = f"HTTP {response.status_code}: {response.text}"
    except httpx.RequestError as exc:
        error = str(exc)

    transaction_id = sql(
        "db_coordinator",
        f"SELECT transaction_id FROM distributed_transactions WHERE client_request_id = '{key}'",
    )
    if not transaction_id:
        raise RuntimeError(f"Transfer was not recorded by Coordinator: {error}")
    print(f"  Response interrupted; transaction {transaction_id} was recorded")


def verify_crash(request_id: str, point: str) -> str:
    request_id = str(UUID(request_id))
    _, expected_status, expected_decision = FAULTS[point]
    record = sql(
        "db_coordinator",
        "SELECT transaction_id, status, COALESCE(decision, 'NULL') "
        "FROM distributed_transactions "
        f"WHERE client_request_id = '{request_id}'",
    ).split("|")
    if len(record) != 3 or record[1:] != [expected_status, expected_decision]:
        raise RuntimeError(f"Unexpected durable state: {record}")

    transaction_id = str(UUID(record[0]))
    for database in ("db_a", "db_b"):
        prepared = sql(
            database,
            f"SELECT COUNT(*) FROM pg_prepared_xacts WHERE gid LIKE 'bank:%:{transaction_id}:%'",
        )
        check(prepared == "1", f"{database} has its prepared transaction")
    return transaction_id


def coordinator_failure(point: str = "commit") -> None:
    flag = FAULTS[point][0]
    source, destination, amount = "A0920", "A1920", 11
    key = uuid4()

    title(6, "Coordinator crash and recovery")
    with client() as http:
        before = balances(http, source, destination)
        sql("db_coordinator", f"DELETE FROM fault_injections WHERE name = '{flag}'")
        try:
            step(f"Arm fault after {point.upper()} and send a transfer")
            restart_coordinator(flag, enabled=True)
            send_transfer(http, source, destination, amount, key)
            wait_for_crash()
            step("Inspect the durable state while Coordinator is stopped")
            transaction_id = verify_crash(str(key), point)
        finally:
            step("Restart Coordinator with fault injection disabled")
            restart_coordinator(flag, enabled=False)

        result = wait_for_transaction(http, transaction_id, timeout=90)
        require_decision(result, "COMMIT")
        check_balances(
            http, (source, destination), (before[0] - amount, before[1] + amount)
        )
        check(result["status"] == "COMPLETED", "Both participants acknowledged COMMIT")
    finish()
