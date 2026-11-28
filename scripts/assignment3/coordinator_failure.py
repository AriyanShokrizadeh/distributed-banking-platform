"""Assignment 3: Coordinator interruption and transaction recovery."""

from uuid import UUID, uuid4

import httpx

from scripts.assignment3.cluster import (
    balance,
    kubectl,
    ready_pods,
    sql,
    sql_int,
    wait_rollout,
)
from scripts.assignment3.demo_utils import (
    client,
    finish,
    step,
    title,
    transaction_id,
    verify,
    verify_committed_transfer,
    wait_until,
)
from scripts.common import transfer as submit_transfer_request

SOURCE = "A0955"
TARGET = "A1955"
COORDINATOR_AMOUNT = 9

FAULTS: tuple[str, ...] = (
    "CRASH_AFTER_PREPARED_ONCE",
    "CRASH_AFTER_COMMIT_ONCE",
)


def coordinator_pod() -> dict | None:
    pods = ready_pods("app=coordinator")
    return pods[0] if len(pods) == 1 else None


def wait_for_coordinator() -> dict:
    wait_rollout("coordinator")
    return wait_until(coordinator_pod, seconds=120)


def restart_count(pod: dict) -> int:
    return sum(
        container.get("restartCount", 0)
        for container in pod.get("status", {}).get("containerStatuses", [])
    )


def submit_transfer(key: UUID) -> None:
    """Submit a transfer and leave uncertain outcomes to recovery."""
    with client() as http:
        try:
            response = submit_transfer_request(
                http,
                SOURCE,
                TARGET,
                COORDINATOR_AMOUNT,
                key,
            )
        except httpx.RequestError:
            print(
                "  Client outcome unknown; checking the durable transaction log",
                flush=True,
            )
            return

        verify(
            response.status_code in (200, 202, 503, 504),
            f"Gateway returned HTTP {response.status_code}: {response.text}",
        )


def wait_for_restart(original: dict) -> None:
    old_name = original["metadata"]["name"]
    old_restarts = restart_count(original)

    def restarted() -> bool:
        current = coordinator_pod()

        return bool(
            current
            and (
                current["metadata"]["name"] != old_name
                or restart_count(current) > old_restarts
            )
        )

    wait_until(restarted, seconds=180)
    verify(True, "Coordinator restarted after the injected crash")


def check_recovered_transfer(
    key: UUID,
    before: tuple[int, int],
) -> None:
    step("Check recovery and durable transaction outcomes")

    txid = wait_until(
        lambda: transaction_id(key),
        seconds=60,
    )

    verify_committed_transfer(txid)

    expected = (
        before[0] - COORDINATOR_AMOUNT,
        before[1] + COORDINATOR_AMOUNT,
    )

    verify(
        (balance(SOURCE), balance(TARGET)) == expected,
        "Neither money loss nor duplicate transfer",
    )


def disable_fault_injection() -> None:
    kubectl(
        "set",
        "env",
        "deployment/coordinator",
        *(f"{fault}-" for fault in FAULTS),
    )

    wait_for_coordinator()


def crash_and_recover(fault: str) -> None:
    wait_for_coordinator()
    verify(True, "Use the single core coordinator")

    before = balance(SOURCE), balance(TARGET)
    key = uuid4()

    step(f"Arm one-time crash: {fault}")

    disable_fault_injection()

    sql(
        "db-coordinator",
        f"DELETE FROM fault_injections WHERE name='{fault}'",
    )

    try:
        kubectl(
            "set",
            "env",
            "deployment/coordinator",
            f"{fault}=1",
        )

        original = wait_for_coordinator()

        submit_transfer(key)

        wait_until(
            lambda: sql_int(
                "db-coordinator",
                f"SELECT COUNT(*) FROM fault_injections " f"WHERE name='{fault}'",
            )
            == 1,
            seconds=120,
        )

        verify(True, "Crash checkpoint was saved in PostgreSQL")

        wait_for_restart(original)
        check_recovered_transfer(key, before)

    finally:
        step("Disable fault injection")
        disable_fault_injection()


def coordinator_failure() -> None:
    title(4, "Coordinator interruption before and after durable decision")

    for fault in FAULTS:
        crash_and_recover(fault)

    finish()
