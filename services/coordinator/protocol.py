"""Durable two-phase commit protocol and crash recovery.

A decision is committed to the Coordinator database *before* sending COMMIT or
ABORT to participants. Replayed messages are safe after a process restart.
"""

import logging
import os
from typing import Any
from uuid import UUID

import httpx
from psycopg import Connection
from psycopg.rows import TupleRow

from services.coordinator import store
from services.coordinator.state_machine import prepare_instruction, recovery_action
from services.coordinator.store import DatabasePool
from shared.auth import internal_headers
from shared.database import advisory_lock, confirm_durability
from shared.two_phase import DECISION_OUTCOME

logger = logging.getLogger("banking.coordinator")


def pause_prepared() -> bool:
    """Explicit lab-only checkpoint for the database failover experiment."""
    return os.getenv("DEMO_PAUSE_PREPARED") == "1"


class TwoPhaseProtocol:
    """Resolve the persisted state of a transaction one step at a time."""

    def __init__(
        self, pool: DatabasePool, endpoints: dict[str, list[str]], token: str
    ) -> None:
        self.pool = pool
        self.endpoints = endpoints
        self.client = httpx.Client(
            timeout=httpx.Timeout(22.0, connect=1.5),
            headers=internal_headers(token),
        )

    def close(self) -> None:
        self.client.close()

    def post_participant(
        self,
        shard: str,
        path: str,
        payload: dict[str, Any],
    ) -> dict[str, Any] | None:
        """Try replicas in order; treat protocol conflicts as terminal responses."""
        for url in self.endpoints[shard]:
            try:
                response = self.client.post(url + path, json=payload)
                if response.status_code == 200:
                    reply = response.json()
                    if not isinstance(reply, dict):
                        logger.warning(
                            "Invalid participant response: shard=%s path=%s",
                            shard,
                            path,
                        )
                        continue
                    return reply
                if response.status_code in (409, 422):
                    logger.error(
                        "Protocol conflict: shard=%s path=%s status=%s",
                        shard,
                        path,
                        response.status_code,
                    )
                    return {"vote": "CONFLICT"}
                logger.warning(
                    "Participant %s returned HTTP %s", url, response.status_code
                )
            except (httpx.HTTPError, ValueError):
                logger.warning("Participant %s unavailable", url)
        return None

    def fault_once(self, conn: Connection[TupleRow], label: str) -> None:
        """Demo-only: exit once after a durable recovery checkpoint."""
        if os.getenv(label) == "1" and store.first_fault(conn, label):
            os._exit(71)

    def resolve(self, txid: UUID) -> None:
        """Continue from saved state; never assume an HTTP request succeeded."""
        with (
            self.pool.connection() as conn,
            advisory_lock(conn, "coordinator", txid, wait=False) as acquired,
        ):
            if not acquired:
                return
            transaction = store.read_transaction(conn, txid)
            if transaction is None:
                return

            action = recovery_action(transaction["status"], transaction["decision"])
            if action == "DONE":
                return
            if action in ("DRIVE_COMMIT", "DRIVE_ABORT"):
                confirm_durability(conn)
                self.complete_decided(conn, transaction)
                return
            if action == "DECIDE_COMMIT":
                if pause_prepared():
                    return
                self.decide_commit(conn, txid)
            else:
                self.prepare(conn, transaction)

            decided = store.read_transaction(conn, txid)
            if decided is not None and decided["decision"] is not None:
                self.complete_decided(conn, decided)

    def _collect_prepare_votes(
        self, conn: Connection[TupleRow], transaction: dict[str, Any]
    ) -> bool:
        """Persist each YES vote; stop immediately on a NO or uncertain reply."""
        txid = transaction["transaction_id"]
        shards = sorted((transaction["source_shard"], transaction["destination_shard"]))

        for shard in shards:
            conn.execute("SELECT 1")  # Fail closed if the lock session was lost.
            instruction = prepare_instruction(transaction, shard)
            reply = self.post_participant(shard, "/internal/2pc/prepare", instruction)
            if reply is None or reply.get("vote") != "YES":
                return False
            store.record_prepare_ack(conn, txid, shard)
        return True

    def prepare(self, conn: Connection[TupleRow], transaction: dict[str, Any]) -> None:
        """Collect both YES votes; otherwise durably decide ABORT."""
        txid = transaction["transaction_id"]
        store.set_status(conn, txid, "PREPARING")

        if not self._collect_prepare_votes(conn, transaction):
            store.record_decision(conn, txid, "ABORT")
            return

        store.set_status(conn, txid, "PREPARED")
        self.fault_once(conn, "CRASH_AFTER_PREPARED_ONCE")
        if not pause_prepared():
            self.decide_commit(conn, txid)

    def decide_commit(self, conn: Connection[TupleRow], txid: UUID) -> None:
        """Persist COMMIT before notifying any participant."""
        store.record_decision(conn, txid, "COMMIT")
        self.fault_once(conn, "CRASH_AFTER_COMMIT_ONCE")

    def complete_decided(
        self, conn: Connection[TupleRow], transaction: dict[str, Any]
    ) -> None:
        """Replay a durable COMMIT/ABORT until both participants acknowledge."""
        decision = transaction["decision"]
        expected = DECISION_OUTCOME.get(decision)
        if expected is None:
            raise ValueError("Transaction has no final decision")

        txid = transaction["transaction_id"]
        path = f"/internal/2pc/{decision.lower()}"
        payload = {
            "transaction_id": str(txid),
            "request_hash": transaction["request_hash"],
        }

        for participant in transaction["participants"]:
            if participant["decision_ack_at"]:
                continue
            shard = participant["shard_id"]
            conn.execute("SELECT 1")
            reply = self.post_participant(shard, path, payload)
            if reply and reply.get("vote") == "ACK" and reply.get("state") == expected:
                store.record_decision_ack(conn, txid, shard)

        store.complete_if_all_acknowledged(conn, txid)
