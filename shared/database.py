"""PostgreSQL connections and session locks shared by both data services."""

from collections.abc import Generator
from contextlib import contextmanager
from uuid import UUID

from psycopg import Connection, OperationalError
from psycopg.errors import Diagnostic
from psycopg_pool import ConnectionPool

from shared.two_phase import advisory_key


def database_pool(url: str, *, min_size: int = 1, max_size: int = 16) -> ConnectionPool:
    return ConnectionPool(
        url,
        min_size=min_size,
        max_size=max_size,
        timeout=5,
        kwargs={
            "autocommit": True,
            "options": "-c statement_timeout=0 -c synchronous_commit=on",
        },
        open=False,
        check=ConnectionPool.check_connection,
    )


@contextmanager
def advisory_lock(
    conn: Connection, namespace: str, txid: UUID, *, wait: bool = True
) -> Generator[bool, None, None]:
    """Release a session lock even when a message fails."""
    key = advisory_key(namespace, txid)
    command = "pg_advisory_lock" if wait else "pg_try_advisory_lock"
    row = conn.execute(f"SELECT {command}(%s)", (key,)).fetchone()
    if row is None:
        raise RuntimeError("Failed to acquire transaction lock")
    acquired = wait or bool(row[0])
    try:
        yield acquired
    finally:
        if acquired:
            conn.execute("SELECT pg_advisory_unlock(%s)", (key,))


@contextmanager
def replication_guard(conn: Connection) -> Generator[None, None, None]:
    """Do not acknowledge a commit whose synchronous wait was canceled."""
    canceled = False

    def notice(diag: Diagnostic) -> None:
        nonlocal canceled
        message = diag.message_primary or ""
        if diag.source_function == "SyncRepWaitForLSN" or (
            "canceling" in message and "synchronous replication" in message
        ):
            canceled = True

    conn.add_notice_handler(notice)
    try:
        yield
        if canceled:
            raise OperationalError("Synchronous replication outcome uncertain")
    finally:
        conn.remove_notice_handler(notice)


@contextmanager
def durable_transaction(conn: Connection) -> Generator[None, None, None]:
    """Commit without a statement deadline interrupting replication."""
    with replication_guard(conn), conn.transaction():
        conn.execute("SET LOCAL statement_timeout = 0")
        conn.execute("SET LOCAL synchronous_commit = 'on'")
        yield


def confirm_durability(conn: Connection) -> None:
    """Flush a new transactional WAL record after reading a replayed outcome.

    A previous session might have committed locally but lost its replication
    acknowledgment. A synchronous WAL commit covers all earlier WAL on this
    primary, without changing financial rows or requiring another table.
    """
    with durable_transaction(conn):
        conn.execute("SELECT pg_logical_emit_message(true, 'banking', 'replay')")
