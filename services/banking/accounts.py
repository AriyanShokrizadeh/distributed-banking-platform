"""Local banking operations: balances, deposits, withdrawals and transfers."""

from uuid import UUID, uuid4

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from services.banking.receipts import AccountCursor, execute_once
from shared.api import Result, error
from shared.contracts import (
    MAX_BIGINT,
    balance_limits,
    transfer_payload,
    validate_amount,
)


def account_not_found(account_id: str) -> Result:
    return error("ACCOUNT_NOT_FOUND", f"Account {account_id} does not exist", 404)


def update_balance(cursor: AccountCursor, account_id: str, delta: int) -> int | None:
    """Update a balance only when its result fits the allowed range."""
    lower, upper = balance_limits(delta)
    row = cursor.execute(
        """
        UPDATE accounts SET balance_minor = balance_minor + %s
        WHERE account_id = %s AND balance_minor BETWEEN %s AND %s
        RETURNING balance_minor
        """,
        (delta, account_id, lower, upper),
    ).fetchone()
    return row["balance_minor"] if row else None


def read_balance(pool: ConnectionPool, account_id: str) -> Result:
    with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
        row = cursor.execute(
            "SELECT balance_minor FROM accounts WHERE account_id = %s",
            (account_id,),
        ).fetchone()

    if row is None:
        return account_not_found(account_id)
    return Result(
        200,
        {"account_id": account_id, "balance_minor": row["balance_minor"]},
    )


def balance_change_error(cursor: AccountCursor, account_id: str, delta: int) -> Result:
    """Explain why an atomic UPDATE did not change an account."""
    exists = cursor.execute(
        "SELECT 1 FROM accounts WHERE account_id = %s",
        (account_id,),
    ).fetchone()
    if exists is None:
        return account_not_found(account_id)
    if delta > 0:
        return error("BALANCE_OVERFLOW", "Balance would exceed BIGINT range", 409)
    return error("INSUFFICIENT_FUNDS", "Insufficient available balance", 409)


def change_balance(
    pool: ConnectionPool,
    account_id: str,
    amount_minor: int,
    key: UUID,
    kind: str,
) -> Result:
    if kind not in {"DEPOSIT", "WITHDRAW"}:
        raise ValueError("Unknown balance operation")
    validate_amount(amount_minor)
    delta = amount_minor if kind == "DEPOSIT" else -amount_minor

    def mutate(cursor: AccountCursor) -> Result:
        balance = update_balance(cursor, account_id, delta)
        if balance is not None:
            return Result(
                200,
                {"account_id": account_id, "balance_minor": balance, "operation": kind},
            )

        return balance_change_error(cursor, account_id, delta)

    return execute_once(
        pool,
        key,
        kind,
        {"account_id": account_id, "amount_minor": amount_minor},
        mutate,
    )


def apply_local_transfer(
    cursor: AccountCursor,
    source: str,
    destination: str,
    amount_minor: int,
) -> UUID:
    """Apply both balance changes and ledger entries in one SQL transaction."""
    transaction_id = uuid4()
    changes = ((source, -amount_minor), (destination, amount_minor))

    cursor.executemany(
        "UPDATE accounts SET balance_minor = balance_minor + %s WHERE account_id = %s",
        [(delta, account_id) for account_id, delta in changes],
    )

    cursor.executemany(
        """
        INSERT INTO transfer_entries(transaction_id, account_id, delta_minor)
        VALUES (%s, %s, %s)
        """,
        [(transaction_id, account_id, delta) for account_id, delta in changes],
    )
    return transaction_id


def local_transfer(
    pool: ConnectionPool,
    source: str,
    destination: str,
    amount_minor: int,
    key: UUID,
) -> Result:
    validate_amount(amount_minor)

    def mutate(cursor: AccountCursor) -> Result:
        if source == destination:
            return error("SAME_ACCOUNT", "Source and destination must differ", 422)

        # One query locks both accounts in a consistent order.
        rows = cursor.execute(
            """
            SELECT account_id, balance_minor FROM accounts
            WHERE account_id = ANY(%s) ORDER BY account_id FOR UPDATE
            """,
            ([source, destination],),
        ).fetchall()
        balances = {row["account_id"]: row["balance_minor"] for row in rows}
        for account_id in sorted((source, destination)):
            if account_id not in balances:
                return account_not_found(account_id)

        if balances[source] < amount_minor:
            return error("INSUFFICIENT_FUNDS", "Insufficient available balance", 409)
        if balances[destination] > MAX_BIGINT - amount_minor:
            return error("BALANCE_OVERFLOW", "Destination balance would overflow", 409)

        transaction_id = apply_local_transfer(cursor, source, destination, amount_minor)
        return Result(
            200,
            {
                "transaction_id": str(transaction_id),
                "status": "COMPLETED",
                "decision": "COMMIT",
                **transfer_payload(source, destination, amount_minor),
            },
        )

    return execute_once(
        pool,
        key,
        "LOCAL_TRANSFER",
        transfer_payload(source, destination, amount_minor),
        mutate,
    )
