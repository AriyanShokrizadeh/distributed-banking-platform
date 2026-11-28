"""Protocol unit tests with mocked I/O; a live PostgreSQL test is still required."""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, call
from uuid import uuid4

import pytest

pytest.importorskip("psycopg")
pytest.importorskip("psycopg_pool")

from psycopg import OperationalError

from services.banking import accounts, participant
from services.coordinator import protocol, store
from shared.database import replication_guard
from shared.two_phase import DecisionMessage, PrepareMessage, transfer_hash


@pytest.mark.parametrize(
    ("state", "stored", "decision", "status", "vote"),
    [
        ("UNKNOWN", None, "COMMIT", 409, "UNKNOWN"),
        ("COMMITTED", "a" * 64, "COMMIT", 200, "ACK"),
        ("ABORTED", "a" * 64, "ABORT", 200, "ACK"),
        ("COMMITTED", "a" * 64, "ABORT", 409, "CONFLICT"),
        ("ABORTED", "a" * 64, "COMMIT", 409, "CONFLICT"),
        ("COMMITTED", "b" * 64, "COMMIT", 409, "CONFLICT"),
    ],
)
def test_participant_decision_replay(
    monkeypatch, state, stored, decision, status, vote
):
    message = DecisionMessage(transaction_id=uuid4(), request_hash="a" * 64)
    pool = Mock()
    pool.connection.return_value = nullcontext(Mock())
    monkeypatch.setattr(participant, "advisory_lock", lambda *args: nullcontext(True))
    monkeypatch.setattr(participant, "transaction_state", lambda *args: (state, stored))
    finish = Mock()
    remember_abort = Mock()
    monkeypatch.setattr(participant, "_finish_prepared", finish)
    monkeypatch.setattr(participant, "_remember_abort", remember_abort)
    confirm = Mock()
    monkeypatch.setattr(participant, "confirm_durability", confirm)

    result = participant.decide(pool, "A", message, decision)

    assert result.status_code == status
    assert result.body["vote"] == vote
    finish.assert_not_called()
    remember_abort.assert_not_called()
    assert confirm.call_count == int(vote == "ACK")


def test_commit_ack_requires_matching_state(monkeypatch):
    txid = uuid4()
    engine = protocol.TwoPhaseProtocol(Mock(), {}, "token")
    try:
        monkeypatch.setattr(
            engine,
            "post_participant",
            Mock(
                side_effect=[
                    {"vote": "ACK", "state": "ABORTED"},
                    {"vote": "ACK", "state": "COMMITTED"},
                ]
            ),
        )
        ack = Mock()
        monkeypatch.setattr(store, "record_decision_ack", ack)
        monkeypatch.setattr(store, "complete_if_all_acknowledged", Mock())
        conn = Mock()
        engine.complete_decided(
            conn,
            {
                "transaction_id": txid,
                "decision": "COMMIT",
                "request_hash": transfer_hash("A0001", "A1001", 10),
                "participants": [
                    {"shard_id": "A", "decision_ack_at": None},
                    {"shard_id": "B", "decision_ack_at": None},
                ],
            },
        )
        ack.assert_called_once_with(conn, txid, "B")
    finally:
        engine.close()


def test_local_transfer_same_account_has_no_balance_effect(monkeypatch):
    cursor = Mock()
    monkeypatch.setattr(
        accounts,
        "execute_once",
        lambda pool, key, kind, payload, mutation: mutation(cursor),
    )
    result = accounts.local_transfer(Mock(), "A0001", "A0001", 10, uuid4())
    assert result.status_code == 422
    cursor.execute.assert_not_called()
    cursor.executemany.assert_not_called()


@pytest.mark.parametrize("canceled", [True, False])
def test_replication_warning_is_not_a_success(canceled):
    conn = Mock()
    expectation = pytest.raises(OperationalError) if canceled else nullcontext()
    with expectation:
        with replication_guard(conn):
            handler = conn.add_notice_handler.call_args.args[0]
            handler(
                SimpleNamespace(
                    source_function="SyncRepWaitForLSN" if canceled else "other",
                    message_primary=(
                        "canceling wait for synchronous replication"
                        if canceled
                        else "ordinary notice"
                    ),
                )
            )
    conn.remove_notice_handler.assert_called_once_with(handler)


def test_prepare_clears_statement_timeout_before_finalization(monkeypatch):
    conn = Mock()
    conn.cursor.return_value = nullcontext(Mock())
    monkeypatch.setattr(participant, "update_balance", lambda *_: 100)
    message = PrepareMessage(
        transaction_id=uuid4(),
        request_hash="a" * 64,
        account_id="A0001",
        operation="DEBIT",
        amount_minor=5,
    )
    result = participant.prepare_new(conn, message, "bank:test")
    assert result.body["vote"] == "YES"
    assert conn.execute.call_args_list[-2] == call("SET LOCAL statement_timeout = 0")
    assert "PREPARE TRANSACTION" in repr(conn.execute.call_args_list[-1])


def test_recovery_uses_the_locked_connection(monkeypatch):
    conn = Mock()
    pool = Mock()
    pool.connection.return_value = nullcontext(conn)
    txid = uuid4()
    tx = {"status": "COMMIT_DECIDED", "decision": "COMMIT"}
    monkeypatch.setattr(protocol, "advisory_lock", lambda *_, **__: nullcontext(True))
    read = Mock(return_value=tx)
    monkeypatch.setattr(store, "read_transaction", read)
    confirm = Mock()
    monkeypatch.setattr(protocol, "confirm_durability", confirm)
    engine = protocol.TwoPhaseProtocol(pool, {}, "token")
    try:
        complete = Mock()
        monkeypatch.setattr(engine, "complete_decided", complete)
        engine.resolve(txid)
        pool.connection.assert_called_once_with()
        read.assert_called_once_with(conn, txid)
        confirm.assert_called_once_with(conn)
        complete.assert_called_once_with(conn, tx)
    finally:
        engine.close()


def test_prepared_demo_pause_does_not_decide_commit(monkeypatch):
    conn = Mock()
    pool = Mock()
    pool.connection.return_value = nullcontext(conn)
    txid = uuid4()
    monkeypatch.setenv("DEMO_PAUSE_PREPARED", "1")
    monkeypatch.setattr(protocol, "advisory_lock", lambda *_, **__: nullcontext(True))
    monkeypatch.setattr(
        store,
        "read_transaction",
        Mock(return_value={"status": "PREPARED", "decision": None}),
    )
    engine = protocol.TwoPhaseProtocol(pool, {}, "token")
    try:
        decide = Mock()
        monkeypatch.setattr(engine, "decide_commit", decide)
        engine.resolve(txid)
        decide.assert_not_called()
    finally:
        engine.close()
