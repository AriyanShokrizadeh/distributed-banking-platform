"""Offline regression tests for the final experiment-script review."""

from contextlib import nullcontext
from unittest.mock import Mock
from uuid import uuid4

import pytest

from scripts.assignment3 import cluster, idempotency, load


@pytest.mark.parametrize(
    ("account", "database"),
    [("A0001", "db-a"), ("A1000", "db-a"), ("A1001", "db-b"), ("A2000", "db-b")],
)
def test_shard_boundaries(account, database):
    assert cluster.shard_database(account) == database


@pytest.mark.parametrize("account", ["A0000", "A2001", "invalid"])
def test_invalid_account_is_not_routed(account):
    with pytest.raises(ValueError):
        cluster.shard_database(account)


def test_load_requires_acknowledged_receipts(monkeypatch):
    key = uuid4()
    monkeypatch.setattr(load, "receipt_count", lambda *_: 0)
    monkeypatch.setattr(load, "balance", lambda _: 100)
    results = [load.LoadResults("A0930", [key], [key])]
    with pytest.raises(AssertionError, match="acknowledged write is durable"):
        load._verify_results({"A0930": 100}, results)


def test_load_rejects_duplicate_request_ids():
    key = uuid4()
    results = [load.LoadResults("A0930", [key, key])]
    with pytest.raises(AssertionError, match="IDs are unique"):
        load._verify_results({"A0930": 100}, results)


def test_load_rejects_missing_baseline():
    results = [load.LoadResults("A1930", [uuid4()])]
    with pytest.raises(AssertionError, match="baseline balance"):
        load._verify_results({"A0930": 100}, results)


def test_duplicate_transfer_uses_same_key_and_checks_conflict(monkeypatch):
    txid = str(uuid4())
    sent = []
    balances = {"A0957": iter([100, 87]), "A1957": iter([100, 113])}

    def submit(http, source, target, amount, key):
        sent.append((source, target, amount, key))
        response = Mock(status_code=202 if amount == 13 else 409)
        response.json.return_value = {"transaction_id": txid}
        return response

    monkeypatch.setattr(idempotency, "client", lambda: nullcontext(Mock()))
    monkeypatch.setattr(idempotency, "submit_transfer_request", submit)
    monkeypatch.setattr(idempotency, "balance", lambda account: next(balances[account]))
    monkeypatch.setattr(idempotency, "transaction_id", lambda _: txid)
    monkeypatch.setattr(idempotency, "sql_int", lambda *_: 1)
    verify_commit = Mock()
    monkeypatch.setattr(idempotency, "verify_committed_transfer", verify_commit)

    idempotency.repeated_transfer()

    assert len(sent) == 9
    assert len({request[-1] for request in sent}) == 1
    assert [request[2] for request in sent] == [13] * 8 + [14]
    verify_commit.assert_called_once_with(txid)


@pytest.mark.parametrize(
    ("stored", "final_balance", "accepted"),
    [(1, 101, True), (1, 100, False), (2, 102, False)],
)
def test_receipts_must_match_actual_balance(
    monkeypatch, stored, final_balance, accepted
):
    key = uuid4()
    monkeypatch.setattr(load, "receipt_count", lambda _, keys: stored if keys else 0)
    monkeypatch.setattr(load, "balance", lambda _: final_balance)
    results = [load.LoadResults("A0930", [key])]
    if accepted:
        load._verify_results({"A0930": 100}, results)
    else:
        with pytest.raises(
            AssertionError, match="balance increase matches durable receipts"
        ):
            load._verify_results({"A0930": 100}, results)


def test_phase_metrics_include_errors_and_exclude_other_windows():
    result = load.LoadResults(
        "A0930",
        events=[
            {"started": 1.0, "finished": 1.25, "status": 200},
            {"started": 1.5, "finished": 2.0, "status": 503},
            {"started": 2.5, "finished": 3.0, "status": 200},
        ],
    )
    metrics = load.phase_metrics([result], 1.0, 3.0)
    assert metrics["completed_requests"] == 2
    assert metrics["successful_requests"] == 1
    assert metrics["requests_per_second"] == 1
    assert metrics["mean_latency_ms"] == 375
    assert metrics["p95_latency_ms"] == 500
    assert metrics["error_rate"] == 0.5


def test_empty_phase_is_not_reported_as_zero_error_rate():
    metrics = load.phase_metrics([], 1.0, 2.0)
    assert metrics["successful_requests"] == 0
    assert metrics["error_rate"] is None
    assert metrics["p95_latency_ms"] is None


def test_invalid_phase_window_rejected():
    with pytest.raises(ValueError, match="positive measurement window"):
        load.phase_metrics([], 2.0, 2.0)
