"""Regression tests for API routing and durable protocol rules without a cluster."""

from pathlib import Path
from typing import cast
from uuid import uuid4

import httpx
import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from services.coordinator.state_machine import (
    assert_decision_not_reversed,
    prepare_instruction,
    recovery_action,
)
from services.gateway.proxy import forward
from services.gateway.routing import ReplicaRegistry
from shared.auth import require_internal
from shared.contracts import (
    MAX_BIGINT,
    MAX_TRANSFER_AMOUNT,
    AmountRequest,
    balance_limits,
    request_fingerprint,
    validate_amount,
)
from shared.sharding import ShardMap, ShardRouteError
from shared.two_phase import prepared_gid, transfer_hash

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    ("status", "decision", "expected"),
    [
        ("INITIATED", None, "PREPARE"),
        ("PREPARING", None, "PREPARE"),
        ("PREPARED", None, "DECIDE_COMMIT"),
        ("COMMIT_DECIDED", "COMMIT", "DRIVE_COMMIT"),
        ("ABORT_DECIDED", "ABORT", "DRIVE_ABORT"),
        ("COMPLETED", "COMMIT", "DONE"),
        ("COMPLETED", "ABORT", "DONE"),
        ("PREPARING", "COMMIT", "DRIVE_COMMIT"),
    ],
)
def test_recovery_action(status, decision, expected):
    assert recovery_action(status, decision) == expected


@pytest.mark.parametrize("decision", ["COMMIT", "ABORT"])
def test_durable_decision_cannot_be_reversed(decision):
    opposite = "ABORT" if decision == "COMMIT" else "COMMIT"
    assert_decision_not_reversed(decision, decision)
    with pytest.raises(ValueError, match="cannot be reversed"):
        assert_decision_not_reversed(decision, opposite)


@pytest.mark.parametrize(
    ("status", "decision"),
    [("COMPLETED", None), ("COMMIT_DECIDED", None), ("PREPARED", "INVALID")],
)
def test_recovery_rejects_invalid_state(status, decision):
    with pytest.raises(ValueError):
        recovery_action(status, decision)


def test_participant_messages_use_same_transaction_fingerprint():
    txid = uuid4()
    fingerprint = transfer_hash("A0001", "A1001", 10)
    tx = {
        "transaction_id": txid,
        "request_hash": fingerprint,
        "source_shard": "A",
        "destination_shard": "B",
        "source_account": "A0001",
        "destination_account": "A1001",
        "amount_minor": 10,
    }
    debit = prepare_instruction(tx, "A")
    credit = prepare_instruction(tx, "B")
    assert debit["operation"] == "DEBIT"
    assert credit["operation"] == "CREDIT"
    assert debit["request_hash"] == credit["request_hash"] == fingerprint
    assert prepared_gid("A", txid, fingerprint) != prepared_gid("B", txid, fingerprint)
    assert fingerprint != transfer_hash("A0001", "A1001", 11)


@pytest.mark.parametrize(
    ("delta", "expected"),
    [(-10, (10, MAX_BIGINT)), (10, (0, MAX_BIGINT - 10)), (0, (0, MAX_BIGINT))],
)
def test_balance_limits(delta, expected):
    assert balance_limits(delta) == expected


@pytest.mark.parametrize("amount", [0, -1, 1.5, True, "1", MAX_TRANSFER_AMOUNT + 1])
def test_invalid_money_rejected_by_service_and_api(amount):
    with pytest.raises(ValueError, match="Invalid amount"):
        # Intentionally bypass the static type contract to test runtime validation.
        validate_amount(cast(int, amount))
    with pytest.raises(ValidationError):
        AmountRequest.model_validate({"amount_minor": amount})


@pytest.mark.parametrize("amount", [1, MAX_TRANSFER_AMOUNT])
def test_valid_money_accepted(amount):
    validate_amount(amount)
    assert AmountRequest(amount_minor=amount).amount_minor == amount


def test_fingerprint_is_canonical_and_operation_specific():
    payload = {"account": "A0001", "amount_minor": 10}
    reordered = {"amount_minor": 10, "account": "A0001"}
    digest = request_fingerprint("deposit", payload)
    assert digest == request_fingerprint("deposit", reordered)
    assert digest != request_fingerprint("withdraw", payload)


@pytest.mark.parametrize("token", ["", "wrong"])
def test_internal_api_rejects_invalid_token(monkeypatch, token):
    monkeypatch.setenv("INTERNAL_API_TOKEN", "test-token")
    with pytest.raises(HTTPException) as error:
        require_internal(token)
    assert error.value.status_code == 403


def test_internal_api_requires_configured_token(monkeypatch):
    monkeypatch.delenv("INTERNAL_API_TOKEN", raising=False)
    with pytest.raises(HTTPException) as error:
        require_internal("")
    assert error.value.status_code == 403


def test_internal_api_accepts_correct_token(monkeypatch):
    monkeypatch.setenv("INTERNAL_API_TOKEN", "test-token")
    require_internal("test-token")


@pytest.mark.parametrize("filename", ["shard_map.json", "shard_map.k8s.json"])
def test_shard_ownership_and_ready_replica_selection(filename):
    shard_map = ShardMap.from_file(ROOT / "config" / filename)
    assert shard_map.owner("A1000").shard_id == "A"
    assert shard_map.owner("A1001").shard_id == "B"
    with pytest.raises(ShardRouteError):
        shard_map.owner("A2001")
    registry = ReplicaRegistry(shard_map)
    assert registry.candidates("A") == []
    replica = shard_map.owner("A1000").replicas[0]
    registry.set_health(replica, True)
    assert registry.candidates("A") == [replica]
    assert registry.candidates("B") == []


def test_gateway_retries_transport_error_with_original_key():
    key = uuid4()
    keys = []

    def handler(request):
        keys.append(request.headers["Idempotency-Key"])
        if request.url.host == "first":
            raise httpx.ConnectError("unavailable", request=request)
        return httpx.Response(200, json={"status": "ok"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        response = forward(
            client,
            ["http://first", "http://second"],
            "token",
            "POST",
            "/test",
            {"amount_minor": 1},
            key,
        )
    assert response.status_code == 200
    assert keys == [str(key), str(key)]


def test_gateway_does_not_retry_business_conflict():
    calls = []

    def handler(request):
        calls.append(request.url.host)
        return httpx.Response(409, json={"error": "conflict"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        response = forward(
            client,
            ["http://first", "http://second"],
            "token",
            "POST",
            "/test",
            key=uuid4(),
        )
    assert response.status_code == 409
    assert calls == ["first"]


def test_gateway_does_not_report_success_when_all_upstreams_fail():
    def handler(request):
        raise httpx.ReadTimeout("unknown result", request=request)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(HTTPException) as exc:
            forward(client, ["http://first"], "token", "POST", "/test", key=uuid4())
    assert exc.value.status_code == 503
    detail = exc.value.detail
    assert isinstance(detail, dict)


@pytest.mark.parametrize("problem", ["overlap", "duplicate_id", "duplicate_url"])
def test_shard_map_rejects_ambiguous_ownership(problem):
    first = {"id": "A", "start": 1, "end": 1000, "replicas": ["http://a"]}
    second = {"id": "B", "start": 1001, "end": 2000, "replicas": ["http://b"]}
    changes = {
        "overlap": {"start": 1000},
        "duplicate_id": {"id": "A"},
        "duplicate_url": {"replicas": ["http://a"]},
    }
    second.update(changes[problem])
    with pytest.raises(ValidationError):
        ShardMap.model_validate({"epoch": 1, "shards": [first, second]})


def test_registry_rotates_only_healthy_replicas():
    registry = ReplicaRegistry(ShardMap.from_file(ROOT / "config/shard_map.json"))
    first, second = registry.replicas["A"]
    registry.set_health(first, True)
    registry.set_health(second, True)

    assert registry.candidates("A") == [first, second]
    assert registry.candidates("A") == [second, first]
    registry.set_health(first, False)
    assert registry.candidates("A") == [second]
    assert registry.candidates("B") == []
