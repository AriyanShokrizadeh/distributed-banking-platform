"""Validated requests and stable fingerprints for idempotency."""

import hashlib
import json
from typing import Annotated, Any

from pydantic import BaseModel, Field

MAX_TRANSFER_AMOUNT = 1_000_000_000_000
MAX_BIGINT = 2**63 - 1
PositiveAmount = Annotated[int, Field(strict=True, gt=0, le=MAX_TRANSFER_AMOUNT)]


class AmountRequest(BaseModel):
    amount_minor: PositiveAmount


class TransferRequest(AmountRequest):
    source_account: str
    destination_account: str


def validate_amount(amount_minor: int) -> None:
    """Protect service functions called outside HTTP request validation."""
    if type(amount_minor) is not int or not 0 < amount_minor <= MAX_TRANSFER_AMOUNT:
        raise ValueError("Invalid amount")


def transfer_payload(
    source: str, destination: str, amount_minor: int
) -> dict[str, Any]:
    return {
        "source_account": source,
        "destination_account": destination,
        "amount_minor": amount_minor,
    }


def balance_limits(delta: int) -> tuple[int, int]:
    """Starting balance range for a nonnegative signed BIGINT update."""
    return max(0, -delta), MAX_BIGINT - max(0, delta)


def request_fingerprint(operation: str, payload: dict[str, Any]) -> str:
    """Canonical SHA-256 fingerprint; JSON encoding must stay stable."""
    encoded = json.dumps(
        {"operation": operation, "payload": payload},
        sort_keys=True,
        ensure_ascii=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
