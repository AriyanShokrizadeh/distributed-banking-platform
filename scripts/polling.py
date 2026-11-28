"""Bounded polling; never retry an unexpected failure or a financial write blindly."""

import logging
import time
from collections.abc import Callable
from typing import TypeVar

from retrying import RetryError, Retrying

T = TypeVar("T")
LOGGER = logging.Logger(__name__, level=logging.CRITICAL)


def poll(
    action: Callable[[], T | None],
    timeout: float,
    interval: float = 0.5,
    *,
    retry_errors: tuple[type[Exception], ...] = (),
    message: str = "Condition not met",
    error_type: type[Exception] = TimeoutError,
) -> T:
    deadline = time.monotonic() + timeout
    last_error = None

    def attempt():
        nonlocal last_error
        if time.monotonic() >= deadline:
            return None
        try:
            return action()
        except retry_errors as exc:
            last_error = exc
            return None

    retry = Retrying(
        stop_func=lambda *_: time.monotonic() >= deadline,
        wait_func=lambda *_: max(0, min(interval, deadline - time.monotonic()) * 1000),
        retry_on_result=lambda result: not result,
        retry_on_exception=lambda _: False,
        logger=LOGGER,
    )
    try:
        return retry.call(attempt)
    except RetryError:
        detail = f" (last error: {last_error})" if last_error else ""
        raise error_type(f"{message}{detail}") from last_error
