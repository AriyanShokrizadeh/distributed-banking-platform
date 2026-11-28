"""Assignment2: Replica Failure."""

import time
from collections import Counter
from threading import Event, Thread

import httpx

from scripts.assignment2.compose import compose
from scripts.common import check, client, finish, poll, step, title


def wait_for_failover(http: httpx.Client, timeout: float = 35) -> None:
    def healthy_replica() -> bool:
        response = http.get("/v1/accounts/A0500/balance")
        response.raise_for_status()
        return response.headers.get("X-Replica-ID") == "A2"

    poll(
        healthy_replica,
        timeout,
        retry_errors=(httpx.HTTPError,),
        message="Gateway did not select replica A2",
    )


def replica_failure() -> None:
    title(4, "Replica interruption")
    with client(timeout=3) as http:
        http.get("/health/ready").raise_for_status()
        stop_load = Event()
        handled: Counter[str] = Counter()
        failures = 0
        outage_started = Event()
        served_during_outage = Event()

        def send_requests() -> None:
            nonlocal failures
            while not stop_load.is_set():
                try:
                    response = http.get("/v1/accounts/A0500/balance")
                    response.raise_for_status()
                    replica = response.headers.get("X-Replica-ID", "unknown")
                    handled[replica] += 1
                    if outage_started.is_set() and replica == "A2":
                        served_during_outage.set()
                except httpx.HTTPError:
                    failures += 1
                stop_load.wait(0.05)

        step("Start continuous balance requests")
        load = Thread(target=send_requests, daemon=True)
        stopped = False
        load.start()
        try:
            time.sleep(1)
            step("Stop bank_a1 while requests are running")
            stopped = True
            compose("stop", "bank_a1")
            outage_started.set()
            wait_for_failover(http)
            check(
                served_during_outage.wait(timeout=5),
                "Healthy replica A2 served requests during the outage",
            )
        finally:
            stop_load.set()
            try:
                load.join(timeout=10)
                if load.is_alive():
                    raise RuntimeError("Background request worker did not stop")
            finally:
                if stopped:
                    step("Restore bank_a1")
                    compose("start", "bank_a1")

        print(f"  Served by replicas: {dict(handled)}")
        print(f"  Temporary request errors: {failures}")
    finish()
