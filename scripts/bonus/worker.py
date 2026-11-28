"""Bonus: Worker Failure, Lost Worker Report."""

import os
import subprocess
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import httpx

from scripts.assignment3.checks import run_checks
from scripts.assignment3.cluster import (
    DATABASES,
    balance,
    items,
    kubectl,
    pod_sql,
    ready,
    ready_pods,
    receipt_count,
    resource,
    shard_database,
    total_money,
    wait_rollout,
)
from scripts.assignment3.demo_utils import (
    account_request,
    client,
    finish,
    step,
    verify,
    wait_until,
)
from scripts.assignment3.load import LoadResults, run_load
from scripts.bonus.backup import require_current_backup, write_json
from scripts.bonus.financial_audit import (
    SOURCE,
    TARGET,
    account_snapshot,
    audit_history,
    audit_transfers,
    historical_rows,
    transfer_load,
)
from scripts.bonus.health import instances, require_quiet, wait_all
from scripts.bonus.topology import check_topology, worker_names
from scripts.common import TEMPORARY_HTTP_CODES

APPLICATIONS = ("bank-a", "bank-b", "gateway", "coordinator")
AUDIT_ACCOUNTS = ("A0500", "A1500")
LOAD_ACCOUNTS = ("A0930", "A0931", "A1930", "A1931")
OFFLINE_SECONDS = 30


def node_ready(name: str) -> bool:
    conditions = resource("node", name)["status"].get("conditions", [])
    return any(c["type"] == "Ready" and c["status"] == "True" for c in conditions)


def inspect_survivors(failed_worker: str, *, strict: bool = True) -> dict:
    """Observe surviving Pods; never force promotion or database writes."""
    step("Inspect surviving Pods while the worker is offline")
    sample = {"at": time.time(), "apps": {}, "databases": {}, "http": {}}
    for app in APPLICATIONS:
        survivors = [
            pod
            for pod in items("pods", f"app={app}")
            if ready(pod) and pod["spec"].get("nodeName") != failed_worker
        ]
        sample["apps"][app] = len(survivors)
        print(f"  {app}: {len(survivors)} surviving ready Pod(s)", flush=True)

    for db in DATABASES:
        writable = []
        unknown = []
        roles = {}
        for pod in instances(db):
            if pod["spec"].get("nodeName") == failed_worker:
                continue
            name = pod["metadata"]["name"]
            try:
                role = pod_sql(
                    name,
                    "SELECT pg_is_in_recovery(), current_setting('transaction_read_only')",
                )
                roles[name] = role
                print(f"  {name}: {role}", flush=True)
                if role == "f|off":
                    writable.append(name)
                elif role != "t|on":
                    unknown.append(name)
            except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
                unknown.append(name)
                roles[name] = "unavailable"
                print(f"  {name}: SQL unavailable ({exc})", flush=True)
        verify(len(writable) <= 1, f"{db}: at most one observed writable survivor")
        verify(bool(roles), f"{db}: surviving database instance exists")
        sample["databases"][db] = roles
        if unknown:
            print(f"  {db}: unknown roles: {unknown}; fencing not proven", flush=True)
        if strict:
            verify(not unknown, f"{db}: all surviving database roles observed")

    with client() as http:
        for path in (
            "/health/live",
            "/health/ready",
            *(f"/v1/accounts/{a}/balance" for a in AUDIT_ACCOUNTS),
        ):
            try:
                status = http.get(path, timeout=5).status_code
            except httpx.RequestError:
                status = "transport-error"
            sample["http"][path] = status
            print(f"  {path}: {status}", flush=True)
    print(
        "  A point-in-time SQL sample does not prove fencing throughout the outage.",
        flush=True,
    )
    return sample


def interrupt_worker(worker: str, evidence: dict, outage_seconds: int) -> None:
    step(f"Power off {worker} while load is running")
    evidence["power_off_prompt"] = time.time()
    verify(
        input(
            "Power OFF the VM (not just disconnect networking), confirm it stays off. Type OFF: "
        ).strip()
        == "OFF",
        "Operator confirms physical VM fencing",
    )
    wait_until(lambda: not node_ready(worker), seconds=180, interval=5)
    evidence["offline_start"] = time.time()
    print(kubectl("get", "nodes", "-o", "wide"), flush=True)
    evidence["samples"].append(inspect_survivors(worker, strict=False))
    deadline = time.monotonic() + outage_seconds
    while time.monotonic() < deadline:
        time.sleep(min(OFFLINE_SECONDS, max(0, deadline - time.monotonic())))
        verify(not node_ready(worker), "Worker remains NotReady")
        evidence["samples"].append(inspect_survivors(worker, strict=False))
    verify(not node_ready(worker), "Worker remains offline through inspection")
    evidence["offline_end"] = time.time()
    step("Restore the worker and wait for PostgreSQL recovery")
    input("Power it back on, then press Enter: ")
    wait_until(lambda: node_ready(worker), seconds=300, interval=5)
    wait_all(seconds=600)
    for app in APPLICATIONS:
        wait_until(
            lambda: len(ready_pods(f"app={app}")) >= 2,
            seconds=300,
            interval=5,
        )


def rebalance_apps() -> None:
    """Restore healthy two-worker placement after all load has stopped."""
    workers = worker_names()
    for app in APPLICATIONS:

        def spread():
            return workers <= {p["spec"]["nodeName"] for p in ready_pods(f"app={app}")}

        if not spread():
            kubectl("rollout", "restart", f"deployment/{app}")
            wait_rollout(app, seconds=300)
        wait_until(spread, seconds=300, interval=5)


def survivor_recovery_observed(samples: list[dict]) -> bool:
    """Separate live survivor recovery from post-restart financial correctness."""
    return any(
        all(sample["apps"].get(app, 0) >= 1 for app in APPLICATIONS)
        and all(
            list(roles.values()).count("f|off") == 1
            and all(role in ("f|off", "t|on") for role in roles.values())
            for roles in (sample["databases"].get(db, {}) for db in DATABASES)
        )
        and all(
            sample["http"].get(f"/v1/accounts/{account}/balance") == 200
            for account in AUDIT_ACCOUNTS
        )
        for sample in samples
    )


def settle_requests(results: list[LoadResults]) -> None:
    """Resolve unknown deposits with their original key only, after quorum recovers."""
    wait_all(seconds=600)
    for result in results:
        verify(
            receipt_count(shard_database(result.account), result.acknowledged)
            == len(result.acknowledged),
            f"{result.account}: original acknowledged IDs survived before replay",
        )
    with client() as http:
        for result in results:
            for key in set(result.attempted) - set(result.acknowledged):

                def replay():
                    response = account_request(http, result.account, "deposits", 1, key)
                    if response.status_code == 200:
                        return True
                    if response.status_code not in TEMPORARY_HTTP_CODES:
                        raise AssertionError(
                            f"Unexpected replay status {response.status_code} for {key}"
                        )
                    return False

                wait_until(replay, seconds=120, interval=2)
    for result in results:
        verify(
            receipt_count(shard_database(result.account), result.attempted)
            == len(result.attempted),
            f"{result.account}: every attempted ID resolved exactly once",
        )


def run_worker_load(
    action: Callable[[], None],
    deposit_journal: Path,
    transfer_journal: Path,
    *,
    pause: float,
) -> tuple[list[LoadResults], list[dict]]:
    """Run both workloads during a fault and stop generating transfers before deposit replay."""
    stop = threading.Event()
    accepted = threading.Event()

    def fault() -> None:
        try:
            verify(
                accepted.wait(timeout=60),
                "Cross-shard traffic accepted before fault injection",
            )
            action()
        finally:
            stop.set()

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(transfer_load, stop, transfer_journal, accepted)
        try:
            results = run_load(
                fault,
                workers=4,
                pause=pause,
                journal=deposit_journal,
                accounts=LOAD_ACCOUNTS,
                settle=settle_requests,
            )
        finally:
            stop.set()
            events = future.result()
    return results, events


def audit_transfer_outage(events: list[dict], evidence: dict) -> None:
    """Require traffic before and during the observed outage in both experiments."""
    start, end = evidence["offline_start"], evidence["offline_end"]
    verify(
        any(
            event["status"] in (200, 202) and event["finished"] <= start
            for event in events
        ),
        "Cross-shard traffic accepted before observed outage",
    )
    verify(
        any(event["started"] < end and event["finished"] >= start for event in events),
        "Cross-shard traffic overlaps observed outage",
    )
    during = [event for event in events if start <= event["started"] < end]
    evidence["transfer_outage"] = {
        "started": len(during),
        "accepted": sum(
            event["status"] in (200, 202) and event["finished"] <= end
            for event in during
        ),
        "completed_commits": sum(
            event.get("completed") is True
            and event.get("decision") == "COMMIT"
            and event["status"] == 200
            and event["finished"] <= end
            for event in during
        ),
    }


def audit_outage(results: list[LoadResults], evidence: dict) -> None:
    evidence["deposit_outage"] = {}
    for db in ("db-a", "db-b"):
        events = [
            event
            for result in results
            if shard_database(result.account) == db
            for event in result.events
        ]
        verify(
            any(
                event["status"] == 200
                and event["finished"] <= evidence["offline_start"]
                for event in events
            ),
            f"{db}: acknowledged writes before observed outage",
        )
        during = [
            event
            for event in events
            if evidence["offline_start"] <= event["started"] < evidence["offline_end"]
        ]
        verify(bool(during), f"{db}: load attempted while worker was offline")
        acknowledged = sum(
            event["status"] == 200 and event["finished"] <= evidence["offline_end"]
            for event in during
        )
        evidence["deposit_outage"][db] = {
            "started": len(during),
            "acknowledged": acknowledged,
        }
        print(
            f"  {db}: outage requests started={len(during)}, acknowledged before restore={acknowledged}",
            flush=True,
        )
    print(
        "  Strict ANY 2 may block commits; read/write availability during outage is reported, not assumed."
    )


def worker_main(backup_dir: Path, outage_seconds: int = 90) -> None:
    step("Verify placement and independent backup before stopping a worker")
    check_topology()
    require_current_backup(backup_dir)
    original_accounts = account_snapshot()
    historical = historical_rows()
    transfer_before = balance(SOURCE), balance(TARGET)
    verify(transfer_before[0] > 0, "Cross-shard transfer source has funds")
    verify(
        outage_seconds >= OFFLINE_SECONDS,
        "Outage observation window is at least 30 seconds",
    )
    total_before = total_money()
    workers = sorted(worker_names())
    worker = input(f"Worker to power off ({', '.join(workers)}): ").strip()
    verify(worker in workers, "Selected worker belongs to the cluster")
    verify(
        input(
            "Isolated lab, no other writers, backup stored outside VMs? Type YES: "
        ).strip()
        == "YES",
        "Operator confirms recoverable isolated workload",
    )
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-%fZ")
    directory = Path("evidence") / os.getenv("BANKING_BONUS", "bonus1")
    journal = directory / f"worker-requests-{stamp}.json"
    evidence = {"worker": worker, "samples": [], "audit_passed": False}
    directory.mkdir(parents=True, exist_ok=True)
    try:
        results, events = run_worker_load(
            lambda: interrupt_worker(worker, evidence, outage_seconds),
            journal,
            directory / f"worker-transfers-{stamp}.jsonl",
            pause=0.2,
        )
        audit_outage(results, evidence)
        audit_transfer_outage(events, evidence)
        audit_transfers(events, transfer_before)
        audit_history(
            historical, original_accounts, set(LOAD_ACCOUNTS) | {SOURCE, TARGET}
        )
        verify(
            total_money() == total_before + sum(len(r.attempted) for r in results),
            "System total matches exactly one deposit per request ID on both shards",
        )
        require_quiet()
        rebalance_apps()
        check_topology(allow_relocated=True)
        run_checks()
        evidence["survivor_recovery_observed"] = survivor_recovery_observed(
            evidence["samples"]
        )
        evidence["audit_passed"] = True
    finally:
        write_json(directory / f"worker-outage-{stamp}.json", evidence)
        if not evidence.get("audit_passed"):
            print(
                "Audit incomplete: if VM is still OFF, power it on and run bonus check; never force promotion.",
                flush=True,
            )
    if evidence["survivor_recovery_observed"]:
        print(
            "Survivor read service and one writable-role primary per database observed during outage."
        )
    else:
        print(
            "LIMITATION: survivor service recovery was not observed while the VM was offline; "
            "financial audit passed only after restoration. Do not claim full Bonus I failover."
        )
    print(
        "Worker audit passed; align if needed to restore strict primary/local standby placement."
    )
    finish()


def lost_worker_report(node: str) -> None:
    pods = [pod for pod in items("pods") if pod["spec"].get("nodeName") == node]
    pvcs = {pvc["metadata"]["name"] for pvc in items("pvc")}
    print(f"Pods associated with {node}:")
    for pod in pods:
        claims = [
            claim["persistentVolumeClaim"]["claimName"]
            for claim in pod["spec"].get("volumes", [])
            if "persistentVolumeClaim" in claim
        ]
        print(f"  {pod['metadata']['name']}: PVCs={[c for c in claims if c in pvcs]}")
    print("\nThis command does not remove nodes, pods or disks.")
    print("Before recovery: confirm the old VM is OFF AND FENCED.")
    print("Join a replacement worker; rebuild only irrecoverably lost PVCs.")
    print("Never force-promote an unverified PostgreSQL standby.")
