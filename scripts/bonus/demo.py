"""Guarded experiments on an existing three-VM kubeadm cluster."""

import os
from collections.abc import Callable
from pathlib import Path

from scripts.assignment3 import cluster
from scripts.assignment3.checks import run_checks
from scripts.assignment3.concurrency import concurrent_transfers
from scripts.assignment3.demo_utils import verify
from scripts.bonus.health import require_quiet, show_status
from scripts.bonus.topology import check_topology, worker_names
from scripts.bonus.worker import worker_main


def guard_context() -> None:
    if (
        not cluster.CONTEXT
        or "minikube" in cluster.CONTEXT.lower()
        or cluster.CONTEXT == "banking-cluster"
    ):
        raise RuntimeError(
            "Set BANKING_CONTEXT explicitly to your three-VM kubeadm context"
        )
    actual = cluster.kubectl("config", "current-context")
    verify(actual == cluster.CONTEXT, f"Active context: {actual}")


def cross_shard() -> None:
    require_quiet()
    before = cluster.total_money()
    print(f"Total money before: {before}", flush=True)
    concurrent_transfers()
    after = cluster.total_money()
    print(f"Total money after: {after}", flush=True)
    verify(before == after, "Concurrent cross-shard transfers conserved total money")
    run_checks()


def check() -> None:
    check_topology(allow_relocated=True)
    run_checks()
    show_status()


def worker(backup_dir: Path, outage_seconds: int = 90) -> None:
    require_quiet()
    worker_main(backup_dir, outage_seconds)


def run_bonus(operation: Callable, *, workers: bool = False, **options) -> int:
    """Guard every operation, including read-only commands, and restore umask."""
    previous_umask = os.umask(0o077)
    try:
        guard_context()
        if workers:
            worker_names()
        operation(**options)
        return 0
    finally:
        os.umask(previous_umask)
