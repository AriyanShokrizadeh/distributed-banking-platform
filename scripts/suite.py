"""Experiment catalog and direct execution; no subprocess runner."""

import os
import time
from importlib import import_module
from types import SimpleNamespace

# Order defines experiment numbers; A3 experiment 8 is optional.
EXPERIMENTS = {
    "a2": (
        ("Shard distribution", "routing", "sharding"),
        ("Replica load balancing", "routing", "replica_routing"),
        ("Concurrent replica operations", "concurrency", "concurrency"),
        ("Replica interruption", "replica_failure", "replica_failure"),
        ("Local and cross-shard transfers", "transfers", "transfers"),
        (
            "Coordinator crash and recovery",
            "coordinator_failure",
            "coordinator_failure",
        ),
        ("Concurrent cross-shard transfers", "concurrency", "cross_shard"),
    ),
    "a3": (
        ("Application Pod failure", "failover", "app_failure"),
        ("Primary database failure", "failover", "db_failure"),
        ("Concurrent transactions", "concurrency", "concurrency"),
        ("Coordinator interruption", "coordinator_failure", "coordinator_failure"),
        ("Autoscaling under load", "deployment", "autoscaling"),
        ("Rolling update and rollback", "deployment", "rolling_update"),
        ("Repeated requests", "idempotency", "repeated_requests"),
        ("NetworkPolicy (optional)", "network_policy", "network_policy"),
    ),
}


# Keep the optional NetworkPolicy scenario out of the default A3 suite.
DEFAULT_NUMBERS = range(1, 8)


def show_experiments(group: str) -> None:
    print(f"\nAssignment {group[-1]}")
    for number, (name, _, _) in enumerate(EXPERIMENTS[group], 1):
        print(f"  {number}. {name}")


def run_experiment(args: SimpleNamespace, number: int) -> None:
    _, module_name, function_name = EXPERIMENTS[args.group][number - 1]
    module = import_module(f"scripts.assignment{args.group[-1]}.{module_name}")
    experiment = getattr(module, function_name)
    if args.group == "a2" and number == 2:
        experiment(args.account or "A0500", args.requests or 20)
    elif args.group == "a2" and number == 6:
        experiment(args.point or "commit")
    else:
        experiment()


def run_suite(args: SimpleNamespace) -> int:
    if args.group == "a3":
        from scripts.assignment3.checks import main as check

        if check() != 0:
            return 1

    failed = []
    started = time.monotonic()
    for number in args.numbers:
        name = EXPERIMENTS[args.group][number - 1][0]
        print(f"\n[{number}] {name}", flush=True)
        if args.pause or (args.group == "a3" and os.getenv("PAUSE") == "1"):
            input("Press Enter to start: ")
        try:
            run_experiment(args, number)
        except Exception as exc:
            print(f"FAIL: {type(exc).__name__}: {exc}", flush=True)
            failed.append(number)
            if not args.keep_going:
                break

    print(f"\nTime: {time.monotonic() - started:.1f}s")
    if failed:
        print(f"FAILED experiments: {failed}")
        return 1
    print("ALL SELECTED EXPERIMENTS PASSED")
    return 0
