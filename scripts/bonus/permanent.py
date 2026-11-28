"""Permanent worker loss: guarded replacement and end-to-end transaction audit."""

import json
import time
from pathlib import Path
from uuid import uuid4

from scripts.assignment3 import cluster
from scripts.assignment3.checks import run_checks
from scripts.assignment3.demo_utils import verify, wait_until
from scripts.bonus import backup
from scripts.bonus.financial_audit import (
    SOURCE,
    TARGET,
    account_snapshot,
    audit_history,
    audit_transfers,
    historical_rows,
)
from scripts.bonus.health import instances, require_quiet, wait_all
from scripts.bonus.topology import check_topology, worker_names
from scripts.bonus.worker import (
    APPLICATIONS,
    LOAD_ACCOUNTS,
    audit_transfer_outage,
    inspect_survivors,
    node_ready,
    rebalance_apps,
    run_worker_load,
)


def surviving_primary(db: str, lost: set[str]) -> str:
    status = cluster.resource("cluster", db).get("status", {})
    primary = status.get("currentPrimary")
    if not primary or primary in lost or primary != status.get("targetPrimary"):
        return ""
    if not cluster.ready(cluster.resource("pod", primary)):
        return ""
    return (
        primary
        if cluster.pod_sql(
            primary,
            "SELECT pg_is_in_recovery(), current_setting('transaction_read_only')",
        )
        == "f|off"
        else ""
    )


def storage_identity(pod: dict) -> dict[str, str]:
    """Use actual bound storage identity, not a reusable CNPG instance name."""
    name = pod["metadata"]["name"]
    claim = next(
        v["persistentVolumeClaim"]["claimName"]
        for v in pod["spec"]["volumes"]
        if v["name"] == "pgdata"
    )
    pvc = cluster.resource("pvc", claim)
    volume = pvc["spec"]["volumeName"]
    pv = cluster.resource("pv", volume)
    verify(
        pvc["status"]["phase"] == "Bound"
        and pv["spec"]["claimRef"]["uid"] == pvc["metadata"]["uid"],
        f"{name}: verified bound storage ownership",
    )
    return {
        "pod_uid": pod["metadata"]["uid"],
        "node": pod["spec"]["nodeName"],
        "claim": claim,
        "pvc_uid": pvc["metadata"]["uid"],
        "volume": volume,
        "pv_uid": pv["metadata"]["uid"],
    }


def remove_lost_instance(db: str, name: str, old: dict[str, str]) -> None:
    """Never destroy an automatically rebuilt instance with a reused name."""
    verify(
        name.startswith(db + "-")
        and name[len(db) + 1 :].isdigit()
        and old["claim"] == name,
        "Valid lost CNPG instance and data claim",
    )
    claims = {p["metadata"]["name"]: p for p in cluster.items("pvc")}
    claim = claims.get(old["claim"])
    if claim is None or claim["metadata"]["uid"] != old["pvc_uid"]:
        return  # Already removed or replaced by the operator.
    verify(claim["spec"]["volumeName"] == old["volume"], "Lost claim binding unchanged")
    pv = cluster.resource("pv", old["volume"])
    verify(
        pv["metadata"]["uid"] == old["pv_uid"]
        and pv["spec"]["claimRef"]["uid"] == old["pvc_uid"],
        "Lost volume identity unchanged",
    )
    for pod in instances(db):
        if pod["metadata"]["name"] == name:
            verify(
                pod["metadata"]["uid"] == old["pod_uid"]
                and pod["spec"].get("nodeName") == old["node"],
                "No rebuilt Pod owns the lost claim",
            )
    verify(bool(surviving_primary(db, {name})), f"{db}: safe surviving primary")
    cluster.kubectl("cnpg", "destroy", db, name.rsplit("-", 1)[1], timeout=300)


def verify_rebuilt_storage(db: str, lost: dict[str, dict[str, str]], node: str) -> None:
    current = [storage_identity(pod) for pod in instances(db)]
    verify(len(current) == 3, f"{db}: three restored instances")
    for identity in current:
        verify(identity["node"] != node, f"{db}: no Pod on destroyed worker")
        for old in lost.values():
            verify(
                all(
                    identity[key] != old[key]
                    for key in ("pod_uid", "pvc_uid", "pv_uid")
                ),
                f"{db}: destroyed storage/Pod UIDs not reused",
            )


def replace_worker(
    node: str, lost: dict[str, dict[str, dict[str, str]]], old_uid: str, evidence: dict
) -> None:
    verify(
        input(
            f"Permanently destroy {node} AND its disks; never boot it again. Type DESTROYED: "
        ).strip()
        == "DESTROYED",
        "Operator confirms irreversible physical fencing",
    )
    wait_until(lambda: not node_ready(node), seconds=300, interval=5)
    evidence["offline_start"] = time.time()
    verify(
        cluster.resource("node", node)["metadata"]["uid"] == old_uid,
        "Lost Node UID unchanged",
    )
    # CNPG must elect a survivor using its own quorum. Do not force promotion.
    for db, names in lost.items():
        wait_until(lambda: surviving_primary(db, set(names)), seconds=600, interval=5)
    evidence["survivors"] = inspect_survivors(node)
    verify(
        input(
            "Remove only the confirmed destroyed Node and its lost instances? Type YES: "
        ).strip()
        == "YES",
        "Stale resource cleanup approved",
    )
    cluster.kubectl("delete", "node", node, "--wait=false")
    replacement = input(
        "Join a NEW worker with a different hostname and fresh disk; enter its name: "
    ).strip()
    verify(
        bool(replacement) and replacement != node, "New worker has distinct identity"
    )
    new_node = cluster.resource("node", replacement)
    verify(
        new_node["metadata"]["uid"] != old_uid
        and "node-role.kubernetes.io/control-plane"
        not in new_node["metadata"].get("labels", {})
        and new_node["metadata"].get("labels", {}).get("banking-worker") != "true",
        "Replacement is a different worker",
    )
    wait_until(lambda: node_ready(replacement), seconds=600, interval=5)
    # Remove stale storage before the replacement becomes eligible for scheduling.
    for db, identities in lost.items():
        for name, identity in identities.items():
            remove_lost_instance(db, name, identity)
    cluster.kubectl("label", "node", replacement, "banking-worker=true", "--overwrite")
    wait_all(seconds=1200)
    for db, identities in lost.items():
        verify_rebuilt_storage(db, identities, node)
    for app in APPLICATIONS:
        cluster.wait_rollout(app, seconds=600)
    evidence["replacement"] = replacement
    evidence["replacement_uid"] = new_node["metadata"]["uid"]
    evidence["offline_end"] = time.time()


def run(directory: Path, node: str) -> None:
    backup.confirm_host()
    require_quiet()
    check_topology()
    verify(node in worker_names(), "Selected node is a healthy worker")
    manifest = json.loads((directory / "physical.json").read_text())
    proof = json.loads((directory / "physical-verified.json").read_text())
    verify(
        proof["checkpoint_sha256"] == backup.sha256(directory / "physical.json"),
        "Physical restore was verified",
    )
    verify(
        manifest["source"] == backup.identity()
        and manifest["fingerprints"] == backup.snapshot(),
        "Physical checkpoint matches current data",
    )
    verify(
        input(
            "Isolated lab, no other writers; backup is external and old VM will never return? Type YES: "
        ).strip()
        == "YES",
        "Permanent loss experiment approved",
    )
    lost = {
        db: {
            p["metadata"]["name"]: storage_identity(p)
            for p in instances(db)
            if p["spec"].get("nodeName") == node
        }
        for db in cluster.DATABASES
    }
    old_uid = cluster.resource("node", node)["metadata"]["uid"]
    total = cluster.total_money()
    historical = historical_rows()
    original_accounts = account_snapshot()
    before = cluster.balance(SOURCE), cluster.balance(TARGET)
    verify(before[0] > 0, "Transfer source has funds")
    stamp = uuid4().hex[:12]
    evidence = {
        "node": node,
        "uid": old_uid,
        "lost": lost,
        "passed": False,
    }
    try:
        results, events = run_worker_load(
            lambda: replace_worker(node, lost, old_uid, evidence),
            directory / f"deposits-{stamp}.json",
            directory / f"transfers-{stamp}.jsonl",
            pause=0.5,
        )
        audit_transfer_outage(events, evidence)
        audit_transfers(events, before)
        require_quiet()
        audit_history(
            historical, original_accounts, set(LOAD_ACCOUNTS) | {SOURCE, TARGET}
        )
        verify(
            cluster.total_money() == total + sum(len(r.attempted) for r in results),
            "Total money conserved, including exactly-once deposits",
        )
        rebalance_apps()
        check_topology(allow_relocated=True)
        run_checks()
        evidence["passed"] = True
    finally:
        backup.write_json(directory / f"permanent-worker-{stamp}.json", evidence)
