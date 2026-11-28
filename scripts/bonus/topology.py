"""Bonus: Topology."""

from collections import Counter

from scripts.assignment3 import cluster
from scripts.assignment3.cluster import DATABASES, items, ready, resource
from scripts.assignment3.demo_utils import finish, step, verify, wait_until
from scripts.bonus.health import (
    healthy_primary,
    instances,
    require_quiet,
    wait_database,
)


def worker_names() -> set[str]:
    nodes = items("nodes")
    workers = {
        n["metadata"]["name"]
        for n in nodes
        if n["metadata"].get("labels", {}).get("banking-worker") == "true"
    }
    controls = {
        n["metadata"]["name"]
        for n in nodes
        if "node-role.kubernetes.io/control-plane" in n["metadata"].get("labels", {})
    }
    verify(
        len(nodes) == 3
        and len(controls) == 1
        and len(workers) == 2
        and not controls & workers,
        "One control plane and two distinct workers",
    )
    verify(
        all(
            any(
                c["type"] == "Ready" and c["status"] == "True"
                for c in n["status"].get("conditions", [])
            )
            for n in nodes
        ),
        "All nodes Ready",
    )
    return workers


def check_database(
    db: str, workers: set[str], *, allow_relocated: bool = False
) -> None:
    step(f"Check placement and replication of {db}")
    primary = wait_database(db)
    pods = instances(db)
    counts = Counter(p["spec"]["nodeName"] for p in pods)
    verify(
        set(counts) == workers and sorted(counts.values()) == [1, 2],
        f"{db}: 2+1 worker placement",
    )
    synchronous = resource("cluster", db)["spec"]["postgresql"]["synchronous"]
    verify(
        synchronous.get("number") == 2
        and synchronous.get("method") == "any"
        and synchronous.get("dataDurability") == "required"
        and synchronous.get("failoverQuorum") is True,
        f"{db}: strict synchronous ANY 2 with failover quorum configured",
    )
    node = next(p["spec"]["nodeName"] for p in pods if p["metadata"]["name"] == primary)
    if counts[node] != 2 and allow_relocated:
        print(
            f"  NOTE: {db}: healthy after failover, primary has no local standby; align later",
            flush=True,
        )
    else:
        verify(counts[node] == 2, f"{db}: primary has a local standby")
    print(f"  {db}: {primary} on {node}; two streaming quorum standbys", flush=True)


def check_storage() -> None:
    """Verify distinct bound data PVCs and PVs, not merely Pod count."""
    claims: set[str] = set()
    volumes: set[str] = set()

    for db in DATABASES:
        for pod in instances(db):
            name = pod["metadata"]["name"]
            data = next(
                (v for v in pod["spec"].get("volumes", []) if v["name"] == "pgdata"),
                {},
            )
            claim = data.get("persistentVolumeClaim", {}).get("claimName")
            if not isinstance(claim, str) or not claim:
                raise AssertionError(f"{name}: missing data claim name")

            verify(claim not in claims, f"{name}: independent data claim")
            pvc = resource("pvc", claim)
            volume = pvc["spec"].get("volumeName")
            if not isinstance(volume, str) or not volume:
                raise AssertionError(f"{claim}: missing bound volume name")

            verify(
                pvc["status"]["phase"] == "Bound" and volume not in volumes,
                f"{name}: distinct bound data volume",
            )
            pv = resource("pv", volume)
            verify(
                pv["status"]["phase"] == "Bound"
                and pv["spec"].get("claimRef", {}).get("uid") == pvc["metadata"]["uid"],
                f"{name}: PV belongs to current PVC",
            )
            claims.add(claim)
            volumes.add(volume)
    verify(len(volumes) == 9, "Nine distinct PostgreSQL data volumes")


def check_topology(*, allow_relocated: bool = False) -> None:
    workers = worker_names()
    for db in DATABASES:
        check_database(db, workers, allow_relocated=allow_relocated)
    check_storage()
    for app in ("bank-a", "bank-b", "gateway", "coordinator"):
        nodes = {p["spec"]["nodeName"] for p in items("pods", f"app={app}") if ready(p)}
        verify(workers <= nodes, f"{app}: ready replica on each worker")
    finish()


def align(apply: bool) -> None:
    """Only plan unless --apply is explicit; never promote an unhealthy cluster."""
    require_quiet()
    for db in cluster.DATABASES:
        primary = wait_database(db, caught_up=True)
        pods = instances(db)
        counts = Counter(p["spec"]["nodeName"] for p in pods)
        verify(sorted(counts.values()) == [1, 2], f"{db}: 2+1 placement")
        nodes = {p["metadata"]["name"]: p["spec"]["nodeName"] for p in pods}
        if counts[nodes[primary]] == 2:
            print(f"PASS: {db}: {primary} already has a local standby")
            continue
        target = sorted(name for name, node in nodes.items() if counts[node] == 2)[0]
        print(f"PLAN: {db}: {primary} -> {target}", flush=True)
        if apply:
            print(cluster.kubectl("cnpg", "promote", db, target, timeout=120))
            wait_until(
                lambda: healthy_primary(db, caught_up=True) == target,
                seconds=600,
                interval=5,
            )
            print(f"PASS: {db}: {target} is primary; both standbys caught up")
    if apply:
        check_topology()
