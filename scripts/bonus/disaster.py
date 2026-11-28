"""Bonus II: independent physical recovery rehearsal and permanent-loss audit."""

import json
import subprocess
from pathlib import Path
from uuid import uuid4

from scripts.assignment3 import cluster
from scripts.assignment3.checks import run_checks
from scripts.assignment3.demo_utils import verify, wait_until
from scripts.bonus import backup
from scripts.bonus.health import require_quiet, wait_all

PLUGIN = "barman-cloud.cloudnative-pg.io"


def apply(resource: dict, *, dry_run: bool = False) -> None:
    args = ["apply", "-f", "-"]
    if dry_run:
        args.append("--dry-run=server")
    subprocess.run(
        cluster.kubectl_command(*args),
        input=json.dumps(resource),
        text=True,
        check=True,
        timeout=90,
    )


def physical_checkpoint(directory: Path) -> None:
    """Take three physical base backups while writes are quiescent."""
    backup.confirm_host()
    verify(
        input("Stop all other writers until checkpoint completes. Type YES: ").strip()
        == "YES",
        "Quiescent workload confirmed",
    )
    require_quiet()
    primaries = wait_all()
    origin = backup.identity()
    before = backup.snapshot()
    directory.mkdir(parents=True, mode=0o700, exist_ok=False)
    tag = uuid4().hex[:12]
    records = {}
    for db in cluster.DATABASES:
        name = f"{db}-dr-{tag}"
        spec = {
            "apiVersion": "postgresql.cnpg.io/v1",
            "kind": "Backup",
            "metadata": {"name": name, "namespace": cluster.NAMESPACE},
            "spec": {
                "cluster": {"name": db},
                "method": "plugin",
                "pluginConfiguration": {"name": PLUGIN},
            },
        }
        apply(spec, dry_run=True)
        apply(spec)
        records[db] = {"backup": name}
    for db, record in records.items():

        def complete():
            status = cluster.resource("backup", record["backup"]).get("status", {})
            if status.get("phase") in {"failed", "error"}:
                raise AssertionError(f"{db}: backup failed: {status}")
            return status if status.get("phase") == "completed" else None

        record["status"] = wait_until(complete, seconds=1800, interval=10)
        verify(
            bool(record["status"].get("backupId")), f"{db}: physical backup ID recorded"
        )
    require_quiet()
    verify(backup.identity() == origin and wait_all() == primaries, "Source unchanged")
    verify(
        backup.snapshot() == before,
        "All application rows unchanged during physical backups",
    )
    # The same named restore point exists in each independent WAL stream. No writes
    # may occur between these points; this is a common logical recovery boundary.
    target = f"banking_dr_{tag}"
    for db in records:
        records[db]["wal"] = cluster.sql(
            db, f"SELECT pg_walfile_name(pg_create_restore_point('{target}'))"
        )
        cluster.sql(db, "SELECT pg_switch_wal()")
    for db, record in records.items():
        wal = record["wal"]
        wait_until(
            lambda: cluster.sql(db, "SELECT last_archived_wal FROM pg_stat_archiver")
            >= wal,
            seconds=300,
            interval=5,
        )
    require_quiet()
    verify(
        backup.identity() == origin
        and wait_all() == primaries
        and backup.snapshot() == before,
        "Common recovery boundary unchanged",
    )
    backup.write_json(
        directory / "physical.json",
        {
            "source": origin,
            "tag": tag,
            "target": target,
            "fingerprints": before,
            "backups": records,
        },
    )
    print("Checkpoint recorded; physical restore verification is still required.")


def restore_rehearsal(directory: Path) -> None:
    """Recover new isolated clusters to the checkpoint and compare every table."""
    manifest = json.loads((directory / "physical.json").read_text())
    verify(
        manifest["source"] == backup.identity(), "Checkpoint belongs to current cluster"
    )
    tag = manifest["tag"]
    verify(
        len(tag) == 12 and all(c in "0123456789abcdef" for c in tag),
        "Valid restore tag",
    )
    verify(manifest["target"] == f"banking_dr_{tag}", "Valid restore point")
    verify(
        set(manifest["backups"]) == set(cluster.DATABASES), "All three backups recorded"
    )
    names = {db: f"{db}-restore-{tag}" for db in cluster.DATABASES}
    resources = []
    for db, name in names.items():
        source = cluster.resource("cluster", db)["spec"]
        spec = {
            "instances": 1,
            "imageName": source["imageName"],
            "storage": source["storage"],
            "resources": source["resources"],
            "affinity": {"nodeSelector": {"banking-worker": "true"}},
            "postgresql": {"parameters": {"max_prepared_transactions": "100"}},
            "bootstrap": {
                "recovery": {
                    "source": db,
                    "database": cluster.DATABASES[db],
                    "owner": cluster.DATABASES[db],
                    "recoveryTarget": {
                        "targetName": manifest["target"],
                        "backupID": manifest["backups"][db]["status"]["backupId"],
                    },
                }
            },
            "externalClusters": [
                {
                    "name": db,
                    "plugin": {
                        "name": PLUGIN,
                        "parameters": {
                            "barmanObjectName": f"{db}-store",
                            "serverName": db,
                        },
                    },
                }
            ],
        }
        resources.append(
            {
                "apiVersion": "postgresql.cnpg.io/v1",
                "kind": "Cluster",
                "metadata": {"name": name, "namespace": cluster.NAMESPACE},
                "spec": spec,
            }
        )
    existing = {r["metadata"]["name"] for r in cluster.items("clusters")}
    verify(
        not existing.intersection(names.values()),
        "Restore names unused; never overwrite live data",
    )
    for resource in resources:
        apply(resource, dry_run=True)
    verify(
        input(
            "Create 3 isolated restore clusters (extra storage required)? Type YES: "
        ).strip()
        == "YES",
        "Restore rehearsal confirmed",
    )
    for resource in resources:
        apply(resource)
    for db, name in names.items():
        cluster.kubectl(
            "wait",
            f"cluster/{name}",
            "--for=condition=Ready",
            "--timeout=1800s",
            timeout=1820,
        )
        pod = cluster.resource("cluster", name)["status"]["currentPrimary"]
        result = cluster.pod_sql(
            pod, backup.fingerprint_query(db), database=cluster.DATABASES[db]
        )
        verify(
            backup.fingerprint(db, result) == manifest["fingerprints"][db],
            f"{db}: physical restore matches checkpoint",
        )
        verify(
            cluster.pod_sql(pod, "SELECT count(*) FROM pg_prepared_xacts") == "0",
            f"{db}: no unresolved prepared work",
        )
    backup.write_json(
        directory / "physical-verified.json",
        {
            "checkpoint_sha256": backup.sha256(directory / "physical.json"),
            "clusters": names,
        },
    )
    print(
        "Restore rehearsal passed. Keep evidence; remove only these isolated clusters when finished:"
    )
    print(
        "kubectl -n "
        + cluster.NAMESPACE
        + " delete cluster "
        + " ".join(names.values())
    )


def control_plane_checkpoint(directory: Path) -> None:
    backup.confirm_host()
    verify(
        input(
            "Stop all write clients for the entire control-plane test. Type YES: "
        ).strip()
        == "YES",
        "Quiescent control-plane test confirmed",
    )
    require_quiet()
    directory.mkdir(parents=True, mode=0o700, exist_ok=False)
    backup.write_json(
        directory / "control-audit.json",
        {
            "source": backup.identity(),
            "fingerprints": backup.snapshot(),
            "total": cluster.total_money(),
        },
    )


def control_plane_verify(directory: Path) -> None:
    manifest = json.loads((directory / "control-audit.json").read_text())
    verify(
        backup.identity() == manifest["source"],
        "Original cluster object identities recovered",
    )
    wait_all(seconds=900)
    require_quiet()
    verify(
        backup.snapshot() == manifest["fingerprints"],
        "All original financial and transaction rows preserved",
    )
    verify(cluster.total_money() == manifest["total"], "Total money unchanged")
    pods = cluster.ready_pods("app=bank-a")
    verify(len(pods) >= 2, "At least two healthy application replicas")
    old = pods[0]["metadata"]
    old_uids = {p["metadata"]["uid"] for p in cluster.items("pods", "app=bank-a")}
    cluster.kubectl("delete", "pod", old["name"], "--wait=false")
    new = wait_until(
        lambda: next(
            (
                p["metadata"]["name"]
                for p in cluster.ready_pods("app=bank-a")
                if p["metadata"]["uid"] not in old_uids
            ),
            None,
        ),
        seconds=300,
    )
    verify(bool(new), "Recovered scheduler created a new ready Pod")
    run_checks()
    require_quiet()
    verify(
        backup.snapshot() == manifest["fingerprints"],
        "Post-scheduling financial state unchanged",
    )
    backup.write_json(
        directory / "control-verified.json", {"replacement_pod": new, "passed": True}
    )
