"""Quiescent logical backups streamed to an independent management host.

Restore verification uses a disposable PostgreSQL container, never live databases.
"""

import hashlib
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from scripts.assignment3 import cluster
from scripts.assignment3.demo_utils import verify
from scripts.bonus.health import require_quiet, wait_all

TABLES = {
    "db-a": (
        "accounts",
        "request_receipts",
        "transfer_entries",
        "participant_outcomes",
    ),
    "db-b": (
        "accounts",
        "request_receipts",
        "transfer_entries",
        "participant_outcomes",
    ),
    "db-coordinator": (
        "distributed_transactions",
        "transaction_participants",
        "fault_injections",
    ),
}
MANIFEST = "manifest.json"
PROOF = "restore-verified.json"
IMAGE = "postgres:16"


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path: Path, data: dict) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, indent=2, sort_keys=True)
        stream.write("\n")


def identity() -> dict:
    return {
        "context": cluster.CONTEXT,
        "namespace": cluster.NAMESPACE,
        "namespace_uid": cluster.resource("namespace", cluster.NAMESPACE)["metadata"][
            "uid"
        ],
        "database_uids": {
            db: cluster.resource("cluster", db)["metadata"]["uid"] for db in TABLES
        },
    }


def fingerprint_query(db: str) -> str:
    # Stable row digests, independent of physical order and PostgreSQL session timezone.
    return (
        "SET TIME ZONE 'UTC'; "
        + " UNION ALL ".join(
            f"SELECT '{table}' || '|' || count(*) || '|' || "
            "md5(coalesce(string_agg(row_hash, '' ORDER BY row_hash), '')) "
            f"FROM (SELECT md5(to_jsonb(t)::text) AS row_hash FROM public.{table} t) hashed_rows"
            for table in TABLES[db]
        )
        + " ORDER BY 1"
    )


def fingerprint(db: str, output: str) -> list[str]:
    rows = sorted(line for line in output.splitlines() if "|" in line)
    if [line.split("|")[0] for line in rows] != sorted(TABLES[db]):
        raise RuntimeError(f"{db}: incomplete fingerprint")
    return rows


def snapshot() -> dict:
    return {
        db: fingerprint(db, cluster.sql(db, fingerprint_query(db))) for db in TABLES
    }


def confirm_host() -> None:
    verify(
        input(
            "Running on a management host OUTSIDE all three VMs, with private storage? Type YES: "
        ).strip()
        == "YES",
        "Operator confirms independent backup storage",
    )


def create(directory: Path) -> None:
    confirm_host()
    verify(
        input(
            "Stop all other banking clients until backup completes. Type YES: "
        ).strip()
        == "YES",
        "Operator confirms quiescent workload",
    )
    require_quiet()
    primaries = wait_all()
    origin = identity()
    before = snapshot()
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    archives = {}
    for db, name in cluster.DATABASES.items():
        path = directory / f"{db}.dump"
        # No TTY or text decoding: pg_dump custom format is binary.
        command = cluster.kubectl_command(
            "exec",
            primaries[db],
            "-c",
            "postgres",
            "--",
            "pg_dump",
            "-U",
            "postgres",
            "-d",
            name,
            "-Fc",
            "--no-owner",
            "--no-acl",
        )
        with path.open("xb") as stream:
            subprocess.run(command, stdout=stream, check=True, timeout=900)
        verify(path.stat().st_size > 0, f"{db}: nonempty dump")
        archives[db] = {"size": path.stat().st_size, "sha256": sha256(path)}
    require_quiet()
    verify(
        identity() == origin and wait_all() == primaries,
        "Cluster and primaries unchanged during backup",
    )
    verify(
        snapshot() == before,
        "All application table fingerprints unchanged during backup",
    )
    write_json(
        directory / MANIFEST,
        {
            "version": 1,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "source": origin,
            "fingerprints": before,
            "archives": archives,
        },
    )
    print(f"Backup complete: {directory.resolve()} (restore test still required)")


def read_verified_files(directory: Path) -> dict:
    manifest = json.loads((directory / MANIFEST).read_text(encoding="utf-8"))
    verify(
        manifest.get("version") == 1
        and set(manifest["archives"]) == set(TABLES)
        and set(manifest["fingerprints"]) == set(TABLES),
        "Complete three-database backup manifest",
    )
    for db in TABLES:
        path = directory / f"{db}.dump"
        expected = manifest["archives"][db]
        verify(
            path.is_file()
            and path.stat().st_size == expected["size"] > 0
            and sha256(path) == expected["sha256"],
            f"{db}: dump size and SHA256 match",
        )
    return manifest


def docker(*args: str, **options) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], check=True, timeout=900, **options)


def restore_check(directory: Path) -> None:
    """Restore all three archives and compare actual application rows."""
    confirm_host()
    manifest = read_verified_files(directory)
    proof_path = directory / PROOF
    proof_path.unlink(missing_ok=True)
    name = f"banking-restore-{uuid4().hex[:12]}"
    # No published ports, no host mounts, no connection to Kubernetes.
    docker(
        "run",
        "-d",
        "--name",
        name,
        "--network",
        "none",
        "-e",
        "POSTGRES_HOST_AUTH_METHOD=trust",
        IMAGE,
        stdout=subprocess.DEVNULL,
    )
    try:
        for _ in range(60):
            try:
                docker(
                    "exec",
                    name,
                    "pg_isready",
                    "-h",
                    "127.0.0.1",
                    "-U",
                    "postgres",
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise RuntimeError("Isolated PostgreSQL did not become ready")
        for db in TABLES:
            target = db.replace("-", "_")
            docker("exec", name, "createdb", "-U", "postgres", target)
            with (directory / f"{db}.dump").open("rb") as stream:
                docker(
                    "exec",
                    "-i",
                    name,
                    "pg_restore",
                    "-U",
                    "postgres",
                    "-d",
                    target,
                    "--exit-on-error",
                    "--no-owner",
                    "--no-acl",
                    stdin=stream,
                )
            result = docker(
                "exec",
                name,
                "psql",
                "-X",
                "-qAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "postgres",
                "-d",
                target,
                "-c",
                fingerprint_query(db),
                capture_output=True,
                text=True,
            )
            verify(
                fingerprint(db, result.stdout) == manifest["fingerprints"][db],
                f"{db}: restored rows match backup checkpoint",
            )
    finally:
        docker("rm", "-f", "-v", name, stdout=subprocess.DEVNULL)
    # Re-check bytes after restoration; a stale proof must never authorize the fault demo.
    verify(
        read_verified_files(directory) == manifest,
        "Backup unchanged during restore test",
    )
    proof = {
        "manifest_sha256": sha256(directory / MANIFEST),
        "verified_at": datetime.now(timezone.utc).isoformat(),
    }
    write_json(proof_path, proof)
    print("ALL THREE ISOLATED RESTORES PASSED")


def require_current_backup(directory: Path) -> None:
    manifest = read_verified_files(directory)
    proof = json.loads((directory / PROOF).read_text(encoding="utf-8"))
    verify(
        proof.get("manifest_sha256") == sha256(directory / MANIFEST),
        "Isolated restore evidence matches backup",
    )
    verify(
        manifest["source"] == identity(),
        "Backup belongs to current cluster and namespace",
    )
    require_quiet()
    verify(
        manifest["fingerprints"] == snapshot(),
        "Backup checkpoint matches current live data",
    )
