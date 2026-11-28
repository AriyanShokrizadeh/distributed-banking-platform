"""Offline regression checks for Bonus I. Live VM/SQL restore is separate."""

import json
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest
import yaml
from click.testing import CliRunner

from scripts.assignment3 import load
from scripts.bonus import backup, worker
from scripts.cli import app

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def backup_dir(tmp_path):
    manifest = {
        "version": 1,
        "source": {"namespace": "banking"},
        "archives": {},
        "fingerprints": {},
    }
    for db, tables in backup.TABLES.items():
        path = tmp_path / f"{db}.dump"
        path.write_bytes(b"fake test bytes")
        manifest["archives"][db] = {
            "size": path.stat().st_size,
            "sha256": backup.sha256(path),
        }
        manifest["fingerprints"][db] = [f"{t}|1|digest" for t in sorted(tables)]
    backup.write_json(tmp_path / backup.MANIFEST, manifest)
    backup.write_json(
        tmp_path / backup.PROOF,
        {"manifest_sha256": backup.sha256(tmp_path / backup.MANIFEST)},
    )
    return tmp_path, manifest


def test_integrity_rejects_modified_archive(backup_dir):
    directory, manifest = backup_dir
    assert backup.read_verified_files(directory) == manifest
    (directory / "db-a.dump").write_bytes(b"other test bytes")
    with pytest.raises(AssertionError, match="SHA256"):
        backup.read_verified_files(directory)


@pytest.mark.parametrize("invalid", ["proof", "cluster", "live-state"])
def test_worker_requires_matching_restore_and_current_checkpoint(
    backup_dir, monkeypatch, invalid
):
    directory, manifest = backup_dir
    monkeypatch.setattr(backup, "identity", lambda: manifest["source"])
    monkeypatch.setattr(backup, "require_quiet", lambda: None)
    monkeypatch.setattr(backup, "snapshot", lambda: manifest["fingerprints"])
    backup.require_current_backup(directory)
    if invalid == "proof":
        (directory / backup.PROOF).write_text(json.dumps({"manifest_sha256": "stale"}))
    elif invalid == "cluster":
        monkeypatch.setattr(backup, "identity", lambda: {})
    else:
        monkeypatch.setattr(backup, "snapshot", lambda: {})
    with pytest.raises(AssertionError):
        backup.require_current_backup(directory)


def test_restore_mismatch_does_not_leave_valid_proof(backup_dir, monkeypatch):
    directory, _ = backup_dir
    monkeypatch.setattr(backup, "confirm_host", lambda: None)
    docker = Mock()
    docker.return_value.stdout = ""
    monkeypatch.setattr(backup, "docker", docker)
    with pytest.raises(RuntimeError, match="incomplete fingerprint"):
        backup.restore_check(directory)
    assert not (directory / backup.PROOF).exists()
    assert docker.call_args.args[:3] == ("rm", "-f", "-v")
    assert "--network" in docker.call_args_list[0].args
    assert "none" in docker.call_args_list[0].args


def test_restore_proof_after_three_matching_restores(backup_dir, monkeypatch):
    directory, manifest = backup_dir
    monkeypatch.setattr(backup, "confirm_host", lambda: None)

    def docker(*args, **kwargs):
        if "psql" in args:
            name = args[args.index("-d") + 1].replace("_", "-")
            return Mock(stdout="\n".join(manifest["fingerprints"][name]))
        return Mock()

    monkeypatch.setattr(backup, "docker", docker)
    backup.restore_check(directory)
    proof = json.loads((directory / backup.PROOF).read_text())
    assert proof["manifest_sha256"] == backup.sha256(directory / backup.MANIFEST)


def test_fingerprint_covers_all_application_tables():
    for db, tables in backup.TABLES.items():
        query = backup.fingerprint_query(db)
        assert all(f"public.{table}" in query for table in tables)
        assert "SET TIME ZONE 'UTC'" in query
        assert "ORDER BY row_hash" in query


def test_two_shard_receipt_audit(monkeypatch):
    a, b = uuid4(), uuid4()
    before = {"A0930": 10, "A1930": 20}
    monkeypatch.setattr(load, "balance", lambda account: before[account] + 1)

    def receipts(db, keys):
        assert set(keys) <= ({a} if db == "db-a" else {b})
        return len(keys)

    monkeypatch.setattr(load, "receipt_count", receipts)
    load._verify_results(
        before,
        [load.LoadResults("A0930", [a], [a]), load.LoadResults("A1930", [b], [b])],
    )


def test_replay_only_original_unacknowledged_key(monkeypatch):
    acknowledged, unknown = uuid4(), uuid4()
    result = load.LoadResults("A1930", [acknowledged, unknown], [acknowledged])
    monkeypatch.setattr(worker, "wait_all", lambda **_: None)
    monkeypatch.setattr(worker, "receipt_count", lambda db, keys: len(keys))
    response = Mock(status_code=200)
    request = Mock(return_value=response)
    monkeypatch.setattr(worker, "account_request", request)
    monkeypatch.setattr(worker, "wait_until", lambda action, **_: action())
    worker.settle_requests([result])
    assert request.call_count == 1
    assert request.call_args.args[-1] == unknown
    assert result.acknowledged == [acknowledged]


def test_outage_requires_activity_on_both_shards():
    events = [
        {"started": 1, "finished": 2, "status": 200},
        {"started": 4, "finished": 8, "status": 503},
    ]
    evidence = {"offline_start": 3, "offline_end": 10}
    a = load.LoadResults("A0930", events=events)
    b = load.LoadResults("A1930", events=events)
    worker.audit_outage([a, b], evidence)
    with pytest.raises(AssertionError, match="db-b"):
        worker.audit_outage([a], evidence)


def test_bonus_only_coordinator_placement():
    base = list(yaml.safe_load_all((ROOT / "k8s/app/coordinator.yaml").read_text()))
    assert base[1]["spec"]["replicas"] == 1
    overlay = yaml.safe_load((ROOT / "k8s/bonus1/kustomization.yaml").read_text())
    assert any(p["target"].get("name") == "coordinator" for p in overlay["patches"])
    patch = yaml.safe_load((ROOT / "k8s/bonus1/patches/coordinator.yaml").read_text())
    assert any(p["path"] == "/spec/replicas" and p["value"] == 2 for p in patch)


def test_worker_requires_backup_argument():
    result = CliRunner().invoke(app, ["bonus", "worker"])
    assert result.exit_code == 2
    assert "--backup-dir" in result.output
