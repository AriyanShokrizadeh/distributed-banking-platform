"""Offline disaster-recovery guards; real VM loss is tested separately."""

from unittest.mock import Mock
from uuid import uuid4

import pytest

from scripts.bonus import backup, disaster, financial_audit, permanent


@pytest.mark.parametrize("status", [200, 202])
def test_acknowledged_id_cannot_be_recreated_by_replay(monkeypatch, status):
    event = {"key": str(uuid4()), "status": status, "transaction_id": str(uuid4())}
    monkeypatch.setattr(financial_audit, "transaction_id", lambda _: "")
    client = Mock()
    monkeypatch.setattr(financial_audit, "client", client)

    with pytest.raises(AssertionError, match="Acknowledged transaction"):
        financial_audit.audit_transfers([event], (100, 100))

    client.assert_not_called()


@pytest.mark.parametrize(
    ("current", "target"),
    [(None, None), ("db-a-1", "db-a-1"), ("db-a-2", "db-a-3")],
)
def test_unsafe_primary_is_rejected(monkeypatch, current, target):
    status = {"currentPrimary": current, "targetPrimary": target}
    resource = Mock(return_value={"status": status})
    monkeypatch.setattr(permanent.cluster, "resource", resource)
    sql = Mock()
    monkeypatch.setattr(permanent.cluster, "pod_sql", sql)

    assert permanent.surviving_primary("db-a", {"db-a-1"}) == ""
    resource.assert_called_once_with("cluster", "db-a")
    sql.assert_not_called()


@pytest.mark.parametrize(
    ("ready", "role", "expected"),
    [
        (True, "f|off", "db-a-2"),
        (False, "f|off", ""),
        (True, "t|on", ""),
        (True, "f|on", ""),
    ],
)
def test_surviving_primary_must_be_ready_and_writable(
    monkeypatch, ready, role, expected
):
    status = {"currentPrimary": "db-a-2", "targetPrimary": "db-a-2"}
    monkeypatch.setattr(permanent.cluster, "resource", lambda *_: {"status": status})
    monkeypatch.setattr(permanent.cluster, "ready", lambda _: ready)
    sql = Mock(return_value=role)
    monkeypatch.setattr(permanent.cluster, "pod_sql", sql)

    assert permanent.surviving_primary("db-a", {"db-a-1"}) == expected
    if not ready:
        sql.assert_not_called()


def test_account_snapshot_rejects_duplicate_ownership(monkeypatch):
    monkeypatch.setattr(financial_audit.cluster, "sql", lambda *_: "A0001|100")
    with pytest.raises(AssertionError, match="Duplicate account"):
        financial_audit.account_snapshot()


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"source": {}}, "Checkpoint belongs"),
        ({"tag": "invalid"}, "Valid restore tag"),
        ({"target": "wrong"}, "Valid restore point"),
        ({"backups": {}}, "All three backups"),
    ],
)
def test_invalid_physical_checkpoint_cannot_create_clusters(
    tmp_path, monkeypatch, changes, message
):
    source = {"namespace": "banking"}
    tag = "0123456789ab"
    manifest = {
        "source": source,
        "tag": tag,
        "target": f"banking_dr_{tag}",
        "backups": dict.fromkeys(disaster.cluster.DATABASES, {}),
    }
    manifest.update(changes)
    backup.write_json(tmp_path / "physical.json", manifest)
    monkeypatch.setattr(backup, "identity", lambda: source)
    apply = Mock()
    monkeypatch.setattr(disaster, "apply", apply)

    with pytest.raises(AssertionError, match=message):
        disaster.restore_rehearsal(tmp_path)

    apply.assert_not_called()
    assert not (tmp_path / "physical-verified.json").exists()


OLD_STORAGE = {
    "pod_uid": "old-pod",
    "node": "worker-1",
    "claim": "db-a-1",
    "pvc_uid": "old-pvc",
    "volume": "old-pv-name",
    "pv_uid": "old-pv",
}


def test_reused_instance_name_with_new_claim_is_not_destroyed(monkeypatch):
    monkeypatch.setattr(
        permanent.cluster,
        "items",
        lambda *_: [{"metadata": {"name": "db-a-1", "uid": "new-pvc"}}],
    )
    destroy = Mock()
    monkeypatch.setattr(permanent.cluster, "kubectl", destroy)
    permanent.remove_lost_instance("db-a", "db-a-1", OLD_STORAGE)
    destroy.assert_not_called()


def test_mismatched_pv_uid_stops_destructive_cleanup(monkeypatch):
    monkeypatch.setattr(
        permanent.cluster,
        "items",
        lambda *_: [
            {
                "metadata": {"name": "db-a-1", "uid": "old-pvc"},
                "spec": {"volumeName": "old-pv-name"},
            }
        ],
    )
    monkeypatch.setattr(
        permanent.cluster,
        "resource",
        lambda *_: {
            "metadata": {"uid": "new-pv"},
            "spec": {"claimRef": {"uid": "old-pvc"}},
        },
    )
    destroy = Mock()
    monkeypatch.setattr(permanent.cluster, "kubectl", destroy)
    with pytest.raises(AssertionError, match="Lost volume identity unchanged"):
        permanent.remove_lost_instance("db-a", "db-a-1", OLD_STORAGE)
    destroy.assert_not_called()


@pytest.mark.parametrize("reused", [None, "pod_uid", "pvc_uid", "pv_uid"])
def test_rebuilt_storage_uses_fresh_uids(monkeypatch, reused):
    identities = [
        {"node": "worker-2", "pod_uid": f"p{i}", "pvc_uid": f"c{i}", "pv_uid": f"v{i}"}
        for i in range(3)
    ]
    if reused:
        identities[0][reused] = OLD_STORAGE[reused]
    monkeypatch.setattr(permanent, "instances", lambda _: identities)
    monkeypatch.setattr(permanent, "storage_identity", lambda pod: pod)
    lost = {"db-a-1": OLD_STORAGE}
    if reused:
        with pytest.raises(AssertionError, match="UIDs not reused"):
            permanent.verify_rebuilt_storage("db-a", lost, "worker-1")
    else:
        permanent.verify_rebuilt_storage("db-a", lost, "worker-1")
