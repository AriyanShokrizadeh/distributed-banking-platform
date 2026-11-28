"""Offline regression tests for the Bonus I fault experiment and placement."""

from collections import Counter
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from scripts.bonus import financial_audit, topology, worker

ROOT = Path(__file__).resolve().parents[1]
APPS = ("bank-a", "bank-b", "gateway", "coordinator")


def sample():
    return {
        "apps": dict.fromkeys(APPS, 1),
        "databases": {db: {f"{db}-1": "f|off"} for db in worker.DATABASES},
        "http": {f"/v1/accounts/{a}/balance": 200 for a in worker.AUDIT_ACCOUNTS},
    }


def test_survivor_recovery_requires_all_apps_and_databases():
    observed = sample()
    assert worker.survivor_recovery_observed([observed])
    observed["databases"]["db-b"] = {"db-b-1": "t|on"}
    assert not worker.survivor_recovery_observed([observed])
    assert not worker.survivor_recovery_observed([])


def test_unknown_or_two_primary_roles_never_prove_survivor_recovery():
    observed = sample()
    observed["databases"]["db-a"]["db-a-2"] = "unavailable"
    assert not worker.survivor_recovery_observed([observed])
    observed["databases"]["db-a"]["db-a-2"] = "f|off"
    assert not worker.survivor_recovery_observed([observed])


def test_failed_balance_read_never_proves_survivor_recovery():
    observed = sample()
    observed["http"]["/v1/accounts/A1500/balance"] = 503
    assert not worker.survivor_recovery_observed([observed])


@pytest.mark.parametrize("app", APPS)
def test_application_spread_allows_one_eligible_worker(app):
    patch_data = yaml.safe_load((ROOT / f"k8s/bonus1/patches/{app}.yaml").read_text())
    spread = next(
        p["value"][0]
        for p in patch_data
        if p["path"].endswith("topologySpreadConstraints")
    )
    assert spread["whenUnsatisfiable"] == "DoNotSchedule"
    assert spread["minDomains"] == 1
    assert spread["nodeTaintsPolicy"] == "Honor"
    assert spread["maxSkew"] == 1
    assert spread["labelSelector"]["matchLabels"] == {"app": app}


def test_database_spread_and_strict_quorum_unchanged():
    for db in worker.DATABASES:
        patch_data = yaml.safe_load(
            (ROOT / f"k8s/bonus1/patches/{db}.yaml").read_text()
        )
        assert patch_data[0]["value"][0]["minDomains"] == 2
    common = yaml.safe_load((ROOT / "k8s/bonus1/patches/db-common.yaml").read_text())
    assert any(
        p["path"].endswith("synchronous/number") and p["value"] == 2 for p in common
    )


def test_history_audit_detects_lost_acknowledged_row():
    with patch.object(
        financial_audit, "historical_rows", return_value={"db-a/receipts": Counter()}
    ):
        with pytest.raises(AssertionError, match="preexisting financial rows"):
            financial_audit.audit_history(
                {"db-a/receipts": Counter({"old": 1})}, {}, set()
            )


def test_history_audit_detects_unexpected_account_changes():
    with (
        patch.object(financial_audit, "historical_rows", return_value={}),
        patch.object(financial_audit, "account_snapshot", return_value={"A0001": 99}),
    ):
        with pytest.raises(AssertionError, match="untouched account"):
            financial_audit.audit_history({}, {"A0001": 100}, set())


def test_topology_rejects_preferred_durability():
    pods = [
        {"metadata": {"name": f"db-a-{i}"}, "spec": {"nodeName": node}}
        for i, node in enumerate(("w1", "w1", "w2"), 1)
    ]
    spec = {
        "spec": {
            "postgresql": {
                "synchronous": {
                    "number": 2,
                    "method": "any",
                    "dataDurability": "preferred",
                    "failoverQuorum": True,
                }
            }
        }
    }
    with (
        patch.object(topology, "wait_database", return_value="db-a-1"),
        patch.object(topology, "instances", return_value=pods),
        patch.object(topology, "resource", return_value=spec),
    ):
        with pytest.raises(AssertionError, match="strict synchronous"):
            topology.check_database("db-a", {"w1", "w2"})


def test_shared_worker_load_stops_before_replay(tmp_path):
    from threading import Event

    transfer_started = Event()
    actions = []
    stop_flags = []

    def fake_transfers(stop, journal, accepted):
        stop_flags.append(stop)
        transfer_started.set()
        accepted.set()
        assert stop.wait(2)
        return [{"status": 202}]

    def fake_deposits(action, **options):
        assert transfer_started.wait(2)
        action()
        assert stop_flags[0].is_set()
        assert options["accounts"] == worker.LOAD_ACCOUNTS
        assert options["settle"] is worker.settle_requests
        return []

    with (
        patch.object(worker, "transfer_load", side_effect=fake_transfers),
        patch.object(worker, "run_load", side_effect=fake_deposits),
    ):
        results, events = worker.run_worker_load(
            lambda: actions.append("fault"),
            tmp_path / "deposits.json",
            tmp_path / "transfers.jsonl",
            pause=0.2,
        )
    assert actions == ["fault"]
    assert results == []
    assert events == [{"status": 202}]


def test_shared_worker_load_stops_on_fault_error(tmp_path):
    from threading import Event

    stopped = Event()

    def fake_transfers(stop, journal, accepted):
        accepted.set()
        assert stop.wait(2)
        stopped.set()
        return []

    def fail():
        raise RuntimeError("fault failed")

    def fake_deposits(action, **options):
        action()

    with (
        patch.object(worker, "transfer_load", side_effect=fake_transfers),
        patch.object(worker, "run_load", side_effect=fake_deposits),
        pytest.raises(RuntimeError, match="fault failed"),
    ):
        worker.run_worker_load(
            fail, tmp_path / "deposits.json", tmp_path / "transfers.jsonl", pause=0.2
        )
    assert stopped.is_set()


def test_transfer_outage_distinguishes_accepted_from_committed():
    evidence = {"offline_start": 10, "offline_end": 20}
    events = [
        {"started": 1, "finished": 9, "status": 202},
        {"started": 11, "finished": 12, "status": 202},
        {
            "started": 13,
            "finished": 14,
            "status": 200,
            "completed": True,
            "decision": "COMMIT",
        },
        {
            "started": 15,
            "finished": 21,
            "status": 200,
            "completed": True,
            "decision": "COMMIT",
        },
    ]
    worker.audit_transfer_outage(events, evidence)
    assert evidence["transfer_outage"] == {
        "started": 3,
        "accepted": 2,
        "completed_commits": 1,
    }


def test_transfer_outage_requires_overlapping_traffic():
    with pytest.raises(AssertionError, match="overlaps"):
        worker.audit_transfer_outage(
            [{"started": 1, "finished": 9, "status": 200}],
            {"offline_start": 10, "offline_end": 20},
        )
