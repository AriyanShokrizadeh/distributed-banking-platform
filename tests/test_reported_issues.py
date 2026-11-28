"""Regression checks for HTTP timeouts, worker identity and resource declarations."""

from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest
import yaml

from scripts.bonus import permanent
from scripts.common import transaction_status

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("timeout", [None, 5.0])
def test_transaction_status_preserves_client_timeout(timeout):
    expected = 25.0 if timeout is None else timeout

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/transactions/tx"
        assert request.extensions["timeout"]["read"] == expected
        assert request.extensions["timeout"]["connect"] == (
            3.0 if timeout is None else timeout
        )
        return httpx.Response(200, json={"status": "COMPLETED"})

    with httpx.Client(
        base_url="http://test",
        timeout=httpx.Timeout(25, connect=3),
        transport=httpx.MockTransport(handler),
    ) as http:
        result = transaction_status(http, "tx", temporary_codes=(503,), timeout=timeout)

    assert result == {"status": "COMPLETED"}


@pytest.mark.parametrize("replacement", ["", "worker-1"])
def test_replacement_requires_distinct_worker(monkeypatch, replacement):
    answers = iter(["DESTROYED", "YES", replacement])
    monkeypatch.setattr("builtins.input", lambda _: next(answers))
    monkeypatch.setattr(permanent, "wait_until", Mock())
    monkeypatch.setattr(permanent, "inspect_survivors", Mock())
    monkeypatch.setattr(permanent.cluster, "kubectl", Mock())
    resource = Mock(return_value={"metadata": {"uid": "old"}})
    monkeypatch.setattr(permanent.cluster, "resource", resource)

    with pytest.raises(AssertionError, match="distinct identity"):
        permanent.replace_worker("worker-1", {}, "old", {})

    resource.assert_called_once_with("node", "worker-1")


@pytest.mark.parametrize("app", ["bank-a", "bank-b", "coordinator", "gateway"])
def test_deployment_declares_resources(app):
    documents = yaml.safe_load_all((ROOT / f"k8s/app/{app}.yaml").read_text())
    deployment = next(doc for doc in documents if doc["kind"] == "Deployment")
    for container in deployment["spec"]["template"]["spec"]["containers"]:
        assert container["resources"] == {
            "requests": {"cpu": "100m", "memory": "128Mi"},
            "limits": {"cpu": "500m", "memory": "384Mi"},
        }
