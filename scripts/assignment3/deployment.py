"""Assignment3: Autoscaling, Rolling Update."""

import json
import os
import time
from pathlib import Path
from uuid import uuid4

from scripts.assignment3.cluster import kubectl, resource, run_kubectl, wait_rollout
from scripts.assignment3.demo_utils import finish, step, title, verify, wait_until
from scripts.assignment3.load import phase_metrics, run_load


def ready_count() -> int:
    return resource("deployment", "bank-a").get("status", {}).get("readyReplicas", 0)


def autoscaling() -> None:
    title(5, "Autoscaling under load")
    step("Check Metrics Server and Bank A HPA")
    kubectl("get", "--raw", "/apis/metrics.k8s.io/v1beta1/nodes")
    initial = ready_count()
    spec = resource("hpa", "bank-a")["spec"]
    maximum = spec["maxReplicas"]
    verify(initial == spec["minReplicas"], "Start at the healthy HPA minimum")
    verify(
        initial < maximum,
        "There is room to scale (if already at max, let HPA scale down first)",
    )

    directory = Path("evidence/assignment3")
    directory.mkdir(parents=True, exist_ok=True)
    stamp = uuid4().hex[:12]
    samples: list[dict] = []

    def sample() -> dict:
        status = resource("hpa", "bank-a").get("status", {})
        cpu = next(
            (
                metric["resource"]["current"].get("averageUtilization")
                for metric in status.get("currentMetrics", [])
                if metric.get("resource", {}).get("name") == "cpu"
            ),
            None,
        )
        snapshot = {
            "time": time.time(),
            "ready": ready_count(),
            "desired": status.get("desiredReplicas", initial),
            "cpu_utilization_percent": cpu,
        }
        samples.append(snapshot)
        return snapshot

    def scale_up() -> None:
        step("Measure traffic before, during and after HPA scale-up")
        deadline = time.monotonic() + 240
        after = None
        while time.monotonic() < deadline:
            snapshot = sample()
            if snapshot["ready"] > initial:
                if after is None:
                    after = time.monotonic() + 20
                elif time.monotonic() >= after:
                    return
            else:
                after = None
            time.sleep(1)
        raise AssertionError("HPA did not add ready replicas and sustain load")

    output = directory / f"scaling-{stamp}.json"
    try:
        results = run_load(
            scale_up, workers=24, journal=directory / f"scaling-requests-{stamp}.json"
        )
    finally:
        output.write_text(json.dumps({"samples": samples}, indent=2), encoding="utf-8")
    started = min(e["started"] for r in results for e in r.events)
    ended = max(e["finished"] for r in results for e in r.events) + 0.001
    scaling = next((s["time"] for s in samples if s["desired"] > initial), None)
    scaled = next(s["time"] for s in samples if s["ready"] > initial)
    if scaling is None:
        raise AssertionError("No HPA scale-up decision observed in samples")
    phases = {
        "before": phase_metrics(results, started, scaling),
        "during": phase_metrics(results, scaling, scaled) if scaled > scaling else None,
        "after": phase_metrics(results, scaled, ended),
    }
    report = {
        "initial_replicas": initial,
        "samples": samples,
        "phases": phases,
        "database_audit_passed": True,
        "scale_down_observed": False,
    }
    output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(phases, indent=2), flush=True)
    step("Wait for HPA to scale down after load stops")

    def scaled_down() -> bool:
        snapshot = sample()
        return snapshot["ready"] == snapshot["desired"] == initial

    try:
        wait_until(scaled_down, seconds=480, interval=10)
        report["scale_down_observed"] = True
    finally:
        output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    verify(
        all(p and p["completed_requests"] > 0 for p in phases.values()),
        "Measured completed requests in all three scaling phases",
    )
    finish()


DEPLOYMENT = "bank-a"
MARKER = "A3_ROLLOUT_MARKER"


def container_spec() -> dict:
    deployment = resource("deployment", DEPLOYMENT)
    return deployment["spec"]["template"]["spec"]["containers"][0]


def bank_image() -> tuple[str, str]:
    container = container_spec()
    return container["name"], container["image"]


def original_marker() -> str | None:
    return next(
        (
            env.get("value")
            for env in container_spec().get("env", [])
            if env["name"] == MARKER
        ),
        None,
    )


def set_image(container: str, image: str) -> None:
    kubectl("set", "image", f"deployment/{DEPLOYMENT}", f"{container}={image}")


def set_marker(value: str | None) -> None:
    setting = f"{MARKER}={value}" if value is not None else f"{MARKER}-"
    kubectl("set", "env", f"deployment/{DEPLOYMENT}", setting)


def verify_ready(image: str, message: str) -> None:
    verify(bank_image()[1] == image and ready_count() >= 2, message)


def successful_update(container: str, original_image: str, new_image: str) -> str:
    if new_image:
        step(f"Roll out a new image under load: {new_image}")
        set_image(container, new_image)
    else:
        step("Roll out a Deployment configuration change under load")
        set_marker(uuid4().hex)

    wait_rollout(DEPLOYMENT)
    current_image = new_image or original_image
    verify_ready(current_image, "Updated Deployment is ready")
    return current_image


def failed_update_and_rollback(container: str, working_image: str) -> None:
    step("Attempt an invalid image, then roll back")
    set_image(container, f"banking-banking-platform:missing-{uuid4().hex[:12]}")
    result = run_kubectl(
        "rollout", "status", f"deployment/{DEPLOYMENT}", "--timeout=30s", timeout=45
    )
    verify(result.returncode != 0, "Invalid image rollout did not become ready")

    kubectl("rollout", "undo", f"deployment/{DEPLOYMENT}")
    wait_rollout(DEPLOYMENT)
    verify_ready(working_image, "Rollback restored the last working revision")


def restore_original(container: str, image: str, marker: str | None) -> None:
    """Restore the original Deployment even when the experiment fails."""
    if bank_image()[1] != image:
        set_image(container, image)
    set_marker(marker)
    wait_rollout(DEPLOYMENT)
    verify_ready(image, "Original Deployment restored")


def rolling_update() -> None:
    title(6, "Rolling update and rollback")
    container, original_image = bank_image()
    marker = original_marker()
    new_image = os.getenv("ROLLING_UPDATE_IMAGE", "").strip()
    verify(
        not new_image or new_image != original_image,
        "Update image must differ from the running image",
    )

    def update() -> None:
        try:
            working_image = successful_update(container, original_image, new_image)
            failed_update_and_rollback(container, working_image)
        finally:
            restore_original(container, original_image, marker)

    run_load(update)
    finish()
