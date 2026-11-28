"""Assignment3: Network Policy."""

from uuid import uuid4

from scripts.assignment3.cluster import kubectl, ready_pods, run_kubectl
from scripts.assignment3.demo_utils import finish, step, title, verify, wait_until

PROBE_IMAGE = "gateway-banking-platform:local"
HTTP_CHECK = "import urllib.request; urllib.request.urlopen('http://bank-a:8000/health/live', timeout=5)"
CONNECTION_CHECK = """\
import socket
try:
    socket.create_connection(("bank-a", 8000), timeout=3)
except OSError:
    print("BLOCKED")
else:
    print("CONNECTED")
"""


def network_policy() -> None:
    title(8, "NetworkPolicy enforcement (optional)")
    kubectl("get", "networkpolicy", "banking-ingress")

    step("Verify that the Gateway can access Bank A")
    gateway = wait_until(
        lambda: next((p["metadata"]["name"] for p in ready_pods("app=gateway")), None),
        seconds=60,
    )
    kubectl("exec", gateway, "--", "python", "-c", HTTP_CHECK)
    verify(True, "Gateway can reach Bank A")

    step("Try the same request from an unrelated Pod")
    probe = f"banking-probe-{uuid4().hex[:8]}"
    try:
        kubectl(
            "run",
            probe,
            "--restart=Never",
            f"--image={PROBE_IMAGE}",
            "--image-pull-policy=IfNotPresent",
            "--command",
            "--",
            "sleep",
            "300",
        )
        kubectl(
            "wait",
            f"pod/{probe}",
            "--for=condition=Ready",
            "--timeout=90s",
            timeout=100,
        )
        kubectl(
            "exec",
            probe,
            "--",
            "python",
            "-c",
            "import socket; socket.getaddrinfo('bank-a', 8000)",
        )
        verify(True, "Probe can resolve the Bank A service name")

        result = run_kubectl(
            "exec", probe, "--", "python", "-c", CONNECTION_CHECK, timeout=15
        )
        verify(
            result.returncode == 0 and result.stdout.strip() == "BLOCKED",
            "NetworkPolicy blocked access",
        )
    finally:
        run_kubectl("delete", "pod", probe, "--ignore-not-found", "--wait=false")
    finish()
