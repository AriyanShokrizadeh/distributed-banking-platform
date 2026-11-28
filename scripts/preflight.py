"""Validate local project inputs before running Compose or Minikube.

This is a *static* setup check. Live Kubernetes/database correctness is checked
separately by ``python -m scripts check``.
"""

import re
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_FILES = (
    "Dockerfile",
    "compose.yaml",
    "kustomization.yaml",
    "requirements.txt",
    "shared/sharding.py",
    "database/banking_schema.sql",
    "database/coordinator_schema.sql",
    "database/seed_a.sql",
    "database/seed_b.sql",
    "services/banking/app.py",
    "services/coordinator/app.py",
    "services/gateway/app.py",
)
REQUIRED_ENV = ("BANK_DB_PASSWORD", "COORD_DB_PASSWORD", "INTERNAL_API_TOKEN")
DB_PASSWORD_PATTERN = re.compile(r"[a-zA-Z0-9_-]+\Z")


class PreflightError(RuntimeError):
    """The local project configuration is missing or invalid."""


def read_env(path: Path) -> dict[str, str]:
    """Read the simple KEY=VALUE syntax used by this project's .env file."""
    values: dict[str, str] = {}
    for line_number, raw_line in enumerate(
        path.read_text(encoding="utf-8").splitlines(), 1
    ):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise PreflightError(f"{path.name}:{line_number}: expected KEY=VALUE")
        key, value = (part.strip() for part in line.split("=", 1))
        if not key or not key.isidentifier():
            raise PreflightError(f"{path.name}:{line_number}: invalid variable name")
        # Support the common quoted-value syntax accepted by Compose.
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key] = value
    return values


def validate_project(root: Path = PROJECT_ROOT) -> None:
    """Check only local inputs; do not require a running cluster or database."""
    missing = [
        relative for relative in REQUIRED_FILES if not (root / relative).is_file()
    ]
    if missing:
        raise PreflightError("Missing project files: " + ", ".join(missing))

    from shared.sharding import ShardMap

    for name in ("shard_map.json", "shard_map.k8s.json"):
        path = root / "config" / name
        if not path.is_file():
            raise PreflightError(f"Missing shard map: {path.relative_to(root)}")
        try:
            ShardMap.from_file(path)
        except (OSError, ValueError) as exc:
            raise PreflightError(f"Invalid shard map: {name}: {exc}") from exc

    env_path = root / ".env"
    if not env_path.is_file():
        raise PreflightError(
            ".env is missing. Copy .env.example to .env and set credentials"
        )
    values = read_env(env_path)
    missing_keys = [key for key in REQUIRED_ENV if not values.get(key)]
    if missing_keys:
        raise PreflightError("Missing or empty .env values: " + ", ".join(missing_keys))

    for key in ("BANK_DB_PASSWORD", "COORD_DB_PASSWORD"):
        if not DB_PASSWORD_PATTERN.fullmatch(values[key]):
            raise PreflightError(f"{key} must contain only letters, digits, '_' or '-'")


def main() -> int:
    try:
        validate_project()
    except (PreflightError, OSError) as exc:
        print(f"PREFLIGHT FAILED: {exc}")
        return 1
    print("PREFLIGHT OK: project files, shard maps and local credentials are present")
    print("Live database/Kubernetes checks: python -m scripts check")
    return 0
