"""Docker Compose and PostgreSQL helpers for Assignment 2 experiments."""

import os
import subprocess

from scripts.common import ROOT, psql_args


def docker(*args: str, env: dict[str, str] | None = None) -> str:
    return subprocess.check_output(
        ["docker", *args],
        cwd=ROOT,
        text=True,
        env={**os.environ, **(env or {})},
    ).strip()


def compose(*args: str, env: dict[str, str] | None = None) -> str:
    return docker("compose", *args, env=env)


def sql(service: str, statement: str) -> str:
    database = "coordinator" if service == "db_coordinator" else "banking"
    return compose(
        "exec",
        "-T",
        service,
        *psql_args(database, database, statement),
    )


def total_money() -> int:
    query = "SELECT COALESCE(SUM(balance_minor), 0) FROM accounts"
    return sum(int(sql(shard, query)) for shard in ("db_a", "db_b"))
