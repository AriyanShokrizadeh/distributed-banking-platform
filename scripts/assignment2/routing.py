"""Assignment2: Sharding, Replica Routing."""

import json
from collections import Counter

from scripts.assignment2.compose import sql
from scripts.common import ROOT, check, client, finish, step, title


def database_summary(shard: dict) -> tuple[int, str, str, int]:
    start, end = f"A{shard['start']:04d}", f"A{shard['end']:04d}"
    result = sql(
        f"db_{shard['id'].lower()}",
        "SELECT COUNT(*), MIN(account_id), MAX(account_id), "
        f"COUNT(*) FILTER (WHERE account_id < '{start}' OR account_id > '{end}') "
        "FROM accounts",
    )
    count, first, last, misplaced = result.split("|")
    return int(count), first, last, int(misplaced)


def sharding() -> None:
    title(1, "Shard distribution")
    mapping = json.loads((ROOT / "config/shard_map.json").read_text(encoding="utf-8"))

    with client() as http:
        for shard in mapping["shards"]:
            name = shard["id"]
            step(f"Shard {name}: inspect database and Gateway")
            count, first, last, misplaced = database_summary(shard)
            expected = shard["end"] - shard["start"] + 1
            print(f"  Database: {count} accounts, {first} .. {last}")
            check(
                count == expected and misplaced == 0,
                f"Shard {name} stores its own accounts",
            )
            check(
                (first, last) == (f"A{shard['start']:04d}", f"A{shard['end']:04d}"),
                f"Shard {name} has the expected range",
            )

            for account in (first, last):
                response = http.get(f"/v1/accounts/{account}/balance")
                response.raise_for_status()
                replica = response.headers.get("X-Replica-ID")
                print(
                    f"  {account} -> Shard {response.headers.get('X-Shard-ID')}, Replica {replica}"
                )
                check(
                    response.headers.get("X-Shard-ID") == name and bool(replica),
                    f"Gateway routed {account} correctly",
                )

    finish()


def replica_routing(account: str = "A0500", requests: int = 20) -> None:
    if requests < 2:
        raise ValueError("At least two requests are required")

    title(2, "Replica load balancing")
    step(f"Send {requests} balance requests for {account}")
    counts: Counter[str] = Counter()

    with client() as http:
        for _ in range(requests):
            response = http.get(f"/v1/accounts/{account}/balance")
            response.raise_for_status()
            replica = response.headers.get("X-Replica-ID")
            if not replica:
                raise RuntimeError("Missing X-Replica-ID header")
            counts[replica] += 1

    step("Requests handled by each replica")
    for replica, count in sorted(counts.items()):
        print(f"  {replica}: {count} requests")
    check(len(counts) >= 2, "Requests reached both replicas")
    check(
        max(counts.values()) - min(counts.values()) <= 1,
        "Round Robin spread is balanced",
    )
    finish()
