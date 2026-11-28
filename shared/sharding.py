"""Shard-map validation and account routing."""

import re
from itertools import pairwise
from pathlib import Path
from typing import Literal, Self
from urllib.parse import urlsplit

from pydantic import AliasChoices, BaseModel, Field, model_validator

ACCOUNT_PATTERN = re.compile(r"A[0-9]{4}")


class ShardRouteError(ValueError):
    """An account ID is invalid or has no configured owner."""


def account_number(account_id: object) -> int:
    if not isinstance(account_id, str):
        raise ShardRouteError("Account ID must be a string")
    if not ACCOUNT_PATTERN.fullmatch(account_id):
        raise ShardRouteError("Account ID must look like A0500")
    return int(account_id[1:])


class ShardConfig(BaseModel):
    shard_id: Literal["A", "B", "C"] = Field(
        validation_alias=AliasChoices("shard_id", "id")
    )
    start: int = Field(ge=1, le=9999)
    end: int = Field(ge=1, le=9999)
    replicas: tuple[str, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_range(self) -> Self:
        if self.start > self.end:
            raise ValueError(f"Invalid shard range: {self.shard_id}")
        normalized = tuple(url.rstrip("/") for url in self.replicas)
        for url in normalized:
            parsed = urlsplit(url)
            if (
                parsed.scheme not in {"http", "https"}
                or not parsed.hostname
                or parsed.username
                or parsed.password
                or parsed.query
                or parsed.fragment
                or any(char.isspace() for char in url)
            ):
                raise ValueError(f"Invalid replica URL for shard {self.shard_id}")
        self.replicas = normalized
        return self


class ShardMap(BaseModel):
    epoch: int = Field(ge=1)
    shards: tuple[ShardConfig, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_shards(self) -> Self:
        shards = sorted(self.shards, key=lambda shard: shard.start)
        if len({shard.shard_id for shard in shards}) != len(shards):
            raise ValueError("Duplicate shard IDs")

        replicas = [url for shard in shards for url in shard.replicas]
        if len(set(replicas)) != len(replicas):
            raise ValueError("Replica URLs must be unique across the shard map")

        for first, second in pairwise(shards):
            if first.end >= second.start:
                raise ValueError(
                    f"Overlapping shard ownership: {first.shard_id}/{second.shard_id}"
                )
        self.shards = tuple(shards)
        return self

    @classmethod
    def from_file(cls, path: str | Path) -> Self:
        return cls.model_validate_json(Path(path).read_bytes())

    def owner(self, account_id: str) -> ShardConfig:
        number = account_number(account_id)
        for shard in self.shards:
            if shard.start <= number <= shard.end:
                return shard
        raise ShardRouteError(
            f"Account {account_id} is outside configured shard ranges"
        )
