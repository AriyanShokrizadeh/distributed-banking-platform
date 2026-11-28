"""Liveness and database readiness endpoints for a banking replica."""

from fastapi import APIRouter, HTTPException, Request
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from services.banking.config import settings

router = APIRouter()


# Health checks


@router.get("/health/live")
def live() -> dict[str, str]:
    return {
        "status": "alive",
        "shard": settings.shard_id,
        "replica": settings.replica_id,
    }


@router.get("/health/ready")
def ready(request: Request) -> dict[str, str]:
    try:
        with request.app.state.pool.connection() as conn:
            row = conn.execute(
                "SELECT NOT pg_is_in_recovery(), "
                "current_setting('max_prepared_transactions')::int > 0"
            ).fetchone()
            writable, enabled = row if row is not None else (False, False)

    except (DatabaseError, PoolTimeout) as exc:
        raise HTTPException(503, detail="Database unavailable") from exc

    if not writable:
        raise HTTPException(503, detail="Database is not primary")
    if not enabled:
        raise HTTPException(503, detail="PostgreSQL 2PC is disabled")
    return {
        "status": "ready",
        "shard": settings.shard_id,
        "replica": settings.replica_id,
    }
