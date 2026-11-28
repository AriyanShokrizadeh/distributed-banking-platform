"""FastAPI application for each banking-shard replica."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from services.banking.config import settings
from services.banking.health import router as health
from services.banking.routes import router
from shared.database import database_pool
from shared.observability import observe


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    settings.require_token()
    with database_pool(settings.require_database_url()) as pool:
        app.state.pool = pool
        yield


app = FastAPI(
    title=f"Banking Shard {settings.shard_id} Replica {settings.replica_id}",
    lifespan=lifespan,
)
app.include_router(health)
app.include_router(router)

observe(app, "banking")
