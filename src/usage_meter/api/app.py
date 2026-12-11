"""FastAPI application factory. uvicorn imports ``usage_meter.api.app:app``."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from usage_meter import __version__
from usage_meter.api import health, ingest, usage
from usage_meter.api.errors import register_error_handlers
from usage_meter.auth import Authenticator, PoolKeyLookup
from usage_meter.config import get_settings
from usage_meter.db import create_app_pool
from usage_meter.log import configure_logging


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    # Each uvicorn worker is its own process, so logging is configured here too.
    configure_logging(settings.log_level)
    pool = await create_app_pool(settings)
    app.state.pool = pool
    app.state.authenticator = Authenticator(
        PoolKeyLookup(pool, acquire_timeout=settings.db_acquire_timeout)
    )
    try:
        yield
    finally:
        await pool.close()


def create_app() -> FastAPI:
    app = FastAPI(title="usage-meter", version=__version__, lifespan=lifespan)
    register_error_handlers(app)
    app.include_router(health.router)
    app.include_router(ingest.router)
    app.include_router(usage.router)
    return app


app = create_app()
