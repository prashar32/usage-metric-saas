"""Liveness and readiness probes."""

import logging
from typing import Literal

import asyncpg
from fastapi import APIRouter, Request, Response, status
from pydantic import BaseModel

log = logging.getLogger(__name__)

router = APIRouter(tags=["health"])

READY_TIMEOUT_SECONDS = 2.0


class HealthStatus(BaseModel):
    status: Literal["ok", "unavailable"]


@router.get("/healthz")
async def healthz() -> HealthStatus:
    """Liveness: the process is up and serving requests. Never touches the database."""
    return HealthStatus(status="ok")


@router.get(
    "/readyz",
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"model": HealthStatus}},
)
async def readyz(request: Request, response: Response) -> HealthStatus:
    """Readiness: the database is reachable through the API's pool."""
    pool: asyncpg.Pool[asyncpg.Record] = request.app.state.pool
    try:
        async with pool.acquire(timeout=READY_TIMEOUT_SECONDS) as conn:
            await conn.fetchval("SELECT 1", timeout=READY_TIMEOUT_SECONDS)
    except Exception:
        # Any failure means "not ready"; a probe must never answer 500.
        log.warning("readiness check failed: database unreachable", exc_info=True)
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return HealthStatus(status="unavailable")
    return HealthStatus(status="ok")
