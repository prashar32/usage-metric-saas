"""Connection pools, connections and tenant-scoped transactions."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from usage_meter.config import Settings

# A plain connection or one checked out of a pool; queries work the same on both.
# A `type` statement is evaluated lazily, so the subscripts never run at import.
type DbConn = asyncpg.Connection[asyncpg.Record] | asyncpg.pool.PoolConnectionProxy[asyncpg.Record]


async def create_app_pool(settings: Settings) -> asyncpg.Pool[asyncpg.Record]:
    """Pool for the API, connected as the restricted meter_app role.

    Opens ``db_pool_min`` connections up front, so startup fails fast when the
    database is unreachable.
    """
    return await asyncpg.create_pool(
        dsn=settings.app_database_url.get_secret_value(),
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        timeout=settings.db_connect_timeout,
    )


async def connect_owner(settings: Settings) -> asyncpg.Connection[asyncpg.Record]:
    """A single connection as meter_owner, for migrate and admin commands."""
    return await asyncpg.connect(
        settings.owner_database_url.get_secret_value(),
        timeout=settings.db_connect_timeout,
    )


@asynccontextmanager
async def tenant_txn(
    pool: asyncpg.Pool[asyncpg.Record], tenant_id: int, *, acquire_timeout: float
) -> AsyncIterator[DbConn]:
    """A transaction with app.tenant_id set for its duration, so RLS applies.

    set_config(..., true) is transaction-local: the setting is gone when the
    connection returns to the pool. A pool acquire that waits longer than
    ``acquire_timeout`` raises TimeoutError (mapped to 503).
    """
    async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
        await conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant_id))
        yield conn
