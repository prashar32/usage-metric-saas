"""Connection pools."""

from __future__ import annotations

import asyncpg

from usage_meter.config import Settings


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
