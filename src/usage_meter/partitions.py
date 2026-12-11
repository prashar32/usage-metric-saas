"""Monthly partitions of the events table."""

from __future__ import annotations

import asyncpg

# Partitions are kept this many months past the current (UTC) month.
MONTHS_AHEAD = 3


async def ensure_event_partitions(
    conn: asyncpg.Connection[asyncpg.Record], accept_window_days: int
) -> int:
    """Ensure partitions from the month of (now - window) to MONTHS_AHEAD months ahead.

    Runs as meter_owner. Returns how many partitions were created; months that
    already exist cost a catalog lookup and no lock on events.
    """
    created: int = await conn.fetchval(
        "SELECT ensure_events_partitions("
        " ((now() AT TIME ZONE 'UTC') - make_interval(days => $1))::date,"
        " ((now() AT TIME ZONE 'UTC') + make_interval(months => $2))::date)",
        accept_window_days,
        MONTHS_AHEAD,
    )
    return created
