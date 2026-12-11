"""Monthly partitions of the events table."""

from __future__ import annotations

from usage_meter.db import DbConn

# Partitions are kept this many months past the current (UTC) month.
MONTHS_AHEAD = 3

# Creating a partition takes an exclusive lock on events. While it waits for
# that lock, every new ingest and read on events queues behind it, so the wait
# is capped: past this, the attempt fails with LockNotAvailableError instead.
LOCK_TIMEOUT = "2s"


async def ensure_event_partitions(
    conn: DbConn, accept_window_days: int, *, lock_timeout: str = LOCK_TIMEOUT
) -> int:
    """Ensure partitions from the month of (now - window) to MONTHS_AHEAD months ahead.

    Runs as meter_owner, in its own transaction with a transaction-local
    lock_timeout. Returns how many partitions were created. Months that already
    exist cost a catalog lookup and no lock on events. If a missing month cannot
    get its lock within ``lock_timeout``, raises asyncpg.LockNotAvailableError
    and creates nothing (the whole call rolls back); callers decide whether to
    retry later (the worker) or fail (migrate).
    """
    async with conn.transaction():
        await conn.execute("SELECT set_config('lock_timeout', $1, true)", lock_timeout)
        created: int = await conn.fetchval(
            "SELECT ensure_events_partitions("
            " ((now() AT TIME ZONE 'UTC') - make_interval(days => $1))::date,"
            " ((now() AT TIME ZONE 'UTC') + make_interval(months => $2))::date)",
            accept_window_days,
            MONTHS_AHEAD,
        )
    return created
