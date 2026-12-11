"""The rollup worker: folds deltas and keeps event partitions in place."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from collections.abc import Callable

import asyncpg

from usage_meter.config import Settings
from usage_meter.db import DbConn, connect_owner
from usage_meter.partitions import LOCK_TIMEOUT, ensure_event_partitions
from usage_meter.store.rollup import fold_once, queue_stats

log = logging.getLogger(__name__)

PARTITION_CHECK_SECONDS = 3600.0
# Idle ticks happen every WORKER_IDLE_SLEEP; queue stats are logged at most this often.
IDLE_LOG_SECONDS = 10.0


async def run_worker(
    settings: Settings,
    stop: asyncio.Event,
    *,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Fold until ``stop`` is set. A fold in progress always completes first.

    A full batch means more is waiting, so the next fold starts immediately;
    otherwise the worker sleeps WORKER_IDLE_SLEEP (or until stopped). Partitions
    are ensured at startup and then hourly, over the same range as migrate; an
    attempt that cannot get its lock within LOCK_TIMEOUT is logged and retried
    at the next hourly check, and folding continues. Other database errors
    propagate: the process exits and its supervisor restarts it.
    """
    conn = await connect_owner(settings)
    try:
        await ensure_partitions_step(conn, settings)
        next_partition_check = clock() + PARTITION_CHECK_SECONDS
        last_idle_log = -math.inf
        folded_since_log = 0

        while not stop.is_set():
            if clock() >= next_partition_check:
                await ensure_partitions_step(conn, settings)
                next_partition_check = clock() + PARTITION_CHECK_SECONDS

            result = await fold_once(conn, settings.worker_batch_size)
            folded_since_log += result.deltas
            if result.deltas >= settings.worker_batch_size:
                continue  # a full batch: more is probably waiting

            if clock() - last_idle_log >= IDLE_LOG_SECONDS:
                stats = await queue_stats(conn)
                log.info(
                    "idle: folded %d deltas since last report; queue depth %d, lag %.1f s",
                    folded_since_log,
                    stats.depth,
                    stats.lag_seconds,
                )
                last_idle_log = clock()
                folded_since_log = 0
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.worker_idle_sleep)
        log.info("stop requested: the last fold completed, exiting")
    finally:
        await conn.close()


async def ensure_partitions_step(conn: DbConn, settings: Settings) -> bool:
    """One partition upkeep attempt. Returns False if it could not get the lock.

    Never raises for a lock timeout: partition upkeep must not stop the fold.
    Partitions are kept 3 months ahead, so waiting until the next hourly check
    is harmless.
    """
    try:
        created = await ensure_event_partitions(conn, settings.accept_window_days)
    except asyncpg.LockNotAvailableError as exc:
        log.warning(
            "partition upkeep skipped: could not lock events within %s (%s); "
            "retrying at the next hourly check",
            LOCK_TIMEOUT,
            exc,
        )
        return False
    log.info(
        "event partitions ensured for a %d-day window: %d created",
        settings.accept_window_days,
        created,
    )
    return True
