"""Partition upkeep under lock contention: it gives up, and the worker keeps folding."""

import asyncio
import logging
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from tests.conftest import PgDatabase, _database
from tests.helpers import FakeClock
from usage_meter.config import Settings
from usage_meter.worker.main import PARTITION_CHECK_SECONDS, run_worker

WINDOW_DAYS = 100  # wider than the migration's 35 days, so older months are missing


@pytest.fixture
def db(postgres_available: None) -> Iterator[PgDatabase]:
    yield from _database(migrate=True)


async def _wait_for(predicate, timeout: float) -> bool:  # type: ignore[no-untyped-def]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return True
        await asyncio.sleep(0.05)
    return False


async def test_upkeep_gives_up_under_a_lock_and_the_worker_keeps_folding(
    db: PgDatabase, caplog: pytest.LogCaptureFixture
) -> None:
    missing = (datetime.now(UTC) - timedelta(days=WINDOW_DAYS)).strftime("events_y%Ym%m")
    owner = await asyncpg.connect(db.owner_dsn)
    blocker = await asyncpg.connect(db.app_dsn)
    clock = FakeClock()
    stop = asyncio.Event()
    settings = Settings(
        owner_database_url=db.owner_dsn,
        accept_window_days=WINDOW_DAYS,
        worker_batch_size=100,
        worker_idle_sleep=0.05,
    )

    async def partition_exists() -> bool:
        return bool(await owner.fetchval("SELECT to_regclass($1) IS NOT NULL", missing))

    async def queue_empty() -> bool:
        return await owner.fetchval("SELECT count(*) FROM rollup_pending") == 0

    try:
        assert not await partition_exists()

        # Another session holds ACCESS SHARE on events (any open transaction that
        # read it would), so creating a partition cannot get its exclusive lock.
        lock_tx = blocker.transaction()
        await lock_tx.start()
        await blocker.execute("SELECT set_config('app.tenant_id', '1', true)")
        await blocker.execute("LOCK TABLE events IN ACCESS SHARE MODE")

        caplog.set_level(logging.WARNING, logger="usage_meter.worker.main")
        started = time.monotonic()
        task = asyncio.create_task(run_worker(settings, stop, clock=clock))

        async def gave_up() -> bool:
            return any("partition upkeep skipped" in r.getMessage() for r in caplog.records)

        assert await _wait_for(gave_up, timeout=10)
        assert time.monotonic() - started < 4  # lock_timeout is 2 s
        assert not task.done()  # the worker did not exit

        # The worker keeps folding while the lock is still held.
        await owner.execute(
            "INSERT INTO rollup_pending"
            " (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)"
            " SELECT 1, 'api_calls', date_trunc('hour', now()) - make_interval(hours => i),"
            "        1, 1, 1, 1"
            " FROM generate_series(1, 250) AS i"
        )
        assert await _wait_for(queue_empty, timeout=5)
        assert not await partition_exists()

        # Lock released; the next hourly check creates the missing partition.
        await lock_tx.rollback()
        clock.advance(PARTITION_CHECK_SECONDS + 1)
        assert await _wait_for(partition_exists, timeout=5)
        assert not task.done()
    finally:
        stop.set()
        if "task" in locals():
            await asyncio.wait_for(task, timeout=5)  # also re-raises if the worker failed
        await blocker.close()
        await owner.close()
