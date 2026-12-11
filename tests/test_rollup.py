"""Delta queue, fold, worker and verify-rollup against real Postgres."""

import asyncio
import random
import secrets
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from tests.conftest import PgDatabase
from tests.helpers import event, ingest_app
from usage_meter import admin
from usage_meter.cli import main
from usage_meter.config import Settings
from usage_meter.store.rollup import fold_once, fold_until_empty, queue_stats
from usage_meter.verify import verify_rollup
from usage_meter.worker.main import run_worker


@pytest.fixture
async def tenant(owner_conn: asyncpg.Connection) -> tuple[int, str]:
    tenant_id = await admin.create_tenant(owner_conn, f"rollup-{secrets.token_hex(4)}")
    return tenant_id, await admin.create_key(owner_conn, tenant_id, ["ingest", "read"])


async def _post(app: FastAPI, key: str, events: list[dict[str, Any]]) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/events", json={"events": events}, headers={"Authorization": f"Bearer {key}"}
        )
    assert response.status_code == 200, response.text
    return response


async def _pending(owner: asyncpg.Connection, tenant_id: int) -> list[asyncpg.Record]:
    return await owner.fetch(
        "SELECT meter, bucket, value_sum, event_count, value_min, value_max"
        " FROM rollup_pending WHERE tenant_id = $1 ORDER BY meter, bucket, id",
        tenant_id,
    )


def _hour(hours_ago: int) -> datetime:
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    return now - timedelta(hours=hours_ago)


# --- schema and privileges ------------------------------------------------------------


async def test_app_role_inserts_deltas_without_any_sequence_grant(
    app_conn: asyncpg.Connection,
) -> None:
    has_usage = await app_conn.fetchval(
        "SELECT has_sequence_privilege('meter_app',"
        " pg_get_serial_sequence('rollup_pending', 'id'), 'USAGE')"
    )
    assert has_usage is False

    tenant_id = 900_000_000 + secrets.randbelow(1_000_000)
    async with app_conn.transaction():
        await app_conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant_id))
        new_id = await app_conn.fetchval(
            "INSERT INTO rollup_pending"
            " (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)"
            " VALUES ($1, 'm', date_trunc('hour', now()), 1, 1, 1, 1) RETURNING id",
            tenant_id,
        )
    assert new_id > 0


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE rollup_pending SET value_sum = 0",
        "DELETE FROM rollup_pending",
        "INSERT INTO usage_hourly (tenant_id, meter, bucket, value_sum, event_count,"
        " value_min, value_max) VALUES (1, 'm', now(), 1, 1, 1, 1)",
        "UPDATE usage_hourly SET value_sum = 0",
        "DELETE FROM usage_hourly",
    ],
)
async def test_app_role_cannot_change_rollups_beyond_appending_deltas(
    app_conn: asyncpg.Connection, statement: str
) -> None:
    with pytest.raises(asyncpg.InsufficientPrivilegeError, match="permission denied for table"):
        async with app_conn.transaction():
            await app_conn.execute("SELECT set_config('app.tenant_id', '1', true)")
            await app_conn.execute(statement)


@pytest.mark.parametrize("table", ["rollup_pending", "usage_hourly"])
async def test_app_role_cannot_read_another_tenants_rollup_rows(
    owner_conn: asyncpg.Connection, app_conn: asyncpg.Connection, table: str
) -> None:
    tenant_a, tenant_b = (800_000_000 + secrets.randbelow(1_000_000) for _ in range(2))
    for tenant_id in (tenant_a, tenant_b):
        await owner_conn.execute(
            f"INSERT INTO {table}"  # noqa: S608 - table name from the parametrize list
            " (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)"
            " VALUES ($1, 'm', date_trunc('hour', now()), 1, 1, 1, 1)",
            tenant_id,
        )

    # Fail closed: the setting was never set in this session.
    with pytest.raises(asyncpg.UndefinedObjectError):
        await app_conn.fetch(f"SELECT * FROM {table}")  # noqa: S608

    async with app_conn.transaction():
        await app_conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant_a))
        seen = {r["tenant_id"] for r in await app_conn.fetch(f"SELECT tenant_id FROM {table}")}  # noqa: S608
    assert seen == {tenant_a}


# --- ingest writes deltas -------------------------------------------------------------


async def test_ingest_queues_one_delta_per_meter_and_hour(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    h1, h2 = _hour(3), _hour(2)
    events = [
        event("a", occurred_at=h1 + timedelta(minutes=5), value="1.5"),
        event("b", occurred_at=h1 + timedelta(minutes=50), value="4"),
        event("c", occurred_at=h2 + timedelta(minutes=1), value="2"),
        event("d", occurred_at=h1 + timedelta(minutes=7), value="10", meter="storage"),
    ]

    response = await _post(ingest_app(app_pool), key, events)

    assert response.json() == {"accepted": 4, "duplicates": 0}
    assert [tuple(r.values()) for r in await _pending(owner_conn, tenant_id)] == [
        ("api_calls", h1, Decimal("5.5"), 2, Decimal("1.5"), Decimal(4)),
        ("api_calls", h2, Decimal(2), 1, Decimal(2), Decimal(2)),
        ("storage", h1, Decimal(10), 1, Decimal(10), Decimal(10)),
    ]


async def test_a_retried_batch_adds_no_deltas(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    events = [event(f"r{i}", occurred_at=_hour(1) + timedelta(seconds=i)) for i in range(10)]
    app = ingest_app(app_pool)

    await _post(app, key, events)
    before = await _pending(owner_conn, tenant_id)
    retry = await _post(app, key, events)

    assert retry.json() == {"accepted": 0, "duplicates": 10}
    assert await _pending(owner_conn, tenant_id) == before
    assert sum(r["event_count"] for r in before) == 10


# --- fold --------------------------------------------------------------------------------


async def test_one_fold_batch_with_two_deltas_for_the_same_bucket(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    bucket = _hour(4)
    app = ingest_app(app_pool)
    await _post(app, key, [event("x1", occurred_at=bucket, value="3")])
    await _post(app, key, [event("x2", occurred_at=bucket + timedelta(minutes=9), value="0.25")])
    assert len(await _pending(owner_conn, tenant_id)) == 2  # two deltas, one bucket

    await fold_until_empty(owner_conn, batch_size=5000)

    row = await owner_conn.fetchrow(
        "SELECT value_sum, event_count, value_min, value_max FROM usage_hourly"
        " WHERE tenant_id = $1 AND meter = 'api_calls' AND bucket = $2",
        tenant_id,
        bucket,
    )
    assert tuple(row.values()) == (Decimal("3.25"), 2, Decimal("0.25"), Decimal(3))
    assert await _pending(owner_conn, tenant_id) == []


async def test_folding_into_an_existing_bucket_adds_and_merges(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    bucket = _hour(5)
    app = ingest_app(app_pool)
    await _post(app, key, [event("y1", occurred_at=bucket, value="5")])
    await fold_until_empty(owner_conn, batch_size=5000)
    await _post(
        app,
        key,
        [event("y2", occurred_at=bucket, value="1"), event("y3", occurred_at=bucket, value="9")],
    )
    await fold_until_empty(owner_conn, batch_size=5000)

    result = await verify_rollup(owner_conn, tenant_id=tenant_id)
    row = await owner_conn.fetchrow(
        "SELECT value_sum, event_count, value_min, value_max FROM usage_hourly"
        " WHERE tenant_id = $1 AND bucket = $2",
        tenant_id,
        bucket,
    )
    assert tuple(row.values()) == (Decimal(15), 3, Decimal(1), Decimal(9))
    assert result.ok


async def test_concurrent_folds_and_ingest_leave_no_mismatches(
    migrated_db: PgDatabase, owner_conn: asyncpg.Connection
) -> None:
    rng = random.Random(7)  # noqa: S311 - seeded for a reproducible test, not crypto
    tenants = []
    for _ in range(2):
        tenant_id = await admin.create_tenant(owner_conn, f"conc-{secrets.token_hex(4)}")
        tenants.append((tenant_id, await admin.create_key(owner_conn, tenant_id, ["ingest"])))
    meters = ["api_calls", "storage", "egress"]

    def make_batch(n: int) -> list[dict[str, Any]]:
        # Event ids overlap between ingesters, so some events are duplicates.
        return [
            event(
                f"c{rng.randrange(400)}",
                occurred_at=_hour(1 + rng.randrange(6)) + timedelta(minutes=rng.randrange(60)),
                meter=meters[rng.randrange(len(meters))],
                value=str(Decimal(rng.randrange(1, 10_000)) / 100),
            )
            for _ in range(n)
        ]

    pool = await asyncpg.create_pool(migrated_db.app_dsn, min_size=5, max_size=5)
    stop = asyncio.Event()

    async def ingester(i: int) -> None:
        _, key = tenants[i % len(tenants)]
        app = ingest_app(pool)
        for _ in range(15):
            await _post(app, key, make_batch(40))

    async def folder() -> int:
        conn = await asyncpg.connect(migrated_db.owner_dsn)
        total = 0
        try:
            while not stop.is_set():
                total += (await fold_once(conn, batch_size=7)).deltas  # small batches interleave
                await asyncio.sleep(0)
        finally:
            await conn.close()
        return total

    try:
        folders = [asyncio.create_task(folder()) for _ in range(3)]
        await asyncio.gather(*(ingester(i) for i in range(5)))
        stop.set()
        folded = sum(await asyncio.gather(*folders))
    finally:
        await pool.close()
    folded += await fold_until_empty(owner_conn, batch_size=5000)  # final drain

    assert folded > 0
    assert (await queue_stats(owner_conn)).depth == 0
    for tenant_id, _ in tenants:
        result = await verify_rollup(owner_conn, tenant_id=tenant_id)
        assert result.checked > 0
        assert result.mismatches == []
        assert result.ok


# --- worker loop -------------------------------------------------------------------------


async def test_worker_drains_the_queue_and_stops_cleanly(
    migrated_db: PgDatabase,
    app_pool: asyncpg.Pool,
    owner_conn: asyncpg.Connection,
    tenant: tuple[int, str],
) -> None:
    tenant_id, key = tenant
    settings = Settings(
        owner_database_url=migrated_db.owner_dsn, worker_batch_size=3, worker_idle_sleep=0.02
    )
    stop = asyncio.Event()
    task = asyncio.create_task(run_worker(settings, stop))
    try:
        await _post(
            ingest_app(app_pool),
            key,
            [event(f"w{i}", occurred_at=_hour(i % 3) - timedelta(minutes=1)) for i in range(20)],
        )
        for _ in range(250):  # up to ~5 s
            if not await _pending(owner_conn, tenant_id):
                break
            await asyncio.sleep(0.02)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=5)

    assert await _pending(owner_conn, tenant_id) == []
    assert (await verify_rollup(owner_conn, tenant_id=tenant_id)).ok


# --- verify-rollup CLI ------------------------------------------------------------------


@pytest.mark.usefixtures("cli_env")
def test_verify_rollup_cli_reports_mismatches_and_exits_1(
    migrated_db: PgDatabase, capsys: pytest.CaptureFixture[str]
) -> None:
    async def setup() -> int:
        owner = await asyncpg.connect(migrated_db.owner_dsn)
        try:
            tenant_id = await admin.create_tenant(owner, f"verify-{secrets.token_hex(4)}")
            bucket = _hour(2)
            await owner.execute(
                "INSERT INTO events (tenant_id, occurred_at, event_id, meter, value)"
                " VALUES ($1, $2, 'v1', 'api_calls', 2), ($1, $2 + interval '1 minute', 'v2',"
                " 'api_calls', 3)",
                tenant_id,
                bucket,
            )
            await owner.execute(
                "INSERT INTO usage_hourly"
                " (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)"
                " VALUES ($1, 'api_calls', $2, 5, 2, 2, 3)",
                tenant_id,
                bucket,
            )
            return tenant_id
        finally:
            await owner.close()

    async def corrupt(tenant_id: int) -> None:
        owner = await asyncpg.connect(migrated_db.owner_dsn)
        try:
            await owner.execute(
                "UPDATE usage_hourly SET value_sum = value_sum + 1 WHERE tenant_id = $1", tenant_id
            )
        finally:
            await owner.close()

    tenant_id = asyncio.run(setup())
    assert main(["verify-rollup", "--tenant", str(tenant_id)]) == 0
    out, err = capsys.readouterr()
    assert out == ""
    assert "checked 1 buckets, 0 mismatch(es)" in err

    asyncio.run(corrupt(tenant_id))
    assert main(["verify-rollup", "--tenant", str(tenant_id)]) == 1
    out, err = capsys.readouterr()
    assert f"tenant={tenant_id} meter=api_calls" in out
    assert "raw(sum=5 count=2 min=2 max=3) rollup(sum=6 count=2 min=2 max=3)" in out
    assert "1 mismatch(es)" in err


def test_verify_rollup_rejects_times_off_the_hour(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["verify-rollup", "--from", "2026-12-01T10:30:00Z"])
    assert exit_info.value.code == 2
    assert "whole UTC hour" in capsys.readouterr().err
