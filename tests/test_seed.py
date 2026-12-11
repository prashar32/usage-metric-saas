"""The seed command, at a small scale, against throwaway databases."""

import json
import stat
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import pytest

from tests.conftest import PgDatabase, _database
from usage_meter.admin import AdminError
from usage_meter.auth import parse_api_key
from usage_meter.config import Settings
from usage_meter.seed import SeedOptions, plan_months, seed
from usage_meter.verify import verify_rollup

NOW = datetime.now(UTC).replace(microsecond=0)


@pytest.fixture
def db_a(postgres_available: None) -> Iterator[PgDatabase]:
    yield from _database(migrate=True)


@pytest.fixture
def db_b(postgres_available: None) -> Iterator[PgDatabase]:
    yield from _database(migrate=True)


async def _seed(db: PgDatabase, **overrides: object) -> list[str]:
    lines: list[str] = []
    options = {"events": 20_000, "months": 3, "tenants": 25, "jobs": 2, "now": NOW} | overrides
    await seed(Settings(owner_database_url=db.owner_dsn), SeedOptions(**options), out=lines.append)
    return lines


async def test_small_seed_is_skewed_bounded_and_verifies_clean(db_a: PgDatabase) -> None:
    lines = await _seed(db_a)

    conn = await asyncpg.connect(db_a.owner_dsn)
    try:
        stats = await conn.fetchrow(
            "SELECT count(*) AS events, min(occurred_at) AS first, max(occurred_at) AS last,"
            " count(DISTINCT (tenant_id, event_id)) AS distinct_ids FROM events"
        )
        per_tenant = await conn.fetch(
            "SELECT t.name, count(e.*) AS events, count(DISTINCT e.meter) AS meters"
            " FROM tenants AS t LEFT JOIN events AS e ON e.tenant_id = t.id"
            " GROUP BY t.name ORDER BY t.name"
        )
        result = await verify_rollup(conn)
        hourly = await conn.fetchval("SELECT count(*) FROM usage_hourly")
        pending = await conn.fetchval("SELECT count(*) FROM rollup_pending")
    finally:
        await conn.close()

    assert stats["events"] == 20_000
    assert stats["distinct_ids"] == 20_000
    assert stats["first"] >= plan_months(NOW, 3)[0].start
    assert stats["last"] < NOW  # nothing in the future
    counts = [row["events"] for row in per_tenant]
    assert len(counts) == 25
    assert counts == sorted(counts, reverse=True)  # rank 1 is the largest
    assert counts[0] >= 20 * counts[-1]  # Zipf: a few large tenants, a long tail
    assert all(3 <= row["meters"] <= 5 for row in per_tenant)
    assert result.mismatches == []
    assert result.ok
    assert result.checked == hourly > 0
    assert pending == 0
    assert sum(1 for line in lines if line.startswith("  20")) == 3  # one line per month


async def test_seed_is_deterministic(db_a: PgDatabase, db_b: PgDatabase) -> None:
    fingerprint = """
        SELECT md5(string_agg(
                   concat_ws('|', t.name, e.occurred_at, e.event_id, e.meter, e.value,
                             e.properties),
                   ',' ORDER BY t.name, e.occurred_at, e.event_id))
        FROM events AS e JOIN tenants AS t ON t.id = e.tenant_id
    """
    prints = []
    for db in (db_a, db_b):
        await _seed(db, events=5_000, jobs=3)
        conn = await asyncpg.connect(db.owner_dsn)
        try:
            prints.append(await conn.fetchval(fingerprint))
        finally:
            await conn.close()
    assert prints[0] == prints[1]


async def test_existing_seed_needs_reset_and_reset_replaces_it(
    db_a: PgDatabase, tmp_path: Path
) -> None:
    await _seed(db_a, events=2_000, tenants=10)
    with pytest.raises(AdminError, match="--reset"):
        await _seed(db_a, events=2_000, tenants=10)

    keys = tmp_path / "seed-keys.json"
    await _seed(db_a, events=2_000, tenants=10, reset=True, keys_out=keys)

    conn = await asyncpg.connect(db_a.owner_dsn)
    try:
        events = await conn.fetchval("SELECT count(*) FROM events")
        tenants = await conn.fetchval("SELECT count(*) FROM tenants")
        key_rows = await conn.fetchval("SELECT count(*) FROM api_keys WHERE revoked_at IS NULL")
    finally:
        await conn.close()
    assert (events, tenants, key_rows) == (2_000, 10, 10)

    entries = json.loads(keys.read_text())["tenants"]
    assert stat.S_IMODE(keys.stat().st_mode) == 0o600
    assert [entry["rank"] for entry in entries] == list(range(1, 11))
    assert sum(entry["events"] for entry in entries) == 2_000
    assert all(parse_api_key(entry["key"]) is not None for entry in entries)


async def test_a_large_tenant_month_does_not_overflow(db_a: PgDatabase) -> None:
    # 300k rows for one tenant in one month: row-number arithmetic passes 2**31.
    await _seed(db_a, events=300_000, months=1, tenants=1, jobs=1)
    conn = await asyncpg.connect(db_a.owner_dsn)
    try:
        assert await conn.fetchval("SELECT count(*) FROM events") == 300_000
    finally:
        await conn.close()
