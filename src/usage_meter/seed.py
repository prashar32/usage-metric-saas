"""usage-meter seed: load a large, skewed, deterministic dataset with direct SQL.

Runs as meter_owner and bypasses the API, the acceptance window and
rollup_pending. See docs/design.md section 10.

- Tenants seed-tenant-0001..N with Zipf-like sizes (weight 1/rank), 3 to 5
  meters each, chosen with a fixed random seed.
- Event counts are allocated exactly (largest remainder): to months in
  proportion to the time each covers, then to tenants by weight. No event is
  later than the seed's "now".
- Each month is one INSERT ... SELECT straight into that month's partition,
  ordered by (tenant_id, occurred_at) so the primary key is appended to
  rather than split. Months load in parallel (--jobs); each job has its own
  connection and partition, so jobs do not contend.
- Row values are pure functions of (tenant rank, month, row number), never of
  database ids or random(), so the same inputs give the same data.
- Then usage_hourly is built with one INSERT ... SELECT ... GROUP BY ordered by
  key, and events and usage_hourly are vacuumed and analyzed.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from usage_meter import admin
from usage_meter.admin import AdminError
from usage_meter.config import Settings
from usage_meter.db import DbConn, connect_owner

RANDOM_SEED = 20261211
TENANT_PREFIX = "seed-tenant-"
METER_POOL = ("api_calls", "storage_gb_hours", "egress_gb", "compute_seconds", "active_users")
SESSION_SETTINGS = (
    # Bulk load: losing the last few commits in a crash is fine for a seed.
    "SET synchronous_commit = off",
    # Room to sort a month in memory (about 95 MB per million rows) and for
    # the usage_hourly aggregation. Per seed session, so --jobs 4 can use 2 GB.
    "SET work_mem = '512MB'",
)

# One month for one partition. $1 rank[], $2 tenant_id[], $3 count[], $4 meters
# (comma-joined) [], $5 meter count[], $6 month start, $7 span in seconds,
# $8 event_id prefix. occurred_at grows with g inside a tenant, so ORDER BY
# (tenant_id, occurred_at) is also (tenant_id, g).
_LOAD_MONTH = """
INSERT INTO {partition} (tenant_id, occurred_at, event_id, meter, value, properties)
SELECT t.tenant_id,
       $6::timestamptz + make_interval(secs => $7::float8 * (
           (g - 1) + ((g * 2654435761 + t.rank * 40503) % 1000003)::float8 / 1000003
       ) / t.n) AS occurred_at,
       $8 || '-' || g AS event_id,
       split_part(t.meters, ',', 1 + ((g * 31 + t.rank) % t.n_meters)::int) AS meter,
       ((g * 7919 + t.rank * 104729) % 5000 + 1) * 0.01 AS value,
       CASE WHEN g % 10 = 0 THEN jsonb_build_object('region', 'r' || (g % 4)) END AS properties
FROM unnest($1::int[], $2::bigint[], $3::int[], $4::text[], $5::int[])
     AS t(rank, tenant_id, n, meters, n_meters)
CROSS JOIN LATERAL generate_series(1::bigint, t.n) AS g  -- bigint: g * 7919 passes 2**31
ORDER BY t.tenant_id, occurred_at
"""

_BUILD_USAGE_HOURLY = """
INSERT INTO usage_hourly (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)
SELECT tenant_id, meter, date_trunc('hour', occurred_at, 'UTC') AS bucket,
       sum(value), count(*), min(value), max(value)
FROM events
WHERE tenant_id = ANY($1::bigint[])
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""

_SIZES = """
SELECT (SELECT sum(pg_relation_size(relid)) FROM pg_partition_tree('events') WHERE isleaf)
           AS events_table,
       (SELECT sum(pg_indexes_size(relid)) FROM pg_partition_tree('events') WHERE isleaf)
           AS events_indexes,
       pg_relation_size('usage_hourly') AS usage_hourly_table,
       pg_indexes_size('usage_hourly')  AS usage_hourly_indexes
"""


@dataclass(frozen=True)
class SeedOptions:
    events: int
    months: int
    tenants: int
    jobs: int = 4
    keys_out: Path | None = None
    reset: bool = False
    now: datetime | None = None  # pinned in tests; defaults to the current second


@dataclass(frozen=True)
class Month:
    start: datetime
    end: datetime  # exclusive; "now" for the current month

    @property
    def partition(self) -> str:
        return f"events_y{self.start:%Y}m{self.start:%m}"

    @property
    def label(self) -> str:
        return f"{self.start:%Y-%m}"

    @property
    def seconds(self) -> float:
        return (self.end - self.start).total_seconds()


@dataclass(frozen=True)
class Profile:
    rank: int  # 1 = largest
    weight: float
    meters: tuple[str, ...]


@dataclass(frozen=True)
class MonthResult:
    month: Month
    rows: int
    seconds: float


@dataclass(frozen=True)
class SeedReport:
    tenant_ids: list[int]
    months: list[MonthResult]
    load_seconds: float
    usage_hourly_rows: int
    usage_hourly_seconds: float
    vacuum_seconds: float
    total_seconds: float
    sizes: dict[str, int]


def plan_months(now: datetime, count: int) -> list[Month]:
    """The last ``count`` calendar months (UTC), oldest first, ending at ``now``."""
    starts: list[datetime] = []
    year, month = now.year, now.month
    for _ in range(count):
        starts.append(datetime(year, month, 1, tzinfo=UTC))
        year, month = (year - 1, 12) if month == 1 else (year, month - 1)
    starts.reverse()
    ends = [*starts[1:], now]
    return [Month(start, end) for start, end in zip(starts, ends, strict=True)]


def allocate(total: int, weights: Sequence[float]) -> list[int]:
    """Split ``total`` into integers proportional to ``weights`` (largest remainder)."""
    weight_sum = sum(weights)
    exact = [total * w / weight_sum for w in weights]
    counts = [int(x) for x in exact]
    by_remainder = sorted(range(len(exact)), key=lambda i: (counts[i] - exact[i], i))
    for i in by_remainder[: total - sum(counts)]:
        counts[i] += 1
    return counts


def tenant_profiles(count: int) -> list[Profile]:
    rng = random.Random(RANDOM_SEED)  # noqa: S311 - deterministic test data, not crypto
    return [
        Profile(
            rank=rank,
            weight=1.0 / rank,  # Zipf, exponent 1
            meters=tuple(rng.sample(METER_POOL, rng.randint(3, 5))),
        )
        for rank in range(1, count + 1)
    ]


async def seed(
    settings: Settings, options: SeedOptions, *, out: Callable[[str], None] = print
) -> SeedReport:
    if min(options.events, options.months, options.tenants, options.jobs) < 1:
        raise AdminError("--events, --months, --tenants and --jobs must all be at least 1")
    started = time.perf_counter()
    now = (options.now or datetime.now(UTC)).replace(microsecond=0)
    months = plan_months(now, options.months)
    profiles = tenant_profiles(options.tenants)

    owner = await connect_owner(settings)
    try:
        await _prepare(owner, options.reset, out)
        tenant_ids = await _create_tenants(owner, options.tenants)
        for month in months:
            await owner.execute("SELECT ensure_events_partition($1)", month.start.date())

        weights = [p.weight for p in profiles]
        month_counts = [
            allocate(month_total, weights)
            for month_total in allocate(options.events, [m.seconds for m in months])
        ]
        out(
            f"seed: {options.tenants} tenants, {options.events:,} events over "
            f"{options.months} months ({months[0].label} .. {months[-1].label}), "
            f"{options.jobs} jobs"
        )

        load_started = time.perf_counter()
        semaphore = asyncio.Semaphore(options.jobs)
        results = await asyncio.gather(
            *(
                _load_month(settings, semaphore, month, counts, profiles, tenant_ids, out)
                for month, counts in zip(months, month_counts, strict=True)
            )
        )
        load_seconds = time.perf_counter() - load_started
        loaded = sum(r.rows for r in results)
        out(
            f"loaded {loaded:,} events in {load_seconds:.1f} s "
            f"({loaded / load_seconds:,.0f} rows/s)"
        )

        for statement in SESSION_SETTINGS:
            await owner.execute(statement)
        step = time.perf_counter()
        status = await owner.execute(_BUILD_USAGE_HOURLY, tenant_ids)
        hourly_rows = int(status.split()[-1])
        hourly_seconds = time.perf_counter() - step
        out(f"usage_hourly: {hourly_rows:,} rows in {hourly_seconds:.1f} s")

        step = time.perf_counter()
        await owner.execute("VACUUM ANALYZE events")
        await owner.execute("VACUUM ANALYZE usage_hourly")
        vacuum_seconds = time.perf_counter() - step
        out(f"vacuum analyze: {vacuum_seconds:.1f} s")

        if options.keys_out is not None:
            per_tenant = [sum(column) for column in zip(*month_counts, strict=True)]
            await _write_keys(owner, options.keys_out, profiles, tenant_ids, per_tenant, out)

        size_row = await owner.fetchrow(_SIZES)
        assert size_row is not None  # noqa: S101 - a SELECT without FROM returns one row
        sizes = {key: int(value or 0) for key, value in size_row.items()}
    finally:
        await owner.close()

    total_seconds = time.perf_counter() - started
    out(f"total: {total_seconds:.1f} s")
    out(
        f"sizes: events {_gb(sizes['events_table'])} table + "
        f"{_gb(sizes['events_indexes'])} indexes; usage_hourly "
        f"{_gb(sizes['usage_hourly_table'])} table + {_gb(sizes['usage_hourly_indexes'])} indexes"
    )
    return SeedReport(
        tenant_ids=tenant_ids,
        months=sorted(results, key=lambda r: r.month.start),
        load_seconds=load_seconds,
        usage_hourly_rows=hourly_rows,
        usage_hourly_seconds=hourly_seconds,
        vacuum_seconds=vacuum_seconds,
        total_seconds=total_seconds,
        sizes=sizes,
    )


async def _prepare(owner: DbConn, reset: bool, out: Callable[[str], None]) -> None:
    existing = [
        row["id"]
        for row in await owner.fetch(
            "SELECT id FROM tenants WHERE name LIKE $1", f"{TENANT_PREFIX}%"
        )
    ]
    if not existing:
        return
    if not reset:
        raise AdminError(
            f"{len(existing)} seed tenants already exist; rerun with --reset to replace them"
        )
    others = await owner.fetchval(
        "SELECT count(*) FROM tenants WHERE name NOT LIKE $1", f"{TENANT_PREFIX}%"
    )
    started = time.perf_counter()
    if others == 0:
        # Only seed tenants exist: truncating is far faster than deleting rows.
        await owner.execute(
            "TRUNCATE events, rollup_pending, usage_hourly, api_keys, tenants RESTART IDENTITY"
        )
    else:
        async with owner.transaction():
            for table in ("events", "rollup_pending", "usage_hourly", "api_keys"):
                await owner.execute(
                    f"DELETE FROM {table} WHERE tenant_id = ANY($1::bigint[])",  # noqa: S608
                    existing,
                )
            await owner.execute("DELETE FROM tenants WHERE id = ANY($1::bigint[])", existing)
    out(f"reset: removed {len(existing)} seed tenants in {time.perf_counter() - started:.1f} s")


async def _create_tenants(owner: DbConn, count: int) -> list[int]:
    width = max(4, len(str(count)))
    rows = await owner.fetch(
        "INSERT INTO tenants (name)"
        " SELECT $1 || lpad(i::text, $2, '0') FROM generate_series(1, $3) AS i ORDER BY i"
        " RETURNING id, name",
        TENANT_PREFIX,
        width,
        count,
    )
    return [row["id"] for row in sorted(rows, key=lambda row: row["name"])]


async def _load_month(
    settings: Settings,
    semaphore: asyncio.Semaphore,
    month: Month,
    counts: Sequence[int],
    profiles: Sequence[Profile],
    tenant_ids: Sequence[int],
    out: Callable[[str], None],
) -> MonthResult:
    async with semaphore:
        conn = await connect_owner(settings)
        try:
            for statement in SESSION_SETTINGS:
                await conn.execute(statement)
            started = time.perf_counter()
            status = await conn.execute(
                _LOAD_MONTH.format(partition=month.partition),
                [p.rank for p in profiles],
                list(tenant_ids),
                list(counts),
                [",".join(p.meters) for p in profiles],
                [len(p.meters) for p in profiles],
                month.start,
                month.seconds,
                f"s{month.start:%Y%m}",
            )
            seconds = time.perf_counter() - started
        finally:
            await conn.close()
    rows = int(status.split()[-1])
    out(f"  {month.label}  {rows:>12,} rows  {seconds:7.1f} s")
    return MonthResult(month, rows, seconds)


async def _write_keys(
    owner: DbConn,
    path: Path,
    profiles: Sequence[Profile],
    tenant_ids: Sequence[int],
    per_tenant: Sequence[int],
    out: Callable[[str], None],
) -> None:
    entries = []
    for profile, tenant_id, events in zip(profiles, tenant_ids, per_tenant, strict=True):
        key = await admin.create_key(owner, tenant_id, ["ingest", "read"])
        entries.append(
            {
                "tenant_id": tenant_id,
                "rank": profile.rank,
                "events": events,
                "meters": list(profile.meters),
                "key": key,
            }
        )
    await asyncio.to_thread(_write_private, path, json.dumps({"tenants": entries}, indent=1) + "\n")
    out(f"keys: wrote {len(entries)} ingest+read keys to {path} (largest tenant first)")


def _write_private(path: Path, text: str) -> None:
    """Write a file only its owner can read: it holds live API keys."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(text)
    os.chmod(path, 0o600)  # if the file already existed with wider permissions


def _gb(size: int) -> str:
    return f"{size / 1024**3:.2f} GB"
