"""GET /v1/usage against real Postgres."""

import asyncio
import random
import secrets
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from tests.conftest import PgDatabase
from tests.helpers import event, ingest_app
from usage_meter import admin
from usage_meter.db import tenant_txn
from usage_meter.store.rollup import fold_once, fold_until_empty
from usage_meter.store.usage import usage_sql


async def _tenant(owner: asyncpg.Connection, scopes: list[str] | None = None) -> tuple[int, str]:
    tenant_id = await admin.create_tenant(owner, f"usage-{secrets.token_hex(4)}")
    return tenant_id, await admin.create_key(owner, tenant_id, scopes or ["ingest", "read"])


async def _ingest(app: FastAPI, key: str, events: list[dict[str, Any]]) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/events", json={"events": events}, headers={"Authorization": f"Bearer {key}"}
        )
    assert response.status_code == 200, response.text


async def _usage(app: FastAPI, key: str, **params: Any) -> httpx.Response:
    query = [
        (name, value.isoformat() if isinstance(value, datetime) else value)
        for name, values in params.items()
        for value in (values if isinstance(values, list) else [values])
    ]
    query = [("from" if n == "start" else "to" if n == "end" else n, v) for n, v in query]
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get(
            "/v1/usage", params=query, headers={"Authorization": f"Bearer {key}"}
        )


def _floor_hour(when: datetime) -> datetime:
    return when.replace(minute=0, second=0, microsecond=0)


def _hour(hours_ago: int) -> datetime:
    return _floor_hour(datetime.now(UTC)) - timedelta(hours=hours_ago)


def _month_start(when: datetime) -> datetime:
    return when.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


# --- correctness -------------------------------------------------------------------------


async def test_the_answer_is_the_same_before_and_after_the_worker_folds(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    tenant_id, key = await _tenant(owner_conn)
    app = ingest_app(app_pool)
    await _ingest(
        app,
        key,
        [
            event(
                f"e{i}",
                occurred_at=_hour(1 + i % 30) + timedelta(minutes=i % 60),
                meter=("api_calls", "storage")[i % 2],
                value=f"{i % 7}.{i % 10}",
            )
            for i in range(120)
        ],
    )
    start, end = _hour(48), _hour(-1)
    shapes = ("hour", "day", "month", "total")

    before = {
        g: (await _usage(app, key, start=start, end=end, granularity=g)).json() for g in shapes
    }
    pending = await owner_conn.fetchval(
        "SELECT count(*) FROM rollup_pending WHERE tenant_id = $1", tenant_id
    )
    await fold_until_empty(owner_conn, batch_size=5000)
    after = {
        g: (await _usage(app, key, start=start, end=end, granularity=g)).json() for g in shapes
    }

    assert pending > 0  # "before" really was served from pending deltas
    assert (
        await owner_conn.fetchval(
            "SELECT count(*) FROM rollup_pending WHERE tenant_id = $1", tenant_id
        )
        == 0
    )
    assert after == before
    assert sum(row["count"] for row in before["total"]["data"]) == 120


async def test_the_merged_read_always_equals_raw_events_under_concurrent_load(
    migrated_db: PgDatabase, owner_conn: asyncpg.Connection
) -> None:
    tenant_id, key = await _tenant(owner_conn, ["ingest"])
    rng = random.Random(11)  # noqa: S311 - seeded for a reproducible test, not crypto
    start, end = _hour(8), _hour(-1)
    # The endpoint's own statement (hour granularity, all meters), compared with
    # raw aggregates from events, in one statement and so one snapshot.
    invariant = f"""
        WITH merged AS ({usage_sql(total=False, with_meter_filter=False)}),
        raw AS (
            SELECT meter, date_trunc('hour', occurred_at, 'UTC') AS period_start,
                   sum(value) AS value_sum, count(*) AS event_count,
                   min(value) AS value_min, max(value) AS value_max
            FROM events
            WHERE tenant_id = $1 AND occurred_at >= $2 AND occurred_at < $3
            GROUP BY 1, 2
        )
        SELECT count(*) AS mismatches,
               (SELECT coalesce(sum(event_count), 0) FROM raw) AS events_seen
        FROM merged AS m
        FULL OUTER JOIN raw AS r ON r.meter = m.meter AND r.period_start = m.period_start
        WHERE (m.value_sum, m.event_count, m.value_min, m.value_max)
              IS DISTINCT FROM (r.value_sum, r.event_count, r.value_min, r.value_max)
    """  # noqa: S608 - fixed SQL from usage_sql, values are bind parameters

    pool = await asyncpg.create_pool(migrated_db.app_dsn, min_size=6, max_size=6)
    done = asyncio.Event()
    checks: list[tuple[int, int]] = []

    async def ingester(n: int) -> None:
        app = ingest_app(pool)
        for _ in range(12):
            await _ingest(
                app,
                key,
                [
                    event(
                        f"i{rng.randrange(600)}",
                        occurred_at=_hour(1 + rng.randrange(7))
                        + timedelta(minutes=rng.randrange(60)),
                        meter=("a", "b", "c")[rng.randrange(3)],
                        value=str(rng.randrange(1, 1000) / 10),
                    )
                    for _ in range(30)
                ],
            )

    async def folder() -> None:
        conn = await asyncpg.connect(migrated_db.owner_dsn)
        try:
            while not done.is_set():
                await fold_once(conn, batch_size=5)
                await asyncio.sleep(0)
        finally:
            await conn.close()

    async def checker() -> None:
        while not done.is_set() or len(checks) < 50:
            async with tenant_txn(pool, tenant_id, acquire_timeout=5) as conn:
                row = await conn.fetchrow(invariant, tenant_id, start, end, "hour")
            checks.append((row["mismatches"], row["events_seen"]))
            await asyncio.sleep(0)

    try:
        background = [asyncio.create_task(folder()) for _ in range(2)]
        check_task = asyncio.create_task(checker())
        await asyncio.gather(*(ingester(n) for n in range(4)))
        done.set()
        await asyncio.gather(*background)
        await check_task
    finally:
        await pool.close()

    assert len(checks) >= 50
    assert [mismatches for mismatches, _ in checks] == [0] * len(checks)
    assert len({seen for _, seen in checks}) > 1  # checks really ran while data was changing


async def test_day_and_month_periods_are_utc(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    _, key = await _tenant(owner_conn)
    app = ingest_app(app_pool)
    day = _floor_hour(datetime.now(UTC) - timedelta(days=3)).replace(hour=0)
    next_day = day + timedelta(days=1)
    # 18:45Z is already the next day in India (UTC+05:30); 23:30Z is still this day in UTC.
    await _ingest(
        app,
        key,
        [
            event("d1", occurred_at=day.replace(hour=18, minute=45), meter="daily"),
            event("d2", occurred_at=day.replace(hour=23, minute=30), meter="daily"),
            event("d3", occurred_at=next_day.replace(minute=30), meter="daily"),
        ],
    )
    month = _month_start(datetime.now(UTC))
    if datetime.now(UTC) - month < timedelta(hours=2):  # keep month + 30 min in the past
        month = _month_start(month - timedelta(days=1))
    previous_month = _month_start(month - timedelta(days=1))
    await _ingest(
        app,
        key,
        [
            event("m1", occurred_at=month - timedelta(minutes=30), meter="monthly"),
            event("m2", occurred_at=month + timedelta(minutes=30), meter="monthly"),
        ],
    )

    days = await _usage(
        app, key, start=day, end=day + timedelta(days=2), granularity="day", meter="daily"
    )
    months = await _usage(
        app,
        key,
        start=previous_month,
        end=_month_start(month + timedelta(days=32)),
        granularity="month",
        meter="monthly",
    )

    assert [(r["period_start"], r["count"]) for r in days.json()["data"]] == [
        (day.isoformat().replace("+00:00", "Z"), 2),
        (next_day.isoformat().replace("+00:00", "Z"), 1),
    ]
    assert [(r["period_start"], r["count"]) for r in months.json()["data"]] == [
        (previous_month.isoformat().replace("+00:00", "Z"), 1),
        (month.isoformat().replace("+00:00", "Z"), 1),
    ]


async def test_meter_filter(app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection) -> None:
    _, key = await _tenant(owner_conn)
    app = ingest_app(app_pool)
    await _ingest(
        app,
        key,
        [event(f"f{m}", occurred_at=_hour(2), meter=m) for m in ("alpha", "beta", "gamma")],
    )
    window = {"start": _hour(3), "end": _hour(-1), "granularity": "total"}

    def meters(response: httpx.Response) -> list[str]:
        return [row["meter"] for row in response.json()["data"]]

    assert meters(await _usage(app, key, **window)) == ["alpha", "beta", "gamma"]
    assert meters(await _usage(app, key, **window, meter="beta")) == ["beta"]
    assert meters(await _usage(app, key, **window, meter=["gamma", "alpha"])) == ["alpha", "gamma"]
    assert meters(await _usage(app, key, **window, meter="nothing")) == []


async def test_totals_are_exact_decimal_strings_without_period_start(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    _, key = await _tenant(owner_conn)
    app = ingest_app(app_pool)
    await _ingest(
        app,
        key,
        [
            event("t1", occurred_at=_hour(2), value="0.1"),
            event("t2", occurred_at=_hour(5), value="0.2"),
        ],
    )

    response = await _usage(app, key, start=_hour(6), end=_hour(-1), granularity="total")

    assert response.status_code == 200
    body = response.json()
    assert body["granularity"] == "total"
    assert set(body) == {"from", "to", "granularity", "data"}
    assert body["data"] == [
        {"meter": "api_calls", "sum": "0.3", "count": 2, "min": "0.1", "max": "0.2"}
    ]


async def test_a_tenant_never_sees_another_tenants_usage(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    (_, key_a), (_, key_b) = await _tenant(owner_conn), await _tenant(owner_conn)
    app = ingest_app(app_pool)
    when = _hour(2)
    await _ingest(app, key_a, [event("same", occurred_at=when, value="1")])
    await _ingest(
        app,
        key_b,
        [
            event("same", occurred_at=when, value="100"),
            event("only-b", occurred_at=when, value="5", meter="b_only"),
        ],
    )
    await fold_until_empty(owner_conn, batch_size=5000)
    await _ingest(app, key_b, [event("late", occurred_at=when, value="7")])  # still pending

    window = {"start": _hour(3), "end": _hour(-1), "granularity": "total"}
    a = (await _usage(app, key_a, **window)).json()["data"]
    b = (await _usage(app, key_b, **window)).json()["data"]

    assert a == [{"meter": "api_calls", "sum": "1", "count": 1, "min": "1", "max": "1"}]
    assert [(r["meter"], r["sum"], r["count"]) for r in b] == [
        ("api_calls", "107", 2),
        ("b_only", "5", 1),
    ]


# --- validation and auth ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("params", "loc"),
    [
        ({"end": "2026-12-02T00:00:00Z", "granularity": "day"}, ["query", "from"]),
        ({"start": "2026-12-01T00:00:00Z", "granularity": "day"}, ["query", "to"]),
        (
            {"start": "2026-12-01T00:00:00Z", "end": "2026-12-02T00:00:00Z"},
            ["query", "granularity"],
        ),
        (
            {"start": "2026-12-01T00:30:00Z", "end": "2026-12-02T00:00:00Z", "granularity": "day"},
            ["query", "from"],
        ),
        (
            {"start": "2026-12-01T00:00:00Z", "end": "2026-12-02T00:00:01Z", "granularity": "day"},
            ["query", "to"],
        ),
        (
            {"start": "2026-12-01T00:00:00", "end": "2026-12-02T00:00:00Z", "granularity": "day"},
            ["query", "from"],
        ),
        (
            {"start": "2026-12-02T00:00:00Z", "end": "2026-12-02T00:00:00Z", "granularity": "day"},
            ["query", "to"],
        ),
        (
            {"start": "2025-01-01T00:00:00Z", "end": "2026-02-05T01:00:00Z", "granularity": "day"},
            ["query", "to"],
        ),
        (
            {"start": "2026-12-01T00:00:00Z", "end": "2026-12-02T00:00:00Z", "granularity": "week"},
            ["query", "granularity"],
        ),
        (
            {
                "start": "2026-12-01T00:00:00Z",
                "end": "2026-12-02T00:00:00Z",
                "granularity": "day",
                "meter": "Bad Meter",
            },
            ["query", "meter", 0],
        ),
    ],
    ids=[
        "no-from",
        "no-to",
        "no-granularity",
        "from-off-hour",
        "to-off-hour",
        "naive-from",
        "empty-range",
        "over-400-days",
        "bad-granularity",
        "bad-meter",
    ],
)
async def test_invalid_queries_are_422(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, params: dict[str, Any], loc: list[Any]
) -> None:
    _, key = await _tenant(owner_conn, ["read"])
    response = await _usage(ingest_app(app_pool), key, **params)
    assert response.status_code == 422
    assert [error["loc"] for error in response.json()["detail"]] == [loc]


async def test_a_400_day_range_is_allowed(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    _, key = await _tenant(owner_conn, ["read"])
    start = _hour(24 * 400)
    response = await _usage(
        ingest_app(app_pool), key, start=start, end=start + timedelta(days=400), granularity="month"
    )
    assert response.status_code == 200
    assert response.json()["data"] == []


async def test_offsets_other_than_utc_work_when_on_a_utc_hour(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    _, key = await _tenant(owner_conn, ["read"])
    response = await _usage(
        ingest_app(app_pool),
        key,
        start="2026-12-01T05:30:00+05:30",  # 00:00 UTC
        end="2026-12-02T05:30:00+05:30",
        granularity="hour",
    )
    assert response.status_code == 200


async def test_usage_requires_the_read_scope(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    _, ingest_only = await _tenant(owner_conn, ["ingest"])
    response = await _usage(
        ingest_app(app_pool), ingest_only, start=_hour(2), end=_hour(1), granularity="total"
    )
    assert response.status_code == 403


async def test_first_and_last_day_periods_are_clipped_to_the_range(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    _, key = await _tenant(owner_conn)
    app = ingest_app(app_pool)
    day = _floor_hour(datetime.now(UTC) - timedelta(days=3)).replace(hour=0)
    next_day = day + timedelta(days=1)
    await _ingest(
        app,
        key,
        [
            event("before-from", occurred_at=day.replace(hour=9, minute=30), value="100"),
            event("first-day", occurred_at=day.replace(hour=11, minute=15), value="1"),
            event("last-day", occurred_at=next_day.replace(hour=4, minute=30), value="2"),
            event("at-to", occurred_at=next_day.replace(hour=5), value="1000"),
        ],
    )

    response = await _usage(
        app,
        key,
        start=day.replace(hour=10),
        end=next_day.replace(hour=5),
        granularity="day",
    )

    assert response.status_code == 200
    # Clipped to [10:00, next day 05:00): the 09:30 and 05:00 events are out,
    # and each period still starts at midnight UTC.
    assert [(r["period_start"], r["sum"], r["count"]) for r in response.json()["data"]] == [
        (day.isoformat().replace("+00:00", "Z"), "1", 1),
        (next_day.isoformat().replace("+00:00", "Z"), "2", 1),
    ]


def test_openapi_documents_partial_periods() -> None:
    from usage_meter.api.app import create_app

    description = create_app().openapi()["paths"]["/v1/usage"]["get"]["description"]
    assert "Partial periods" in description
