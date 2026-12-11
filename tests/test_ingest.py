"""POST /v1/events against real Postgres."""

import asyncio
import random
import secrets
from collections.abc import AsyncIterator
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
from usage_meter.api.ingest import MAX_BODY_BYTES


@pytest.fixture
async def tenant(owner_conn: asyncpg.Connection) -> tuple[int, str]:
    """A fresh tenant and an ingest key for it."""
    tenant_id = await admin.create_tenant(owner_conn, f"ingest-{secrets.token_hex(4)}")
    return tenant_id, await admin.create_key(owner_conn, tenant_id, ["ingest"])


async def _post(
    app: FastAPI,
    key: str,
    payload: dict[str, Any] | None = None,
    *,
    content: bytes | AsyncIterator[bytes] | None = None,
) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.post(
            "/v1/events",
            json=payload,
            content=content,
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
        )


async def _stored(owner: asyncpg.Connection, tenant_id: int) -> list[asyncpg.Record]:
    return await owner.fetch(
        "SELECT event_id, meter, occurred_at, value, properties FROM events"
        " WHERE tenant_id = $1 ORDER BY event_id",
        tenant_id,
    )


def _error_locs(response: httpx.Response) -> list[list[Any]]:
    return [error["loc"] for error in response.json()["detail"]]


# --- happy path and idempotency ------------------------------------------------------


async def test_stores_a_batch_for_the_keys_tenant(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    when = datetime.now(UTC).replace(microsecond=123456) - timedelta(hours=1)
    batch = {
        "events": [
            event("e1", occurred_at=when, value="0.1", properties={"region": "ap-south-1"}),
            event("e2", occurred_at=when, value=2, meter="storage.gb_hours"),
        ]
    }

    response = await _post(ingest_app(app_pool), key, batch)

    assert response.status_code == 200
    assert response.json() == {"accepted": 2, "duplicates": 0}
    rows = await _stored(owner_conn, tenant_id)
    assert [(r["event_id"], r["meter"], r["value"]) for r in rows] == [
        ("e1", "api_calls", Decimal("0.1")),
        ("e2", "storage.gb_hours", Decimal(2)),
    ]
    assert rows[0]["occurred_at"] == when
    assert rows[0]["properties"] == '{"region": "ap-south-1"}'


async def test_retrying_a_batch_accepts_nothing(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    batch = {"events": [event(f"r{i}") for i in range(5)]}
    app = ingest_app(app_pool)

    first = await _post(app, key, batch)
    retry = await _post(app, key, batch)

    assert first.json() == {"accepted": 5, "duplicates": 0}
    assert retry.json() == {"accepted": 0, "duplicates": 5}
    assert len(await _stored(owner_conn, tenant_id)) == 5


async def test_duplicates_inside_one_batch_count_once_and_the_first_wins(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    when = datetime.now(UTC) - timedelta(minutes=5)
    batch = {
        "events": [
            event("dup", occurred_at=when, value="1"),
            event("other", occurred_at=when),
            event("dup", occurred_at=when, value="999"),  # same identity, later in the batch
        ]
    }

    response = await _post(ingest_app(app_pool), key, batch)

    assert response.json() == {"accepted": 2, "duplicates": 1}
    values = {r["event_id"]: r["value"] for r in await _stored(owner_conn, tenant_id)}
    assert values == {"dup": Decimal(1), "other": Decimal(1)}


async def test_same_event_id_at_a_different_time_is_a_different_event(
    app_pool: asyncpg.Pool, tenant: tuple[int, str]
) -> None:
    _, key = tenant
    now = datetime.now(UTC)
    batch = {
        "events": [
            event("same", occurred_at=now - timedelta(minutes=1)),
            event("same", occurred_at=now - timedelta(minutes=2)),
        ]
    }
    response = await _post(ingest_app(app_pool), key, batch)
    assert response.json() == {"accepted": 2, "duplicates": 0}


# --- validation ------------------------------------------------------------------------


async def test_acceptance_window_edges_are_inclusive(
    app_pool: asyncpg.Pool, tenant: tuple[int, str]
) -> None:
    _, key = tenant
    now = datetime.now(UTC)
    app = ingest_app(app_pool, now=now)  # pin "now" so the edges are exact
    oldest = now - timedelta(days=35)
    newest = now + timedelta(seconds=300)
    tick = timedelta(microseconds=1)

    inside = await _post(
        app, key, {"events": [event("old", occurred_at=oldest), event("new", occurred_at=newest)]}
    )
    too_old = await _post(app, key, {"events": [event("x", occurred_at=oldest - tick)]})
    too_new = await _post(app, key, {"events": [event("y", occurred_at=newest + tick)]})

    assert inside.json() == {"accepted": 2, "duplicates": 0}
    for response in (too_old, too_new):
        assert response.status_code == 422
        assert _error_locs(response) == [["body", "events", 0, "occurred_at"]]
        assert "acceptance window" in response.json()["detail"][0]["msg"]


@pytest.mark.parametrize(
    "occurred_at",
    ["2026-12-11T10:15:00", 1_765_000_000],
    ids=["naive-string", "epoch-number"],
)
async def test_occurred_at_must_be_a_timezone_aware_string(
    app_pool: asyncpg.Pool, tenant: tuple[int, str], occurred_at: Any
) -> None:
    _, key = tenant
    response = await _post(
        ingest_app(app_pool), key, {"events": [event("n", occurred_at=occurred_at)]}
    )
    assert response.status_code == 422
    assert _error_locs(response) == [["body", "events", 0, "occurred_at"]]


@pytest.mark.parametrize(("count", "error_type"), [(0, "too_short"), (1001, "too_long")])
async def test_batch_size_must_be_1_to_1000(
    app_pool: asyncpg.Pool, tenant: tuple[int, str], count: int, error_type: str
) -> None:
    _, key = tenant
    response = await _post(
        ingest_app(app_pool), key, {"events": [event(f"b{i}") for i in range(count)]}
    )
    assert response.status_code == 422
    assert response.json()["detail"][0]["type"] == error_type


async def test_a_full_batch_of_1000_is_accepted(
    app_pool: asyncpg.Pool, tenant: tuple[int, str]
) -> None:
    _, key = tenant
    response = await _post(
        ingest_app(app_pool), key, {"events": [event(f"f{i}") for i in range(1000)]}
    )
    assert response.json() == {"accepted": 1000, "duplicates": 0}


@pytest.mark.parametrize(
    ("overrides", "field"),
    [
        ({"value": "-1"}, "value"),
        ({"value": "NaN"}, "value"),
        ({"value": "Infinity"}, "value"),
        ({"value": "1e100000"}, "value"),
        ({"value": "abc"}, "value"),
        ({"meter": "Bad Meter"}, "meter"),
        ({"meter": "x" * 65}, "meter"),
        ({"event_id": ""}, "event_id"),
        ({"event_id": "x" * 129}, "event_id"),
        ({"event_id": "tab\there"}, "event_id"),
        ({"properties": {"blob": "x" * 2100}}, "properties"),
        ({"properties": {"nul": "a\u0000b"}}, "properties"),
        ({"surprise": 1}, "surprise"),
    ],
)
async def test_invalid_event_fields_are_rejected(
    app_pool: asyncpg.Pool, tenant: tuple[int, str], overrides: dict[str, Any], field: str
) -> None:
    _, key = tenant
    response = await _post(ingest_app(app_pool), key, {"events": [event("v") | overrides]})
    assert response.status_code == 422
    assert _error_locs(response) == [["body", "events", 0, field]]


async def test_any_invalid_event_rejects_the_whole_batch_with_per_index_errors(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    batch = {
        "events": [
            event("ok-0"),
            event("bad-1", meter="NOT VALID"),
            event("ok-2"),
            event("bad-3", value="-5"),
        ]
    }

    response = await _post(ingest_app(app_pool), key, batch)

    assert response.status_code == 422
    assert _error_locs(response) == [
        ["body", "events", 1, "meter"],
        ["body", "events", 3, "value"],
    ]
    assert await _stored(owner_conn, tenant_id) == []


async def test_invalid_json_is_a_422(app_pool: asyncpg.Pool, tenant: tuple[int, str]) -> None:
    _, key = tenant
    response = await _post(ingest_app(app_pool), key, content=b'{"events": [')
    assert response.status_code == 422
    assert response.json()["detail"][0]["type"] == "json_invalid"


# --- body size ---------------------------------------------------------------------------


async def test_body_over_1_mb_is_a_413(app_pool: asyncpg.Pool, tenant: tuple[int, str]) -> None:
    _, key = tenant
    response = await _post(ingest_app(app_pool), key, content=b" " * (MAX_BODY_BYTES + 1))
    assert response.status_code == 413


async def test_body_limit_is_enforced_while_reading_without_content_length(
    app_pool: asyncpg.Pool, tenant: tuple[int, str]
) -> None:
    _, key = tenant
    chunk = b" " * 65_536

    async def chunked() -> AsyncIterator[bytes]:  # httpx sends this without Content-Length
        for _ in range(MAX_BODY_BYTES // len(chunk) + 1):
            yield chunk

    response = await _post(ingest_app(app_pool), key, content=chunked())
    assert response.status_code == 413


async def test_body_of_exactly_1_mb_is_read(
    app_pool: asyncpg.Pool, tenant: tuple[int, str]
) -> None:
    _, key = tenant
    response = await _post(ingest_app(app_pool), key, content=b" " * MAX_BODY_BYTES)
    assert response.status_code == 422  # read in full, then rejected as invalid JSON


# --- auth ---------------------------------------------------------------------------------


async def test_ingest_requires_the_ingest_scope(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    tenant_id = await admin.create_tenant(owner_conn, f"reader-{secrets.token_hex(4)}")
    read_key = await admin.create_key(owner_conn, tenant_id, ["read"])
    app = ingest_app(app_pool)

    assert (await _post(app, read_key, {"events": [event("s")]})).status_code == 403
    assert (await _post(app, "um_nope", {"events": [event("s")]})).status_code == 401


# --- concurrency ---------------------------------------------------------------------------


async def test_parallel_overlapping_batches_have_no_deadlocks_and_exact_counts(
    migrated_db: PgDatabase, owner_conn: asyncpg.Connection, tenant: tuple[int, str]
) -> None:
    tenant_id, key = tenant
    rng = random.Random(20261211)  # noqa: S311 - seeded for a reproducible test, not crypto
    base = datetime.now(UTC) - timedelta(hours=2)
    universe = [event(f"p{i}", occurred_at=base + timedelta(seconds=i % 97)) for i in range(800)]
    batches = []
    for _ in range(12):
        chosen = rng.sample(universe, 500)  # heavy overlap between batches,
        rng.shuffle(chosen)  # each in a different order
        batches.append({"events": chosen})

    pool = await asyncpg.create_pool(migrated_db.app_dsn, min_size=12, max_size=12)
    try:
        app = ingest_app(pool)
        responses = await asyncio.gather(*(_post(app, key, b) for b in batches))
    finally:
        await pool.close()

    assert [r.status_code for r in responses] == [200] * len(batches)
    distinct = {(e["event_id"], e["occurred_at"]) for b in batches for e in b["events"]}
    accepted = sum(r.json()["accepted"] for r in responses)
    duplicates = sum(r.json()["duplicates"] for r in responses)
    assert accepted == len(distinct)
    assert accepted + duplicates == 12 * 500
    assert len(await _stored(owner_conn, tenant_id)) == len(distinct)


def test_openapi_documents_the_request_body() -> None:
    from usage_meter.api.app import create_app

    operation = create_app().openapi()["paths"]["/v1/events"]["post"]
    schema = operation["requestBody"]["content"]["application/json"]["schema"]
    event_props = schema["properties"]["events"]["items"]["properties"]
    assert {"event_id", "meter", "occurred_at", "value", "properties"} <= set(event_props)
    assert "$ref" not in str(schema)  # self-contained: nothing points at missing $defs
