"""Database-unavailable errors become 503 with Retry-After, on every endpoint."""

import socket
from collections.abc import AsyncIterator

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from tests.conftest import PgDatabase
from tests.helpers import FakeLookup, event, ingest_app
from usage_meter.api.errors import RETRY_AFTER_SECONDS, UNAVAILABLE_DETAIL
from usage_meter.auth import Authenticator
from usage_meter.config import Settings

EXPECTED = (503, {"detail": UNAVAILABLE_DETAIL}, str(RETRY_AFTER_SECONDS))


def _shape(response: httpx.Response) -> tuple[int, object, str | None]:
    return response.status_code, response.json(), response.headers.get("retry-after")


async def _post_batch(app: FastAPI, key: str) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.post(
            "/v1/events",
            json={"events": [event("e")]},
            headers={"Authorization": f"Bearer {key}"},
        )


@pytest.fixture
async def dead_pool() -> AsyncIterator[asyncpg.Pool]:
    """A pool whose server refuses connections. min_size=0: nothing connects up front."""
    pool = await asyncpg.create_pool(
        "postgresql://meter_app:x@127.0.0.1:1/none", min_size=0, max_size=1, timeout=1
    )
    yield pool
    await pool.close()


async def test_outage_during_auth_lookup_is_503(dead_pool: asyncpg.Pool) -> None:
    from usage_meter.auth import generate_key

    response = await _post_batch(ingest_app(dead_pool), generate_key().token)
    assert _shape(response) == EXPECTED


async def test_outage_during_ingest_is_503(dead_pool: asyncpg.Pool) -> None:
    lookup = FakeLookup()
    key = lookup.add(tenant_id=1, scopes=frozenset({"ingest"}))
    app = ingest_app(dead_pool, authenticator=Authenticator(lookup))

    assert _shape(await _post_batch(app, key)) == EXPECTED


async def test_pool_acquire_timeout_is_503(migrated_db: PgDatabase) -> None:
    lookup = FakeLookup()
    key = lookup.add(tenant_id=1, scopes=frozenset({"ingest"}))
    pool = await asyncpg.create_pool(migrated_db.app_dsn, min_size=1, max_size=1)
    try:
        app = ingest_app(
            pool,
            authenticator=Authenticator(lookup),
            settings=Settings(db_acquire_timeout=0.2),
        )
        async with pool.acquire():  # the only connection is busy
            response = await _post_batch(app, key)
    finally:
        await pool.close()

    assert _shape(response) == EXPECTED


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError("refused"),
        ConnectionResetError("reset by peer"),
        TimeoutError(),
        socket.gaierror(8, "nodename nor servname provided, or not known"),
        OSError(
            "Multiple exceptions: [Errno 61] Connect call failed ('::1', 5432, 0, 0),"
            " [Errno 61] Connect call failed ('127.0.0.1', 5432)"
        ),
        asyncpg.ConnectionDoesNotExistError("connection was closed in the middle of operation"),
        asyncpg.TooManyConnectionsError("sorry, too many clients already"),
        asyncpg.CannotConnectNowError("the database system is starting up"),
        asyncpg.AdminShutdownError("terminating connection due to administrator command"),
        asyncpg.CrashShutdownError("terminating connection because of crash"),
    ],
    ids=lambda error: type(error).__name__,
)
async def test_every_endpoint_maps_unavailable_errors_to_503(
    app_pool: asyncpg.Pool, error: Exception
) -> None:
    app = ingest_app(app_pool)

    async def broken() -> None:
        raise error

    app.add_api_route("/_test/broken", broken, methods=["GET"])
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/_test/broken")

    assert _shape(response) == EXPECTED


async def test_statement_timeouts_are_not_mapped_to_503(app_pool: asyncpg.Pool) -> None:
    app = ingest_app(app_pool)

    async def slow() -> None:
        raise asyncpg.QueryCanceledError("canceling statement due to statement timeout")

    app.add_api_route("/_test/slow", slow, methods=["GET"])
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        with pytest.raises(asyncpg.QueryCanceledError):  # reaches the server's 500 handling
            await client.get("/_test/slow")


@pytest.mark.parametrize(
    "error",
    [OSError(28, "No space left on device"), FileNotFoundError(2, "No such file")],
    ids=["disk-full", "missing-file"],
)
async def test_unrelated_os_errors_stay_500(app_pool: asyncpg.Pool, error: OSError) -> None:
    app = ingest_app(app_pool)

    async def broken() -> None:
        raise error

    app.add_api_route("/_test/io", broken, methods=["GET"])
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/_test/io")

    assert response.status_code == 500
    assert response.headers.get("retry-after") is None
