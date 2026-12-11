"""Fixtures for tests against a real Postgres.

The fixtures connect as the postgres superuser to the compose database
server and create throwaway databases owned by meter_owner. The dev database
(usage_meter) is never touched. Each throwaway database is dropped at the end.

Requires the compose db to be running (``docker compose up -d db``). If it is
not reachable, every test that uses these fixtures is skipped with a message.

Environment:
    TEST_ADMIN_DATABASE_URL  superuser DSN (default: postgres on localhost:5432)
    TEST_REQUIRE_DB          if set, an unreachable database fails instead of skipping
    OWNER_DATABASE_URL, APP_DATABASE_URL  read through Settings, as in the app;
        only their credentials, host and port are used.
"""

import asyncio
import os
import secrets
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from urllib.parse import urlsplit

import asyncpg
import pytest

from usage_meter.config import get_settings
from usage_meter.migrate import apply_migrations

ADMIN_DSN = os.environ.get(
    "TEST_ADMIN_DATABASE_URL", "postgresql://postgres:postgres_dev@localhost:5432/postgres"
)


def _with_database(dsn: str, dbname: str) -> str:
    return urlsplit(dsn)._replace(path=f"/{dbname}").geturl()


def _where(dsn: str) -> str:
    """host:port and user of a DSN, without the password, for messages."""
    parts = urlsplit(dsn)
    return f"{parts.username}@{parts.hostname}:{parts.port or 5432}"


@dataclass(frozen=True)
class PgDatabase:
    """A throwaway database and DSNs to reach it as each role."""

    name: str
    admin_dsn: str  # postgres superuser
    owner_dsn: str  # meter_owner
    app_dsn: str  # meter_app


async def _create(migrate: bool) -> PgDatabase:
    name = f"usage_meter_test_{secrets.token_hex(4)}"
    admin = await asyncpg.connect(ADMIN_DSN, timeout=5)
    try:
        await admin.execute(f'CREATE DATABASE "{name}" OWNER meter_owner')
    finally:
        await admin.close()

    settings = get_settings()
    db = PgDatabase(
        name=name,
        admin_dsn=_with_database(ADMIN_DSN, name),
        owner_dsn=_with_database(settings.owner_database_url.get_secret_value(), name),
        app_dsn=_with_database(settings.app_database_url.get_secret_value(), name),
    )
    if migrate:
        owner = await asyncpg.connect(db.owner_dsn, timeout=5)
        try:
            await apply_migrations(owner)
        finally:
            await owner.close()
    return db


async def _drop(name: str) -> None:
    admin = await asyncpg.connect(ADMIN_DSN, timeout=5)
    try:
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await admin.close()


def _database(*, migrate: bool) -> Iterator[PgDatabase]:
    # Sync fixtures with their own short-lived event loop: the database outlives
    # any one test's loop, and only DSN strings cross the boundary.
    db = asyncio.run(_create(migrate))
    try:
        yield db
    finally:
        asyncio.run(_drop(db.name))


@pytest.fixture(scope="session")
def postgres_available() -> None:
    async def probe() -> None:
        conn = await asyncpg.connect(ADMIN_DSN, timeout=3)
        await conn.close()

    try:
        asyncio.run(probe())
    except Exception as exc:
        message = (
            f"Postgres not reachable as {_where(ADMIN_DSN)} ({type(exc).__name__}: {exc}). "
            "Start it with `docker compose up -d db`, or set TEST_ADMIN_DATABASE_URL."
        )
        if os.environ.get("TEST_REQUIRE_DB"):  # CI: a missing database is a failure
            pytest.fail(message)
        pytest.skip(message)


@pytest.fixture(scope="session")
def migrated_db(postgres_available: None) -> Iterator[PgDatabase]:
    """One migrated database shared by the whole session. Tests must not change its schema."""
    yield from _database(migrate=True)


@pytest.fixture
def fresh_db(postgres_available: None) -> Iterator[PgDatabase]:
    """An empty database owned by meter_owner, with no migrations applied."""
    yield from _database(migrate=False)


@pytest.fixture
async def owner_conn(migrated_db: PgDatabase) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(migrated_db.owner_dsn)
    yield conn
    await conn.close()


@pytest.fixture
async def app_conn(migrated_db: PgDatabase) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(migrated_db.app_dsn)
    yield conn
    await conn.close()


@pytest.fixture
async def admin_conn(migrated_db: PgDatabase) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(migrated_db.admin_dsn)
    yield conn
    await conn.close()


@pytest.fixture
async def app_pool(migrated_db: PgDatabase) -> AsyncIterator[asyncpg.Pool]:
    """A small meter_app pool on the migrated test database, like the API's."""
    pool = await asyncpg.create_pool(migrated_db.app_dsn, min_size=1, max_size=2)
    yield pool
    await pool.close()


@pytest.fixture
def cli_env(migrated_db: PgDatabase, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Point Settings at the test database for both the CLI and the app."""
    monkeypatch.setenv("OWNER_DATABASE_URL", migrated_db.owner_dsn)
    monkeypatch.setenv("APP_DATABASE_URL", migrated_db.app_dsn)
    monkeypatch.setenv("DB_POOL_MIN", "1")
    monkeypatch.setenv("DB_POOL_MAX", "2")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()
