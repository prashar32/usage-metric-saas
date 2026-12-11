"""Migration runner against real Postgres."""

import asyncio

import asyncpg
import pytest

from tests.conftest import PgDatabase
from usage_meter.migrate import Migration, MigrationError, apply_migrations, load_migrations


def test_packaged_migrations_are_numbered_from_one_without_gaps() -> None:
    versions = [m.version for m in load_migrations()]
    assert versions == list(range(1, len(versions) + 1))


def test_bad_filename_is_rejected() -> None:
    with pytest.raises(MigrationError, match="bad migration filename"):
        Migration.from_file("1_tenants.sql", b"SELECT 1;")


async def test_first_run_applies_everything_and_records_checksums(fresh_db: PgDatabase) -> None:
    expected = load_migrations()
    conn = await asyncpg.connect(fresh_db.owner_dsn)
    try:
        applied = await apply_migrations(conn)
        rows = await conn.fetch(
            "SELECT version, filename, checksum FROM schema_migrations ORDER BY version"
        )
    finally:
        await conn.close()

    assert applied == expected
    assert [(r["version"], r["filename"], r["checksum"]) for r in rows] == [
        (m.version, m.filename, m.checksum) for m in expected
    ]


async def test_second_run_applies_nothing(owner_conn: asyncpg.Connection) -> None:
    assert await apply_migrations(owner_conn) == []


async def test_changed_checksum_fails_loudly(owner_conn: asyncpg.Connection) -> None:
    original = load_migrations()
    first = original[0]
    edited = Migration.from_file(first.filename, first.sql.encode() + b"\n-- edited\n")
    assert edited.checksum != first.checksum

    with pytest.raises(MigrationError, match=f"checksum mismatch for {first.filename}"):
        await apply_migrations(owner_conn, [edited, *original[1:]])


async def test_applied_migration_missing_from_build_fails(owner_conn: asyncpg.Connection) -> None:
    with pytest.raises(MigrationError, match="missing from this build"):
        await apply_migrations(owner_conn, [])


async def test_concurrent_runs_apply_each_migration_once(fresh_db: PgDatabase) -> None:
    expected = load_migrations()
    first = await asyncpg.connect(fresh_db.owner_dsn)
    second = await asyncpg.connect(fresh_db.owner_dsn)
    try:
        results = await asyncio.gather(apply_migrations(first), apply_migrations(second))
        count = await first.fetchval("SELECT count(*) FROM schema_migrations")
    finally:
        await first.close()
        await second.close()

    # The advisory lock serializes the runs: one applies everything, the other nothing.
    assert sorted(len(r) for r in results) == [0, len(expected)]
    assert count == len(expected)


async def test_refuses_to_run_as_a_role_other_than_the_database_owner(
    fresh_db: PgDatabase,
) -> None:
    conn = await asyncpg.connect(fresh_db.admin_dsn)  # superuser, not the owner
    try:
        with pytest.raises(MigrationError, match="must run as the database owner"):
            await apply_migrations(conn)
        exists = await conn.fetchval("SELECT to_regclass('schema_migrations') IS NOT NULL")
    finally:
        await conn.close()
    assert not exists
