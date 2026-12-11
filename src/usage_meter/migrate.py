"""Schema migrations: numbered SQL files shipped inside the package.

Rules:

- Files are named ``NNNN_description.sql`` and applied in version order.
- Each file runs in its own transaction, together with its row in
  ``schema_migrations``. A failing file leaves no trace.
- A session-level advisory lock is held for the whole run, so concurrent runs
  (two ``migrate`` containers, say) apply each file once.
- Applied files are immutable. If an applied file's checksum changed, or an
  applied file is missing from this build, the run fails instead of skipping.
- Migrations must run as the database owner (meter_owner), so every object
  they create is owned by it.
"""

from __future__ import annotations

import hashlib
import itertools
import logging
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from importlib import resources
from importlib.resources.abc import Traversable

import asyncpg

from usage_meter.config import Settings
from usage_meter.db import connect_owner
from usage_meter.partitions import ensure_event_partitions

log = logging.getLogger(__name__)

# Session-level advisory lock key shared by every migrate run. Arbitrary but fixed.
MIGRATION_LOCK_ID = 0x75_6D_6D_69_67  # "ummig"

_FILENAME = re.compile(r"^(?P<version>\d{4})_[a-z0-9_]+\.sql$")

_CREATE_SCHEMA_MIGRATIONS = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    integer     PRIMARY KEY,
    filename   text        NOT NULL,
    checksum   text        NOT NULL,   -- sha256 hex of the file bytes
    applied_at timestamptz NOT NULL DEFAULT now()
)
"""


class MigrationError(Exception):
    """A migration run was refused or failed. Nothing from the failing file was applied."""


@dataclass(frozen=True)
class Migration:
    version: int
    filename: str
    sql: str
    checksum: str

    @classmethod
    def from_file(cls, filename: str, data: bytes) -> Migration:
        match = _FILENAME.match(filename)
        if match is None:
            raise MigrationError(
                f"bad migration filename {filename!r}: expected NNNN_description.sql"
            )
        return cls(
            version=int(match["version"]),
            filename=filename,
            sql=data.decode("utf-8"),
            checksum=hashlib.sha256(data).hexdigest(),
        )


def load_migrations(directory: Traversable | None = None) -> list[Migration]:
    """Read all ``*.sql`` files from the package's migrations directory, in version order."""
    if directory is None:
        directory = resources.files("usage_meter.migrations")
    migrations = [
        Migration.from_file(entry.name, entry.read_bytes())
        for entry in directory.iterdir()
        if entry.name.endswith(".sql")
    ]
    migrations.sort(key=lambda m: m.version)
    for previous, current in itertools.pairwise(migrations):
        if previous.version == current.version:
            raise MigrationError(
                f"duplicate migration version {current.version:04d}: "
                f"{previous.filename} and {current.filename}"
            )
    return migrations


async def apply_migrations(
    conn: asyncpg.Connection[asyncpg.Record],
    migrations: Sequence[Migration] | None = None,
) -> list[Migration]:
    """Apply pending migrations on ``conn``. Returns the migrations applied by this run."""
    if migrations is None:
        migrations = load_migrations()

    await _require_database_owner(conn)
    await conn.execute("SELECT pg_advisory_lock($1)", MIGRATION_LOCK_ID)
    try:
        await conn.execute(_CREATE_SCHEMA_MIGRATIONS)
        rows = await conn.fetch("SELECT version, filename, checksum FROM schema_migrations")
        applied = {row["version"]: row for row in rows}
        _check_applied(applied, migrations)

        pending = [m for m in migrations if m.version not in applied]
        if pending and applied and pending[0].version < max(applied):
            raise MigrationError(
                f"{pending[0].filename} is older than the newest applied migration "
                f"({max(applied):04d}); refusing to apply out of order"
            )

        done: list[Migration] = []
        for migration in pending:
            started = time.perf_counter()
            try:
                async with conn.transaction():
                    await conn.execute(migration.sql)
                    await conn.execute(
                        "INSERT INTO schema_migrations (version, filename, checksum)"
                        " VALUES ($1, $2, $3)",
                        migration.version,
                        migration.filename,
                        migration.checksum,
                    )
            except asyncpg.PostgresError as exc:
                raise MigrationError(f"{migration.filename} failed: {exc}") from exc
            log.info(
                "applied %s in %.0f ms",
                migration.filename,
                (time.perf_counter() - started) * 1000,
            )
            done.append(migration)

        if not done:
            latest = max(applied, default=0)
            log.info("schema is up to date at version %04d", latest)
        return done
    finally:
        if not conn.is_closed():
            await conn.execute("SELECT pg_advisory_unlock($1)", MIGRATION_LOCK_ID)


async def migrate_database(settings: Settings) -> list[Migration]:
    """Connect with the owner DSN, apply pending migrations, then ensure event partitions.

    Partitions are ensured on every run, from the month of
    (now - ACCEPT_WINDOW_DAYS) to a few months ahead, using the configured window.
    """
    conn = await connect_owner(settings)
    try:
        applied = await apply_migrations(conn)
        created = await ensure_event_partitions(conn, settings.accept_window_days)
        log.info(
            "event partitions ensured for a %d-day window: %d created",
            settings.accept_window_days,
            created,
        )
        return applied
    finally:
        await conn.close()


async def _require_database_owner(conn: asyncpg.Connection[asyncpg.Record]) -> None:
    row = await conn.fetchrow(
        "SELECT current_user AS role, pg_get_userbyid(d.datdba) AS owner"
        " FROM pg_database AS d WHERE d.datname = current_database()"
    )
    if row is None:
        raise MigrationError("current database not found in pg_database")
    if row["role"] != row["owner"]:
        raise MigrationError(
            f"migrations must run as the database owner ({row['owner']}), "
            f"not as {row['role']}; check OWNER_DATABASE_URL"
        )


def _check_applied(applied: dict[int, asyncpg.Record], migrations: Sequence[Migration]) -> None:
    by_version = {m.version: m for m in migrations}
    for version, row in sorted(applied.items()):
        migration = by_version.get(version)
        if migration is None:
            raise MigrationError(
                f"migration {version:04d} ({row['filename']}) is applied in the database "
                "but missing from this build"
            )
        if migration.checksum != row["checksum"]:
            raise MigrationError(
                f"checksum mismatch for {migration.filename}: applied {row['checksum'][:12]}, "
                f"file is now {migration.checksum[:12]}. Applied migrations must not be "
                "edited; add a new migration instead."
            )
