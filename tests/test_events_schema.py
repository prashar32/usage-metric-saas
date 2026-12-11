"""The partitioned events table: partition functions, privileges and RLS."""

import secrets
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import asyncpg
import pytest

from tests.conftest import PgDatabase
from usage_meter.partitions import MONTHS_AHEAD, ensure_event_partitions


def _partition_name(day: date | datetime) -> str:
    return f"events_y{day:%Y}m{day:%m}"


def _tenant_id() -> int:
    """A random tenant id, so rows from different tests never collide."""
    return 10_000_000 + secrets.randbelow(1_000_000_000)


# --- partition functions --------------------------------------------------------


@pytest.mark.parametrize(
    ("month", "lower", "upper"),
    [
        (date(2031, 2, 1), "2031-02-01 00:00:00+00", "2031-03-01 00:00:00+00"),
        (date(2031, 12, 15), "2031-12-01 00:00:00+00", "2032-01-01 00:00:00+00"),
    ],
    ids=["february", "december-rollover"],
)
async def test_partition_bounds_are_utc_whatever_the_session_timezone(
    owner_conn: asyncpg.Connection, month: date, lower: str, upper: str
) -> None:
    tx = owner_conn.transaction()
    await tx.start()
    try:
        await owner_conn.execute("SET LOCAL TimeZone = 'Asia/Kolkata'")  # UTC+05:30
        assert await owner_conn.fetchval("SELECT ensure_events_partition($1)", month) is True

        name = _partition_name(month)
        await owner_conn.execute("SET LOCAL TimeZone = 'UTC'")  # to read the bounds back
        bound = await owner_conn.fetchval(
            "SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class AS c WHERE c.relname = $1",
            name,
        )
        assert bound == f"FOR VALUES FROM ('{lower}') TO ('{upper}')"

        # Rows on either side of the lower bound land where UTC says they should.
        await owner_conn.execute("SET LOCAL TimeZone = 'Asia/Kolkata'")
        first_instant = datetime.fromisoformat(lower.replace("+00", "+00:00"))
        await owner_conn.execute(
            "SELECT ensure_events_partition($1)", (first_instant - timedelta(days=1)).date()
        )
        rows = await owner_conn.fetch(
            "INSERT INTO events (tenant_id, occurred_at, event_id, meter, value)"
            " VALUES ($1, $2, 'before', 'm', 1), ($1, $3, 'first', 'm', 1)"
            " RETURNING event_id, tableoid::regclass::text AS partition",
            _tenant_id(),
            first_instant - timedelta(microseconds=1),
            first_instant,
        )
        placed = {row["event_id"]: row["partition"] for row in rows}
        assert placed == {
            "before": _partition_name(first_instant - timedelta(days=1)),
            "first": name,
        }
    finally:
        await tx.rollback()  # leaves no far-future partitions behind


async def test_ensure_is_idempotent(owner_conn: asyncpg.Connection) -> None:
    tx = owner_conn.transaction()
    await tx.start()
    try:
        assert await owner_conn.fetchval("SELECT ensure_events_partition('2032-05-01')") is True
        assert await owner_conn.fetchval("SELECT ensure_events_partition('2032-05-20')") is False
        assert (
            await owner_conn.fetchval("SELECT ensure_events_partitions('2032-04-01', '2032-06-30')")
            == 2  # April and June; May already existed
        )
        assert (
            await owner_conn.fetchval("SELECT ensure_events_partitions('2032-04-01', '2032-06-30')")
            == 0
        )
    finally:
        await tx.rollback()


async def test_existing_partition_takes_no_lock_on_events(owner_conn: asyncpg.Connection) -> None:
    this_month = datetime.now(UTC).date().replace(day=1)
    async with owner_conn.transaction():
        assert await owner_conn.fetchval("SELECT ensure_events_partition($1)", this_month) is False
        locks = await owner_conn.fetch(
            "SELECT locktype, relation::regclass::text AS relation, mode FROM pg_locks"
            " WHERE pid = pg_backend_pid()"
            "   AND (relation = 'events'::regclass OR locktype = 'advisory')"
        )
    assert locks == []


async def test_migration_covers_the_window_and_months_ahead(owner_conn: asyncpg.Connection) -> None:
    now = datetime.now(UTC)
    oldest = (now - timedelta(days=35)).replace(day=1)
    newest = now.replace(day=1)
    for _ in range(MONTHS_AHEAD):
        newest = (newest + timedelta(days=32)).replace(day=1)
    names = {
        row["relname"]
        for row in await owner_conn.fetch(
            "SELECT c.relname FROM pg_inherits AS i JOIN pg_class AS c ON c.oid = i.inhrelid"
            " WHERE i.inhparent = 'events'::regclass"
        )
    }
    assert _partition_name(oldest) in names
    assert _partition_name(newest) in names


async def test_migrate_ensures_partitions_for_the_configured_window(
    fresh_db: PgDatabase,
) -> None:
    from usage_meter.migrate import apply_migrations

    conn = await asyncpg.connect(fresh_db.owner_dsn)
    try:
        await apply_migrations(conn)  # creates the default 35-day window
        created = await ensure_event_partitions(conn, accept_window_days=100)
        oldest = (datetime.now(UTC) - timedelta(days=100)).replace(day=1)
        exists = await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", _partition_name(oldest))
    finally:
        await conn.close()
    assert created >= 2  # roughly 100 - 35 days of extra months
    assert exists


# --- privileges and RLS -------------------------------------------------------------


async def test_app_role_cannot_touch_partitions_directly(app_conn: asyncpg.Connection) -> None:
    partition = _partition_name(datetime.now(UTC))
    with pytest.raises(asyncpg.InsufficientPrivilegeError, match="permission denied for table"):
        await app_conn.fetch(f"SELECT * FROM {partition}")  # noqa: S608 - fixed name
    with pytest.raises(asyncpg.InsufficientPrivilegeError, match="permission denied for table"):
        await app_conn.execute(
            f"INSERT INTO {partition} (tenant_id, occurred_at, event_id, meter, value)"  # noqa: S608
            " VALUES (1, now(), 'x', 'm', 1)"
        )


async def test_app_role_cannot_call_partition_functions(app_conn: asyncpg.Connection) -> None:
    with pytest.raises(asyncpg.InsufficientPrivilegeError, match="permission denied for function"):
        await app_conn.fetchval("SELECT ensure_events_partition('2033-01-01')")


async def _insert_as_owner(owner: asyncpg.Connection, tenant_id: int) -> None:
    await owner.execute(
        "INSERT INTO events (tenant_id, occurred_at, event_id, meter, value)"
        " VALUES ($1, now(), $2, 'api_calls', $3)",
        tenant_id,
        secrets.token_hex(8),
        Decimal(1),
    )


async def test_missing_tenant_setting_errors_instead_of_reading_or_writing(
    owner_conn: asyncpg.Connection, app_conn: asyncpg.Connection
) -> None:
    await _insert_as_owner(owner_conn, _tenant_id())  # so a SELECT has a row to evaluate

    # Never set in this session.
    with pytest.raises(asyncpg.UndefinedObjectError, match=r"app\.tenant_id"):
        await app_conn.fetch("SELECT * FROM events")
    with pytest.raises(asyncpg.UndefinedObjectError, match=r"app\.tenant_id"):
        await app_conn.execute(
            "INSERT INTO events (tenant_id, occurred_at, event_id, meter, value)"
            " VALUES (1, now(), 'x', 'm', 1)"
        )

    # Set for one transaction only: afterwards it reads as '' and the cast fails.
    async with app_conn.transaction():
        await app_conn.execute("SELECT set_config('app.tenant_id', '1', true)")
    with pytest.raises(asyncpg.InvalidTextRepresentationError):
        await app_conn.fetch("SELECT * FROM events")


async def test_with_check_rejects_another_tenants_row(app_conn: asyncpg.Connection) -> None:
    tenant_a, tenant_b = _tenant_id(), _tenant_id()
    with pytest.raises(asyncpg.InsufficientPrivilegeError, match="row-level security"):
        async with app_conn.transaction():
            await app_conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant_a))
            await app_conn.execute(
                "INSERT INTO events (tenant_id, occurred_at, event_id, meter, value)"
                " VALUES ($1, now(), 'x', 'm', 1)",
                tenant_b,
            )


async def test_tenant_sees_only_its_own_rows(
    owner_conn: asyncpg.Connection, app_conn: asyncpg.Connection
) -> None:
    tenant_a, tenant_b = _tenant_id(), _tenant_id()
    await _insert_as_owner(owner_conn, tenant_a)
    await _insert_as_owner(owner_conn, tenant_b)

    async with app_conn.transaction():
        await app_conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant_a))
        tenants = {row["tenant_id"] for row in await app_conn.fetch("SELECT tenant_id FROM events")}
    assert tenants == {tenant_a}
