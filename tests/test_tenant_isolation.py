"""Tenant isolation: the gaps not already covered elsewhere.

Already covered, and not repeated here:

- A key resolves only to its own tenant; scopes are enforced:
  test_auth.py::test_valid_keys_resolve_to_their_own_tenant, ::test_wrong_scope_gets_403,
  test_ingest.py::test_ingest_requires_the_ingest_scope,
  test_usage_query.py::test_usage_requires_the_read_scope.
- A tenant's usage read never includes another tenant's folded or pending data:
  test_usage_query.py::test_a_tenant_never_sees_another_tenants_usage.
- RLS on events: fail closed when app.tenant_id is missing, WITH CHECK rejects
  another tenant's row, a tenant sees only its rows:
  test_events_schema.py::test_missing_tenant_setting_errors_instead_of_reading_or_writing,
  ::test_with_check_rejects_another_tenants_row, ::test_tenant_sees_only_its_own_rows.
- RLS on rollup_pending and usage_hourly, and no UPDATE/DELETE for meter_app:
  test_rollup.py::test_app_role_cannot_read_another_tenants_rollup_rows,
  ::test_app_role_cannot_change_rollups_beyond_appending_deltas.
- meter_app denied on tenants, api_keys, the current partition, partition
  functions; auth_lookup_key hardened: test_privileges.py, test_events_schema.py.

Added here: tenant ids smuggled into requests, settings leaking across pooled
connections, and allowlists of everything meter_app may touch, so a future
table, partition or function cannot become readable by accident.
"""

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


async def _tenant(owner: asyncpg.Connection) -> tuple[int, str]:
    tenant_id = await admin.create_tenant(owner, f"iso-{secrets.token_hex(4)}")
    return tenant_id, await admin.create_key(owner, tenant_id, ["ingest", "read"])


async def _request(app: FastAPI, method: str, path: str, key: str, **kwargs: Any) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.request(
            method, path, headers={"Authorization": f"Bearer {key}"}, **kwargs
        )


def _recent() -> datetime:
    return datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)


# --- tenant ids in requests ----------------------------------------------------------------


@pytest.mark.parametrize("where", ["batch", "event"])
async def test_a_tenant_id_in_the_ingest_body_is_rejected(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection, where: str
) -> None:
    (_, key_a), (tenant_b, _) = await _tenant(owner_conn), await _tenant(owner_conn)
    one = event("smuggled", occurred_at=_recent())
    body = (
        {"tenant_id": tenant_b, "events": [one]}
        if where == "batch"
        else {"events": [one | {"tenant_id": tenant_b}]}
    )

    response = await _request(ingest_app(app_pool), "POST", "/v1/events", key_a, json=body)

    assert response.status_code == 422
    assert response.json()["detail"][0]["type"] == "extra_forbidden"
    assert (
        await owner_conn.fetchval("SELECT count(*) FROM events WHERE tenant_id = $1", tenant_b) == 0
    )


async def test_a_tenant_id_query_parameter_is_ignored_by_the_usage_read(
    app_pool: asyncpg.Pool, owner_conn: asyncpg.Connection
) -> None:
    (_, key_a), (tenant_b, key_b) = await _tenant(owner_conn), await _tenant(owner_conn)
    app = ingest_app(app_pool)
    when = _recent()
    for key, value in ((key_a, "1"), (key_b, "500")):
        posted = await _request(
            app,
            "POST",
            "/v1/events",
            key,
            json={"events": [event("x", occurred_at=when, value=value)]},
        )
        assert posted.status_code == 200

    response = await _request(
        app,
        "GET",
        "/v1/usage",
        key_a,
        params={
            "tenant_id": str(tenant_b),
            "from": (when - timedelta(hours=1)).isoformat(),
            "to": (when + timedelta(hours=2)).isoformat(),
            "granularity": "total",
        },
    )

    assert response.status_code == 200
    assert [row["sum"] for row in response.json()["data"]] == ["1"]  # A's, never B's 500


# --- no tenant setting survives on a pooled connection -------------------------------------


async def _no_reset(conn: asyncpg.Connection) -> None:
    """Skip asyncpg's RESET ALL on release, leaving only tenant_txn's own guarantee."""


@pytest.mark.parametrize(
    "reset",
    [None, _no_reset],
    ids=["asyncpg-default-reset", "no-pool-reset"],
)
async def test_no_tenant_setting_leaks_to_the_next_user_of_a_pooled_connection(
    migrated_db: PgDatabase, owner_conn: asyncpg.Connection, reset: Any
) -> None:
    # Two layers keep the setting from leaking: asyncpg runs RESET ALL when a
    # connection goes back to the pool, and tenant_txn sets it transaction-local
    # (set_config(..., true)). The no-pool-reset case tests the second on its own.
    tenant_id, key = await _tenant(owner_conn)
    # Rows in all three tables, so the RLS predicate is actually evaluated below.
    await owner_conn.execute(
        "INSERT INTO usage_hourly"
        " (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)"
        " VALUES ($1, 'api_calls', $2, 1, 1, 1, 1)",
        tenant_id,
        _recent(),
    )

    pool = await asyncpg.create_pool(migrated_db.app_dsn, min_size=1, max_size=1, reset=reset)
    try:
        async with pool.acquire() as conn:
            pid = await conn.fetchval("SELECT pg_backend_pid()")

        app = ingest_app(pool)
        ingest = await _request(
            app,
            "POST",
            "/v1/events",
            key,
            json={"events": [event("leak-check", occurred_at=_recent())]},
        )
        read = await _request(
            app,
            "GET",
            "/v1/usage",
            key,
            params={
                "from": (_recent() - timedelta(hours=1)).isoformat(),
                "to": (_recent() + timedelta(hours=2)).isoformat(),
                "granularity": "total",
            },
        )
        assert (ingest.status_code, read.status_code) == (200, 200)

        async with pool.acquire() as conn:
            assert await conn.fetchval("SELECT pg_backend_pid()") == pid  # the same session
            assert await conn.fetchval("SELECT current_user") == "meter_app"
            for table in ("events", "rollup_pending", "usage_hourly"):
                # Either the setting is gone (undefined) or it reads as '': both raise.
                with pytest.raises(
                    (asyncpg.UndefinedObjectError, asyncpg.InvalidTextRepresentationError)
                ):
                    await conn.fetch(f"SELECT * FROM {table}")  # noqa: S608 - fixed names
    finally:
        await pool.close()


# --- allowlists of what meter_app can touch --------------------------------------------------


async def test_meter_app_table_privileges_are_exactly_the_allowlist(
    owner_conn: asyncpg.Connection,
) -> None:
    rows = await owner_conn.fetch(
        """
        SELECT c.relname, p.privilege
        FROM pg_class AS c
        CROSS JOIN unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE',
                                'REFERENCES', 'TRIGGER']) AS p(privilege)
        WHERE c.relnamespace = 'public'::regnamespace
          AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
          AND has_table_privilege('meter_app', c.oid, p.privilege)
        ORDER BY 1, 2
        """
    )
    assert [(r["relname"], r["privilege"]) for r in rows] == [
        ("events", "INSERT"),
        ("events", "SELECT"),
        ("rollup_pending", "INSERT"),
        ("rollup_pending", "SELECT"),
        ("usage_hourly", "SELECT"),
    ]


async def test_meter_app_has_no_privilege_on_any_events_partition(
    owner_conn: asyncpg.Connection,
) -> None:
    # Includes partitions created after the migration (by migrate, the worker or the seed).
    tx = owner_conn.transaction()
    await tx.start()
    try:
        await owner_conn.execute("SELECT ensure_events_partition('2034-06-01')")
        partitions = await owner_conn.fetch(
            """
            SELECT c.relname,
                   has_table_privilege('meter_app', c.oid,
                       'SELECT, INSERT, UPDATE, DELETE, TRUNCATE') AS any_privilege
            FROM pg_partition_tree('events') AS t
            JOIN pg_class AS c ON c.oid = t.relid
            WHERE t.isleaf
            """
        )
    finally:
        await tx.rollback()
    assert len(partitions) >= 5
    assert [r["relname"] for r in partitions if r["any_privilege"]] == []


async def test_meter_app_can_execute_only_auth_lookup_key(owner_conn: asyncpg.Connection) -> None:
    executable = await owner_conn.fetch(
        """
        SELECT p.proname
        FROM pg_proc AS p
        WHERE p.pronamespace = 'public'::regnamespace
          AND has_function_privilege('meter_app', p.oid, 'EXECUTE')
        ORDER BY 1
        """
    )
    assert [r["proname"] for r in executable] == ["auth_lookup_key"]
