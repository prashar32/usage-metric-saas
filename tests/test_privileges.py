"""Role privileges from migration 0001, and the auth_lookup_key function."""

import hashlib
import secrets

import asyncpg
import pytest

_BASE32 = "abcdefghijklmnopqrstuvwxyz234567"
_SECRET_HASH = hashlib.sha256(b"test-secret").digest()


async def _create_key(owner: asyncpg.Connection, *, revoked: bool = False) -> tuple[str, int]:
    tenant_id = await owner.fetchval(
        "INSERT INTO tenants (name) VALUES ($1) RETURNING id", f"tenant-{secrets.token_hex(4)}"
    )
    key_id = "".join(secrets.choice(_BASE32) for _ in range(12))
    await owner.execute(
        "INSERT INTO api_keys (id, tenant_id, secret_hash, scopes, revoked_at)"
        " VALUES ($1, $2, $3, $4, CASE WHEN $5 THEN now() END)",
        key_id,
        tenant_id,
        _SECRET_HASH,
        ["ingest", "read"],
        revoked,
    )
    return key_id, tenant_id


@pytest.mark.parametrize(
    "query", ["SELECT * FROM tenants", "SELECT * FROM api_keys"], ids=["tenants", "api_keys"]
)
async def test_app_role_cannot_read_tenants_or_api_keys(
    app_conn: asyncpg.Connection, query: str
) -> None:
    with pytest.raises(asyncpg.InsufficientPrivilegeError, match="permission denied for table"):
        await app_conn.fetch(query)


async def test_app_role_can_look_up_an_active_key(
    owner_conn: asyncpg.Connection, app_conn: asyncpg.Connection
) -> None:
    key_id, tenant_id = await _create_key(owner_conn)

    rows = await app_conn.fetch("SELECT * FROM auth_lookup_key($1)", key_id)

    assert len(rows) == 1
    assert rows[0]["tenant_id"] == tenant_id
    assert rows[0]["secret_hash"] == _SECRET_HASH
    assert rows[0]["scopes"] == ["ingest", "read"]


async def test_revoked_key_returns_no_row(
    owner_conn: asyncpg.Connection, app_conn: asyncpg.Connection
) -> None:
    key_id, _ = await _create_key(owner_conn, revoked=True)
    assert await app_conn.fetch("SELECT * FROM auth_lookup_key($1)", key_id) == []


async def test_unknown_key_returns_no_row(app_conn: asyncpg.Connection) -> None:
    assert await app_conn.fetch("SELECT * FROM auth_lookup_key('aaaaaaaaaaaa')") == []


async def test_other_roles_cannot_execute_auth_lookup_key(admin_conn: asyncpg.Connection) -> None:
    role = f"meter_test_{secrets.token_hex(4)}"
    await admin_conn.execute(f'CREATE ROLE "{role}" NOLOGIN')
    try:
        # Schema access, so that the error is about the function, not the schema.
        await admin_conn.execute(f'GRANT USAGE ON SCHEMA public TO "{role}"')
        with pytest.raises(
            asyncpg.InsufficientPrivilegeError, match="permission denied for function"
        ):
            async with admin_conn.transaction():
                await admin_conn.execute(f'SET LOCAL ROLE "{role}"')
                await admin_conn.fetch("SELECT * FROM auth_lookup_key('aaaaaaaaaaaa')")
    finally:
        await admin_conn.execute(f'DROP OWNED BY "{role}"')
        await admin_conn.execute(f'DROP ROLE "{role}"')


async def test_auth_lookup_key_is_a_hardened_security_definer(
    owner_conn: asyncpg.Connection,
) -> None:
    row = await owner_conn.fetchrow(
        """
        SELECT pg_get_userbyid(p.proowner)                       AS owner,
               p.prosecdef                                       AS security_definer,
               p.proconfig                                       AS config,
               has_function_privilege('public', p.oid, 'EXECUTE')    AS public_can_execute,
               has_function_privilege('meter_app', p.oid, 'EXECUTE') AS app_can_execute
        FROM pg_proc AS p
        WHERE p.oid = 'public.auth_lookup_key(text)'::regprocedure
        """
    )
    assert row is not None
    assert row["owner"] == "meter_owner"
    assert row["security_definer"] is True
    assert row["config"] == ["search_path=pg_catalog, pg_temp"]
    assert row["public_can_execute"] is False
    assert row["app_can_execute"] is True


async def test_only_our_roles_can_connect_and_use_the_schema(
    owner_conn: asyncpg.Connection,
) -> None:
    row = await owner_conn.fetchrow(
        """
        SELECT has_database_privilege('public', current_database(), 'CONNECT')    AS public_connect,
               has_database_privilege('meter_app', current_database(), 'CONNECT') AS app_connect,
               has_schema_privilege('public', 'public', 'USAGE')                  AS public_usage,
               has_schema_privilege('meter_app', 'public', 'USAGE')               AS app_usage,
               has_schema_privilege('meter_app', 'public', 'CREATE')              AS app_create
        """
    )
    assert row is not None
    assert dict(row) == {
        "public_connect": False,
        "app_connect": True,
        "public_usage": False,
        "app_usage": True,
        "app_create": False,
    }
