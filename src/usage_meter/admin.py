"""Tenant and API key administration. Runs as meter_owner (the owner DSN)."""

from __future__ import annotations

from collections.abc import Iterable

import asyncpg

from usage_meter.auth import ALL_SCOPES, generate_key


class AdminError(Exception):
    """An admin command was refused. The message is meant for the operator."""


async def create_tenant(conn: asyncpg.Connection[asyncpg.Record], name: str) -> int:
    """Create a tenant and return its id."""
    if not 1 <= len(name) <= 200:
        raise AdminError("tenant name must be 1 to 200 characters")
    try:
        tenant_id: int = await conn.fetchval(
            "INSERT INTO tenants (name) VALUES ($1) RETURNING id", name
        )
    except asyncpg.UniqueViolationError as exc:
        raise AdminError(f"a tenant named {name!r} already exists") from exc
    return tenant_id


def parse_scopes(value: str) -> list[str]:
    """Parse a comma-separated scope list such as ``ingest,read``."""
    scopes = sorted({part.strip() for part in value.split(",") if part.strip()})
    if not scopes:
        raise AdminError("at least one scope is required (ingest, read)")
    unknown = set(scopes) - ALL_SCOPES
    if unknown:
        raise AdminError(f"unknown scope(s): {', '.join(sorted(unknown))}; allowed: ingest, read")
    return scopes


async def create_key(
    conn: asyncpg.Connection[asyncpg.Record], tenant_id: int, scopes: Iterable[str]
) -> str:
    """Create an API key for a tenant and return the full key. Only its hash is stored."""
    scope_list = parse_scopes(",".join(scopes))
    new = generate_key()
    try:
        await conn.execute(
            "INSERT INTO api_keys (id, tenant_id, secret_hash, scopes) VALUES ($1, $2, $3, $4)",
            new.key_id,
            tenant_id,
            new.secret_hash,
            scope_list,
        )
    except asyncpg.ForeignKeyViolationError as exc:
        raise AdminError(f"tenant {tenant_id} does not exist") from exc
    return new.token


async def revoke_key(conn: asyncpg.Connection[asyncpg.Record], key_id: str) -> bool:
    """Revoke a key. Returns False if it was already revoked."""
    revoked = await conn.fetchval(
        "UPDATE api_keys SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL RETURNING id",
        key_id,
    )
    if revoked is not None:
        return True
    exists = await conn.fetchval("SELECT EXISTS (SELECT 1 FROM api_keys WHERE id = $1)", key_id)
    if not exists:
        raise AdminError(f"no API key with id {key_id!r}")
    return False
