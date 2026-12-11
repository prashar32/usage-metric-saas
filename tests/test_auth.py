"""require_scope over HTTP, against real keys in Postgres."""

import secrets

import asyncpg
import httpx
from fastapi import FastAPI

from tests.helpers import FakeClock, auth_test_app
from usage_meter import admin
from usage_meter.auth import UNAUTHORIZED_DETAIL, Authenticator, PoolKeyLookup, generate_key

EXPECTED_401 = (401, {"detail": UNAUTHORIZED_DETAIL}, "Bearer")


async def _tenant_with_key(owner: asyncpg.Connection, scopes: list[str]) -> tuple[int, str]:
    tenant_id = await admin.create_tenant(owner, f"tenant-{secrets.token_hex(4)}")
    return tenant_id, await admin.create_key(owner, tenant_id, scopes)


async def _get(app: FastAPI, path: str, headers: dict[str, str] | None = None) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get(path, headers=headers)


def _bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _shape(response: httpx.Response) -> tuple[int, object, str | None]:
    return response.status_code, response.json(), response.headers.get("www-authenticate")


async def test_valid_keys_resolve_to_their_own_tenant(
    owner_conn: asyncpg.Connection, app_pool: asyncpg.Pool
) -> None:
    tenant_a, key_a = await _tenant_with_key(owner_conn, ["read"])
    tenant_b, key_b = await _tenant_with_key(owner_conn, ["read"])
    app = auth_test_app(Authenticator(PoolKeyLookup(app_pool, acquire_timeout=5)))

    response_a = await _get(app, "/_test/read", _bearer(key_a))
    response_b = await _get(app, "/_test/read", _bearer(key_b))

    assert response_a.status_code == 200
    assert response_a.json()["tenant_id"] == tenant_a
    assert response_b.json()["tenant_id"] == tenant_b
    assert tenant_a != tenant_b


async def test_every_auth_failure_gets_the_identical_401(
    owner_conn: asyncpg.Connection, app_pool: asyncpg.Pool
) -> None:
    tenant_id, valid = await _tenant_with_key(owner_conn, ["read"])
    revoked = await admin.create_key(owner_conn, tenant_id, ["read"])
    await admin.revoke_key(owner_conn, revoked.split("_", 2)[1])
    prefix, key_id, secret = valid.split("_", 2)
    wrong_secret = f"{prefix}_{key_id}_{('B' if secret[0] == 'A' else 'A') + secret[1:]}"

    app = auth_test_app(Authenticator(PoolKeyLookup(app_pool, acquire_timeout=5)))
    # Warm the cache with the valid key first: the wrong secret must still fail.
    assert (await _get(app, "/_test/read", _bearer(valid))).status_code == 200

    cases = {
        "missing header": None,
        "other scheme": {"Authorization": f"Basic {valid}"},
        "empty bearer": {"Authorization": "Bearer "},
        "malformed": _bearer("um_nope"),
        "unknown": _bearer(generate_key().token),
        "wrong secret": _bearer(wrong_secret),
        "revoked": _bearer(revoked),
    }
    shapes = {
        name: _shape(await _get(app, "/_test/read", headers)) for name, headers in cases.items()
    }

    assert shapes == dict.fromkeys(cases, EXPECTED_401)


async def test_wrong_scope_gets_403(owner_conn: asyncpg.Connection, app_pool: asyncpg.Pool) -> None:
    _, ingest_only = await _tenant_with_key(owner_conn, ["ingest"])
    app = auth_test_app(Authenticator(PoolKeyLookup(app_pool, acquire_timeout=5)))

    allowed = await _get(app, "/_test/ingest", _bearer(ingest_only))
    denied = await _get(app, "/_test/read", _bearer(ingest_only))

    assert allowed.status_code == 200
    assert denied.status_code == 403
    assert denied.json() == {"detail": "API key does not have the 'read' scope"}


async def test_revocation_takes_effect_after_the_cache_ttl(
    owner_conn: asyncpg.Connection, app_pool: asyncpg.Pool
) -> None:
    _, key = await _tenant_with_key(owner_conn, ["read"])
    clock = FakeClock()
    app = auth_test_app(Authenticator(PoolKeyLookup(app_pool, acquire_timeout=5), clock=clock))
    assert (await _get(app, "/_test/read", _bearer(key))).status_code == 200

    assert await admin.revoke_key(owner_conn, key.split("_", 2)[1]) is True

    clock.advance(59)
    assert (await _get(app, "/_test/read", _bearer(key))).status_code == 200  # cached row
    clock.advance(1)
    assert _shape(await _get(app, "/_test/read", _bearer(key))) == EXPECTED_401
