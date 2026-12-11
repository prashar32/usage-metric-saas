"""Shared test helpers."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

import asyncpg
from fastapi import Depends, FastAPI

from usage_meter.api.app import create_app
from usage_meter.api.ingest import utcnow
from usage_meter.auth import (
    Authenticator,
    KeyRecord,
    PoolKeyLookup,
    Principal,
    generate_key,
    require_scope,
)
from usage_meter.config import Settings, get_settings


class FakeClock:
    """Injectable clock for the auth cache; tests advance it instead of sleeping."""

    def __init__(self, start: float = 1_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _principal_json(principal: Principal) -> dict[str, object]:
    return {
        "tenant_id": principal.tenant_id,
        "key_id": principal.key_id,
        "scopes": sorted(principal.scopes),
    }


def add_auth_test_routes(app: FastAPI) -> FastAPI:
    """Throwaway routes that only exercise require_scope. Never part of the real API."""

    async def whoami_ingest(
        principal: Annotated[Principal, Depends(require_scope("ingest"))],
    ) -> dict[str, object]:
        return _principal_json(principal)

    async def whoami_read(
        principal: Annotated[Principal, Depends(require_scope("read"))],
    ) -> dict[str, object]:
        return _principal_json(principal)

    app.add_api_route("/_test/ingest", whoami_ingest, methods=["GET"])
    app.add_api_route("/_test/read", whoami_read, methods=["GET"])
    return app


def auth_test_app(authenticator: Authenticator) -> FastAPI:
    app = add_auth_test_routes(FastAPI())
    app.state.authenticator = authenticator
    return app


class FakeLookup:
    def __init__(self) -> None:
        self.records: dict[str, KeyRecord] = {}
        self.calls: list[str] = []

    async def __call__(self, key_id: str) -> KeyRecord | None:
        self.calls.append(key_id)
        return self.records.get(key_id)

    def add(self, tenant_id: int = 7, scopes: frozenset[str] = frozenset({"read"})) -> str:
        new = generate_key()
        self.records[new.key_id] = KeyRecord(tenant_id, new.secret_hash, scopes)
        return new.token


def ingest_app(
    pool: asyncpg.Pool,
    *,
    authenticator: Authenticator | None = None,
    now: datetime | None = None,
    settings: Settings | None = None,
) -> FastAPI:
    """The real app (routes and error handlers) wired to a test pool, without lifespan."""
    app = create_app()
    app.state.pool = pool
    app.state.authenticator = authenticator or Authenticator(PoolKeyLookup(pool, acquire_timeout=5))
    if now is not None:
        app.dependency_overrides[utcnow] = lambda: now
    if settings is not None:
        app.dependency_overrides[get_settings] = lambda: settings
    return app


def event(
    event_id: str,
    *,
    occurred_at: datetime | str | None = None,
    meter: str = "api_calls",
    value: Any = "1",
    properties: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """One event as a client would send it. Defaults to a minute ago."""
    when = occurred_at if occurred_at is not None else datetime.now(UTC) - timedelta(minutes=1)
    body: dict[str, Any] = {
        "event_id": event_id,
        "meter": meter,
        "occurred_at": when.isoformat() if isinstance(when, datetime) else when,
        "value": value,
    }
    if properties is not None:
        body["properties"] = properties
    return body
