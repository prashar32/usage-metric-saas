"""Shared test helpers."""

from typing import Annotated

from fastapi import Depends, FastAPI

from usage_meter.auth import Authenticator, Principal, require_scope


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
