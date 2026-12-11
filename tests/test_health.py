"""Health probes, tested without a database by swapping in a fake pool."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import pytest

from usage_meter.api.app import create_app


class _FakeConn:
    async def fetchval(self, query: str, *, timeout: float) -> int:
        return 1


class _FakePool:
    def __init__(self, *, reachable: bool) -> None:
        self.reachable = reachable

    @asynccontextmanager
    async def acquire(self, *, timeout: float) -> AsyncIterator[_FakeConn]:
        if not self.reachable:
            raise OSError("connection refused")
        yield _FakeConn()


async def _get(path: str, *, reachable: bool) -> httpx.Response:
    app = create_app()
    app.state.pool = _FakePool(reachable=reachable)
    # ASGITransport does not run the lifespan, so no real pool is created.
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get(path)


@pytest.mark.parametrize("reachable", [True, False])
async def test_healthz_never_depends_on_database(reachable: bool) -> None:
    response = await _get("/healthz", reachable=reachable)
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_readyz_ok_when_database_reachable() -> None:
    response = await _get("/readyz", reachable=True)
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_readyz_503_when_database_unreachable() -> None:
    response = await _get("/readyz", reachable=False)
    assert response.status_code == 503
    assert response.json() == {"status": "unavailable"}
