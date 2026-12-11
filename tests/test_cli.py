"""Admin CLI end to end: the printed key authenticates against the real app."""

import asyncio
import secrets
from collections.abc import Iterator

import httpx
import pytest

from tests.conftest import PgDatabase
from tests.helpers import add_auth_test_routes
from usage_meter.api.app import create_app
from usage_meter.cli import main
from usage_meter.config import get_settings


@pytest.fixture
def cli_env(migrated_db: PgDatabase, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Point Settings at the test database for both the CLI and the app."""
    monkeypatch.setenv("OWNER_DATABASE_URL", migrated_db.owner_dsn)
    monkeypatch.setenv("APP_DATABASE_URL", migrated_db.app_dsn)
    monkeypatch.setenv("DB_POOL_MIN", "1")
    monkeypatch.setenv("DB_POOL_MAX", "2")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _status_and_body(key: str) -> tuple[int, dict[str, object]]:
    """One request to a fresh app built by the real factory, with its real lifespan
    (meter_app pool + authenticator, so an empty key cache), plus a throwaway route."""

    async def request() -> tuple[int, dict[str, object]]:
        app = add_auth_test_routes(create_app())
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                response = await client.get(
                    "/_test/read", headers={"Authorization": f"Bearer {key}"}
                )
        return response.status_code, response.json()

    return asyncio.run(request())


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = main(list(argv))
    out, err = capsys.readouterr()
    return code, out, err


@pytest.mark.usefixtures("cli_env")
def test_create_key_output_authenticates_end_to_end(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = _run(capsys, "create-tenant", f"acme-{secrets.token_hex(4)}")
    assert code == 0
    tenant_id = int(out.strip())

    code, out, err = _run(
        capsys, "create-key", "--tenant", str(tenant_id), "--scopes", "ingest,read"
    )
    assert code == 0
    key = out.strip()
    assert out == key + "\n"  # stdout holds the key and nothing else
    assert "cannot be shown again" in err

    status, body = _status_and_body(key)
    assert status == 200
    assert body["tenant_id"] == tenant_id
    assert body["scopes"] == ["ingest", "read"]

    code, _, err = _run(capsys, "revoke-key", key.split("_", 2)[1])
    assert code == 0
    assert "revoked" in err

    assert _status_and_body(key)[0] == 401


@pytest.mark.usefixtures("cli_env")
def test_admin_errors_exit_1_with_a_message_and_no_output(
    capsys: pytest.CaptureFixture[str],
) -> None:
    name = f"dup-{secrets.token_hex(4)}"
    assert _run(capsys, "create-tenant", name)[0] == 0

    cases = [
        (("create-tenant", name), "already exists"),
        (("create-key", "--tenant", "999999999", "--scopes", "read"), "does not exist"),
        (("create-key", "--tenant", "1", "--scopes", "read,admin"), "unknown scope"),
        (("revoke-key", "zzzzzzzzzzzz"), "no API key"),
    ]
    for argv, message in cases:
        code, out, err = _run(capsys, *argv)
        assert (code, out) == (1, ""), argv
        assert message in err, argv
