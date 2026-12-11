"""API key authentication.

Key format: ``um_<key_id>_<secret>``

- ``key_id``: 12 lowercase base32 characters (``[a-z2-7]``). Public; the
  primary key of ``api_keys``.
- ``secret``: 32 random bytes, base64url without padding (43 characters).
  May itself contain ``_``, so parsing splits on ``_`` with ``maxsplit=2``.

Only ``sha256(secret)`` is stored. Every request compares that hash with
``hmac.compare_digest``. The in-process cache holds the database row (or the
fact that no row exists), never a valid/invalid verdict, so a wrong secret can
never pass because of the cache.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated, Literal, NamedTuple, Protocol

import asyncpg
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

Scope = Literal["ingest", "read"]
ALL_SCOPES: frozenset[str] = frozenset({"ingest", "read"})

KEY_PREFIX = "um"
_BASE32 = "abcdefghijklmnopqrstuvwxyz234567"
_KEY_ID = re.compile(r"[a-z2-7]{12}")
_SECRET = re.compile(r"[A-Za-z0-9_-]{43}")

FOUND_TTL_SECONDS = 60.0
MISSING_TTL_SECONDS = 5.0
MAX_CACHE_ENTRIES = 10_000

UNAUTHORIZED_DETAIL = "Invalid or missing API key"


# --- key format ---------------------------------------------------------------


@dataclass(frozen=True)
class ParsedKey:
    key_id: str
    secret: str


def parse_api_key(raw: str) -> ParsedKey | None:
    """Split ``um_<key_id>_<secret>``. Returns None for anything malformed."""
    parts = raw.split("_", 2)
    if len(parts) != 3:
        return None
    prefix, key_id, secret = parts
    if prefix != KEY_PREFIX:
        return None
    if _KEY_ID.fullmatch(key_id) is None or _SECRET.fullmatch(secret) is None:
        return None
    return ParsedKey(key_id=key_id, secret=secret)


def hash_secret(secret: str) -> bytes:
    """sha256 of the secret's text (ASCII). This is what api_keys.secret_hash stores."""
    return hashlib.sha256(secret.encode("ascii")).digest()


@dataclass(frozen=True)
class NewKey:
    key_id: str
    secret: str

    @property
    def token(self) -> str:
        """The full key, as clients send it. Shown once, never stored."""
        return f"{KEY_PREFIX}_{self.key_id}_{self.secret}"

    @property
    def secret_hash(self) -> bytes:
        return hash_secret(self.secret)


def generate_key() -> NewKey:
    key_id = "".join(secrets.choice(_BASE32) for _ in range(12))
    return NewKey(key_id=key_id, secret=secrets.token_urlsafe(32))


# --- lookup and cache ---------------------------------------------------------


@dataclass(frozen=True)
class KeyRecord:
    """A non-revoked api_keys row, as returned by auth_lookup_key."""

    tenant_id: int
    secret_hash: bytes
    scopes: frozenset[str]


class KeyLookup(Protocol):
    async def __call__(self, key_id: str) -> KeyRecord | None: ...


class PoolKeyLookup:
    """Looks keys up through auth_lookup_key, on the API's meter_app pool."""

    def __init__(self, pool: asyncpg.Pool[asyncpg.Record], *, acquire_timeout: float) -> None:
        self._pool = pool
        self._acquire_timeout = acquire_timeout

    async def __call__(self, key_id: str) -> KeyRecord | None:
        async with self._pool.acquire(timeout=self._acquire_timeout) as conn:
            row = await conn.fetchrow(
                "SELECT tenant_id, secret_hash, scopes FROM auth_lookup_key($1)", key_id
            )
        if row is None:
            return None
        return KeyRecord(
            tenant_id=row["tenant_id"],
            secret_hash=bytes(row["secret_hash"]),
            scopes=frozenset(row["scopes"]),
        )


@dataclass(frozen=True)
class Principal:
    """The authenticated caller. tenant_id comes only from here, never from the request."""

    tenant_id: int
    key_id: str
    scopes: frozenset[str]


class _CacheEntry(NamedTuple):
    record: KeyRecord | None  # None: no such (non-revoked) key
    expires_at: float


class Authenticator:
    """Resolves raw keys to principals, with a bounded LRU cache of key rows.

    A found key is cached for ``found_ttl`` seconds, so revoking it takes effect
    within that time in each API process. An unknown key_id is cached for
    ``missing_ttl`` seconds. At most ``max_entries`` key_ids are kept; the least
    recently used are evicted first, so random keys cannot grow memory.
    """

    def __init__(
        self,
        lookup: KeyLookup,
        *,
        clock: Callable[[], float] = time.monotonic,
        found_ttl: float = FOUND_TTL_SECONDS,
        missing_ttl: float = MISSING_TTL_SECONDS,
        max_entries: int = MAX_CACHE_ENTRIES,
    ) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self._lookup = lookup
        self._clock = clock
        self._found_ttl = found_ttl
        self._missing_ttl = missing_ttl
        self._max_entries = max_entries
        self._cache: OrderedDict[str, _CacheEntry] = OrderedDict()

    @property
    def cache_size(self) -> int:
        return len(self._cache)

    async def authenticate(self, raw_key: str) -> Principal | None:
        parsed = parse_api_key(raw_key)
        if parsed is None:
            return None
        record = await self._record(parsed.key_id)
        if record is None:
            return None
        # Compared on every request, cached row or not.
        if not hmac.compare_digest(hash_secret(parsed.secret), record.secret_hash):
            return None
        return Principal(tenant_id=record.tenant_id, key_id=parsed.key_id, scopes=record.scopes)

    async def _record(self, key_id: str) -> KeyRecord | None:
        entry = self._cache.get(key_id)
        if entry is not None and entry.expires_at > self._clock():
            self._cache.move_to_end(key_id)
            return entry.record

        record = await self._lookup(key_id)
        ttl = self._found_ttl if record is not None else self._missing_ttl
        self._cache[key_id] = _CacheEntry(record, self._clock() + ttl)
        self._cache.move_to_end(key_id)
        while len(self._cache) > self._max_entries:
            self._cache.popitem(last=False)
        return record


# --- FastAPI dependency -------------------------------------------------------

_bearer = HTTPBearer(auto_error=False, description="API key: um_<key_id>_<secret>")


def _unauthorized() -> HTTPException:
    # One response for every authentication failure, so callers cannot tell a
    # missing, malformed, unknown, revoked or wrong-secret key apart.
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=UNAUTHORIZED_DETAIL,
        headers={"WWW-Authenticate": "Bearer"},
    )


def require_scope(scope: Scope) -> Callable[..., Awaitable[Principal]]:
    """Dependency factory: authenticate the request and require ``scope``.

    The app must have an Authenticator at ``app.state.authenticator``.
    """

    async def dependency(
        request: Request,
        credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
    ) -> Principal:
        if credentials is None:
            raise _unauthorized()
        authenticator: Authenticator = request.app.state.authenticator
        principal = await authenticator.authenticate(credentials.credentials)
        if principal is None:
            raise _unauthorized()
        if scope not in principal.scopes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"API key does not have the '{scope}' scope",
            )
        return principal

    return dependency
