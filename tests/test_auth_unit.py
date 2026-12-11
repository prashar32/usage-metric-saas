"""Key parsing and the authenticator's cache, without a database."""

import pytest

from tests.helpers import FakeClock
from usage_meter.auth import (
    Authenticator,
    KeyRecord,
    ParsedKey,
    generate_key,
    hash_secret,
    parse_api_key,
)

KEY_ID = "abcdefgh2345"
SECRET = "A" * 20 + "_-_" + "z" * 20  # 43 base64url characters, with underscores


# --- parser -------------------------------------------------------------------


def test_parses_a_valid_key() -> None:
    assert parse_api_key(f"um_{KEY_ID}_{SECRET}") == ParsedKey(KEY_ID, SECRET)


@pytest.mark.parametrize(
    "secret",
    ["_" + "a" * 42, "a" * 42 + "_", "_" * 43, "-" * 43, "a_b" * 14 + "c"],
    ids=["leading-underscore", "trailing-underscore", "all-underscores", "all-dashes", "mixed"],
)
def test_underscores_and_dashes_in_the_secret_are_kept(secret: str) -> None:
    assert len(secret) == 43
    assert parse_api_key(f"um_{KEY_ID}_{secret}") == ParsedKey(KEY_ID, secret)


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "um",
        "um_",
        f"um_{KEY_ID}",
        f"um_{KEY_ID}_",
        f"xx_{KEY_ID}_{SECRET}",  # wrong prefix
        f"UM_{KEY_ID}_{SECRET}",  # prefix is case-sensitive
        f"_um_{KEY_ID}_{SECRET}",
        f"um__{KEY_ID}_{SECRET}",  # empty key_id
        f"um_{KEY_ID.upper()}_{SECRET}",  # key_id is lowercase base32
        f"um_{KEY_ID[:-1]}_{SECRET}",  # key_id too short
        f"um_{KEY_ID}a_{SECRET}",  # key_id too long
        f"um_abcdefgh2341_{SECRET}",  # 1 is not base32
        f"um_{KEY_ID}_{SECRET[:-1]}",  # secret too short
        f"um_{KEY_ID}_{SECRET}a",  # secret too long
        f"um_{KEY_ID}_{SECRET[:-1]}=",  # padding is not base64url-nopad
        f"um_{KEY_ID}_{SECRET[:-1]}+",  # standard base64 alphabet
        f"um_{KEY_ID}_{SECRET[:-1]}/",
        f"um_{KEY_ID}_{SECRET[:-1]}" + chr(0xE9),  # non-ASCII (e acute)
        f" um_{KEY_ID}_{SECRET}",  # surrounding whitespace
        f"um_{KEY_ID}_{SECRET} ",
        f"um-{KEY_ID}-{SECRET}",
    ],
)
def test_rejects_malformed_keys(raw: str) -> None:
    assert parse_api_key(raw) is None


def test_generated_keys_round_trip_through_the_parser() -> None:
    for _ in range(500):  # secrets contain "_" often enough to exercise maxsplit=2
        new = generate_key()
        assert parse_api_key(new.token) == ParsedKey(new.key_id, new.secret)
        assert new.secret_hash == hash_secret(new.secret)
        assert len(new.secret_hash) == 32


# --- authenticator cache --------------------------------------------------------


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


def _wrong_secret(token: str) -> str:
    prefix, key_id, secret = token.split("_", 2)
    flipped = ("B" if secret[0] == "A" else "A") + secret[1:]
    return f"{prefix}_{key_id}_{flipped}"


async def test_valid_key_resolves_to_its_tenant() -> None:
    lookup = FakeLookup()
    token = lookup.add(tenant_id=42, scopes=frozenset({"ingest"}))
    principal = await Authenticator(lookup).authenticate(token)
    assert principal is not None
    assert principal.tenant_id == 42
    assert principal.scopes == frozenset({"ingest"})


async def test_wrong_secret_never_passes_from_the_cache() -> None:
    lookup = FakeLookup()
    token = lookup.add()
    auth = Authenticator(lookup, clock=FakeClock())

    assert await auth.authenticate(token) is not None  # row is now cached
    assert await auth.authenticate(_wrong_secret(token)) is None
    assert len(lookup.calls) == 1  # the rejection came from the cached row


async def test_malformed_keys_never_reach_the_lookup() -> None:
    lookup = FakeLookup()
    assert await Authenticator(lookup).authenticate("not-a-key") is None
    assert lookup.calls == []


async def test_found_keys_are_cached_for_60_seconds() -> None:
    lookup, clock = FakeLookup(), FakeClock()
    token = lookup.add()
    auth = Authenticator(lookup, clock=clock)

    await auth.authenticate(token)
    clock.advance(59.9)
    await auth.authenticate(token)
    assert len(lookup.calls) == 1
    clock.advance(0.1)
    await auth.authenticate(token)
    assert len(lookup.calls) == 2


async def test_unknown_key_ids_are_cached_for_5_seconds() -> None:
    lookup, clock = FakeLookup(), FakeClock()
    unknown = generate_key().token
    auth = Authenticator(lookup, clock=clock)

    assert await auth.authenticate(unknown) is None
    clock.advance(4.9)
    assert await auth.authenticate(unknown) is None
    assert len(lookup.calls) == 1
    clock.advance(0.1)
    assert await auth.authenticate(unknown) is None
    assert len(lookup.calls) == 2


async def test_revocation_takes_effect_once_the_ttl_expires() -> None:
    lookup, clock = FakeLookup(), FakeClock()
    token = lookup.add()
    auth = Authenticator(lookup, clock=clock)
    assert await auth.authenticate(token) is not None

    lookup.records.clear()  # revoked: auth_lookup_key returns no row
    clock.advance(59)
    assert await auth.authenticate(token) is not None  # still cached
    clock.advance(1)
    assert await auth.authenticate(token) is None


async def test_cache_never_exceeds_its_cap_and_evicts_least_recently_used() -> None:
    lookup = FakeLookup()
    kept = lookup.add()
    auth = Authenticator(lookup, clock=FakeClock(), max_entries=100)
    await auth.authenticate(kept)

    for i in range(1_000):
        await auth.authenticate(generate_key().token)  # random unknown keys
        assert auth.cache_size <= 100
        if i % 50 == 0:
            await auth.authenticate(kept)  # keep it recently used

    assert auth.cache_size == 100
    assert lookup.calls.count(kept.split("_", 2)[1]) == 1  # never evicted


def test_default_cache_cap_is_ten_thousand() -> None:
    from usage_meter.auth import MAX_CACHE_ENTRIES

    assert MAX_CACHE_ENTRIES == 10_000
